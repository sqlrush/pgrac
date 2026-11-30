"""Host readback of Pacemaker 2.1.6 DLM placement with four Corosync views."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from xml.etree import ElementTree as ET

from test_lab_quorum_views import ADDRESSES, CLUSTER, IDS, WITNESS, snapshot


NAMES = ("db-east", "db-west", "db-north", "db-south")


def status(slot=3):
    report = ET.Element("pacemaker-result", {"api-version": "2.29", "request": "crm_mon --one-shot --output-as=xml"})
    summary = ET.SubElement(report, "summary")
    ET.SubElement(summary, "stack", type="corosync")
    ET.SubElement(summary, "current_dc", present="true", with_quorum="true", name=NAMES[1], id=str(IDS[1]),
                  version="2.1.6")
    ET.SubElement(summary, "last_update", time="", origin=NAMES[slot])
    ET.SubElement(summary, "last_change", time="", user="", client="", origin=NAMES[0])
    ET.SubElement(summary, "nodes_configured", number="4")
    ET.SubElement(summary, "resources_configured", number="4", disabled="0", blocked="0")
    ET.SubElement(summary, "cluster_options", {"stonith-enabled": "true", "no-quorum-policy": "freeze",
                                             "maintenance-mode": "false", "stop-all-resources": "false",
                                             "symmetric-cluster": "true", "priority-fencing-delay-ms": "0",
                                             "stonith-timeout-ms": "60000"})
    nodes = ET.SubElement(report, "nodes")
    resources = ET.SubElement(report, "resources")
    clone = ET.SubElement(resources, "clone", id="pre2-locking-clone", multi_state="false", unique="false",
                          maintenance="false", managed="true", disabled="false", failed="false", failure_ignored="false")
    for name, member in reversed(tuple(zip(NAMES, IDS))):
        ET.SubElement(nodes, "node", name=name, id=str(member), type="member", online="true", standby="false",
                      standby_onfail="false", unclean="false", maintenance="false", shutdown="false", pending="false",
                      is_dc=str(name == NAMES[1]).lower(), expected_up="true", resources_running="1")
        instance = ET.SubElement(clone, "resource", id="pre2-dlm", resource_agent="ocf:pacemaker:controld",
                                 role="Started", active="true", orphaned="false", blocked="false", maintenance="false",
                                 managed="true", failed="false", failure_ignored="false", nodes_running_on="1")
        ET.SubElement(instance, "node", name=name, id=str(member), cached="true")
    ET.SubElement(report, "status", code="0", message="OK")
    return report


class DlmPlacementTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for slot in range(4):
            for kind, data in zip(("quorum", "qdevice", "cmap"), snapshot(slot)):
                (self.root / f"{kind}{slot}.txt").write_text(data)
            self.save(status(slot), slot)

    def save(self, root, slot=3):
        ET.ElementTree(root).write(self.root / f"pacemaker{slot}.xml", encoding="utf-8")

    def run_cli(self, *options):
        script = Path(__file__).with_name("check_lab_quorum_views.py")
        return subprocess.run([sys.executable, "-B", str(script), str(self.root), "--cluster", CLUSTER,
                               "--addresses", *ADDRESSES, "--qnetd", WITNESS, *options],
                              capture_output=True, text=True)

    def refuses(self, names=NAMES):
        result = self.run_cli("--dlm-nodes", *names)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stdout, "")

    def test_four_managed_instances_match_the_independent_roster(self):
        result = self.run_cli("--dlm-nodes", *NAMES)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(), [
            f"node{i} {addr} corosync_id={member} dlm_started={name}"
            for i, (addr, member, name) in enumerate(zip(ADDRESSES, IDS, NAMES))])

    def test_quorum_alone_still_passes_with_only_three_dlm_placements(self):
        xml = status()
        clone = xml.find("resources/clone")
        clone.remove(clone[0])
        self.save(xml)
        self.assertEqual(self.run_cli().returncode, 0)
        self.refuses()

    def test_respects_roles_policies_and_instance_identity(self):
        for location, key, value in (
            ("status", "code", "1"), ("summary/current_dc", "with_quorum", "false"),
            ("summary/nodes_configured", "number", "5"),
            ("summary/cluster_options", "stonith-enabled", "false"),
            ("summary/cluster_options", "no-quorum-policy", "ignore"),
            ("summary/cluster_options", "maintenance-mode", "true"),
            ("summary/cluster_options", "stop-all-resources", "true"),
            ("nodes/node", "online", "false"), ("nodes/node", "unclean", "true"),
            ("nodes/node", "type", "remote"), ("resources/clone", "managed", "false"),
            ("resources/clone", "disabled", "true"), ("resources/clone", "id", "other"),
            ("resources/clone", "target_role", "Stopped"),
            ("resources/clone/resource", "resource_agent", "ocf:heartbeat:Dummy"),
            ("resources/clone/resource", "id", "other"), ("resources/clone/resource", "role", "Stopped"),
            ("resources/clone/resource", "failed", "true"), ("resources/clone/resource", "nodes_running_on", "2"),
            ("resources/clone/resource", "role", "Stopping"), ("resources/clone/resource", "target_role", "stopped"),
            ("resources/clone/resource/node", "id", str(IDS[0])),
            ("resources/clone/resource/node", "name", NAMES[0]),
        ):
            with self.subTest(location=location, key=key, value=value):
                xml = status()
                xml.find(location).set(key, value)
                self.save(xml)
                self.refuses()

    def test_requires_unambiguous_reports_and_distinct_names(self):
        self.refuses((NAMES[0],) * 4)
        self.refuses(tuple(reversed(NAMES)))
        for location, child in ((".", "summary"), ("resources", "clone"), ("resources/clone", "resource"),
                                ("resources/clone/resource", "node")):
            xml = status()
            parent = xml.find(location)
            parent.append(parent.find(child))
            self.save(xml)
            self.refuses()
        path = self.root / "pacemaker3.xml"
        path.write_text("<pacemaker-result>")
        self.refuses()
        path.unlink()
        self.refuses()

    def test_reports_from_different_coordinators_do_not_combine(self):
        xml = status()
        dc = xml.find("summary/current_dc")
        dc.set("name", NAMES[0])
        dc.set("id", str(IDS[0]))
        for node in xml.findall("nodes/node"):
            node.set("is_dc", str(node.get("name") == NAMES[0]).lower())
        self.save(xml)
        self.refuses()

    def test_accepts_pacemakers_compatibility_spelling_of_the_same_agent(self):
        xml = status()
        for instance in xml.findall("resources/clone/resource"):
            instance.set("resource_agent", "ocf::pacemaker:controld")
        self.save(xml)
        result = self.run_cli("--dlm-nodes", *NAMES)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_copied_report_or_missing_native_origin_refuses(self):
        self.save(status(0), slot=3)
        self.refuses()
        self.save(status(3), slot=0)
        self.refuses()
        self.save(status(0), slot=0)
        xml = status()
        del xml.find("summary/last_update").attrib["origin"]
        xml.find("summary/last_change").set("origin", NAMES[3])
        self.save(xml)
        self.refuses()

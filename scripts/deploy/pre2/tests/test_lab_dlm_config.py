"""Read the resource section exported by cibadmin before mounting the lab filesystem."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from xml.etree import ElementTree as ET


# Shape emitted by pcs for the named four-member lab clone.
RESOURCES = """<resources>
  <clone id="pre2-locking-clone">
    <primitive id="pre2-dlm" class="ocf" provider="pacemaker" type="controld">
      <operations>
        <op id="pre2-dlm-start" name="start" interval="0s"/>
        <op id="pre2-dlm-monitor" name="monitor" interval="30s" on-fail="fence"/>
      </operations>
    </primitive>
    <meta_attributes id="clone-meta">
      <nvpair id="clone-interleave" name="interleave" value="true"/>
    </meta_attributes>
  </clone>
</resources>"""


class DlmConfigTests(unittest.TestCase):
    def check(self, xml, *args):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp, "resources.xml")
            path.write_text(xml)
            python = [sys.executable, "-B"] + (["-O"] if sys.flags.optimize else [])
            return subprocess.run([*python, str(Path(__file__).with_name(
                "check_lab_dlm_config.py")), str(path), *args], capture_output=True, text=True)

    def refuses(self, xml):
        result = self.check(xml)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("DLM configuration refused", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_reads_the_named_clone_and_its_own_monitor(self):
        for interval in ("30s", "30000ms", "30sec", "30", "30000000us", "PT30S"):
            xml = RESOURCES.replace('interval="30s"', f'interval="{interval}"')
            result = self.check(xml)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("pre2-dlm monitor=30s on-fail=fence interleave=true", result.stdout)

    def test_monitor_intervals_use_pacemaker_whitespace(self):
        for xml, seconds, args in ((RESOURCES, "30", ()),
                                   (self.filesystem_config(), "10", ("--data-wwn", self.DATA_WWN))):
            for spelling, accepted in ((" {}&#9;SEC ", True), ("{} s", True),
                                       ("{}&#160;s", False), ("&#160;{}s", False),
                                       ("{}&#160;", False)):
                interval = spelling.format(seconds)
                with self.subTest(seconds=seconds, interval=interval):
                    result = self.check(xml.replace(f'interval="{seconds}s"', f'interval="{interval}"'), *args)
                    self.assertEqual(result.returncode, 0 if accepted else 1, result.stderr)
                    if not accepted:
                        self.assertEqual(result.stdout, "")
                        self.assertIn("monitor interval", result.stderr)

    def test_accepts_equivalent_interleave_and_an_independent_monitor(self):
        xml = ET.fromstring(RESOURCES)
        xml.find("clone/meta_attributes/nvpair").set("value", "yes")
        operations = xml.find("clone/primitive/operations")
        ET.SubElement(operations, "op", id="slow", name="monitor", interval="60s",
                      **{"on-fail": "fence"})
        monitor = operations.find("op[@id='pre2-dlm-monitor']")
        meta = ET.SubElement(monitor, "meta_attributes", id="monitor-meta")
        ET.SubElement(meta, "nvpair", id="record", name="record-pending", value="true")
        result = self.check(ET.tostring(xml, encoding="unicode"))
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_wrong_monitor_or_agent_refuses(self):
        for old, new in (
            ('on-fail="fence"', 'on-fail="restart"'), ('on-fail="fence"', ''),
            ('interval="30s"', 'interval="0"'), ('interval="30s"', 'interval="30000"'),
            ('id="pre2-dlm-monitor"', ''), ('id="pre2-dlm-monitor"', 'id=""'),
            ('name="monitor"', 'name="monitor" enabled="false"'),
            ('name="monitor"', 'name="monitor" role="Stopped"'),
            ('name="monitor"', 'name="start"'), ('type="controld"', 'type="Dummy"'),
            ('value="true"', 'value="false"'), ('name="interleave"', 'name="other"'),
        ):
            with self.subTest(change=new):
                self.refuses(RESOURCES.replace(old, new))

    def test_accepts_agent_check_level_and_separate_discovery_probe(self):
        xml = ET.fromstring(RESOURCES)
        operations = xml.find("clone/primitive/operations")
        ET.SubElement(operations, "op", id="probe", name="monitor", interval="0s")
        monitor = operations.find("op[@id='pre2-dlm-monitor']")
        params = ET.SubElement(monitor, "instance_attributes", id="monitor-params")
        ET.SubElement(params, "nvpair", id="depth", name="OCF_CHECK_LEVEL", value="0")
        result = self.check(ET.tostring(xml, encoding="unicode"))
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_ambiguous_referenced_or_conditional_policy_refuses(self):
        for old, new in (
            ('<operations>', '<operations id-ref="elsewhere">'),
            ('<meta_attributes id=', '<meta_attributes id-ref="elsewhere" id='),
            ('<nvpair id=', '<rule id="only-some-nodes"/><nvpair id='),
            ('<nvpair id=', '<nvpair id="conflict" name="interleave" value="false"/><nvpair id='),
            ('<op id="pre2-dlm-monitor"', '<op id="other" name="monitor" interval="30000ms"'
                                         ' on-fail="ignore"/><op id="pre2-dlm-monitor"'),
        ):
            with self.subTest(change=new):
                self.refuses(RESOURCES.replace(old, new))

    def test_other_resources_cannot_substitute_for_the_target(self):
        resources = ET.fromstring(RESOURCES)
        other = ET.fromstring(RESOURCES)[0]
        other.set("id", "other-clone")
        other.find("primitive").set("id", "other-service")
        for item in other.iter():
            if item.tag not in ("clone", "primitive") and "id" in item.attrib:
                item.set("id", "other-" + item.get("id"))
        resources.insert(0, other)
        self.assertEqual(self.check(ET.tostring(resources, encoding="unicode")).returncode, 0)
        resources.find("clone[@id='pre2-locking-clone']/primitive/operations/op[@name='monitor']").set(
            "on-fail", "ignore")
        self.refuses(ET.tostring(resources, encoding="unicode"))
        self.refuses("<resources/>")
        self.refuses("<resources")

    DATA_WWN = "0x60014051111111111111111111111111"

    def filesystem_config(self):
        resources = ET.fromstring(RESOURCES)
        clone = ET.SubElement(resources, "clone", id="pre2-data-fs-clone")
        fs = ET.SubElement(clone, "primitive", id="pre2-data-fs",
                           **{"class": "ocf", "provider": "heartbeat", "type": "Filesystem"})
        params = ET.SubElement(fs, "instance_attributes", id="fs-params")
        for name, value in {"device": "/dev/disk/by-id/wwn-" + self.DATA_WWN,
                            "directory": "/srv/pgrac-shared", "fstype": "gfs2",
                            "options": "noatime,rgrplvb"}.items():
            ET.SubElement(params, "nvpair", id="fs-" + name, name=name, value=value)
        ops = ET.SubElement(fs, "operations")
        ET.SubElement(ops, "op", id="fs-monitor", name="monitor", interval="10s",
                      **{"on-fail": "fence"})
        meta = ET.SubElement(clone, "meta_attributes", id="fs-meta")
        ET.SubElement(meta, "nvpair", id="fs-interleave", name="interleave", value="true")
        return ET.tostring(resources, encoding="unicode")

    def test_filesystem_uses_both_native_links_for_the_expected_data_wwn(self):
        xml = self.filesystem_config()
        for link in ("wwn-" + self.DATA_WWN, "scsi-3" + self.DATA_WWN[2:]):
            with self.subTest(link=link):
                result = self.check(xml.replace("wwn-" + self.DATA_WWN, link)
                                    .replace("noatime,rgrplvb", "rgrplvb,noatime"),
                                    "--data-wwn", self.DATA_WWN)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(self.DATA_WWN, result.stdout)
                self.assertIn("pre2-data-fs", result.stdout)

    def test_filesystem_refuses_wrong_target_route_or_mount_recipe(self):
        xml = self.filesystem_config()
        for old, new in (
            (self.DATA_WWN, "0x60014052222222222222222222222222"),
            ("/dev/disk/by-id/wwn-" + self.DATA_WWN, "/dev/sda"),
            (self.DATA_WWN, self.DATA_WWN + "-part1"),
            ("pre2-data-fs-clone", "other"), ('provider="heartbeat"', 'provider="pacemaker"'),
            ('type="Filesystem"', 'type="Dummy"'), ('fstype" value="gfs2"', 'fstype" value="xfs"'),
            ("/srv/pgrac-shared", "/"), ("noatime,rgrplvb", "noatime,rgrplvb,lockproto=lock_nolock"),
            ("noatime,rgrplvb", "noatime,localflocks"), ('interval="10s"', 'interval="30s"'),
            ('interval="10s" on-fail="fence"', 'interval="10s" on-fail="restart"'),
            ('id="fs-interleave" name="interleave" value="true"',
             'id="fs-interleave" name="interleave" value="false"'),
            ('<instance_attributes id="fs-params">', '<instance_attributes id="fs-params"><rule/>'),
            ('id="fs-device" name="device"', 'id="fs-device" id-ref="other" name="device"'),
            ('<nvpair id="fs-device"', '<nvpair id="extra" name="device" value="/dev/sda"/><nvpair id="fs-device"'),
        ):
            with self.subTest(change=new):
                self.assertIn(old, xml)
                result = self.check(xml.replace(old, new), "--data-wwn", self.DATA_WWN)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertEqual(result.stdout, "")

    def test_filesystem_requires_independent_wwn_and_keeps_dlm_gate(self):
        xml = self.filesystem_config()
        for source, wwn in ((xml, ""), (xml, "../sda"), (RESOURCES, self.DATA_WWN),
                            (xml.replace('interval="30s"', 'interval="0s"'), self.DATA_WWN)):
            with self.subTest(wwn=wwn):
                result = self.check(source, "--data-wwn", wwn)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertEqual(result.stdout, "")

    def test_action_parameters_cannot_redirect_the_filesystem(self):
        for key, value, accepted in (
            ("device", "/dev/sda", False), ("directory", "/different", False),
            ("options", "noatime,localflocks", False), ("fstype", "ext4", False),
            ("device", "/dev/disk/by-id/scsi-3" + self.DATA_WWN[2:], True),
            ("OCF_CHECK_LEVEL", "10", True),
        ):
            with self.subTest(key=key, value=value):
                root = ET.fromstring(self.filesystem_config())
                ops = root.find("clone[@id='pre2-data-fs-clone']/primitive/operations")
                start = ET.SubElement(ops, "op", id="fs-start", name="start", interval="0s")
                group = ET.SubElement(start, "instance_attributes", id="fs-start-params")
                ET.SubElement(group, "nvpair", id="override", name=key, value=value)
                result = self.check(ET.tostring(root, encoding="unicode"), "--data-wwn", self.DATA_WWN)
                self.assertEqual(result.returncode, 0 if accepted else 1, result.stderr)
                if not accepted:
                    self.assertEqual(result.stdout, "")

    def test_clone_reset_and_case_colliding_monitor_cannot_supply_the_recipe(self):
        for change in ("reset", "monitor", "fallback"):
            with self.subTest(change=change):
                root = ET.fromstring(self.filesystem_config())
                clone = root.find("clone[@id='pre2-data-fs-clone']")
                if change == "monitor":
                    ops = clone.find("primitive/operations")
                    ops.insert(0, ET.Element("op", id="other-monitor", name="Monitor",
                                             interval="10000ms", **{"on-fail": "ignore"}))
                else:
                    group = ET.SubElement(clone, "instance_attributes", id="clone-defaults")
                    value = "#DEFAULT" if change == "reset" else "/dev/sda"
                    ET.SubElement(group, "nvpair", id="parent-device", name="device", value=value)
                result = self.check(ET.tostring(root, encoding="unicode"), "--data-wwn", self.DATA_WWN)
                self.assertEqual(result.returncode, 0 if change == "fallback" else 1, result.stderr)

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
    def check(self, xml):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp, "resources.xml")
            path.write_text(xml)
            return subprocess.run([sys.executable, "-B", str(Path(__file__).with_name(
                "check_lab_dlm_config.py")), str(path)], capture_output=True, text=True)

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

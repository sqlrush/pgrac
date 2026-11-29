"""Exercise the two direct Pacemaker declarations used by the four-node lab."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from xml.etree import ElementTree as ET


DLM = "pre2-locking-clone"
FS = "pre2-data-fs-clone"


def declarations():
    root = ET.Element("constraints")
    ET.SubElement(root, "rsc_order", id="locking-before-data", first=DLM, then=FS)
    ET.SubElement(root, "rsc_colocation", id="data-with-locking", rsc=FS,
                  **{"with-rsc": DLM, "score": "INFINITY"})
    return root


class Gfs2DependencyTests(unittest.TestCase):
    def check(self, root, accepted):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "constraints.xml"
            path.write_bytes(ET.tostring(root))
            cmd = [sys.executable, "-B"]
            if sys.flags.optimize:
                cmd.append("-O")
            cmd += [str(Path(__file__).with_name("check_lab_gfs2_dependencies.py")), str(path)]
            result = subprocess.run(cmd, capture_output=True, text=True)
        if accepted:
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("pre2-data-fs-clone", result.stdout)
        else:
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("refused", result.stderr)
            self.assertEqual(result.stdout, "")

    def test_lab_defaults_and_unrelated_constraint(self):
        root = declarations()
        ET.SubElement(root, "rsc_location", id="other", rsc="other", node="node1", score="10")
        self.check(root, True)

    def test_explicit_equivalents(self):
        for score in ("+INFINITY", "1000000", "1000001"):
            with self.subTest(score=score):
                root = declarations()
                root[0].attrib.update({"kind": "Mandatory", "symmetrical": "1",
                                       "first-action": "start", "then-action": "start"})
                root[1].attrib.update({"score": score, "node-attribute": "#id",
                                       "rsc-role": "Started", "with-rsc-role": "Started"})
                self.check(root, True)
        root = declarations()
        root[0].set("score", "100")
        self.check(root, True)

    def test_numeric_scores_follow_the_scheduler_integer_range(self):
        for index, value in ((0, " +100 "), (1, " 1000000 ")):
            with self.subTest(index=index, value=value):
                root = declarations()
                root[index].set("score", value)
                self.check(root, True)
        for index, value in ((0, "-9223372036854775809"), (1, "9223372036854775808")):
            with self.subTest(index=index):
                root = declarations()
                root[index].set("score", value)
                self.check(root, False)

    def test_both_edges_required_in_the_named_section(self):
        for index in (0, 1):
            with self.subTest(index=index):
                root = declarations()
                del root[index]
                self.check(root, False)
        root = ET.Element("cib")
        root.append(declarations())
        self.check(root, False)

    def test_optional_reversed_or_partial_order(self):
        for attrs in ({"first": FS, "then": DLM}, {"first": "pre2-dlm"},
                      {"kind": "Optional"}, {"kind": "Serialize"}, {"score": "0"},
                      {"first-action": "stop"}, {"then-action": "stop"},
                      {"symmetrical": "false"}, {"require-all": "false"},
                      {"first-instance": "0"}, {"then-instance": "1"}):
            with self.subTest(attrs=attrs):
                root = declarations()
                root[0].attrib.update(attrs)
                self.check(root, False)

    def test_advisory_reversed_or_selective_colocation(self):
        for attrs in ({"rsc": DLM, "with-rsc": FS}, {"with-rsc": "pre2-dlm"},
                      {"score": "999999"}, {"score": "-INFINITY"}, {"score": "bad"},
                      {"score": "1_000_000"}, {"node-attribute": "rack"},
                      {"rsc-role": "Promoted"}, {"with-rsc-role": "Unpromoted"},
                      {"rsc-instance": "0"}, {"with-rsc-instance": "1"}):
            with self.subTest(attrs=attrs):
                root = declarations()
                root[1].attrib.update(attrs)
                self.check(root, False)
        root = declarations()
        del root[1].attrib["score"]
        self.check(root, False)

    def test_missing_id_or_condition_cannot_supply_either_edge(self):
        for index in (0, 1):
            root = declarations()
            del root[index].attrib["id"]
            self.check(root, False)
            for child in ("lifetime", "resource_set"):
                with self.subTest(index=index, child=child):
                    root = declarations()
                    ET.SubElement(root[index], child)
                    self.check(root, False)


if __name__ == "__main__":
    unittest.main()

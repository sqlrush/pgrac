"""Offline checks of member selection and boot log accounting."""
import json
from pathlib import Path
import runpy
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

control = runpy.run_path(str(Path(__file__).with_name("pg_ctl")))["control"]


class BootLogTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.log = root / "node.log"
        self.log.write_text("original boot\n")
        self.state = root / "blackbox-state.json"
        self.state.write_text(json.dumps({"log_offsets": {"0": 0, "1": 3}}))
        data = str(root / "data")
        name = "pi_holder_sql"
        self.stop = ["-D", data, "-m", "immediate", "stop"]
        self.start = ["-w", "-D", data, "-l", str(self.log), "-o",
                      "--cluster-name=pi_holder_sql_node0", "start"]
        self.driver = SimpleNamespace(
            root=root, layout={"name": name, "nodes": [
                {"id": 0, "data_dir": data, "logfile": str(self.log)}]},
            state_path=self.state, native_ready=lambda n: True,
            is_stopped=lambda n: True, record=Mock(), command=Mock())

    def stop_and_log(self):
        control(self.driver, 0, self.stop)
        with self.log.open("a") as stream:
            stream.write("received immediate shutdown request\n")

    def test_original_member_and_offsets(self):
        self.stop_and_log()
        size = self.log.stat().st_size
        control(self.driver, 0, self.start)
        self.assertEqual(json.loads(self.state.read_text())["log_offsets"], {"0": size, "1": 3})
        self.assertEqual(self.driver.command.call_count, 2)
        self.assertIn("original boot", self.log.read_text())

    def test_two_crashes_preserve_both_intervals(self):
        self.stop_and_log()
        control(self.driver, 0, self.start)
        with self.log.open("a") as stream:
            stream.write("second boot\n")
        self.stop_and_log()
        control(self.driver, 0, self.start)
        cuts = [call.args[0]["immediate_stop"] for call in self.driver.record.call_args_list]
        self.assertEqual(len(cuts), 2)
        self.assertLess(cuts[0]["boundary"], cuts[1]["offset"])
        self.assertLess(cuts[1]["offset"], cuts[1]["boundary"])
        for cut in cuts:
            receipt = self.driver.root / f'pi-test-immediate-stop-0-{cut["offset"]}.json'
            self.assertEqual(json.loads(receipt.read_text()), cut)

    def test_wrong_data(self):
        with self.assertRaisesRegex(ValueError, "arguments"):
            control(self.driver, 0, ["-D", "/wrong", "-m", "immediate", "stop"])
        self.driver.command.assert_not_called()

    def test_preexisting_crash(self):
        self.log.write_text("PANIC: before stop\n")
        with self.assertRaisesRegex(RuntimeError, "before immediate"):
            control(self.driver, 0, self.stop)
        self.driver.command.assert_not_called()

    def test_unproven_stop(self):
        control(self.driver, 0, self.stop)
        with self.assertRaisesRegex(RuntimeError, "not witnessed"):
            control(self.driver, 0, self.start)
        self.assertEqual(json.loads(self.state.read_text())["log_offsets"]["0"], 0)
        self.assertEqual(self.driver.command.call_count, 1)


if __name__ == "__main__":
    unittest.main()

"""Exercise the journal clock observer without a VM or network transport."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import capture_lab_journal_clock as clock


TOOL = Path(clock.__file__)
BOOT = "11" * 16
HOST_BOOT = "22" * 16
ENTRY = {"_HOSTNAME": "node2", "_BOOT_ID": BOOT, "__MONOTONIC_TIMESTAMP": "7"}


def anchor(start, end, lo, hi, nonce):
    return {
        "collector": {"hostname": "mac", "boot": HOST_BOOT, "monotonic_offset_ns": 0},
        "expected": {"hostname": "node2", "boot": BOOT},
        "send_ns": start, "receive_ns": end, "wall_ns": 20000,
        "challenge": nonce,
        "stamp": {"hostname": "node2", "boot": BOOT, "challenge": nonce,
                  "monotonic_offset_ns": 0,
                  "lo_ns": lo, "hi_ns": hi, "wall_ns": 90000},
    }


class JournalClock(unittest.TestCase):
    def setUp(self):
        self.first = anchor(100, 1000, 4000, 4999, "33" * 16)
        self.last = anchor(2000, 9000, 8000, 8999, "44" * 16)

    def test_conservative_bounds_despite_wall_step(self):
        self.last["wall_ns"] = self.last["stamp"]["wall_ns"] = 1
        self.assertEqual(clock.receipt_bounds(ENTRY, self.first, self.last),
                         {"collector": self.first["collector"],
                          "lower_ns": 100, "upper_ns": 9000})

    def test_bound_refuses_archived_unknown_on_either_side(self):
        with tempfile.TemporaryDirectory() as tmp:
            before, after = (Path(tmp) / name for name in ("before.json", "after.json"))
            python = [sys.executable, "-B"] + (["-O"] if sys.flags.optimize else [])
            cmd = [*python, str(TOOL), "bound", str(before), str(after)]
            for first_unknown, last_unknown in ((False, False), (True, False),
                                                (False, True), (True, True)):
                with self.subTest(first_unknown=first_unknown, last_unknown=last_unknown):
                    for path, row, unknown in ((before, self.first, first_unknown),
                                               (after, self.last, last_unknown)):
                        path.write_text(json.dumps(dict(row, status="UNKNOWN") if unknown else row))
                    result = subprocess.run(cmd, input=json.dumps(ENTRY), text=True, capture_output=True)
                    output = json.loads(result.stdout)
                    if first_unknown or last_unknown:
                        self.assertEqual(result.returncode, 1, result.stdout)
                        self.assertEqual(output["status"], "UNKNOWN")
                        self.assertNotIn("lower_ns", output)
                        self.assertNotIn("upper_ns", output)
                    else:
                        self.assertEqual(result.returncode, 0, result.stdout)
                        self.assertEqual(output, {"collector": self.first["collector"],
                                                  "lower_ns": 100, "upper_ns": 9000})

    def test_pressure_is_opt_in_on_the_stamp_transport(self):
        ident = clock.identity()
        cmd = [sys.executable, "-B", str(TOOL), "stamp"]
        self.assertNotIn("linux_pressure", clock.sample(ident, cmd, timeout=3)["stamp"])
        row = clock.sample(ident, cmd + ["--linux-pressure"], timeout=3)
        clock.check_anchor(row)
        pressure = row["stamp"]["linux_pressure"]
        if sys.platform.startswith("linux"):
            self.assertIn("stat", pressure)
        else:
            self.assertEqual(pressure["status"], "UNKNOWN")

    def test_collects_only_aggregate_cpu_runqueue_and_raw_pressure(self):
        cpu = "cpu  100 0 10 200 3 2 4 7 0 0"
        some = "some avg10=1.20 avg60=0.90 avg300=0.70 total=12345\n"
        full = "full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            (proc / "pressure").mkdir()
            (proc / "stat").write_text(cpu + "\ncpu0 0 0 0 0 0 0 0 0 0 0\n"
                                       "intr 172 0 0 0\nprocs_running 3\nprocs_blocked 1\n")
            (proc / "pressure/cpu").write_text(some)
            (proc / "pressure/io").write_text(some + full)
            boundaries = []

            def observe():
                boundaries.append(clock.monotonic_ns())
                data = clock.read_linux_pressure(proc)
                boundaries.append(clock.monotonic_ns())
                return data

            with patch.object(clock, "guest_pressure", side_effect=observe):
                reply = clock.stamp("12" * 16, linux_pressure=True)
            self.assertLessEqual(reply["lo_ns"], boundaries[0])
            self.assertLessEqual(boundaries[1], reply["hi_ns"])
            data = reply["linux_pressure"]
            self.assertEqual(data["stat"], {"cpu": cpu, "procs_running": "procs_running 3",
                                            "procs_blocked": "procs_blocked 1"})
            self.assertGreater(data["clk_tck"], 0)
            self.assertEqual(data["pressure/cpu"], some)
            self.assertEqual(data["pressure/io"], some + full)

    def test_missing_pressure_sources_do_not_discard_other_readings(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            (proc / "pressure").mkdir()
            (proc / "pressure/io").write_text("")
            (proc / "stat").write_text("cpu  1 2 3\nprocs_running 2\nprocs_running 7\n")
            data = clock.read_linux_pressure(proc)
            for key in ("cpu", "procs_running", "procs_blocked"):
                self.assertEqual(data["stat"][key]["status"], "UNKNOWN")
            for key in ("pressure/cpu", "pressure/io"):
                self.assertEqual(data[key]["status"], "UNKNOWN")
            (proc / "pressure/cpu").write_text("some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n")
            (proc / "stat").unlink()
            data = clock.read_linux_pressure(proc)
            self.assertEqual(data["stat"]["status"], "UNKNOWN")
            self.assertIn("total=0", data["pressure/cpu"])

    def test_keeps_network_and_disk_counters_with_their_kernel_identifiers(self):
        network = ("Inter-|   Receive                                                |  Transmit\n"
                   " face |bytes packets errs drop fifo frame compressed multicast|bytes packets errs drop fifo colls carrier compressed\n"
                   " eth0:  1024 5 0 2 0 0 0 1  256 2 1 0 0 0 0 0\n")
        disks = ("   8  0 sda 12 0 48 10 9 0 36 8 1 18 21\n"
                 "   8 16 sdb  2 0  8  2 0 0  0 0 0  2  2\n")
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            (proc / "net").mkdir()
            (proc / "self/ns").mkdir(parents=True)
            (proc / "self/ns/net").symlink_to("net:[4026532200]")
            (proc / "net/dev").write_text(network)
            (proc / "diskstats").write_text(disks)
            data = clock.read_linux_pressure(proc)
            self.assertEqual(data["net/dev"], network)
            self.assertEqual(data["self/ns/net"], "net:[4026532200]")
            self.assertEqual(data["diskstats"], disks)

            (proc / "net/dev").unlink()
            (proc / "self/ns/net").unlink()
            data = clock.read_linux_pressure(proc)
            self.assertEqual(data["net/dev"]["status"], "UNKNOWN")
            self.assertEqual(data["self/ns/net"]["status"], "UNKNOWN")
            self.assertEqual(data["diskstats"], disks)

            (proc / "net/dev").write_text(network)
            (proc / "diskstats").write_text("")
            data = clock.read_linux_pressure(proc)
            self.assertEqual(data["net/dev"], network)
            self.assertEqual(data["self/ns/net"]["status"], "UNKNOWN")
            self.assertEqual(data["diskstats"]["status"], "UNKNOWN")

    def test_loss_identity_replay_or_overlap_cannot_bound(self):
        for field, value in (
                (("collector", "boot"), "55" * 16),
                (("collector", "hostname"), "other"),
                (("stamp", "boot"), "55" * 16), (("stamp", "hostname"), "other"),
                (("stamp", "challenge"), self.first["challenge"]),
                (("stamp", "lo_ns"), 7999), (("stamp", "lo_ns"), 9000),
                (("send_ns",), 999), (("receive_ns",), 1999),
                (("stamp", "hi_ns"), True)):
            last = copy.deepcopy(self.last)
            target = last[field[0]] if len(field) == 2 else last
            target[field[-1]] = value
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                clock.receipt_bounds(ENTRY, self.first, last)
        for last in (None, {}, self.first):
            with self.assertRaises(ValueError):
                clock.receipt_bounds(ENTRY, self.first, last)
        self.first["stamp"]["hi_ns"] = 7000
        with self.assertRaises(ValueError):
            clock.receipt_bounds(ENTRY, self.first, self.last)

    def test_shifted_or_unknown_clock_domains(self):
        for which in ("collector", "stamp"):
            for offset in (None, 100000000, False):
                last = copy.deepcopy(self.last)
                last[which]["monotonic_offset_ns"] = offset
                with self.subTest(which=which, offset=offset), self.assertRaises(ValueError):
                    clock.receipt_bounds(ENTRY, self.first, last)

    def test_linux_time_namespace_offset_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "ns").mkdir()
            active = root / "ns/time"
            children = root / "ns/time_for_children"
            active.symlink_to("time:[1]")
            children.symlink_to("time:[1]")
            offsets = root / "timens_offsets"
            offsets.write_text("monotonic    0     0\nboottime 7 0\n")
            self.assertEqual(clock.linux_monotonic_offset(root), 0)
            for body in ("", "monotonic 1 0", "monotonic 0 0\nmonotonic 0 0"):
                offsets.write_text(body)
                with self.assertRaises(ValueError):
                    clock.linux_monotonic_offset(root)
            offsets.write_text("monotonic 0 0")
            children.unlink()
            children.symlink_to("time:[2]")
            with self.assertRaises(ValueError):
                clock.linux_monotonic_offset(root)

    def test_wall_only_malformed_or_other_journal_identity(self):
        for entry in ({"wall_utc": "2026-10-10T08:06:26Z"},
                      dict(ENTRY, _HOSTNAME="node3"), dict(ENTRY, _BOOT_ID="ab" * 16),
                      dict(ENTRY, _BOOT_ID=[BOOT, BOOT]),
                      dict(ENTRY, __MONOTONIC_TIMESTAMP=True),
                      dict(ENTRY, __MONOTONIC_TIMESTAMP="-1")):
            with self.subTest(entry=entry), self.assertRaises(ValueError):
                clock.receipt_bounds(entry, self.first, self.last)
        with self.assertRaises(ValueError):
            clock.decode('{"_BOOT_ID":"old","_BOOT_ID":"new"}')

    def test_real_local_process_roundtrip_and_cli(self):
        ident = clock.identity()
        command = [sys.executable, "-B", str(TOOL), "sample", ident["hostname"],
                   ident["boot"], "--", sys.executable, "-B", str(TOOL), "stamp"]
        with tempfile.TemporaryDirectory() as tmp:
            before, after = [Path(tmp) / n for n in ("before.json", "after.json")]
            before.write_bytes(subprocess.check_output(command))
            event_ns = clock.monotonic_ns()
            entry = {"_HOSTNAME": ident["hostname"], "_BOOT_ID": ident["boot"],
                     "__MONOTONIC_TIMESTAMP": str(event_ns // 1000)}
            after.write_bytes(subprocess.check_output(command))
            result = subprocess.run([sys.executable, "-B", str(TOOL), "bound",
                                     str(before), str(after)], input=json.dumps(entry),
                                    text=True, capture_output=True, check=True)
            bounds = json.loads(result.stdout)
            self.assertLess(bounds["lower_ns"], event_ns)
            self.assertGreater(bounds["upper_ns"], event_ns)

    def test_failed_capture_keeps_timed_attempt_without_an_anchor(self):
        ident = clock.identity()
        cmd = [sys.executable, "-B", str(TOOL), "sample", ident["hostname"],
               ident["boot"], "--", sys.executable, "-c", "raise SystemExit(9)"]
        attempt = subprocess.run(cmd, capture_output=True, text=True)
        self.assertEqual(attempt.returncode, 1)
        row = json.loads(attempt.stdout)
        self.assertEqual(row["status"], "UNKNOWN")
        self.assertEqual(row["expected"], clock.node(ident))
        self.assertEqual(row["collector"], ident)
        self.assertLessEqual(row["send_ns"], row["receive_ns"])
        self.assertNotIn("stamp", row)
        self.assertNotIn("SystemExit", row["reason"])

    def test_stale_child_reply_and_transport_failure(self):
        ident = {"hostname": "node2", "boot": BOOT}
        print_old = "import sys; sys.stdin.read(); print(" + repr(
            json.dumps(self.first["stamp"])) + ")"
        for args in ([sys.executable, "-c", print_old],
                     [sys.executable, "-c", "raise SystemExit(1)"]):
            with self.assertRaises((ValueError, subprocess.SubprocessError)):
                clock.sample(ident, args, timeout=3)
        actual = clock.identity()
        with self.assertRaises(ValueError):
            clock.sample(dict(actual, boot="55" * 16),
                         [sys.executable, "-B", str(TOOL), "stamp"], timeout=3)


if __name__ == "__main__":
    unittest.main()

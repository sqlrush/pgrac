"""Replay the held-writer probe's output through the offline checker."""

import copy
import errno
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import lio_writer_probe as probe


TARGET = "iqn.2026-11.org.pgrac.lab4:g20261129-" + "a" * 32
ROUTE = "/dev/disk/by-path/ip-192.168.117.1:3260-iscsi-" + TARGET + "-lun-4"
SERIAL = "00000000-1111-2222-3333-444444444444"


class HeldWriterReadbackTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.traces = {}
        for node in (3, 0):
            identity = dict(hostname=f"lima-pgrac-lab4-node{node}", pid=123, start_ticks=42,
                            boot_id=f"00000000-aaaa-bbbb-cccc-00000000000{node}",
                            route=ROUTE, serial=SERIAL, device="/dev/sdb", major=8, minor=16,
                            inode=752, open_flags="O_RDWR|O_DIRECT|O_DSYNC|O_NOFOLLOW|O_CLOEXEC")
            output = io.StringIO()
            with tempfile.TemporaryFile() as scratch:
                write = os.pwrite
                def deny_second(fd, data, offset):
                    if output.tell():
                        raise OSError(errno.EIO, "test I/O refusal")
                    return write(fd, data, offset)
                with patch.object(probe.os, "pwrite", deny_second if node == 3 else write):
                    rc = probe.serve_fd(scratch.fileno(), io.StringIO("WRITE\nCLOSE\n"),
                                        output, identity)
            self.assertEqual(rc, 1 if node == 3 else 0)
            self.traces[node] = [json.loads(line) for line in output.getvalue().splitlines()]
        self.save(self.traces)

    def save(self, traces):
        for node, events in traces.items():
            (self.root / f"node{node}-writer.jsonl").write_text(
                "".join(json.dumps(row) + "\n" for row in events))

    def check(self, *extra):
        return subprocess.run([sys.executable, "-B", str(Path(__file__).with_name(
            "check_lio_writer_witness.py")), str(self.root),
            "--route", ROUTE, "--serial", SERIAL, *extra], text=True, capture_output=True)

    def refuses(self, *extra):
        result = self.check(*extra)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stdout, "")

    def test_reads_both_native_event_sequences(self):
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(),
                         ["node3 pwrite EIO", "node0 pwrite 4096 bytes and fsync succeeded"])

    def test_requires_eio_from_pwrite_after_ready(self):
        for change in ({"errno": errno.EBADF}, {"errno": errno.ETIMEDOUT}, {"errno": 5.0},
                       {"operation": "fsync"}, {"sequence": 0}, {"sequence": True},
                       {"event": "IO_INCOMPLETE"}):
            with self.subTest(change=change):
                traces = copy.deepcopy(self.traces)
                traces[3][1].update(change)
                self.save(traces)
                self.refuses()

    def test_timed_readback_measures_only_the_denied_attempt(self):
        ready, denied = self.traces[3]
        ready["monotonic_ns"] = 100
        denied.update(pwrite_started_monotonic_ns=5000, monotonic_ns=5017)
        self.save(self.traces)
        result = self.check("--require-denial-timing")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines()[-1], "node3 denied pwrite elapsed_ns=17")

    def test_legacy_events_prove_only_the_io_result(self):
        self.traces[3][1].pop("pwrite_started_monotonic_ns", None)
        self.save(self.traces)
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(result.stdout.splitlines()), 2)
        self.refuses("--require-denial-timing")

    def test_malformed_or_out_of_order_denial_timing_refuses_the_capture(self):
        ready, denied = self.traces[3]
        ready["monotonic_ns"], denied["monotonic_ns"] = 100, 5017
        for value in (None, True, "5000", 5000.0, 99, 5018):
            with self.subTest(value=value):
                denied["pwrite_started_monotonic_ns"] = value
                self.save(self.traces)
                self.refuses()

    def test_requires_full_survivor_write_at_original_offset_and_clean_close(self):
        for index, change in ((0, {"bytes": 0}), (1, {"event": "IO_ERROR"}),
                              (1, {"offset": 0}), (1, {"bytes": 1}), (2, {"event": "WROTE"})):
            with self.subTest(index=index, change=change):
                traces = copy.deepcopy(self.traces)
                traces[0][index].update(change)
                self.save(traces)
                self.refuses()

    def test_binds_original_process_device_and_guest_on_each_stream(self):
        for key, new in (("pid", 555), ("start_ticks", 100), ("inode", 124),
                         ("boot_id", "00000000-aaaa-bbbb-cccc-00000000000e"),
                         ("route", ROUTE[:-1] + "0"), ("device", "/dev/sdc"),
                         ("serial", "11111111-1111-2222-3333-444444444444"),
                         ("open_flags", "O_RDWR"), ("hostname", "lima-pgrac-lab4-node1")):
            with self.subTest(field=key):
                traces = copy.deepcopy(self.traces)
                traces[3][1]["identity"][key] = new
                self.save(traces)
                self.refuses()

    def test_requires_independent_roles_and_expected_scratch(self):
        self.refuses("--serial", "11111111-1111-2222-3333-444444444444")
        self.refuses("--route", ROUTE[:-1] + "0")
        for row in self.traces[0]:
            row["identity"]["boot_id"] = self.traces[3][0]["identity"]["boot_id"]
        self.save(self.traces)
        self.refuses()

    def test_other_guest_results_cannot_replace_the_node3_run(self):
        traces = self.traces
        traces[1] = traces.pop(3)
        for row in traces[1]:
            row["identity"]["hostname"] = "lima-pgrac-lab4-node1"
        (self.root / "node3-writer.jsonl").unlink()
        self.save(traces)
        self.assertNotEqual(self.check("--victim", "1", "--survivor", "0").returncode, 0)
        self.refuses()

    def test_missing_repeated_or_ambiguous_terminal_event_refuses(self):
        path = self.root / "node3-writer.jsonl"
        first, last = path.read_text().splitlines(keepends=True)
        for text in (first, last, first + last + last, first + "{",
                     first + last.replace('"errno": 5', '"errno": 9, "errno": 5')):
            with self.subTest(text=text[-75:]):
                path.write_text(text)
                self.refuses()


if __name__ == "__main__":
    unittest.main()

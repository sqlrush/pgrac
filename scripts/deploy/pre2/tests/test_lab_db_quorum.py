"""Host checks for database-account quorum collection and four-view comparison."""

from contextlib import ExitStack
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from test_lab_quorum_views import ADDRESSES, CLUSTER, IDS, WITNESS, snapshot


def record(slot):
    return {"uid": 10001, "gid": 10002, "quorum": snapshot(slot)[0],
            "cluster": f"totem.cluster_name (str) = {CLUSTER}\n",
            "local": f"runtime.votequorum.this_node_id (u32) = {IDS[slot]}\n"}


class DatabaseQuorumTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for slot in range(4):
            for name, report in zip(("quorum", "qdevice", "cmap"), snapshot(slot)):
                (self.root / f"{name}{slot}.txt").write_text(report)

    def cli(self, *extra):
        script = Path(__file__).with_name("check_lab_quorum_views.py")
        return subprocess.run([sys.executable, "-B", str(script), str(self.root), "--addresses",
                               *ADDRESSES, "--cluster", CLUSTER, "--qnetd", WITNESS, *extra],
                              capture_output=True, text=True, check=False)

    def write(self, slot, data):
        (self.root / f"db-quorum{slot}.json").write_text(json.dumps(data))

    def test_admin_views_alone_only_satisfy_original_check(self):
        self.assertEqual(self.cli().returncode, 0)
        for slot in range(3):
            self.write(slot, record(slot))
        result = self.cli("--db-ids", "10001", "10002")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("db-quorum3.json", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_four_matching_account_reads(self):
        for slot in range(4):
            self.write(slot, record(slot))
        result = self.cli("--db-ids", "10001", "10002")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(), [
            f"node{i} {address} corosync_id={IDS[i]} db_uid=10001 db_gid=10002"
            for i, address in enumerate(ADDRESSES)])

    def test_account_and_live_view_mismatches_refuse(self):
        for slot in range(4):
            self.write(slot, record(slot))
        original = record(2)
        for changes in ({"uid": 0}, {"uid": 10003}, {"gid": 10003}, record(1),
                        {"cluster": "totem.cluster_name (str) = other\n"},
                        {"local": "runtime.votequorum.this_node_id (u32) = 5\n"},
                        {"quorum": original["quorum"].replace("2.b", "2.c")},
                        {"quorum": original["quorum"].replace("Quorate: Yes", "Quorate: No")},
                        {"quorum": original["quorum"].replace("1 A,V,NMW", "2 A,V,NMW", 1)}):
            self.write(2, {**original, **changes})
            with self.subTest(fields=list(changes)):
                result = self.cli("--db-ids", "10001", "10002")
                self.assertEqual(result.returncode, 1)
                self.assertEqual(result.stdout, "")

    def test_conflicting_fields_in_same_capture_refuse(self):
        for slot in range(4):
            self.write(slot, record(slot))
        path = self.root / "db-quorum0.json"
        valid = path.read_text()
        for first in ('"uid":0', '"quorum":"earlier failure"'):
            path.write_text("{" + first + "," + valid[1:])
            result = self.cli("--db-ids", "10001", "10002")
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stdout, "")

    def account(self, stack, ids):
        import capture_lab_db_quorum as capture
        for name, value in zip(("getuid", "geteuid", "getgid", "getegid"), ids):
            stack.enter_context(patch.object(capture.os, name, return_value=value))
        user = stack.enter_context(patch.object(capture.pwd, "getpwnam",
                                   return_value=SimpleNamespace(pw_uid=10001, pw_gid=10002)))
        stack.enter_context(patch.object(capture.os, "getgroups", return_value=[10002, 10010]))
        stack.enter_context(patch.object(capture.os, "getgrouplist", return_value=[10002, 10010, 10011]))
        return capture, user

    def test_collector_reads_both_ipc_services_as_pgrac(self):
        with ExitStack() as stack:
            capture, user = self.account(stack, (10001, 10001, 10002, 10002))
            expected = record(0)
            run = stack.enter_context(patch.object(capture.subprocess, "run", side_effect=[
                SimpleNamespace(stdout=expected[key]) for key in ("quorum", "cluster", "local")]))
            self.assertEqual(capture.collect(), expected)
            user.assert_called_once_with("pgrac")
            self.assertEqual([c.args[0] for c in run.call_args_list], [
                ["/usr/sbin/corosync-quorumtool", "-s"],
                ["/usr/sbin/corosync-cmapctl", "totem.cluster_name"],
                ["/usr/sbin/corosync-cmapctl", "runtime.votequorum.this_node_id"]])
            for call in run.call_args_list:
                self.assertIs(call.kwargs["check"], True)
                self.assertEqual(call.kwargs["env"]["LC_ALL"], "C")

    def test_root_or_mixed_credentials_never_query_ipc(self):
        for ids in ((0, 0, 0, 0), (0, 10001, 10002, 10002), (10001, 10001, 0, 10002),
                    (10001, 10001, 10002, 0), (10003, 10003, 10002, 10002)):
            with self.subTest(ids=ids), ExitStack() as stack:
                capture, _ = self.account(stack, ids)
                run = stack.enter_context(patch.object(capture.subprocess, "run"))
                with self.assertRaises(ValueError):
                    capture.collect()
                run.assert_not_called()

    def test_foreign_supplementary_group_never_queries_ipc(self):
        with ExitStack() as stack:
            capture, _ = self.account(stack, (10001, 10001, 10002, 10002))
            stack.enter_context(patch.object(capture.os, "getgroups", return_value=[10002, 42]))
            run = stack.enter_context(patch.object(capture.subprocess, "run"))
            with self.assertRaises(ValueError):
                capture.collect()
            run.assert_not_called()

    def test_failed_native_read_never_returns_partial_record(self):
        for failed in range(3):
            with self.subTest(failed=failed), ExitStack() as stack:
                capture, _ = self.account(stack, (10001, 10001, 10002, 10002))
                run = stack.enter_context(patch.object(capture.subprocess, "run", side_effect=
                    [SimpleNamespace(stdout="earlier sample")] * failed +
                    [subprocess.CalledProcessError(2, "IPC read")]))
                with self.assertRaises(subprocess.CalledProcessError):
                    capture.collect()
                self.assertEqual(run.call_count, failed + 1)

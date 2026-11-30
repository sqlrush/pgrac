"""Exercise the planned four-node file with the lab pcs CLI and its Python library.

Run with the pcs interpreter and set PCS to its CLI path if needed.
Every pcs command uses a temporary --corosync_conf file.
"""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


CHECK = Path(__file__).with_name("check_lab_quorum_config.py")
CLUSTER = "pre2lab4"
QNETD = "192.0.2.20"
ROSTER = [f"pgrac-lab4-node{i}=192.0.2.{11 + i}" for i in range(4)]


def pcs(path, *args):
    return subprocess.run([os.environ.get("PCS", "pcs"), *args, "--corosync_conf", str(path)],
                          stdin=subprocess.DEVNULL, capture_output=True, check=True,
                          timeout=30).stdout


class LabQuorumConfig(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.directory = Path(tmp.name)
        file = cls.directory / "generated.conf"
        nodes = []
        for pair in ROSTER:
            name, address = pair.split("=")
            nodes.extend([name, "addr=" + address])
        pcs(file, "cluster", "setup", CLUSTER, *nodes)
        pcs(file, "quorum", "device", "add", "model", "net", "host=" + QNETD,
            "algorithm=lms", "tls=required")
        cls.config = file.read_bytes()
        cls.projection = pcs(file, "cluster", "config", "--output-format=json")

    def check(self, raw, roster=ROSTER, cluster=CLUSTER, witness=QNETD):
        file = self.directory / "check.conf"
        file.write_bytes(raw)
        return subprocess.run([sys.executable, "-B", "-O", str(CHECK), str(file),
                               "--cluster", cluster, "--qnetd", witness, "--members", *roster],
                              stdin=subprocess.DEVNULL, text=True, capture_output=True, timeout=15)

    def change(self, old, new):
        self.assertIn(old, self.config)
        return self.config.replace(old, new, 1)

    def refuses(self, raw, reason, **kwargs):
        result = self.check(raw, **kwargs)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(reason, result.stderr)
        self.assertEqual(result.stdout, "")

    def test_native_setup_and_qdevice_add(self):
        result = self.check(self.config)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(),
                         [f"configured {pair} corosync_id={i}" for i, pair in enumerate(ROSTER, 1)])

    def test_read_ids_by_member_and_accept_explicit_defaults(self):
        raw = self.change(b"nodeid: 1", b"nodeid: 65535\n        quorum_votes: 1")
        raw = raw.replace(b"provider:", b"two_node: 0\n    auto_tie_breaker: 0\n"
                                       b"    last_man_standing: 0\n    provider:")
        raw = raw.replace(b"tls: required", b"port: 5403\n            tls: required")
        result = self.check(raw, list(reversed(ROSTER)))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(),
                         [f"configured {pair} corosync_id={member}"
                          for pair, member in zip(reversed(ROSTER), (4, 3, 2, 65535))])

    def test_pcs_json_omits_disallowed_vote_overrides(self):
        for old, new, reason in ((b"quorum {", b"quorum {\n    expected_votes: 7", "expected_votes"),
                                 (b"nodeid: 1", b"nodeid: 1\n        quorum_votes: 2", "quorum_votes")):
            with self.subTest(reason=reason):
                raw = self.change(old, new)
                file = self.directory / "override.conf"
                file.write_bytes(raw)
                self.assertEqual(pcs(file, "cluster", "config", "--output-format=json"), self.projection)
                self.refuses(raw, reason)

    def test_refuse_wrong_quorum_and_ambiguous_settings(self):
        for old, new, reason in (
            (b"model: net", b"votes: 3\n        model: net", "votes"),
            (b"algorithm: lms", b"algorithm: ffsplit", "algorithm"),
            (b"tls: required", b"tls: on", "tls"),
            (b"tls: required", b"tls: off\n            tls: required", "tls"),
            (b"host: ", b"port: 5404\n            host: ", "port"),
            (b"provider:", b"auto_tie_breaker: 1\n    provider:", "auto_tie_breaker"),
            (b"provider:", b"allow_downscale: 1\n    provider:", "allow_downscale"),
            (b"provider:", b"expected_votes_tracking: 1\n    provider:", "expected_votes_tracking"),
            (b"quorum {", b"quorum {\n}\nquorum {", "quorum"),
        ):
            with self.subTest(new=new):
                self.refuses(self.change(old, new), reason)

    def test_reject_wrong_members_and_witness(self):
        for old, new, reason in ((b"nodeid: 3", b"nodeid: 2", "node ID"),
                                 (b"nodeid: 2", b"nodeid: 65536", "node ID"),
                                 (b"nodeid: 2", b"nodeid: 4294967296", "node ID"),
                                 (b"192.0.2.11", b"192.0.2.13", "ring0_addr"),
                                 (b"node {", b"extra {", "four"),
                                 (b"lab4-node2", b"lab4-node1", "member")):
            with self.subTest(new=new):
                self.refuses(self.change(old, new), reason)
        self.refuses(self.config, "host", witness="192.0.2.21")
        self.refuses(self.config, "cluster_name", cluster="other")
        self.refuses(self.config, "address", witness="192.0.2.14")
        self.refuses(self.config, "member", roster=[ROSTER[0], *ROSTER[:3]])

    def test_reject_flat_keys_outside_pcs_section_syntax(self):
        self.refuses(self.config + b"quorum.expected_votes: 7\n", "syntax")

    def test_refuse_malformed_source(self):
        self.refuses(self.config + b"broken {\n", "syntax")


if __name__ == "__main__":
    unittest.main(verbosity=2)

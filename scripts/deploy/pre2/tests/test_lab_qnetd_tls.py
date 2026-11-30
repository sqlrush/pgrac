"""Exercise the witness-side certificate check through the lab readback CLI."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from test_lab_quorum_views import ADDRESSES, CLUSTER, IDS, WITNESS, snapshot


STATUS = (f"QNetd address:\t\t\t{WITNESS}:5403\n"
          "TLS:\t\t\t\tRequired (client certificate required)\n"
          "Connected clients:\t\t4\nConnected clusters:\t\t1\n")
HEADER = f'Cluster "{CLUSTER}":\n    Algorithm:\t\tLMS\n    Tie-breaker:\t\tNode with lowest node ID\n'


def client(slot):
    return (f"    Node ID {IDS[slot]}:\n"
            f"        Client address:\t\t{ADDRESSES[slot]}:{61000 + slot}\n"
            "        HB interval:\t\t8000ms\n        Configured node list:\t2, 5, 9, 21\n"
            "        Ring ID:\t\t15.b\n        Membership node list:\t9, 2, 21, 5\n"
            "        TLS active:\t\tYes (client certificate verified)\n"
            "        Vote:\t\t\tNo change (ACK)\n")


class WitnessTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for slot in range(4):
            for name, report in zip(("quorum", "qdevice", "cmap"), snapshot(slot)):
                (self.root / f"{name}{slot}.txt").write_text(report.replace("2.b", "15.b"))
        self.status = self.root / "qnetd-status.txt"
        self.status.write_text(STATUS)
        self.clients = self.root / "qnetd-clients.txt"
        self.listing = HEADER + "".join(client(s) for s in (2, 1, 3, 0))
        self.clients.write_text(self.listing)

    def cli(self, *options):
        script = Path(__file__).with_name("check_lab_quorum_views.py")
        return subprocess.run([sys.executable, "-B", str(script), str(self.root), "--cluster", CLUSTER,
                               "--addresses", *ADDRESSES, "--qnetd", WITNESS, *options],
                              capture_output=True, text=True)

    def refuses(self):
        result = self.cli("--witness-tls")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stdout, "")

    def test_all_nodes_verified_in_either_native_ipv4_representation(self):
        for address in (ADDRESSES[1], "::ffff:" + ADDRESSES[1]):
            with self.subTest(address=address):
                self.clients.write_text(self.listing.replace(ADDRESSES[1], address))
                result = self.cli("--witness-tls")
                self.assertEqual(result.returncode, 0, result.stderr)
                expected = [f"node{i} {a} corosync_id={n} qnetd_cert=verified"
                            for i, (a, n) in enumerate(zip(ADDRESSES, IDS))]
                self.assertEqual(result.stdout.splitlines(), expected)

    def test_prepared_server_or_wrong_listener_refuses(self):
        for old, new in (("Required", "Supported"), (" (client certificate required)", ""),
                         (WITNESS, "*"), ("5403", "5404"), ("\t4\n", "\t0\n"), ("\t1\n", "\t2\n")):
            with self.subTest(change=new):
                self.status.write_text(STATUS.replace(old, new))
                self.refuses()

    def test_each_client_must_supply_verified_certificate_for_its_own_address_and_ring(self):
        for old, new in (("Yes (client certificate verified)", "Yes"),
                         ("Yes (client certificate verified)", "No"),
                         ("Yes (client certificate verified)", "Yes (client certificate sent)"),
                         (ADDRESSES[2], ADDRESSES[0]), (":61002", ":0"), (":61002", ":65536"),
                         ("15.b", "15.c"), ("15.b", "21.b"),
                         ("2, 5, 9, 21", "2, 5, 9, 9"), ("9, 2, 21, 5", "9, 2, 21")):
            with self.subTest(change=new):
                self.clients.write_text(self.listing.replace(old, new, 1))
                self.refuses()

    def test_missing_swapped_duplicate_or_other_cluster_refuses(self):
        for listing in (self.listing.replace(client(1), ""), self.listing.replace(client(1), client(0)),
                        self.listing + client(0), self.listing + HEADER, self.listing.replace(CLUSTER, "other"),
                        self.listing.replace("LMS", "FFSplit"), self.listing.replace("Node ID 21:", "Node ID ?:"),
                        self.listing.replace("        TLS active:", "        TLS active: No\n        TLS active:", 1)):
            with self.subTest(length=len(listing)):
                self.clients.write_text(listing)
                self.refuses()

    def test_database_and_witness_checks_must_both_pass_when_requested(self):
        from test_lab_db_quorum import record
        options = ("--db-ids", "10001", "10002", "--witness-tls")
        for slot in range(4):
            item = record(slot)
            item["quorum"] = (self.root / f"quorum{slot}.txt").read_text()
            (self.root / f"db-quorum{slot}.json").write_text(json.dumps(item))
        result = self.cli(*options)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.count("db_uid=10001 db_gid=10002 qnetd_cert=verified"), 4)
        (self.root / "db-quorum3.json").unlink()
        result = self.cli(*options)
        self.assertEqual((result.returncode, result.stdout), (1, ""))

    def test_legacy_captures_have_no_witness_result(self):
        self.clients.unlink()
        self.refuses()
        self.status.unlink()
        result = self.cli()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("qnetd_cert", result.stdout)


if __name__ == "__main__":
    unittest.main()

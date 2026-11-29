"""Offline coverage for the four-guest Corosync readback."""

import unittest

from check_lab_quorum_views import check_views


ADDRESSES = ("192.0.2.11", "192.0.2.12", "192.0.2.13", "192.0.2.14")
IDS = (9, 2, 21, 5)
CLUSTER = "labtest"
WITNESS = "192.0.2.20"


def snapshot(index):
    local = IDS[index]
    members = "\n".join(f" {n} 1 A,V,NMW host{slot}" + (" (local)" if n == local else "")
                        for slot, n in enumerate(IDS))
    quorum = (f"Node ID: {local}\nRing ID: 2.b\nNodes: 4\nQuorate: Yes\n"
              "Quorum provider: corosync_votequorum\nExpected votes: 7\nTotal votes: 7\nQuorum: 4\n"
              f"Membership information\n----------------------\n"
              f" Nodeid Votes Qdevice Name\n{members}\n 0 3 Qdevice\n")
    device = (f"Node ID: {local}\nModel: Net\nCluster name: {CLUSTER}\n"
              f"QNetd host: {WITNESS}:5403\nAlgorithm: LMS\nState: Connected\n"
              "Configured node list:\n    0 Node ID = 9\n    1 Node ID = 2\n"
              "    2 Node ID = 21\n    3 Node ID = 5\n"
              "Membership node list: 2, 5, 9, 21\n")
    cmap = (f"runtime.votequorum.this_node_id (u32) = {local}\n"
            "runtime.votequorum.two_node (u8) = 0\n"
            "runtime.votequorum.qdevice_can_operate (u8) = 1\n"
            f"totem.cluster_name (str) = {CLUSTER}\nquorum.provider (str) = corosync_votequorum\n"
            f"quorum.device.net.host (str) = {WITNESS}\nquorum.device.net.tls (str) = required\n"
            "quorum.device.model (str) = net\nquorum.device.net.algorithm (str) = lms\n")
    for slot in range(4):
        cmap += (f"nodelist.node.{slot}.nodeid (u32) = {IDS[slot]}\n"
                 f"nodelist.node.{slot}.ring0_addr (str) = {ADDRESSES[slot]}\n")
    return quorum, device, cmap


class QuorumViewTests(unittest.TestCase):
    def setUp(self):
        self.views = [snapshot(i) for i in range(4)]

    def check(self):
        return check_views(self.views, ADDRESSES, CLUSTER, WITNESS)

    def test_reads_actual_local_ids_in_deployment_order(self):
        self.assertEqual(self.check(), IDS)

    def test_copied_reordered_or_missing_guest_reports(self):
        for indices in ((0, 0, 0, 0), (1, 0, 2, 3), (0, 1, 2), (0, 1, 2, 3, 3)):
            self.views = [snapshot(i) for i in indices]
            with self.subTest(indices=indices), self.assertRaises(ValueError):
                self.check()

    def test_addresses_must_identify_four_members_and_a_separate_witness(self):
        for addresses, witness in ((ADDRESSES[:3], WITNESS), (ADDRESSES[:3] + ADDRESSES[:1], WITNESS),
                                   (ADDRESSES, ADDRESSES[0])):
            with self.subTest(addresses=addresses, witness=witness), self.assertRaises(ValueError):
                check_views(self.views, addresses, CLUSTER, witness)

    def test_same_ring_representative_must_be_a_member(self):
        self.views = [(q.replace("2.b", "99.b"), d, c) for q, d, c in self.views]
        with self.assertRaises(ValueError):
            self.check()

    def test_ring_representative_is_hex_even_with_decimal_node_display(self):
        self.views = [(q.replace("2.b", "15.b"), d, c) for q, d, c in self.views]
        self.assertEqual(self.check(), IDS)  # 0x15 is member 21.
        self.views = [(q.replace("15.b", "21.b"), d, c) for q, d, c in self.views]
        with self.assertRaises(ValueError):
            self.check()

    def test_each_native_report_must_identify_the_same_member(self):
        for field in range(3):
            self.views[0] = tuple(snapshot(1)[i] if i == field else s
                                  for i, s in enumerate(snapshot(0)))
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.check()

    def test_missing_duplicate_and_inconsistent_fields(self):
        cases = (
            (0, "Node ID: 9", "Node ID: 9\nNode ID: 2"),
            (0, " (local)", ""), (0, "host1", "host1 (local)"),
            (0, " 21 1 A,V,NMW", " 5 1 A,V,NMW"), (0, "Nodes: 4", "Nodes: 3"),
            (0, "Ring ID: 2.b", "Ring ID: 2.c"), (0, "Quorate: Yes", "Quorate: No"),
            (0, "Expected votes: 7", "Expected votes: 3"), (0, "Total votes: 7", "Total votes: 4"),
            (0, "Quorum: 4", "Quorum: 2"), (0, "Quorum provider: corosync_votequorum",
                                              "Quorum provider: Not configured"),
            (1, "Connected", "Disconnected"), (1, "LMS", "FFSplit"),
            (1, CLUSTER, "other"), (1, WITNESS, "192.0.2.99"),
            (1, "2 Node ID = 21", "2 Node ID = 5"), (1, "1 Node ID = 2", "0 Node ID = 2"),
            (1, "2, 5, 9, 21", "2, 5, 5, 9, 21"),
            (2, "tls (str) = required", "tls (str) = on"),
            (2, "algorithm (str) = lms", "algorithm (str) = ffsplit"),
            (2, "this_node_id (u32)", "this_node_id (u8)"),
            (2, "node.0.nodeid (u32) = 9", "node.0.nodeid (u32) = 2"),
            (2, "node.1.nodeid (u32) = 2", "node.1.nodeid (u32) = 8"),
            (2, "node.3.ring0_addr", "node.4.ring0_addr"),
            (2, ADDRESSES[3], ADDRESSES[1]), (2, "quorum.device.model (str) = net",
             "quorum.device.model (str) = net\nquorum.device.model (str) = net"),
        )
        for index, old, new in cases:
            cut = list(snapshot(0))
            self.assertIn(old, cut[index])
            cut[index] = cut[index].replace(old, new)
            self.views[0] = tuple(cut)
            with self.subTest(field=old, replaced_with=new), self.assertRaises(ValueError):
                self.check()

    def test_vote_overrides_matching_headline_counts_still_refuse(self):
        for setting in ("quorum.device.votes (u32) = 3", "quorum.expected_votes (u32) = 7",
                        "quorum.two_node (u8) = 1", "quorum.last_man_standing (u32) = 1",
                        "quorum.auto_tie_breaker (str) = 0", "nodelist.node.0.quorum_votes (u32) = 2"):
            quorum, device, cmap = snapshot(1)
            self.views[1] = quorum, device, cmap + setting + "\n"
            with self.subTest(setting=setting), self.assertRaises(ValueError):
                self.check()

    def test_vote_tracking_and_downscale_may_only_be_disabled(self):
        quorum, device, cmap = self.views[3]
        for key in ("quorum.allow_downscale", "quorum.expected_votes_tracking"):
            self.views[3] = quorum, device, cmap + f"{key} (u8) = 0\n"
            self.assertEqual(self.check(), IDS)
            for value in ("(u8) = 1", "(str) = 0", "(u32) = 0"):
                self.views[3] = quorum, device, cmap + f"{key} {value}\n"
                with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, key):
                    self.check()

    def test_every_member_requires_four_node_mode_and_an_operable_qdevice(self):
        for slot in range(4):
            quorum, device, cmap = self.views[slot]
            for key, bit in (("runtime.votequorum.two_node", 0),
                             ("runtime.votequorum.qdevice_can_operate", 1)):
                line = f"{key} (u8) = {bit}\n"
                for altered in ("", line + line, f"{key} (u8) = {1 - bit}\n",
                                f"{key} (u32) = {bit}\n"):
                    self.views[slot] = quorum, device, cmap.replace(line, altered)
                    with self.subTest(slot=slot, key=key, value=altered), self.assertRaisesRegex(ValueError, key):
                        self.check()
            self.views[slot] = quorum, device, cmap

    def test_running_vote_tracking_is_refused_even_after_a_config_reload(self):
        for slot in range(4):
            quorum, device, cmap = snapshot(slot)
            for config in ("", "quorum.expected_votes_tracking (u8) = 0\n"):
                base = cmap + config + "runtime.votequorum.ev_barrier (u32) = 7\n"
                self.views[slot] = quorum, device, base
                self.assertEqual(self.check(), IDS)
                for limit in (0, 7):
                    tracking = f"runtime.votequorum.ev_tracking_barrier (u32) = {limit}\n"
                    self.views[slot] = quorum, device, base + tracking
                    with self.subTest(slot=slot, config=config, limit=limit):
                        with self.assertRaisesRegex(ValueError, r"runtime\.votequorum\.ev_tracking_barrier"):
                            self.check()
            self.views[slot] = snapshot(slot)

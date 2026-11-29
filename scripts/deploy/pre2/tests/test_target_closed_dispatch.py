"""Authenticated closed-mode command boundary over the real reconciliation.

Author: SqlRush <sqlrush@gmail.com>
Native edges only are fixtures; old boot never grants access or a certificate.
"""

from contextlib import nullcontext
from dataclasses import replace
import json
import os
import struct
import time
import unittest
from unittest.mock import Mock, patch

import test_target_closed_reconcile as closed_tests
import test_target_transport as tls_tests
from target_dispatch import dispatch_target
from target_journal import TargetJournalError, _canonical
from target_mapping import PGRAC_LIMA_DEPLOYMENT_PROFILE_V1
from target_transport import AuthenticatedTargetRequest
from target_worker import TargetWorker


class ClosedDispatchTests(unittest.TestCase):
    def setUp(self):
        self.c = closed_tests.ClosedReconcileTests()
        self.addCleanup(self.c.doCleanups)
        self.c.setUp()
        self.f = self.c.f
        self.boot = patch("target_operation._kernel_boot_id", return_value=self.f.identity.target_boot_id)
        self.boot.start()
        self.addCleanup(self.boot.stop)
        i, m = self.f.identity, self.f.registry.node(2).mapping
        self.command = dict(version=1, action="prepare_deny", challenge="ab" * 16,
            node_id=2, system_identifier=m.system_identifier, mapping_generation=m.mapping_generation,
            protected_set_digest=m.protected_set_digest, operation_id=i.operation_id,
            attempt=i.attempt, daemon_boot_id=i.daemon_boot_id, target_boot_id=i.target_boot_id)

    def request(self, command):
        return AuthenticatedTargetRequest("ab" * 32, _canonical(command), time.monotonic_ns() + 5_000_000_000)

    def dispatch(self, command=None, *, closed=True):
        return json.loads(dispatch_target(self.request(command or self.command), self.f.registry, self.f.journal, self.f.root,
            self.f.connection, startup_config=self.f.template, closed_reconcile=closed))

    def with_intent(self, action):
        i = self.f.intent
        return dict(self.command, action=action, old_incarnation=i.old_incarnation,
                    candidate_incarnation=i.candidate_incarnation, rejoin_gate_digest=i.rejoin_gate_digest)

    def lima_worker(self):
        self.f.journal.close()  # The worker opens the existing journal under its own lock.
        owner = object.__new__(TargetWorker)
        owner.directory, owner.owner_uid = self.f.directory, os.geteuid()
        node = self.f.registry.node(2)
        mapping = replace(node.mapping, profile=PGRAC_LIMA_DEPLOYMENT_PROFILE_V1)
        owner.registry = replace(self.f.registry, nodes=(replace(node, mapping=mapping),))
        owner.startup_config, owner.closed_reconcile = self.f.template, True
        owner.native_factory = Mock(side_effect=AssertionError("unexpected libvirt access"))
        self.addCleanup(owner.native_factory.assert_not_called)
        return owner

    def test_lima_closed_identity_reports_new_boot_and_preserves_old_deny(self):
        owner = self.lima_worker()
        path = self.f.directory / "deny.journal"
        before = path.read_bytes()
        document = dict(version=1, action="identity", challenge="ab" * 16)
        payload = _canonical(document)
        tls = tls_tests.TargetTransportTests()
        type(tls).setUpClass()
        self.addCleanup(type(tls).doClassCleanups)
        with patch("target_worker.lio_native_handles", return_value=nullcontext(self.f.root)) as lio, \
                patch("target_worker.observe_lima_state") as power:
            calls, errors, reply, _ = tls.exchange(struct.pack("!I", len(payload)) + payload,
                                                   handler=owner._dispatch_request)
        self.assertEqual(errors, [])
        self.assertEqual(len(calls), 1)
        lio.assert_called_once_with(self.f.identity.target_boot_id)
        power.assert_not_called()
        expected = _canonical(dict(version=1, status="IDENTITY_ONLY", challenge=document["challenge"],
                                   target_boot_id=self.f.identity.target_boot_id,
                                   inventory_digest=owner.registry.inventory_digest))
        self.assertEqual(reply, struct.pack("!I", len(expected)) + expected)
        self.assertEqual(path.read_bytes(), before)
        with owner._journal() as journal:
            self.assertEqual(journal.denied()[0].identity, self.c.old)
            self.assertFalse(journal.completion_recorded(self.c.old.operation_id, self.f.identity.target_boot_id))
        self.assertEqual(self.f.events, [])

    def test_lima_closed_identity_refuses_open_or_incomplete_inventory(self):
        owner = self.lima_worker()
        path = self.f.directory / "deny.journal"
        before = path.read_bytes()
        request = self.request(dict(version=1, action="identity", challenge="ab" * 16))
        with patch("target_worker.lio_native_handles", side_effect=lambda boot: nullcontext(self.f.root)) as lio, \
                patch("target_worker.observe_lima_state") as power:
            for change in (patch.dict(self.f.config, {self.f.tpg.path + "/enable": "1\n"}),
                           patch.object(self.f.root, "storage_objects", []),
                           patch.object(owner, "startup_config", None)):
                with change, self.assertRaises(TargetJournalError):
                    owner._dispatch_request(request)
            self.assertEqual(lio.call_count, 3)
            power.assert_not_called()
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(self.f.events, [])

    def test_lima_closed_mode_keeps_mutating_commands_out_of_native_handles(self):
        owner = self.lima_worker()
        path = self.f.directory / "deny.journal"
        before = path.read_bytes()
        commands = (self.command, dict(self.command, action="complete_off"),
                    self.with_intent("rejoin_prepare_revoke"), self.with_intent("rejoin_complete_off"),
                    self.with_intent("rejoin_restore"), dict(self.with_intent("rejoin_running"), owner_phase="authorize"))
        with patch("target_worker.lio_native_handles") as lio, patch("target_worker.observe_lima_state") as power:
            for command in commands:
                with self.subTest(action=command["action"]), self.assertRaisesRegex(
                        TargetJournalError, "^TARGET_LIMA_ACTION_UNPROVEN$"):
                    owner._dispatch_request(self.request(command))
            lio.assert_not_called()
            power.assert_not_called()
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(self.f.events, [])

    def test_closed_prepare_then_complete_has_exact_original_reply_shape(self):
        first = self.dispatch()
        self.assertEqual(first["status"], "DENY_RECORDED")
        self.assertEqual(first["target_boot_id"], self.f.identity.target_boot_id)
        self.command["action"] = "complete_off"
        result = self.dispatch()
        self.assertEqual(result["status"], "OFF_DRAIN_UNCERTIFIED")
        self.assertEqual(result["route_phases"], [3, 3, 3, 3])
        self.assertNotIn("certificate", result)

    def test_closed_identity_sees_current_boot_but_keeps_old_obligation_untouched(self):
        before = self.f.journal.sequence
        result = self.dispatch(dict(version=1, action="identity", challenge="ab" * 16))
        self.assertEqual(result["target_boot_id"], self.f.identity.target_boot_id)
        self.assertEqual(self.f.journal.sequence, before)
        self.assertEqual(self.f.journal.denied()[0].identity, self.c.old)

    def test_closed_rejoin_only_explicit_revocation_can_cross_boot(self):
        self.f.journal.arm_rejoin(self.c.old, self.f.intent)
        self.assertEqual(self.dispatch(self.with_intent("rejoin_prepare_revoke"))["status"], "REJOIN_REVOKED")
        result = self.dispatch(self.with_intent("rejoin_complete_off"))
        self.assertEqual(result["route_phases"], [3] * 4)

    def test_restore_running_and_nonboolean_mode_never_mutate(self):
        before = self.f.journal.sequence
        for command in (self.with_intent("rejoin_restore"),
                        dict(self.with_intent("rejoin_running"), owner_phase="authorize")):
            with self.assertRaises(TargetJournalError):
                self.dispatch(command)
        with self.assertRaises(TargetJournalError):
            self.dispatch(closed=1)
        self.assertEqual(self.f.journal.sequence, before)
        self.assertEqual(self.f.events, [])

    def test_even_identity_refuses_an_open_export_in_closed_mode(self):
        self.f.config[self.f.tpg.path + "/enable"] = "1\n"
        with self.assertRaises(TargetJournalError):
            self.dispatch(dict(version=1, action="identity", challenge="ab" * 16))
        self.assertEqual(self.f.journal.denied()[0].identity, self.c.old)

    def test_ordinary_mode_cannot_inherit_closed_partial_route_exception(self):
        with self.assertRaises(TargetJournalError):
            self.dispatch(closed=False)
        self.assertEqual(self.f.journal.denied()[0].identity, self.c.old)


if __name__ == "__main__":
    unittest.main()

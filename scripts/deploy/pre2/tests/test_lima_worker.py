"""Offline tests at the authenticated worker and restricted SSH boundary."""
from contextlib import contextmanager, nullcontext
from dataclasses import replace
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import time
import unittest
from unittest.mock import Mock, patch

import test_lima_power_observer as host_tests
import test_target_dispatch as dispatch_tests
import test_target_transport as tls_tests
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from target_journal import TargetJournal, TargetJournalError, _canonical
from target_worker import TargetWorker


class LimaWorkerTests(unittest.TestCase):
    def setUp(self):
        self.f = dispatch_tests.TargetDispatchTests()
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()
        self.f.journal.close()
        self.worker = object.__new__(TargetWorker)  # Linux supervisor is outside this host test.
        self.worker.directory = self.f.directory
        self.worker.owner_uid = os.geteuid()
        self.worker.directory_fd = os.open(self.f.directory, os.O_RDONLY)
        self.addCleanup(os.close, self.worker.directory_fd)
        self.worker.lock_fd = os.open(self.f.directory / "owner.lock", os.O_RDWR | os.O_CREAT, 0o600)
        self.addCleanup(os.close, self.worker.lock_fd)
        configfs = patch("target_worker._configfs_identity", return_value=(19, 32))
        self.configfs = configfs.start()
        self.addCleanup(configfs.stop)
        node = self.f.registry.node(2)
        self.mapping = replace(node.mapping, profile="pre2-lima-gfs2-v1")
        self.worker.registry = replace(self.f.registry, nodes=(replace(node, mapping=self.mapping),))
        self.worker.closed_reconcile = False
        self.worker.startup_config = None
        self.worker.native_factory = Mock(side_effect=AssertionError("libvirt selected"))
        self.active_handles = 0
        self.handle_count = 0

    def journal(self):
        return TargetJournal(self.f.directory, self.worker.registry.inventory_digest,
                             owner_uid=os.geteuid())

    @contextmanager
    def lio(self, boot):
        self.assertEqual(boot, self.f.identity.target_boot_id)
        self.handle_count += 1
        self.active_handles += 1
        try:
            yield self.f.root
        finally:
            self.active_handles -= 1

    def test_worker_child_never_opens_libvirt_for_lima(self):
        # Exercise the existing post-handshake entry even before a verifier can
        # issue real Lima maps. Both versions must refuse this incomplete OFF.
        self.worker.parent_pid = os.getpid()
        self.worker.context, self.worker.peer_pins = None, ()
        request = self.f.request({**self.f.document, "action": "complete_off"})
        def serve(_connection, _context, _pins, _deadline, dispatch):
            dispatch(request)
        with patch("target_worker._parent_guard"), patch("target_worker.os.set_inheritable"), \
                patch("target_worker.signal.pthread_sigmask"), patch("target_worker.serve_one", serve), \
                patch("target_worker.os._exit", side_effect=SystemExit) as end, self.assertRaises(SystemExit):
            self.worker._child(None, request.deadline_mono_ns, set())
        end.assert_called_once_with(1)
        self.worker.native_factory.assert_not_called()

    def ssh_files(self):
        directory = self.f.directory
        for name, content in (("login.json", '{"user":"observer"}'), ("id_ed25519", "test-only"),
                              ("known_hosts", f"pgrac-lima-{self.mapping.hypervisor_uuid} ssh-ed25519 QUJD\n")):
            (directory / name).write_text(content)
            (directory / name).chmod(0o600)
        return directory

    def test_real_authenticated_prepare_only_returns_durable_deny(self):
        driver = tls_tests.TargetTransportTests()
        type(driver).setUpClass()
        self.addCleanup(type(driver).doClassCleanups)
        host = host_tests.ObserverTests()
        self.addCleanup(host.doCleanups)
        host.setUp()
        host.f.running()
        node = self.worker.registry.node(2)
        self.mapping = replace(self.mapping, node_id=0, guest_uuid=host.f.target.guest_uuid)
        self.worker.registry = replace(self.worker.registry, nodes=(replace(node, mapping=self.mapping),))
        self.f.document["node_id"] = 0
        payload = _canonical(self.f.document)

        def exchange(argv, deadline):
            self.assertGreater(deadline, time.monotonic_ns())
            self.assertEqual(self.active_handles, 0)
            with self.journal() as other:
                self.assertEqual(other.denied(), ())
            lines = host.run_request(argv[-1])
            self.assertEqual(len(lines), 1)
            self.assertTrue(lines[0].endswith(" RUNNING 45678 123 456"))
            return (lines[0] + "\n").encode("ascii")

        with patch("target_worker.lio_native_handles", self.lio), \
                patch("target_lima.SSH_DIRECTORY", str(self.ssh_files())), \
                patch("target_lima._exchange", side_effect=exchange) as power:
            calls, errors, response, _ = driver.exchange(
                struct.pack("!I", len(payload)) + payload, handler=self.worker._dispatch_request)
        self.assertEqual((len(calls), errors, power.call_count, self.handle_count), (1, [], 1, 2))
        self.assertEqual(len(response[4:]), struct.unpack("!I", response[:4])[0])
        with self.journal() as journal:
            self.assertEqual(journal.denied()[0].identity,
                             replace(self.f.identity, guest_uuid=self.mapping.guest_uuid))
            expected = {**self.f.document, "status": "DENY_RECORDED",
                        "journal_sequence": journal.sequence, "journal_digest": journal.digest}
            del expected["action"]
            self.assertEqual(json.loads(response[4:]), expected)
        self.assertEqual(self.f.events, [])

    def test_changed_local_state_during_ssh_refuses_ack(self):
        with self.journal() as journal:
            journal.deny(self.f.identity)
        for change in ("journal", "journal-file", "boot", "configfs", "routes", "mapping", "owner-lock"):
            with self.subTest(change=change):
                def observe(*_args):
                    if change == "journal":
                        with self.journal() as other:
                            other.deny(replace(self.f.identity, operation_id="ee" * 16, guest_uuid="ff" * 16))
                    elif change == "journal-file":
                        path = self.f.directory / "deny.journal"
                        copy = self.f.directory / "replacement"
                        copy.write_bytes(path.read_bytes())
                        copy.chmod(0o600)
                        os.replace(copy, path)
                    elif change == "boot":
                        self.f.boot.target._kernel_boot_id.return_value = "ee" * 16
                    elif change == "mapping":
                        node = self.worker.registry.node(2)
                        changed = replace(node.mapping, guest_uuid="ea" * 16)
                        self.worker.registry = replace(self.worker.registry, nodes=(replace(node, mapping=changed),))
                    elif change == "owner-lock":
                        path = self.f.directory / "owner.lock"
                        path.rename(self.f.directory / "old-owner.lock")
                        path.touch(mode=0o600)
                    elif change == "configfs":
                        self.configfs.return_value = (22, 34)
                    else:
                        self.f.attributes["generate_node_acls"] = "1"
                    return nullcontext((345, 42000, 1))
                with patch("target_worker.lio_native_handles", self.lio), \
                        patch("target_worker.observe_lima_state", side_effect=observe) as power, \
                        self.assertRaises(TargetJournalError):
                    self.worker._dispatch_request(self.f.request())
                self.assertEqual(power.call_count, 1)
                self.f.boot.target._kernel_boot_id.return_value = self.f.identity.target_boot_id
                node = self.worker.registry.node(2)
                self.worker.registry = replace(self.worker.registry, nodes=(replace(node, mapping=self.mapping),))
                self.configfs.return_value = (19, 32)
                self.f.attributes["generate_node_acls"] = "0"
                with self.journal() as journal:
                    self.assertEqual(journal.denied()[0].identity, self.f.identity)
        self.assertEqual(self.f.events, [])

    def test_bad_binding_and_unsupported_actions_never_contact_observer(self):
        for args in ({"node_id": 1}, {"mapping_generation": 9}, {"target_boot_id": "de" * 16},
                     {"action": "complete_off"}):
            with self.subTest(args=args), patch("target_worker.lio_native_handles", self.lio), \
                    patch("target_worker.observe_lima_state") as power, self.assertRaises(TargetJournalError):
                try:
                    self.worker._dispatch_request(self.f.request({**self.f.document, **args}))
                finally:
                    power.assert_not_called()
        self.worker.native_factory.assert_not_called()
        with self.journal() as journal:
            self.assertEqual(journal.denied(), ())

    def test_ssh_failure_preserves_existing_deny(self):
        with self.journal() as journal:
            journal.deny(self.f.identity)
            before = journal.sequence, journal.digest
        with patch("target_worker.lio_native_handles", self.lio), \
                patch("target_worker.observe_lima_state", side_effect=TargetJournalError("unavailable")), \
                self.assertRaises(TargetJournalError):
            self.worker._dispatch_request(self.f.request())
        with self.journal() as journal:
            self.assertEqual(before, (journal.sequence, journal.digest))
            self.assertEqual(journal.denied()[0].phases, (0, 0, 0, 0))

    def test_already_stopped_refuses_prepare_preserving_node_debt(self):
        with self.journal() as journal:
            journal.deny(self.f.identity)
            before = journal.digest
        with patch("target_worker.lio_native_handles", self.lio), \
                patch("target_worker.observe_lima_state", return_value=nullcontext(None)), self.assertRaises(TargetJournalError):
            self.worker._dispatch_request(self.f.request())
        with self.journal() as journal:
            self.assertEqual(journal.digest, before)
            self.assertEqual(journal.denied()[0].identity, self.f.identity)

    def test_ssh_configuration_switch_refuses_old_accounts_sample(self):
        import target_lima
        directory = self.ssh_files()
        def exchanged(argv, _deadline):
            self.assertEqual(argv[argv.index("-l") + 1], "observer")
            (directory / "login.json").write_text('{"user":"replacement"}')
            return f"pgrac-lima-v1 2 {self.mapping.guest_uuid} {self.f.document['challenge']} RUNNING 3 1 0\n".encode()
        with patch.object(target_lima, "SSH_DIRECTORY", str(directory)), \
                patch.object(target_lima, "_exchange", exchanged), self.assertRaises(TargetJournalError):
            with target_lima.observe_lima_state(self.mapping, self.f.document["challenge"],
                                                time.monotonic_ns() + 5_000_000_000):
                pass

    def test_key_change_after_durable_prepare_withholds_reply(self):
        import target_lima
        directory = self.ssh_files()
        reply = f"pgrac-lima-v1 2 {self.mapping.guest_uuid} {self.f.document['challenge']} RUNNING 3 1 0\n"
        original = TargetJournal.deny

        def prepare(journal, identity):
            original(journal, identity)
            (directory / "id_ed25519").write_text("test replacement")

        with patch("target_worker.lio_native_handles", self.lio), \
                patch.object(target_lima, "SSH_DIRECTORY", str(directory)), \
                patch.object(target_lima, "_exchange", return_value=reply.encode()), \
                patch.object(TargetJournal, "deny", prepare), self.assertRaises(TargetJournalError):
            self.worker._dispatch_request(self.f.request())
        with self.journal() as journal:
            self.assertEqual(journal.denied()[0].identity, self.f.identity)
            self.assertEqual(journal.denied()[0].phases, (0, 0, 0, 0))

    def test_silent_child_times_out_and_is_reaped(self):
        import target_lima
        directory = self.ssh_files()
        actual = subprocess.Popen
        children = []

        def launch(_argv, **kwargs):
            child = actual([sys.executable, "-c", "import time; time.sleep(20)"], **kwargs)
            children.append(child)
            return child
        with patch.object(target_lima, "SSH_DIRECTORY", str(directory)), \
                patch.object(target_lima.subprocess, "Popen", side_effect=launch), \
                self.assertRaises(TargetJournalError), \
                target_lima.observe_lima_state(self.mapping, self.f.document["challenge"],
                                               time.monotonic_ns() + 300_000_000):
            self.fail("silent child produced an observation")
        self.assertEqual(len(children), 1)
        self.assertIsNotNone(children[0].returncode)

    def test_untrusted_query_or_host_pin_never_starts_ssh(self):
        import target_lima
        directory = self.ssh_files()
        nonce = self.f.document["challenge"]
        deadline = time.monotonic_ns() + 5_000_000_000
        with patch.object(target_lima, "SSH_DIRECTORY", str(directory)), \
                patch.object(target_lima.subprocess, "Popen") as launch:
            for mapping, token in ((replace(self.mapping, profile="pre2-kvm-gfs2-v1"), nonce),
                                   (replace(self.mapping, node_id=4), nonce),
                                   (replace(self.mapping, guest_uuid="0" * 32), nonce),
                                   (self.mapping, nonce + " 1")):
                with self.subTest(mapping=mapping.node_id, token=token), \
                        self.assertRaises(TargetJournalError), target_lima.observe_lima_state(mapping, token, deadline):
                    pass
            pin = directory / "known_hosts"
            for value in ("* ssh-ed25519 QUJD\n", "wrong-server ssh-ed25519 QUJD\n"):
                pin.write_text(value)
                with self.assertRaises(TargetJournalError), target_lima.observe_lima_state(self.mapping, nonce, deadline):
                    pass
            launch.assert_not_called()

    def test_unavailable_pinned_key_never_selects_account_identities(self):
        import target_lima
        directory = self.ssh_files()
        with patch.object(target_lima, "SSH_DIRECTORY", str(directory)), \
                patch.object(target_lima, "_exchange", side_effect=TargetJournalError("offline")) as exchange, \
                self.assertRaises(TargetJournalError), target_lima.observe_lima_state(
                    self.mapping, self.f.document["challenge"], time.monotonic_ns() + 5_000_000_000):
            self.fail("unavailable observer produced a sample")

        # Model an unreadable /proc/<worker>/fd from the client's side on either OS.
        # OpenSSH -G evaluates the worker's command without starting a connection.
        missing = directory / "unavailable-fds"
        fd_prefix = f"/proc/{os.getpid()}/fd/"
        argv = [arg.replace(fd_prefix, str(missing) + "/") for arg in exchange.call_args.args[0]]
        config = subprocess.run([argv[0], "-G", *argv[1:]], stdin=subprocess.DEVNULL,
                                capture_output=True, text=True, timeout=5, check=True)
        keys = [line.split(" ", 1)[1] for line in config.stdout.splitlines()
                if line.startswith("identityfile ")]
        self.assertEqual(len(keys), 1, "OpenSSH selected additional login identities")
        self.assertEqual(Path(keys[0]).parent, missing)
        self.assertFalse(Path(keys[0]).exists())

    def test_restricted_ssh_reply_and_command(self):
        import target_lima
        directory = self.ssh_files()
        nonce = self.f.document["challenge"]
        prefix = f"pgrac-lima-v1 2 {self.mapping.guest_uuid} {nonce} ".encode()
        actual = subprocess.Popen
        cases = [(prefix + b"RUNNING 345 42000 0\n", 0, (345, 42000, 0)),
                 (prefix + b"STOPPED\n", 0, None),
                 (prefix + b"EXITED 345 42000 0\n", 0, False),
                 (prefix.replace(nonce.encode(), b"d" * 32) + b"STOPPED\n", 0, False),
                 (prefix.replace(b" 2 ", b" 3 ") + b"STOPPED\n", 0, False),
                 (prefix.replace(self.mapping.guest_uuid.encode(), b"b" * 32) + b"STOPPED\n", 0, False),
                 (prefix + b"RUNNING 345 42000 1000000\n", 0, False),
                 (prefix + b"STOPPED\n" + prefix + b"STOPPED\n", 0, False),
                 (b"x" * 1024, 0, False), (prefix + b"STOPPED\n", 1, False)]
        for reply, status, expected in cases:
            def launch(argv, **kwargs):
                self.assertEqual(argv[0:3], ["/usr/bin/ssh", "-F", "/dev/null"])
                for flag in ("StrictHostKeyChecking=yes", "IdentitiesOnly=yes",
                             "ClearAllForwardings=yes", "IdentityAgent=none",
                             f"HostKeyAlias=pgrac-lima-{self.mapping.hypervisor_uuid}"):
                    self.assertIn(flag, argv)
                known = next(value.split("=", 1)[1] for value in argv if value.startswith("UserKnownHostsFile="))
                key = next(value.split("=", 1)[1] for value in argv if value.startswith("IdentityFile="))
                for path, name in ((key, "id_ed25519"), (known, "known_hosts")):
                    self.assertEqual(Path(path).parent, Path(f"/proc/{os.getpid()}/fd"))
                    self.assertTrue(os.path.samestat(os.fstat(int(Path(path).name)), (directory / name).stat()))
                self.assertEqual(argv[-2], "host.lima.internal")
                verb, mode, node, guest, token, budget = argv[-1].split()
                self.assertEqual((verb, mode, node, guest, token),
                                 ("pgrac-lima-v1", "state", "2", self.mapping.guest_uuid, nonce))
                self.assertTrue(0 < int(budget) <= 5000)
                self.assertIs(kwargs["stderr"], subprocess.DEVNULL)
                program = "import os,sys; os.write(1, bytes.fromhex(sys.argv[1])); sys.exit(int(sys.argv[2]))"
                return actual([sys.executable, "-c", program, reply.hex(), str(status)], **kwargs)
            with self.subTest(reply=reply[:120], status=status), \
                    patch.object(target_lima, "SSH_DIRECTORY", str(directory)), \
                    patch.object(target_lima.subprocess, "Popen", side_effect=launch):
                args = self.mapping, nonce, time.monotonic_ns() + 5_000_000_000
                if expected is False:
                    with self.assertRaises(TargetJournalError), target_lima.observe_lima_state(*args):
                        pass
                else:
                    with target_lima.observe_lima_state(*args) as sample:
                        self.assertEqual(sample, expected)


if __name__ == "__main__":
    unittest.main()

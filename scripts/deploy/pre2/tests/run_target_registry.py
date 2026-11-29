"""Actual C authentication plus local registry binding, without target actions.

Author: SqlRush <sqlrush@gmail.com>
Usage: python3 run_target_registry.py /absolute/path/pgrac-fenced-map-verify
"""

import ast
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import struct
import sys
import tempfile
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from target_journal import TargetJournal, TargetJournalError
from target_registry import load_registry


GOLDEN_ROUTE_BYTES = 176


class TargetRegistryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        repo = Path(__file__).resolve().parents[4]
        text = (repo / "src/test/cluster_unit/data/pgrac_fence_map_v2_fixture.h").read_text()
        literals = text.split("static const char fenced_config_v2[]", 1)[1]
        config = "".join(ast.literal_eval(value) for value in re.findall(r'"(?:[^"\\]|\\.)*"', literals))
        cls.packet = bytes.fromhex(dict(line.split("=", 1) for line in config.splitlines())["node.2.adapter_data"])

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="pgrac-registry-")
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name).resolve()
        binary = self.directory / "verifier"
        shutil.copyfile(EXECUTABLE, binary)
        binary.chmod(0o700)
        self.registry = self.directory / "registry.json"
        routes = []
        for i in range(4):
            file = self.directory / f"disk{i}"
            file.write_bytes(b"d" * 4096)
            info = file.stat()
            start = 32 + 174 + GOLDEN_ROUTE_BYTES * i
            route_digest = hashlib.sha256(b"PGRAC-TARGET-ROUTE-V1\0" + i.to_bytes(4, "little")
                                          + self.packet[start:start + GOLDEN_ROUTE_BYTES]).hexdigest()
            routes.append({"ordinal": i, "digest": route_digest, "kind": 1,
                           "initiator": "iqn.2026-09.test:guest0", "credential_ref": "cred-1",
                           "target": "iqn.2026-09.test:target", "endpoint": "10.0.0.10:3260",
                           "tpg": i + 1, "lun_wwid": "wwid-1", "lun_serial": "serial-1",
                           "backstore_uuid": f"{16 + i:02x}" * 16, "media_kind": 1 if i < 3 else 2,
                           "filesystem_uuid": f"{32 + i:02x}" * 16 if i < 3 else "00" * 16,
                           "roles": 1 << i, "mapped_lun": 0, "tpg_lun": 10 + i,
                           "storage_path": f"/sys/kernel/config/target/core/fileio_{i}/disk{i}",
                           "file_path": str(file), "device": info.st_dev, "inode": info.st_ino, "size": 4096})
        self.document = {"version": 1, "system_identifier": 123456789, "mapping_generation": 7,
                         "map_public_key": "c050c5637a44fa8629fff3cccce2300cb362a63d99d95fc54145266f4332445a",
                         "verifier": {"path": str(binary), "sha256": hashlib.sha256(binary.read_bytes()).hexdigest()},
                         "nodes": [{"node_id": 2,
                                    "protected_set_digest": "84dc62a01725f0361b3fa2de5615632a8fb9a95d07e564fbb3a661d51fd06828",
                                    "signed_map": self.packet.hex(), "routes": routes}]}
        self.write()

    def write(self):
        self.registry.write_text(json.dumps(self.document, sort_keys=True, separators=(",", ":")) + "\n")
        self.registry.chmod(0o600)

    def load(self):
        return load_registry(str(self.registry), time.monotonic_ns() + 5_000_000_000,
                             owner_uid=os.geteuid())

    def load_ok(self):
        try:
            return self.load()
        except TargetJournalError as error:
            self.fail(f"complete authenticated registry refused: {error}")

    def use_signed_lima_map(self):
        # Same authenticated route bytes as the KVM golden fixture. Only the
        # length-prefixed profile changes. The test retains no signing key.
        old, new = b"pre2-kvm-gfs2-v1", b"pre2-lima-gfs2-v1"
        field = struct.pack("<I", len(old)) + old
        payload = self.packet[32:-64]
        self.assertEqual(payload.count(field), 1)
        payload = payload.replace(field, struct.pack("<I", len(new)) + new)
        header = self.packet[:24] + struct.pack("<I", len(payload)) + self.packet[28:32]
        signature = bytes.fromhex(
            "cf022e6ed31454020977714abfb286cb4f0be6342cdd793b614c0dfb23f24aeb"
            "526c586592c03dfb41b5896748fd0e06dec07a4262768e080e9618610e4c1703")
        self.document["map_public_key"] = "01a35086ef0f16413f6b9730bc598e01241285696dc0519bb8c92f01144a1910"
        node = self.document["nodes"][0]
        node["protected_set_digest"] = hashlib.sha256(payload).hexdigest()
        node["signed_map"] = (header + payload + signature).hex()
        self.write()

    def add_signed_lima_peer(self, acl_layout):
        self.use_signed_lima_map()
        self.document["fence_profile"] = "pacemaker-lima-v1"
        peer = deepcopy(self.document["nodes"][0])
        packet = bytes.fromhex(peer["signed_map"])
        header = bytearray(packet[:32])
        peer["node_id"] = 3
        struct.pack_into("<I", header, 12, peer["node_id"])
        payload = packet[32:-64]
        prefix_end = len(payload) - len(peer["routes"]) * GOLDEN_ROUTE_BYTES
        prefix = payload[:prefix_end].replace(bytes([5]) * 16, bytes([6]) * 16)
        chunks = [prefix]
        for ordinal, route in enumerate(peer["routes"]):
            start = prefix_end + ordinal * GOLDEN_ROUTE_BYTES
            chunk = payload[start:start + GOLDEN_ROUTE_BYTES]
            if acl_layout == "identical":
                chunks.append(chunk)
                continue
            old = route["endpoint"].encode() + struct.pack("<II", 4, route["tpg"])
            if acl_layout == "one_shared":
                route["endpoint"] = "10.0.0.11:3260"
            route.update(tpg=1, mapped_lun=ordinal + 1)
            self.assertEqual(chunk.count(old), 1)
            chunk = chunk.replace(old, route["endpoint"].encode() + struct.pack("<II", 4, route["tpg"]))
            if acl_layout == "independent" or ordinal != 0:
                old_initiator = route["initiator"].encode()
                route["initiator"] = "iqn.2026-09.test:guest1"
                chunk = chunk.replace(old_initiator, route["initiator"].encode())
            route["digest"] = hashlib.sha256(b"PGRAC-TARGET-ROUTE-V1\0" + struct.pack("<I", ordinal)
                                             + chunk).hexdigest()
            chunks.append(chunk)
        payload = b"".join(chunks)
        signatures = {
            "independent": ("8b018c4378e4a694d8f779bc1cfa9b28f6ea5979431aa77986140ef0f565f703"
                            "8cc6899428ac245e25537ee4c7deabe6fd165b27672d7bca05576c2465a78c01"),
            "one_shared": ("640a14babfa6ef5bce5fca728ac84bfee109de3151f64423bf24ab8e37366de5"
                           "4f5a89d324334d33256349b87e2a380f4f541d7f4be4bb5bcb0a5aa336fa9d07"),
            "identical": ("3a2e98ca78e045e38de0776d501c027c10e8bb1707c4a393079b8f21b83c3aa7"
                          "12824890a53e95278682cb47d27f3ba36199916bce2949330cf65e9be1675b08"),
        }
        peer["signed_map"] = (header + payload + bytes.fromhex(signatures[acl_layout])).hex()
        peer["protected_set_digest"] = hashlib.sha256(payload).hexdigest()
        self.document["nodes"].append(peer)
        self.write()

    def test_lima_nodes_can_share_storage_and_one_guest_can_group_luns(self):
        self.add_signed_lima_peer("independent")
        registry = self.load_ok()
        original, peer = registry.node(2), registry.node(3)
        self.assertNotEqual(original.mapping.guest_uuid, peer.mapping.guest_uuid)
        self.assertEqual([b.storage_path for b in original.bindings], [b.storage_path for b in peer.bindings])
        self.assertEqual({(b.portal, b.port) for b in original.bindings + peer.bindings},
                         {("10.0.0.10", 3260)})
        self.assertEqual({(b.target, b.tpg, b.initiator) for b in peer.bindings},
                         {("iqn.2026-09.test:target", 1, "iqn.2026-09.test:guest1")})
        self.assertEqual([b.mapped_lun for b in peer.bindings], [1, 2, 3, 4])

    def check_shared_lima_acl_refuses(self, acl_layout):
        self.add_signed_lima_peer(acl_layout)
        nodes = self.document["nodes"]
        # Each signed node is valid on its own. Only the pair shares an ACL.
        for node in nodes:
            self.document["nodes"] = [node]
            self.write()
            self.assertEqual(len(self.load_ok().node(node["node_id"]).bindings), 4)
        for order in (nodes, list(reversed(nodes))):
            self.document["nodes"] = order
            self.write()
            with self.subTest(first=order[0]["node_id"]), self.assertRaisesRegex(
                    TargetJournalError, "^TARGET_REGISTRY_SHARED_ACL$"):
                self.load()

    def test_lima_nodes_cannot_share_one_acl_across_portals_and_mapped_luns(self):
        self.check_shared_lima_acl_refuses("one_shared")

    def test_lima_nodes_cannot_claim_identical_native_routes(self):
        self.check_shared_lima_acl_refuses("identical")

    def test_explicit_lima_selects_the_signed_lima_map(self):
        self.use_signed_lima_map()
        self.document["fence_profile"] = "pacemaker-lima-v1"
        self.write()
        result = self.load_ok().node(2)
        self.assertEqual(result.mapping.profile, "pre2-lima-gfs2-v1")
        self.assertEqual(result.mapping.guest_uuid, "05" * 16)
        self.assertEqual(len(result.bindings), 4)
        self.assertEqual(tuple(b.digest for b in result.bindings),
                         tuple(route.digest for route in result.mapping.routes))

    def test_lima_requires_independent_matching_fence_profile(self):
        self.use_signed_lima_map()
        with self.assertRaises(TargetJournalError):
            self.load()
        for name in ("pacemaker-libvirt-v1", "pre2-lima-gfs2-v1", "Pacemaker-lima-v1",
                     "pacemaker-lima-v1-extra", None):
            self.document["fence_profile"] = name
            self.write()
            with self.subTest(name=name), self.assertRaises(TargetJournalError):
                self.load()

    def test_legacy_map_requires_matching_fence_profile(self):
        self.document["fence_profile"] = "pacemaker-libvirt-v1"
        self.write()
        self.assertEqual(self.load_ok().node(2).mapping.profile, "pre2-kvm-gfs2-v1")
        self.document["fence_profile"] = "pacemaker-lima-v1"
        self.write()
        with self.assertRaises(TargetJournalError):
            self.load()

    def test_lima_opt_in_does_not_bypass_signature(self):
        self.use_signed_lima_map()
        self.document["fence_profile"] = "pacemaker-lima-v1"
        node = self.document["nodes"][0]
        signed = bytearray.fromhex(node["signed_map"])
        signed[-1] ^= 1
        node["signed_map"] = signed.hex()
        self.write()
        with self.assertRaises(TargetJournalError):
            self.load()

    def test_lima_registry_cannot_inherit_or_erase_a_legacy_deny(self):
        original = self.load_ok()
        identity = original.drain_identity(2, "aa" * 16, 1, "bb" * 16, "cc" * 16)
        uid = os.geteuid()
        with TargetJournal(self.directory, original.inventory_digest, initialize=True, owner_uid=uid) as journal:
            journal.deny(identity)
            recorded = journal.digest

        self.use_signed_lima_map()
        self.document["fence_profile"] = "pacemaker-lima-v1"
        self.write()
        lima = self.load_ok()
        with self.assertRaisesRegex(TargetJournalError, "^TARGET_JOURNAL_GENESIS$"):
            with TargetJournal(self.directory, lima.inventory_digest, owner_uid=uid):
                pass
        with TargetJournal(self.directory, original.inventory_digest, owner_uid=uid) as journal:
            self.assertEqual(journal.digest, recorded)
            self.assertEqual([state.identity for state in journal.denied()], [identity])

    def test_complete_registry_preserves_native_locators_and_derived_identity(self):
        registry = self.load_ok()
        node = registry.node(2)
        self.assertEqual(len(node.bindings), 4)
        self.assertEqual(tuple(b.tpg for b in node.bindings), (1, 2, 3, 4))
        self.assertEqual(tuple(b.tpg_lun for b in node.bindings), (10, 11, 12, 13))
        self.assertEqual(tuple(b.portal for b in node.bindings), ("10.0.0.10",) * 4)
        identity = registry.drain_identity(2, "aa" * 16, 3, "bb" * 16, "cc" * 16)
        self.assertEqual(identity.guest_uuid, "05" * 16)
        self.assertEqual(identity.mapping_generation, 7)
        self.assertEqual(identity.protected_set_digest, self.document["nodes"][0]["protected_set_digest"])
        self.assertEqual(identity.route_digests, tuple(b.digest for b in node.bindings))
        self.assertEqual((identity.operation_id, identity.attempt, identity.daemon_boot_id, identity.target_boot_id),
                         ("aa" * 16, 3, "bb" * 16, "cc" * 16))
        expected_inventory = hashlib.sha256((json.dumps(self.document, sort_keys=True, ensure_ascii=True,
                                                      separators=(",", ":")) + "\n").encode("ascii")).hexdigest()
        self.assertEqual(registry.inventory_digest, expected_inventory)
        with self.assertRaises(TargetJournalError):
            registry.node(1)
        with self.assertRaises(TargetJournalError):
            registry.drain_identity(2, "aa" * 16, 0, "bb" * 16, "cc" * 16)

    def test_all_signed_logical_metadata_must_match(self):
        route = self.document["nodes"][0]["routes"][0]
        for field, value in (("kind", 2), ("initiator", "iqn.2026-09.test:other"),
                             ("credential_ref", "cred-2"), ("target", "iqn.2026-09.test:other"),
                             ("endpoint", "10.0.0.11:3260"), ("tpg", 2), ("lun_wwid", "wwid-2"),
                             ("lun_serial", "serial-2"), ("backstore_uuid", "bb" * 16),
                             ("media_kind", 2), ("filesystem_uuid", "ab" * 16),
                             ("roles", 2), ("roles", True), ("digest", "ab" * 32)):
            old = route[field]
            route[field] = value
            self.write()
            with self.subTest(field=field), self.assertRaises(TargetJournalError):
                self.load()
            route[field] = old

    def test_missing_duplicate_reordered_and_unexpected_routes_refuse(self):
        node = self.document["nodes"][0]
        original = node["routes"]
        for routes in (original[:3], original + [original[0]], [original[0]] * 4,
                       list(reversed(original))):
            node["routes"] = routes
            self.write()
            with self.subTest(routes=len(routes)), self.assertRaises(TargetJournalError):
                self.load()
        node["routes"] = original
        node["routes"][0]["unverified_alias"] = "somewhere"
        self.write()
        with self.assertRaises(TargetJournalError):
            self.load()

    def test_native_locator_shape_cannot_smuggle_alternate_paths(self):
        route = self.document["nodes"][0]["routes"][0]
        for field, value in (("mapped_lun", True), ("mapped_lun", 256), ("tpg_lun", -1),
                             ("storage_path", "/tmp/not-configfs"), ("file_path", "/tmp/../elsewhere"),
                             ("file_path", "relative"), ("device", -1), ("inode", 0), ("size", 0)):
            old = route[field]
            route[field] = value
            self.write()
            with self.subTest(field=field), self.assertRaises(TargetJournalError):
                self.load()
            route[field] = old

    def test_config_file_ownership_mode_link_and_missing_are_not_trusted(self):
        self.registry.chmod(0o644)
        with self.assertRaises(TargetJournalError):
            self.load()
        self.registry.chmod(0o600)
        with self.assertRaises(TargetJournalError):
            load_registry(str(self.registry), time.monotonic_ns() + 5_000_000_000,
                          owner_uid=os.geteuid() + 1)
        link = self.directory / "alias"
        os.link(self.registry, link)
        with self.assertRaises(TargetJournalError):
            self.load()
        link.unlink()
        self.registry.rename(link)
        self.registry.symlink_to(link)
        with self.assertRaises(TargetJournalError):
            self.load()
        self.registry.unlink()
        with self.assertRaises(TargetJournalError):
            self.load()

    def test_malformed_duplicate_unknown_and_oversized_configuration_refuse(self):
        original = self.registry.read_text()
        for contents in ("{", original.replace('"version":1', '"version":1,"version":1'),
                         original.replace('"version":1', '"version":NaN'), " " * (4 * 1024 * 1024 + 1)):
            self.registry.write_text(contents)
            with self.subTest(size=len(contents)), self.assertRaises(TargetJournalError):
                self.load()
        self.document["shadow_authority"] = True
        self.write()
        with self.assertRaises(TargetJournalError):
            self.load()

    def test_replaceable_ancestor_cannot_supply_an_old_owner_owned_registry(self):
        parent = self.directory / "replaceable"
        parent.mkdir(mode=0o700)
        old = self.registry
        self.registry = parent / "registry.json"
        self.write()
        # A valid signature and 0600 leaf do not authorize a directory in which
        # another user could rename a previously genuine configuration back in.
        self.assertEqual(self.load_ok().node(2).mapping.mapping_generation, 7)
        for mode in (0o777, 0o770):
            parent.chmod(mode)
            with self.subTest(mode=mode), self.assertRaises(TargetJournalError):
                self.load()
        parent.chmod(0o700)
        self.assertEqual(self.load_ok().node(2).mapping.mapping_generation, 7)
        self.registry = old

    def test_wrong_key_signature_or_global_binding_cannot_load(self):
        for field, value in (("system_identifier", 8), ("mapping_generation", 8),
                             ("map_public_key", "ab" * 32)):
            old = self.document[field]
            self.document[field] = value
            self.write()
            with self.subTest(field=field), self.assertRaises(TargetJournalError):
                self.load()
            self.document[field] = old
        self.document["nodes"][0]["signed_map"] = self.packet[:-1].hex() + "00"
        self.write()
        with self.assertRaises(TargetJournalError):
            self.load()

    def test_missing_duplicate_and_excess_nodes_refuse(self):
        node = deepcopy(self.document["nodes"][0])
        for nodes in ([], [node, node], [node] * 5):
            self.document["nodes"] = nodes
            self.write()
            with self.subTest(nodes=len(nodes)), self.assertRaises(TargetJournalError):
                self.load()

    def test_registry_changes_change_journal_inventory_identity(self):
        first = self.load_ok()
        # Local native binding changes cannot silently inherit an old journal.
        self.document["nodes"][0]["routes"][0]["tpg_lun"] = 11
        self.write()
        second = self.load_ok()
        self.assertNotEqual(first.inventory_digest, second.inventory_digest)
        with TargetJournal(self.directory, first.inventory_digest, initialize=True, owner_uid=os.geteuid()):
            pass
        with self.assertRaises(TargetJournalError):
            TargetJournal(self.directory, second.inventory_digest, owner_uid=os.geteuid())


if __name__ == "__main__":
    if len(sys.argv) != 2 or not Path(sys.argv[1]).is_absolute():
        raise SystemExit("expected absolute verifier path")
    EXECUTABLE = sys.argv[1]
    unittest.main(argv=[sys.argv[0]], verbosity=2)

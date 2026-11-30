"""Check retained component-test inputs without opening native LIO handles."""

from copy import deepcopy
from dataclasses import asdict, replace
import hashlib
import json
import os
import unittest

import run_lio_restart_denied as restart
import test_target_inventory as inventory_tests


def producer_digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


class RestartFixtureTests(unittest.TestCase):
    def setUp(self):
        source = inventory_tests.TargetInventoryTests()
        self.addCleanup(source.doCleanups)
        source.setUp()
        bindings = [asdict(route) for route in source.bindings]
        for route in bindings:
            del route["digest"]
            route["digest"] = producer_digest(route)
        self.identity = replace(source.identity, route_digests=tuple(route["digest"] for route in bindings))
        self.bindings = tuple(replace(route, digest=row["digest"]) for route, row in zip(source.bindings, bindings))
        inventory = {"kind": "LAB_NATIVE_REGRESSION_ONLY_NO_AUTHENTICATED_PROVIDER",
                     "generation": "test-generation", "actual_vz_uuid": source.identity.guest_uuid,
                     "bindings": deepcopy(bindings)}
        self.fixture = {"inventory": inventory, "inventory_digest": producer_digest(inventory),
                        "identity": asdict(self.identity), "bindings": bindings}
        self.path = source.directory / "fixture.json"

    def read(self):
        self.path.write_text(json.dumps(self.fixture))
        self.path.chmod(0o600)
        return restart.read_restart_fixture(self.path, owner_uid=os.geteuid())

    def test_original_component_inventory_round_trips(self):
        identity, bindings, digest = self.read()
        self.assertEqual(identity, self.identity)
        self.assertEqual(bindings, self.bindings)
        self.assertEqual(digest, self.fixture["inventory_digest"])

    def test_altered_binding_is_refused_even_if_python_compares_it_equal(self):
        route = self.fixture["bindings"][0]
        for field, replacement in (("file_path", "/wrong/backstore"), ("tpg", True)):
            with self.subTest(field=field):
                original = route[field]
                route[field] = replacement
                with self.assertRaisesRegex(ValueError, "retained inventory"):
                    self.read()
                route[field] = original

    def test_inventory_must_match_its_original_digest(self):
        self.fixture["inventory"]["generation"] += "-changed"
        with self.assertRaisesRegex(ValueError, "retained inventory"):
            self.read()

    def test_matching_copies_with_a_stale_route_digest_are_refused(self):
        inventory = self.fixture["inventory"]
        for bindings in (inventory["bindings"], self.fixture["bindings"]):
            bindings[-1]["file_path"] += ".other"
        self.fixture["inventory_digest"] = producer_digest(inventory)
        with self.assertRaisesRegex(ValueError, "retained inventory"):
            self.read()

    def test_guest_and_ordered_route_digests_must_match_the_owner(self):
        self.fixture["identity"]["guest_uuid"] = "ab" * 16
        with self.assertRaisesRegex(ValueError, "retained inventory"):
            self.read()
        self.fixture["identity"]["guest_uuid"] = self.identity.guest_uuid
        self.fixture["identity"]["route_digests"] = self.identity.route_digests[::-1]
        with self.assertRaisesRegex(ValueError, "retained inventory"):
            self.read()


if __name__ == "__main__":
    unittest.main()

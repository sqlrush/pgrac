"""Offline judge tests; these records are fixtures, not native run evidence."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import unittest

from k_vm_native_chain import evaluate, source_precheck


def sample():
    return {
        "version": 1, "writer_node": 2, "xid": "710", "heap_tag": "1663/5/900/0/0",
        "vm_tag": "1663/5/900/2/0", "index_locator": "1663/5/901",
        "published": {"all_visible": True, "all_frozen": True},
        "retained": {"all_visible": True, "all_frozen": True},
        "cleared": {"all_visible": False, "all_frozen": False},
        "before": {"vm_stats_available": "true", "vm_observed_tag_available": "false",
                   "vm_other_tag_observations": "0", "vm_x_acquisition_completed_count": "0",
                   "vm_remote_shared_source_count": "0", "vm_inter_node_transfer_count": "0",
                   "vm_all_visible_clear_count": "0"},
        "after": {"vm_stats_available": "true", "vm_observed_tag_available": "true",
                  "vm_observed_tag": "1663/5/900/2/0", "vm_other_tag_observations": "0",
                  "vm_x_acquisition_completed_count": "1", "vm_remote_shared_source_count": "1",
                  "vm_inter_node_transfer_count": "0", "vm_all_visible_clear_count": "1"},
        "wal": [
            {"start": "100", "end": "180", "xid": "710", "rm": "Heap", "type": "INSERT",
             "description": "off: 1, flags: 0x01",
             "block_ref": "blkref #0: rel 1663/5/900 fork main blk 0, blkref #1: rel 1663/5/900 fork vm blk 0"},
            {"start": "180", "end": "220", "xid": "710", "rm": "Btree", "type": "INSERT_LEAF",
             "description": "off: 1", "block_ref": "blkref #0: rel 1663/5/901 fork main blk 1"},
            {"start": "220", "end": "260", "xid": "710", "rm": "Transaction", "type": "COMMIT",
             "description": "", "block_ref": None}],
        "uncommitted_count": "0", "peers": [{"node": n, "rows": "42|7",
            "plan": "Index Scan using k_vm_native_pkey on k_vm_native"} for n in range(4)],
        "normal_stop": True,
    }


def ios_sample():
    evidence = sample()
    evidence["version"] = 2
    evidence["ios"] = [{"node": node, "stage": stage,
        "vm": {"all_visible": False, "all_frozen": False},
        "rows": "42" if stage == "committed" else "",
        "plan": [{"Plan": {"Node Type": "Index Only Scan",
            "Relation Name": "k_vm_native", "Index Name": "k_vm_native_pkey",
            "Index Cond": "(id = 42)", "Actual Loops": 1,
            "Actual Rows": 1 if stage == "committed" else 0, "Heap Fetches": 1}}]}
        for stage in ("uncommitted", "committed") for node in range(4)]
    return evidence


def natural_sample():
    e = ios_sample()
    e.update(version=3, heap_blocks=1, published_floor="4294968001",
             creators=[{"id": k, "ctid": f"(0,{k})", "xmin": str(702 + k),
                        "creator_xid": str(4294967998 + k)} for k in (1, 2)],
             before_vacuum={"all_visible": False, "all_frozen": False})
    for key in ("published", "retained"):
        e[key]["all_frozen"] = False
    published = []
    for node in range(4):
        scan = copy.deepcopy(e["ios"][4 + node])
        scan.update(stage="published", rows="1", vm=dict(e["published"]))
        scan["plan"][0]["Plan"].update({"Index Cond": "(id = 1)", "Heap Fetches": 0})
        published.append(scan)
    e["ios"] = published + e["ios"]
    return e


class NaturalPublicationJudge(unittest.TestCase):
    def test_nonempty_av_alone_and_independently_frozen_page(self):
        for frozen in (False, True):
            e = natural_sample()
            for view in [e["published"], e["retained"]] + [s["vm"] for s in e["ios"][:4]]:
                view["all_frozen"] = frozen
            result = evaluate(e)
            self.assertEqual(result["status"], "NATIVE_NONEMPTY_CHAIN_IOS_OBSERVED")
            self.assertEqual(result["ios_zero_heap_fetches"], 4)
            self.assertEqual(result["ios_heap_fallbacks"], 8)

    def test_full_xid_floor_must_strictly_pass_every_committed_creator(self):
        for floor in (None, "705", "4294968000", "18446744073709551615",
                      "18446744073709551616", "8589934593"):
            with self.subTest(floor=floor), self.assertRaises(ValueError):
                e = natural_sample()
                e["published_floor"] = floor
                evaluate(e)
        for key, value in (("before_vacuum", {"all_visible": True, "all_frozen": False}),
                           ("creators", [])):
            with self.subTest(key=key), self.assertRaises(ValueError):
                e = natural_sample()
                e[key] = value
                evaluate(e)

    def test_missing_or_multiple_heap_blocks_refuse(self):
        for blocks in (None, 0, 2, True):
            with self.subTest(blocks=blocks), self.assertRaises(ValueError):
                e = natural_sample()
                e["heap_blocks"] = blocks
                evaluate(e)

    def test_cli_accepts_valid_full_xid_epoch_carry(self):
        e = natural_sample()
        e["creators"][0].update(creator_xid="4294967295", xmin="4294967295")
        e["creators"][1].update(creator_xid="4294967299", xmin="3")
        e["published_floor"] = "4294967300"
        command = [sys.executable, "-B", str(Path(__file__).with_name("k_vm_native_chain.py"))]
        result = subprocess.run(command, input=json.dumps(e), text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(json.loads(result.stdout)["status"], "NATIVE_NONEMPTY_CHAIN_IOS_OBSERVED")

    def test_creators_are_distinct_rows_on_the_target_heap_page(self):
        for key, value in (("id", 1), ("id", True), ("ctid", "(1,2)"),
                           ("ctid", "(0,1)"), ("ctid", "(0,0)"), ("xmin", "705"),
                           ("creator_xid", None), ("creator_xid", "4294967298")):
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                e = natural_sample()
                e["creators"][1][key] = value
                evaluate(e)

    def test_zero_fetch_requires_live_exact_row_and_observed_published_bits(self):
        for node in range(4):
            for key, value in (("Heap Fetches", 1), ("Heap Fetches", False),
                               ("Actual Rows", 0), ("Actual Loops", 0), ("Index Cond", "(id = 42)")):
                with self.subTest(node=node, key=key), self.assertRaises(ValueError):
                    e = natural_sample()
                    e["ios"][node]["plan"][0]["Plan"][key] = value
                    evaluate(e)
            for key, value in (("rows", ""), ("stage", "committed"), ("vm", {}),
                               ("vm", {"all_visible": True, "all_frozen": True})):
                with self.subTest(node=node, key=key), self.assertRaises(ValueError):
                    e = natural_sample()
                    e["ios"][node][key] = value
                    evaluate(e)

    def test_observations_must_follow_publication_clear_then_commit(self):
        for left, right in ((0, 4), (3, 11), (7, 8)):
            with self.subTest(left=left, right=right), self.assertRaises(ValueError):
                e = natural_sample()
                scans = e["ios"]
                scans[left], scans[right] = scans[right], scans[left]
                evaluate(e)

    def test_positive_scan_cannot_replace_writer_clear_and_fallbacks(self):
        for field, value in (("wal", []), ("normal_stop", False), ("retained", {}),
                             ("ios", natural_sample()["ios"][1:])):
            with self.subTest(field=field), self.assertRaises(ValueError):
                e = natural_sample()
                e[field] = value
                evaluate(e)


class NativeIosFallbackJudge(unittest.TestCase):
    def reject(self, evidence):
        with self.assertRaises(ValueError):
            evaluate(evidence)

    def test_complete_ios_evidence_is_fallback_observation_only(self):
        result = evaluate(ios_sample())
        self.assertEqual(result["status"], "NATIVE_CHAIN_IOS_FALLBACK_OBSERVED")
        self.assertEqual(result["ios_heap_fallbacks"], 8)
        self.assertEqual(result["qualified_zero_heap_fetch"], "NOT_EXERCISED")

    def test_legacy_chain_has_no_ios_qualification(self):
        result = evaluate(sample())
        self.assertEqual(result["status"], "NATIVE_CHAIN_OBSERVED")
        self.assertNotIn("ios_heap_fallbacks", result)

    def test_missing_unknown_and_partial_ios_evidence_refuses(self):
        for value in (None, {}, [], ios_sample()["ios"][:-1]):
            e = ios_sample(); e["ios"] = value; self.reject(e)
        e = ios_sample(); del e["ios"]; self.reject(e)

    def test_duplicate_wrong_node_or_stage_refuses(self):
        for key, value in (("node", 1), ("node", True), ("node", "0"),
                           ("node", 4), ("stage", "before"), ("stage", "committed")):
            e = ios_sample(); e["ios"][0][key] = value; self.reject(e)
        e = ios_sample(); e["ios"].append(copy.deepcopy(e["ios"][0])); self.reject(e)

    def test_vm_clear_must_be_known_at_every_scan(self):
        for stage in range(8):
            for value in (None, {}, {"all_visible": True, "all_frozen": False},
                          {"all_visible": False, "all_frozen": True},
                          {"all_visible": "false", "all_frozen": False}):
                e = ios_sample(); e["ios"][stage]["vm"] = value; self.reject(e)

    def test_ios_has_exact_relation_index_condition_and_no_child_scan(self):
        for key, value in (("Node Type", "Index Scan"), ("Node Type", "Seq Scan"),
                           ("Relation Name", "k_vm_native_other"),
                           ("Index Name", "k_vm_native_other_pkey"),
                           ("Index Cond", "(id = 41)"),
                           ("Plans", [{"Node Type": "Seq Scan"}])):
            e = ios_sample(); e["ios"][0]["plan"][0]["Plan"][key] = value; self.reject(e)

    def test_actual_analyze_required_without_coercion_or_skipped_execution(self):
        for key in ("Actual Loops", "Actual Rows", "Heap Fetches"):
            for value in (None, True, "1", -1, 1.5):
                e = ios_sample(); e["ios"][0]["plan"][0]["Plan"][key] = value; self.reject(e)
            e = ios_sample(); del e["ios"][0]["plan"][0]["Plan"][key]; self.reject(e)
        for value in (0, 2):
            e = ios_sample(); e["ios"][0]["plan"][0]["Plan"]["Actual Loops"] = value; self.reject(e)
        for value in (None, [], {}, [{}, {}], [{"Plan": {}}]):
            e = ios_sample(); e["ios"][0]["plan"] = value; self.reject(e)

    def test_heap_fetch_and_visibility_are_checked_on_all_nodes(self):
        for ordinal in range(8):
            e = ios_sample(); e["ios"][ordinal]["plan"][0]["Plan"]["Heap Fetches"] = 0
            self.reject(e)
            e = ios_sample(); e["ios"][ordinal]["rows"] = "42" if ordinal < 4 else ""
            self.reject(e)
            e = ios_sample(); e["ios"][ordinal]["plan"][0]["Plan"]["Actual Rows"] = 1 if ordinal < 4 else 0
            self.reject(e)

    def test_ios_never_replaces_original_native_chain(self):
        for key, value in (("normal_stop", False), ("uncommitted_count", "1"), ("wal", [])):
            e = ios_sample(); e[key] = value; self.reject(e)
        e = ios_sample(); e["after"]["vm_x_acquisition_completed_count"] = "0"; self.reject(e)

    def test_cli_accepts_only_complete_new_evidence(self):
        command = [sys.executable, "-B", str(Path(__file__).with_name("k_vm_native_chain.py"))]
        e = ios_sample()
        r = subprocess.run(command, input=json.dumps(e), text=True, capture_output=True)
        self.assertEqual(r.returncode, 0)
        self.assertEqual(json.loads(r.stdout)["status"], "NATIVE_CHAIN_IOS_FALLBACK_OBSERVED")
        e["ios"].pop()
        r = subprocess.run(command, input=json.dumps(e), text=True, capture_output=True)
        self.assertEqual(r.returncode, 1)
        self.assertEqual(json.loads(r.stdout)["status"], "REFUSED")


class NativeChainJudge(unittest.TestCase):
    def reject(self, evidence):
        with self.assertRaises(ValueError):
            evaluate(evidence)

    def test_complete_literal_chain_is_observation_only(self):
        self.assertEqual(evaluate(sample())["status"], "NATIVE_CHAIN_OBSERVED")

    def test_commit_null_refs_never_replace_heap_or_index_refs(self):
        e = sample(); e["wal"][2]["block_ref"] = ""
        self.assertEqual(evaluate(e)["status"], "NATIVE_CHAIN_OBSERVED")
        for index in (0, 1):
            e = sample(); e["wal"][index]["block_ref"] = None; self.reject(e)
        e = sample(); del e["wal"][2]["block_ref"]; self.reject(e)
        e = sample(); e["wal"][2]["block_ref"] = "blkref #0: rel 1663/5/900 fork main blk 0"
        self.reject(e)

    def test_unknown_or_missing_vm_is_never_positive(self):
        for stage in ("published", "retained", "cleared"):
            for value in (None, {}, {"all_visible": "true", "all_frozen": True}):
                e = sample(); e[stage] = value; self.reject(e)

    def test_empty_publication_and_peer_old_one_are_required(self):
        for stage in ("published", "retained"):
            e = sample(); e[stage]["all_visible"] = False; self.reject(e)

    def test_clear_is_required_even_after_successful_commit(self):
        e = sample(); e["cleared"]["all_visible"] = True; self.reject(e)

    def test_cached_hits_and_joins_do_not_replace_native_completion(self):
        e = sample(); e["after"]["vm_x_acquisition_completed_count"] = "0"
        e["after"]["vm_cached_x_hit_count"] = "99"; e["after"]["vm_head_join_count"] = "99"
        self.reject(e)

    def test_local_completion_is_not_remote_transfer(self):
        e = sample(); e["after"]["vm_remote_shared_source_count"] = "0"; self.reject(e)

    def test_real_remote_x_completion_is_also_accepted(self):
        e = sample(); e["after"]["vm_remote_shared_source_count"] = "0"
        e["after"]["vm_inter_node_transfer_count"] = "1"
        self.assertEqual(evaluate(e)["status"], "NATIVE_CHAIN_OBSERVED")

    def test_wrong_tag_other_observations_or_counter_rollback_refuse(self):
        for key, value in (("vm_observed_tag", "1663/5/902/2/0"),
                           ("vm_other_tag_observations", "1"),
                           ("vm_all_visible_clear_count", "0"),
                           ("vm_x_acquisition_completed_count", "-1")):
            e = sample(); e["after"][key] = value; self.reject(e)

    def test_missing_or_noninteger_metrics_refuse(self):
        for key in ("vm_x_acquisition_completed_count", "vm_all_visible_clear_count"):
            e = sample(); del e["after"][key]; self.reject(e)
            e = sample(); e["after"][key] = True; self.reject(e)

    def test_heap_wal_requires_exact_heap_and_vm_blocks(self):
        for ref in ("blkref #0: rel 1663/5/900 fork main blk 0",
                    "blkref #0: rel 1663/5/900 fork main blk 0, blkref #1: rel 1663/5/902 fork vm blk 0",
                    "blkref #0: rel 1663/5/900 fork main blk 1, blkref #1: rel 1663/5/900 fork vm blk 0"):
            e = sample(); e["wal"][0]["block_ref"] = ref; self.reject(e)

    def test_heap_wal_must_record_all_visible_clear(self):
        for desc in ("off: 1, flags: 0x00", "", "flags: 0x02"):
            e = sample(); e["wal"][0]["description"] = desc; self.reject(e)

    def test_other_xid_or_index_wal_cannot_satisfy_chain(self):
        for index in range(3):
            e = sample(); e["wal"][index]["xid"] = "711"; self.reject(e)
        e = sample(); e["wal"][1]["block_ref"] = "blkref #0: rel 1663/5/902 fork main blk 1"; self.reject(e)

    def test_clear_wal_precedes_index_and_commit(self):
        for permutation in ((1, 0, 2), (0, 2, 1)):
            e = sample()
            for i, old in enumerate(permutation):
                e["wal"][old]["start"] = str(100 + i * 100)
                e["wal"][old]["end"] = str(180 + i * 100)
            self.reject(e)

    def test_duplicate_missing_overlapping_wal_refuses(self):
        for index in range(3):
            e = sample(); del e["wal"][index]; self.reject(e)
        e = sample(); e["wal"].append(copy.deepcopy(e["wal"][0])); self.reject(e)
        e = sample(); e["wal"][1]["start"] = "150"; self.reject(e)

    def test_uncommitted_visibility_and_all_four_index_results_are_checked(self):
        e = sample(); e["uncommitted_count"] = "1"; self.reject(e)
        for key, value in (("rows", "42|8"), ("plan", "Seq Scan on k_vm_native"), ("node", 2)):
            e = sample(); e["peers"][1][key] = value; self.reject(e)
        for plan in ("Bitmap Index Scan using k_vm_native_pkey on k_vm_native",
                     "Index Scan using k_vm_native_pkey on k_vm_native_other"):
            e = sample(); e["peers"][1]["plan"] = plan; self.reject(e)
        e = sample(); e["peers"].pop(); self.reject(e)

    def test_normal_stop_and_exact_input_domain_are_required(self):
        for key, value in (("normal_stop", False), ("normal_stop", "true"), ("version", 3),
                           ("writer_node", 0), ("heap_tag", "1663/5/900/0/1"),
                           ("vm_tag", "1663/5/900/0/0")):
            e = sample(); e[key] = value; self.reject(e)

    def test_source_census_uses_actual_k_functions(self):
        root = Path(__file__).resolve().parents[4]
        self.assertEqual(source_precheck(root)["status"], "SOURCE_ENTRIES_PRESENT")

    def test_cli_refuses_invalid_json_without_native_success(self):
        r = subprocess.run([sys.executable, "-B", str(Path(__file__).with_name("k_vm_native_chain.py"))],
                           input="{}", text=True, capture_output=True)
        self.assertEqual(r.returncode, 1)
        self.assertEqual(json.loads(r.stdout)["status"], "REFUSED")


if __name__ == "__main__":
    unittest.main(verbosity=2)

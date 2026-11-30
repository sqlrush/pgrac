#!/usr/bin/env python3
"""PGRAC: inventory CF call sites and preserve unrelated caller policies.

Author: SqlRush <sqlrush@gmail.com>
This source check complements executable owner/consumer tests. It does not
certify runtime progress, retirement, or error handling by itself.
"""

import argparse
import collections
import hashlib
import json
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parents[3]
API = r"cluster_cf_lock(?:_poll(?:_owned)?)?"
# Public source identities for existing caller boundaries, independent of lines.
EXPECTED_CALLS = [
    (
        'src/backend/cluster/cluster_control_root.c',
        'cluster_control_root_recovered_open_poll_v4', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_cold_recovery_startup.c',
        'cold_relmap_registry_current', 'cluster_cf_lock',
    ),
    (
        'src/backend/access/transam/xlog.c',
        'ClusterCheckpointV3Prepare', 'cluster_cf_lock',
    ),
    (
        'src/backend/access/transam/xlog.c',
        'ClusterStartupCheckpointPublish', 'cluster_cf_lock',
    ),
    (
        'src/backend/access/transam/xlog.c',
        'CreateCheckPoint', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_control_root.c',
        'acquire_clusterwide_cf', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_control_root.c',
        'cluster_control_root_config_poll', 'cluster_cf_lock_poll_owned',
    ),
    (
        'src/backend/cluster/cluster_control_root.c',
        'cluster_control_root_serving_poll_owner_wait', 'cluster_cf_lock_poll_owned',
    ),
    (
        'src/backend/cluster/cluster_control_root.c',
        'cluster_control_root_v3_terminal_history_blocked', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_control_root.c',
        'cluster_control_root_v3_validate_rejoin_terminal', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_control_root.c',
        'failure_v2_open_work', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_control_root.c',
        'failure_v2_self_open_read', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_control_root.c',
        'failure_v2_tail_read', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_control_root.c',
        'initializer_observe_locked', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_control_root.c',
        'read_canonical_version', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_control_root.c',
        'read_canonical_version', 'cluster_cf_lock_poll',
    ),
    (
        'src/backend/cluster/cluster_control_root.c',
        'read_retention_version', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_wal_inputs.c',
        'inputs_root', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_wal_state.c',
        'cluster_wal_state_update_own', 'cluster_cf_lock',
    ),
    (
        'src/backend/access/transam/clog.c',
        'CLOGPrepareForAllocation', 'cluster_cf_lock',
    ),
    (
        'src/backend/access/transam/xlogrecovery.c',
        'cluster_recovery_cold_native_files_publish', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_cold_recovery_startup.c',
        'cold_registry_capture', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_cold_recovery_startup.c',
        'cold_registry_recheck', 'cluster_cf_lock',
    ),
    (
        'src/backend/cluster/cluster_recovery_merge.c',
        'merge_claim_cf_enter', 'cluster_cf_lock',
    ),
    (
        'src/backend/utils/cache/relmapper.c',
        'CheckPointRelationMapControlV2', 'cluster_cf_lock',
    ),
    (
        'src/backend/utils/cache/relmapper.c',
        'cluster_read_relmap_from_control', 'cluster_cf_lock',
    ),
    (
        'src/backend/utils/cache/relmapper.c',
        'cluster_redo_relmap_from_control', 'cluster_cf_lock',
    ),
    (
        'src/backend/utils/cache/relmapper.c',
        'relmap_writer_cf_enter_v2', 'cluster_cf_lock',
    ),
]
UNCHANGED_CALLERS = {
    (
        'src/backend/cluster/cluster_control_root.c',
        'cluster_control_root_serving_poll_owner_wait',
    ): '32b4e345269730fb6c561099acc7c3f9543a488db8ed52ef4f6b2cb9e2a34e66',
    (
        'src/backend/cluster/cluster_control_root.c',
        'cluster_control_root_recovered_open_poll_v4',
    ): 'c015db4a4674e5089b598e24466b22cd8b19de6d9158fb1ab94245d4c0844e57',
    (
        'src/backend/cluster/cluster_cold_recovery_startup.c',
        'cold_relmap_registry_current',
    ): '1b9c2228161b57ead1a4d9af3cac4ae996704542207ac5d98710895a9d63fd3d',
    (
        'src/backend/access/transam/xlog.c',
        'CreateCheckPoint',
    ): '0ffde1dcc0237593eee5b3924df7703c2dbd4e3fca355fb9096375aec312dffb',
    (
        'src/backend/cluster/cluster_control_root.c',
        'acquire_clusterwide_cf',
    ): 'a0ce7543756f7fc01b957e633df0618262a9bff50bcaaebf5846c1e02b22e474',
    (
        'src/backend/cluster/cluster_control_root.c',
        'cluster_control_root_config_poll',
    ): '5ac586765e700c9f2bfe34183e9a3017c567b6a3b66e133667038fe8cbcb0f2b',
    (
        'src/backend/cluster/cluster_control_root.c',
        'cluster_control_root_v3_serving_poll',
    ): 'bc886355b77966859319688b28cf5653124c8066536b8bb47ceca6254b16b6fc',
    (
        'src/backend/cluster/cluster_control_root.c',
        'cluster_control_root_v3_terminal_history_blocked',
    ): '673b91537ea61b04e40177f746a953ad8a5e164ccf91ae077251b6f960b39853',
    (
        'src/backend/cluster/cluster_control_root.c',
        'cluster_control_root_v3_validate_rejoin_terminal',
    ): '40a382733b58509ce9bf32b1bc7dcf726aa8aaf0220e2df4374a2dd11c8269b1',
    (
        'src/backend/cluster/cluster_control_root.c',
        'failure_v2_open_work',
    ): '25e38b89068ce6422c55facab4d7f61595e614b67d7ccb1b7606a840102a0afe',
    (
        'src/backend/cluster/cluster_control_root.c',
        'failure_v2_self_open_read',
    ): 'c951e6750e004d431d71b19696a3aac527879b306a02a894f28e6e2fe8e3d944',
    (
        'src/backend/cluster/cluster_control_root.c',
        'failure_v2_tail_read',
    ): '6542033f4eccbffb44e608734875f7f74eb6ab419037d527ef611d93ba11b2ff',
    (
        'src/backend/cluster/cluster_control_root.c',
        'initializer_observe_locked',
    ): '3758d8d9e631c6aec0e3f1d8281b4696c06b1e78f5ee6f70b4384d59dc4fb75b',
    (
        'src/backend/cluster/cluster_control_root.c',
        'read_canonical_version',
    ): '622aec4b47e29d8ca90bb6b371ebeb907d44a3ae4c04938ee056878c3a6f5f71',
    (
        'src/backend/cluster/cluster_control_root.c',
        'read_retention_version',
    ): '7f41d7b70d642154ebdd8f984f00c6ecb9258da9d8e1c9fad858660df49739f3',
    (
        'src/backend/cluster/cluster_wal_inputs.c',
        'inputs_root',
    ): '56f431a87982ec0e39a6e19bcdec61e49de0e416a6056986bca0164a8aafa36e',
    (
        'src/backend/cluster/cluster_wal_state.c',
        'cluster_wal_state_update_own',
    ): '67589de19f88541f4f4928eeb16c067b1f46489d27a8aa4b045b315ddfa35b99',
}


def lexical_source(source):
    # Preserve offsets/lines and exclude braces or names inside comments/literals.
    pattern = r'/\*.*?\*/|//[^\n]*|"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\''
    return re.sub(pattern, lambda m: "".join("\n" if c == "\n" else " "
                                             for c in m.group()), source, flags=re.S)


def functions(source):
    code = lexical_source(source)
    result = []
    for match in re.finditer(r"^(\w+)\([^;{}]*\)\s*\{", code, re.M):
        start = code.index("{", match.start(), match.end())
        end, depth = start + 1, 1
        while depth and end < len(code):
            depth += (code[end] == "{") - (code[end] == "}")
            end += 1
        if depth:
            raise AssertionError("unterminated function " + match.group(1))
        result.append((match.group(1), start, end, match.start()))
    return code, result


def fingerprint(body):
    tokens = r'/\*.*?\*/|//[^\n]*|"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|\s+'
    normalized = re.sub(tokens, lambda m: m.group() if m.group()[0] in "\'\"" else "",
                        body, flags=re.S)
    return hashlib.sha256(normalized.encode()).hexdigest()


def inspect(root):
    calls, definitions, bodies = [], [], {}
    for path in sorted((root / "src/backend").rglob("*.c")):
        source = path.read_text()
        if not re.search(API + r"\s*\(", source):
            continue
        code, spans = functions(source)
        relative = path.relative_to(root).as_posix()
        for name, start, end, _ in spans:
            bodies[(relative, name)] = fingerprint(source[start:end])
        for match in re.finditer(r"\b(" + API + r")\s*\(", code):
            owner = next((f for f in spans if f[1] < match.start() < f[2]), None)
            if owner:
                calls.append((relative, owner[0], match.group(1)))
            elif any(f[3] == match.start() for f in spans):
                definitions.append((relative, match.group(1)))
            else:
                raise AssertionError("unclassified CF reference: " + relative)
    assert collections.Counter(calls) == collections.Counter(EXPECTED_CALLS), calls
    assert sorted(definitions) == [
        ("src/backend/cluster/cluster_cf_enqueue.c", name)
        for name in ("cluster_cf_lock", "cluster_cf_lock_poll", "cluster_cf_lock_poll_owned")
    ], definitions
    for boundary, expected in UNCHANGED_CALLERS.items():
        assert bodies.get(boundary) == expected, "caller policy changed: " + str(boundary)
    return {"direct_calls": calls, "definitions": definitions,
            "unchanged_caller_bodies": len(UNCHANGED_CALLERS),
            "runtime_policy_evidence": "test_cluster_cf_enqueue/test_cluster_checkpoint_native"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=pathlib.Path, default=ROOT)
    parser.add_argument("--report", type=pathlib.Path)
    args = parser.parse_args()
    result = inspect(args.source_root)
    if args.report:
        args.report.write_text(json.dumps(result, indent=2) + "\n")
    print(f"CF census PASS: {len(result['direct_calls'])} direct calls, "
          f"{len(result['definitions'])} API definitions, "
          + str(result["unchanged_caller_bodies"]) + " unchanged caller bodies")


if __name__ == "__main__":
    main()

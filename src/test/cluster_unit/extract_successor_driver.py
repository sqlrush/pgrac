"""Copy complete foreground driver and its private dependencies for the host fixture."""
import re
import sys
from pathlib import Path


def function(source, name):
    result = re.findall(r"^([^\n]+\n" + name + r"\([^;]*?\n\{.*?^\})$", source, re.S | re.M)
    if len(result) != 1:
        raise ValueError(f"expected one definition of {name}, got {len(result)}")
    return result[0]


def declaration(source, start, end):
    matches = re.findall(start + r".*?" + end, source, re.M | re.S)
    if len(matches) != 1:
        raise ValueError(f"cannot identify {end}")
    return matches[0]


gcs, buf = (Path(p).read_text() for p in sys.argv[1:])
for kind, name in (("enum", "ResourceXSourceSettlementStage"), ("struct", "ResourceXFirstFailureEvidence"),
                   ("struct", "GcsResourceXWaitDiagnostic")):
    print(declaration(gcs, f"^typedef {kind} {name} " + r"\{", f"^}} {name};"))

print(function(buf, "cluster_bufmgr_pcm_own_finish_x_to_s_downgrade"))
for name in ("n_assertion_candidate_exact", "n_predecessor_observe_exact", "n_retained_release_inflight_exact"):
    print(function(buf, "cluster_bufmgr_pcm_own_" + name))
for name in ("gcs_block_pcm_x_saturating_add_us", "gcs_block_wait_native_predecessor",
             "gcs_block_resource_x_fail_closed_current", "gcs_block_pcm_x_resource_x_remote_s_own_result",
             "gcs_block_resource_x_pre_mutation_domain", "gcs_block_resource_x_target_failure_domain",
             "gcs_block_resource_x_defer_unjoined_pass", "gcs_block_resource_x_peer_capability_conflict",
             "gcs_block_resource_x_peer_mismatch_exact",
             "gcs_block_resource_x_target_install_follow_stale_reobserve_ok",
             "gcs_block_resource_x_target_acquire_internal_trace_impl"):
    print(function(gcs, name))

"""Build the original semantic serving poll/credential functions for the physical ROOT fixture."""
import pathlib
import re
import sys

from extract_vacuum_mx_fixture import function


source = pathlib.Path(sys.argv[1]).read_text()
for tag in ("ClusterSemanticActivationUtilityMailboxShmem", "SemanticActivationUtilityMailboxState",
            "SemanticServingCut", "SemanticServingCompletion"):
    block, = re.findall(rf"^typedef (?:struct|enum) {tag} \{{[^}}]*\}} {tag};", source, re.M)
    print(block)

local, = re.findall(r"^static struct \{[^}]*\} semantic_serving;", source, re.M)
print(local)
print("static SemanticServingCompletion *SemanticServingReady;")
print("static ClusterSemanticActivationUtilityMailboxShmem *SemanticActivationUtilityMailbox;")
for name, result in (
    ("semantic_activation_bytes_are_zero", "bool"),
    ("semantic_serving_token_valid", "bool"),
    ("semantic_serving_ready", "bool"),
    ("cluster_semantic_recovery_open_input_v1", "bool"),
    ("cluster_semantic_recovery_open_lock_v1", "bool"),
    ("cluster_semantic_recovery_open_unlock_v1", "void"),
    ("semantic_serving_publish", "void"),
    ("semantic_serving_lmon_tick", "bool"),
):
    print(function(source, name, "static " + result))

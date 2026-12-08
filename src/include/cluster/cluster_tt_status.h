/*-------------------------------------------------------------------------
 *
 * cluster_tt_status.h
 *	  pgrac cluster Undo Transaction Table (TT) status foundation —
 *	  exact-key API for cross-node transaction status visibility.
 *
 *	  spec-3.1 Stage 3 starter foundation:provide bounded in-memory TT
 *	  status overlay keyed by exact identity {origin_node_id,
 *	  undo_segment_id, tt_slot_id, cluster_epoch, local_xid};lookup miss
 *	  returns CLUSTER_TT_STATUS_UNKNOWN with authoritative=false.
 *
 *	  spec-3.1 v1.0 FROZEN scope:
 *	    - foundation ONLY:no HeapTupleSatisfiesMVCC cluster path real
 *	      activation (spec-3.2);no snapshot cross-node (spec-3.3);no ITL
 *	      commit_scn persistent write (spec-3.4);no cross-node TT status
 *	      wire propagation (spec-3.2+)
 *	    - provisional `tt_slot_id` minted by D5 monotonic counter
 *	      (cluster_tt_local_slot_seq);incompatible with future real
 *	      undo-segment TT slot allocation (spec-3.4 must flush all before
 *	      switching)
 *	    - exact-key lookup only;raw TransactionId cluster lookup is NOT
 *	      provided (origin ambiguity is a correctness hazard;feature-069
 *	      AD-006 第五轮 hard guardrail)
 *	    - PG CLOG / TransactionIdDidCommit untouched (feature-069 lock;
 *	      L176 lesson)
 *
 *	  HC contracts in this header (HC180-HC183 4 NEW):
 *	    HC180 exact-key only — raw xid lookup is unsupported by design
 *	          (raw TransactionId has no origin in PG tuple headers;
 *	          spec-3.1 Q3 ★ A;L176)
 *	    HC181 miss fail-closed — lookup miss MUST return UNKNOWN with
 *	          authoritative=false;MUST NOT silent fallback to PG CLOG
 *	          (spec-3.1 Q4 ★ B;L176)
 *	    HC182 epoch fencing — cluster_epoch mismatch on lookup returns
 *	          UNKNOWN;flush_all on reconfig epoch bump (spec-2.39 D14
 *	          callsite pattern;L172 family)
 *	    HC183 ClusterTTStatusKey wire-stable — sizeof == 24 bytes,
 *	          explicit _reserved2 padding required (no implicit padding;
 *	          spec-3.1 v0.4 N9)
 *
 * Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * Spec: spec-3.1-cluster-xid-status-foundation.md
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_tt_status.h
 *
 * NOTES
 *	  pgrac-original file (Stage 3 starter,2026-05-22).  All types use the
 *	  ClusterTT prefix.  All exported functions use the cluster_tt_status_
 *	  prefix.  Companion overlay implementation lives in
 *	  src/backend/cluster/cluster_tt_status.c (D2);local install helper
 *	  with provisional tt_slot_id minting lives in
 *	  src/backend/cluster/cluster_tt_local.c (D5).
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_TT_STATUS_H
#define CLUSTER_TT_STATUS_H

#include "c.h"
#include "access/transam.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_scn.h" /* SCN */

/*
 * ClusterTTStatus -- cluster-aware transaction status enum.
 *
 * Distinct from PG TransactionIdStatus to keep PG-core API untouched
 * (feature-069 AD-006 第五轮 PG CLOG 原生不动).
 *
 * PGRAC (spec-3.5): SUBCOMMITTED = 5 added for SUBTRANS cross-node
 * visibility.  When a savepoint commits, origin emits SUBCOMMITTED +
 * parent_key to peers; remote reader lazy-follows parent_key to resolve
 * final visibility (bounded by cluster.subtrans_max_chain_depth).
 * Existing 0-4 values MUST NOT be reordered (HC183 + wire ABI lock).
 */
typedef enum ClusterTTStatus {
	CLUSTER_TT_STATUS_UNKNOWN = 0,
	CLUSTER_TT_STATUS_IN_PROGRESS = 1,
	CLUSTER_TT_STATUS_COMMITTED = 2,
	CLUSTER_TT_STATUS_ABORTED = 3,
	CLUSTER_TT_STATUS_CLEANED_OUT = 4,
	CLUSTER_TT_STATUS_SUBCOMMITTED = 5 /* spec-3.5 NEW */
} ClusterTTStatus;

/*
 * ClusterTTStatusKey -- exact identity for cluster transaction status.
 *
 * 24 bytes wire-stable (HC183).  Raw TransactionId alone is unsafe as a
 * cluster status key because PG tuple headers carry no origin (spec-3.1
 * Q3 ★ A;HC180).  Cluster visibility must reach the TT slot through
 * ITL / UBA / origin_node, then look up by this exact key.
 *
 * Field layout (must remain stable across pgrac versions in Stage 3+):
 *	  offset  0, 2B : origin_node_id (cluster.node_id of the node that
 *	                  allocated the TT slot)
 *	  offset  2, 2B : undo_segment_id (per-node undo segment id;
 *	                  spec-3.4 真激活 — spec-3.1 uses 0 placeholder)
 *	  offset  4, 4B : tt_slot_id (slot within undo segment TT;
 *	                  spec-3.1 D5 mints monotonic in-memory counter,
 *	                  incompatible with future real TT slot allocation)
 *	  offset  8, 4B : cluster_epoch (reconfig epoch at status mutation;
 *	                  HC182)
 *	  offset 12, 4B : local_xid (PG TransactionId,for diagnostics + tie
 *	                  to provisional install path;NOT a cluster identity
 *	                  component by itself — HC180)
 *	  offset 16, 4B : _reserved (zero on emit;future wrap/generation bits)
 *	  offset 20, 4B : _reserved2 (zero on emit;explicit padding per
 *	                  spec-3.1 v0.4 N9 — DO NOT rely on implicit padding)
 */
typedef struct ClusterTTStatusKey {
	uint16 origin_node_id;
	uint16 undo_segment_id;
	uint32 tt_slot_id;
	uint32 cluster_epoch;
	TransactionId local_xid;
	uint32 _reserved;
	uint32 _reserved2;
} ClusterTTStatusKey;

StaticAssertDecl(sizeof(ClusterTTStatusKey) == 24,
				 "ClusterTTStatusKey must be 24 bytes wire-stable; "
				 "spec-3.1 v0.4 N9 requires explicit _reserved2 padding "
				 "(no implicit)");

/*
 * ClusterTTStatusResult -- lookup result.
 *
 * authoritative=true  -> status came from overlay entry that passed
 *                        epoch/TTL/install checks.
 * authoritative=false -> miss/expired/stale/unknown.  Caller MUST NOT
 *                        treat status field as authoritative; MUST NOT
 *                        silent fallback to PG CLOG (HC181;L176).
 */
typedef struct ClusterTTStatusResult {
	ClusterTTStatus status;
	SCN commit_scn; /* valid for COMMITTED/CLEANED_OUT */
	uint32 status_epoch;
	bool authoritative;
	/*
	 * PGRAC (spec-3.5): parent_key + has_parent_key NEW for SUBCOMMITTED.
	 *
	 * If status == SUBCOMMITTED and has_parent_key == true, parent_key is
	 * the exact key of the parent (top-level or intermediate) transaction.
	 * Reader must recurse cluster_tt_status_lookup_exact(parent_key) to
	 * resolve final visibility (bounded by cluster.subtrans_max_chain_depth
	 * GUC default 32).  For status != SUBCOMMITTED, has_parent_key=false
	 * and parent_key MUST be zeroed.
	 */
	bool has_parent_key;
	ClusterTTStatusKey parent_key;
} ClusterTTStatusResult;

/*
 * Verdict for a current-DML updater full-key challenge against retained
 * current own-xid authority.  A miss or alias ambiguity is UNKNOWN, never a
 * raw-xid-derived mismatch.
 */
typedef enum ClusterTTCurrentKeyVerdict {
	CLUSTER_TT_CURRENT_KEY_MATCH = 0,
	CLUSTER_TT_CURRENT_KEY_MISMATCH,
	CLUSTER_TT_CURRENT_KEY_UNKNOWN
} ClusterTTCurrentKeyVerdict;

/*
 * ClusterVisibilityDecision -- 3-state visibility decision (spec-3.3 D5).
 *
 * MVCC visibility is fundamentally 3-state: yes / no / data not available.
 * Returning a bool collapses "unknown" into one of the two visible states
 * and produces silent-wrong behaviour -- a caller cannot distinguish "tuple
 * is invisible" from "we don't know if the tuple is visible because the
 * remote commit_scn hasn't been propagated yet". L180 NEW candidate
 * (visibility-decision-must-be-enum-not-bool) bans bool returns for any
 * cluster visibility decision helper.
 *
 * Mapping at the cluster path (heapam_visibility.c D10):
 *   VISIBLE   -> return true
 *   INVISIBLE -> return false
 *   UNKNOWN   -> ereport ERROR 53R97 (caller retries / aborts via PG
 *                standard machinery; no wait inside the visibility hot
 *                path -- L177).
 */
typedef enum ClusterVisibilityDecision {
	CLUSTER_VISIBILITY_VISIBLE = 0,
	CLUSTER_VISIBILITY_INVISIBLE = 1,
	CLUSTER_VISIBILITY_UNKNOWN = 2
} ClusterVisibilityDecision;

/*
 * R4 dormant-source TT dispatch.
 *
 * The legacy overlay operations remain available only behind the common
 * semantic-activation admission token.  Control-plane flush, shmem and
 * counter-reader APIs remain outside this operation domain.
 */
typedef enum ClusterTTStatusSourceOp {
	CLUSTER_TT_SOURCE_LOOKUP = 0,
	CLUSTER_TT_SOURCE_INSTALL_LOCAL = 1,
	CLUSTER_TT_SOURCE_INSTALL_SUBCOMMITTED = 2,
	CLUSTER_TT_SOURCE_DELETE_EXACT = 3,
	CLUSTER_TT_SOURCE_RESOLVE_PREPARED_COMMIT = 4,
	CLUSTER_TT_SOURCE_BUMP_SELF_CONSUMER_HIT = 5,
	CLUSTER_TT_SOURCE_BUMP_PARENT_CHAIN_FOLLOW = 6,
	CLUSTER_TT_SOURCE_LOOKUP_CURRENT_OWN_XID = 7,
	CLUSTER_TT_SOURCE_LOOKUP_CURRENT_OWN_XID_CANDIDATE = 8
} ClusterTTStatusSourceOp;

typedef struct ClusterTTStatusSourceRequest {
	const ClusterTTStatusKey *key;
	const ClusterTTStatusKey *parent_key;
	ClusterTTStatus status;
	SCN commit_scn;
	TransactionId xid;
} ClusterTTStatusSourceRequest;

typedef struct ClusterTTStatusSourceResult {
	bool bool_value;
	int int_value;
	ClusterTTStatusResult lookup;
	ClusterTTStatusKey current_key;
	ClusterTTCurrentKeyVerdict current_key_verdict;
} ClusterTTStatusSourceResult;

extern ClusterSemanticAdmissionResult
cluster_tt_status_source_dispatch(ClusterTTStatusSourceOp op,
								  const ClusterTTStatusSourceRequest *request,
								  ClusterTTStatusSourceResult *result);

/*
 * cluster_visibility_decide_by_scn -- spec-3.3 D5 inline helper.
 *
 * Decides cluster-side MVCC visibility from a remote commit_scn and the
 * snapshot's read_scn. Used by heapam_visibility.c D10 fork once an
 * authoritative TT status returns COMMITTED / CLEANED_OUT.
 *
 * Hard rules:
 *   - InvalidScn on either side -> UNKNOWN (NEVER short-circuit to
 *     INVISIBLE; L180 P0).
 *   - Compare via scn_time_cmp(), NEVER raw `<=` (R1 P0). SCN high bits
 *     carry node_id and would pollute time ordering on raw compare.
 *
 * Pure / no syscall / no wait (L177 hot path).
 */
static inline ClusterVisibilityDecision
cluster_visibility_decide_by_scn(SCN commit_scn, SCN read_scn)
{
	if (!SCN_VALID(commit_scn) || !SCN_VALID(read_scn))
		return CLUSTER_VISIBILITY_UNKNOWN;
	if (scn_time_cmp(commit_scn, read_scn) <= 0)
		return CLUSTER_VISIBILITY_VISIBLE;
	return CLUSTER_VISIBILITY_INVISIBLE;
}

/*
 * Public API.
 *
 * cluster_tt_status_lookup_exact:
 *	  exact-key lookup;returns true on hit (authoritative);false on miss
 *	  (result.status = UNKNOWN,authoritative=false).  Caller MUST honor
 *	  HC181 fail-closed semantics.
 *
 * cluster_tt_status_install_local:
 *	  D5 local install helper companion;writes overlay entry.
 *	  Returns true when the entry was installed, false when the overlay is
 *	  unavailable/full and the install was dropped fail-closed.
 *
 * cluster_tt_status_flush_all:
 *	  reconfig epoch bump hook;clears all overlay entries and bumps
 *	  generation;D7 callsite in cluster_reconfig.c (HC182).
 *
 * cluster_tt_status_generation:
 *	  monotonic generation counter (for debug/observability).
 *
 * cluster_tt_status_shmem_size / _shmem_init / _shmem_register:
 *	  shmem layout (D2).
 */
extern void cluster_tt_status_flush_all(uint32 new_epoch);

/*
 * cluster_tt_status_delete_exact (spec-3.4c D6):
 *	  Per-key delete companion of install_local.  Used by D5b clear UDF
 *	  to remove a single overlay entry without triggering a full
 *	  flush_all() blast radius.  Bumps evict_count if the entry was
 *	  present; silent no-op if missing.  Returns true if an entry was
 *	  actually deleted.  Spec-3.4c F4:  required so test-only clear does
 *	  not fake-clear via writing ABORTED (semantic conflict).
 */
/*
 * cluster_tt_status_flush_all_at_activation:
 *	  spec-3.4b D8 / Q4 HC (L191): code-enforced automatic flush wired
 *	  into postmaster shmem init after the overlay HTAB region is set up.
 *	  Guarantees no provisional spec-3.1/3.2/3.3/3.4a overlay entries
 *	  survive into the spec-3.4b real-allocator era.  reconfig epoch
 *	  flush remains as runtime fallback only.
 */
extern void cluster_tt_status_flush_all_at_activation(void);

extern uint64 cluster_tt_status_generation(void);

extern Size cluster_tt_status_shmem_size(void);
extern void cluster_tt_status_shmem_init(void);
extern void cluster_tt_status_shmem_register(void);

/*
 * cluster_tt_status_bump_self_consumer_hit -- internal counter bump used
 * ONLY by D5/D6 commit/abort hook in assert builds (USE_ASSERT_CHECKING)
 * to record the N7 self-consumer lookup.  Non-assert builds expose SQL
 * NULL for self_consumer_hit_count in pg_cluster_state.
 */
/*
 * Counter getters — exposed via pg_cluster_state "tt_status" category
 * (cluster_debug.c).  Always linked (return 0 in disabled-cluster
 * builds).
 */
extern uint64 cluster_tt_status_get_install_count(void);
extern uint64 cluster_tt_status_get_lookup_hit_count(void);

/* spec-3.14 D8 visibility fork counters. */
extern void cluster_vis_bump_vis_update_fork_count(void);
extern uint64 cluster_vis_get_vis_update_fork_count(void);
extern void cluster_vis_bump_vis_dirty_fork_count(void);
extern uint64 cluster_vis_get_vis_dirty_fork_count(void);
extern void cluster_vis_bump_vis_selftoast_fork_count(void);
extern uint64 cluster_vis_get_vis_selftoast_fork_count(void);
extern void cluster_vis_bump_vis_conflict_failclosed_count(void);
extern uint64 cluster_vis_get_vis_conflict_failclosed_count(void);
extern void cluster_vis_bump_prune_remote_keep_count(void);
extern uint64 cluster_vis_get_prune_remote_keep_count(void);
extern void cluster_vis_bump_vis_variant_unknown_failclosed_count(void);
extern uint64 cluster_vis_get_vis_variant_unknown_failclosed_count(void);

/* PGRAC: spec-7.1a D6 -- cross-node write-write chaining counters. */
extern void cluster_vis_bump_writer_chain_resolved_count(void);
extern uint64 cluster_vis_get_writer_chain_resolved_count(void);
extern void cluster_vis_bump_writer_chain_failclosed_count(void);
extern uint64 cluster_vis_get_writer_chain_failclosed_count(void);
extern void cluster_vis_bump_xmax_resolved_count(void);
extern uint64 cluster_vis_get_xmax_resolved_count(void);
extern void cluster_vis_bump_overlay_refresh_count(void);
extern uint64 cluster_vis_get_overlay_refresh_count(void);

/* Process-local diagnostic identifiers, never wire status or authority. */
#define CLUSTER_VIS_EVIDENCE_METRICS(X)                                                            \
	X(OVERLAY_TERMINAL, overlay_exact_terminal_hit)                                                \
	X(OVERLAY_LIVE, overlay_exact_in_progress_hit)                                                 \
	X(OVERLAY_MISS, overlay_miss)                                                                  \
	X(ORIGIN_ASK, origin_ask)                                                                      \
	X(ORIGIN_TERMINAL, origin_terminal)                                                            \
	X(ORIGIN_LIVE, origin_in_progress)                                                             \
	X(TRANSIENT_PENDING, transient_pending)                                                        \
	X(PREMATURE_EXIT, transient_pending_premature_exit)                                            \
	X(AUTHORITY_TIMEOUT, authority_deadline_expired)                                               \
	X(ROUTE_BYPASS, false_recycled_route_bypass)                                                   \
	X(DURABLE_ROUTE_GAP, durable_record_route_gap)                                                 \
	X(RECYCLED_TERMINAL, recycled_terminal_proven)                                                 \
	X(RECYCLED_UNPROVABLE, recycled_authority_unprovable)                                          \
	X(LOCK_XID_BREACH, lock_only_ref_xid_invariant_breach)                                         \
	X(IDENTITY_STALE, identity_stale)                                                              \
	X(FORMATION_STALE, formation_stale)                                                            \
	X(AUTHORITY_UNAVAILABLE, authority_unavailable)                                                \
	X(MALFORMED, malformed)                                                                        \
	X(HINT_FULL, hint_outbound_full_drop)                                                          \
	X(HINT_SEND_FAILED, hint_peer_send_failure)                                                    \
	X(HINT_INVALID, hint_receiver_invalid)                                                         \
	X(HINT_STALE, hint_receiver_stale_epoch)                                                       \
	X(ITL_FULL, itl_capacity_exhausted_after_terminal_census)                                      \
	X(ITL_DEADLINE_INIT, itl_capacity_deadline_init_count)                                         \
	X(ITL_DEADLINE_REFRESH, itl_capacity_deadline_refresh_violation)                               \
	X(ITL_SELECTED, itl_exact_blocker_selected)                                                    \
	X(ITL_WAIT_STARTED, itl_exact_tx_wait_started)                                                 \
	X(ITL_WAIT_TERMINAL, itl_exact_tx_wait_terminal)                                               \
	X(ITL_TIMEOUT, itl_capacity_wait_expired)                                                      \
	X(ITL_UNPROVABLE, itl_blocker_unprovable)                                                      \
	X(ITL_PROTECTED, itl_protected_history_capacity)                                               \
	X(ITL_HELD_OWNER, itl_wait_while_content_or_recycle_owner_held)                                \
	X(ITL_PEER_HELD, itl_cross_page_peer_content_held_during_wait)                                 \
	X(ITL_REQUALIFY, itl_fresh_requalify_count)                                                    \
	X(ITL_STALE, itl_fresh_requalify_stale_count)

typedef enum ClusterVisEvidenceMetric {
#define CLUSTER_VIS_EVIDENCE_ENUM(id, key) CLUSTER_VIS_METRIC_##id,
	CLUSTER_VIS_EVIDENCE_METRICS(CLUSTER_VIS_EVIDENCE_ENUM)
#undef CLUSTER_VIS_EVIDENCE_ENUM
		CLUSTER_VIS_METRIC_COUNT
} ClusterVisEvidenceMetric;

extern void cluster_vis_evidence_note(ClusterVisEvidenceMetric metric);
extern bool cluster_vis_evidence_snapshot(uint64 values[CLUSTER_VIS_METRIC_COUNT]);
extern void cluster_vis_bump_covers_scn_refuse_count(void);
extern uint64 cluster_vis_get_covers_scn_refuse_count(void);

/* spec-3.15 D9: 2PC counters. */
extern void cluster_vis_bump_twopc_prepare_records(void);
extern uint64 cluster_vis_get_twopc_prepare_records(void);
extern void cluster_vis_bump_twopc_prepare_undo_flushes(void);
extern uint64 cluster_vis_get_twopc_prepare_undo_flushes(void);
extern void cluster_vis_bump_twopc_postprepare_transfers(void);
extern uint64 cluster_vis_get_twopc_postprepare_transfers(void);
extern void cluster_vis_bump_twopc_prefinish_commits(void);
extern uint64 cluster_vis_get_twopc_prefinish_commits(void);
extern void cluster_vis_bump_twopc_prefinish_aborts(void);
extern uint64 cluster_vis_get_twopc_prefinish_aborts(void);
extern void cluster_vis_bump_twopc_recover_rebinds(void);
extern uint64 cluster_vis_get_twopc_recover_rebinds(void);

/* spec-3.16 D5: recovery counters. */
extern void cluster_vis_bump_recovery_undo_redo_applies(void);
extern uint64 cluster_vis_get_recovery_undo_redo_applies(void);
extern void cluster_vis_bump_recovery_undo_redo_skips(void);
extern uint64 cluster_vis_get_recovery_undo_redo_skips(void);
extern void cluster_vis_bump_recovery_2pc_standby_rebuilds(void);
extern uint64 cluster_vis_get_recovery_2pc_standby_rebuilds(void);
extern void cluster_vis_bump_recovery_overlay_rebuild_count(void);
extern uint64 cluster_vis_get_recovery_overlay_rebuild_count(void);

/* spec-4.5a D11: merged-recovery + remote-read counters. */
extern void cluster_vis_bump_merged_records_applied(void);
extern uint64 cluster_vis_get_merged_records_applied(void);
extern void cluster_vis_bump_merged_skipped_local(void);
extern uint64 cluster_vis_get_merged_skipped_local(void);
extern void cluster_vis_bump_merged_own_bound_skips(void);
extern uint64 cluster_vis_get_merged_own_bound_skips(void);
extern void cluster_vis_bump_remote_uba_resolved(void);
extern uint64 cluster_vis_get_remote_uba_resolved(void);
extern uint64 cluster_tt_status_get_lookup_miss_count(void);
extern uint64 cluster_tt_status_get_evict_count(void);
extern uint64 cluster_tt_status_get_flush_count(void);
extern uint64 cluster_tt_status_get_self_consumer_hit_count(void);
extern uint64 cluster_tt_status_get_evict_fail_count(void);

/*
 * PGRAC (spec-3.5): SUBCOMMITTED install + counter API.
 *
 * cluster_tt_status_install_subcommitted:
 *	  D2 NEW API for spec-3.5 SUBTRANS hook (eager emit on subcommit).
 *	  Installs CLUSTER_TT_STATUS_SUBCOMMITTED overlay entry with
 *	  child_key + parent_key + commit_scn=InvalidScn.  Caller MUST
 *	  ensure parent binding exists first (cluster_subtrans_ensure_parent_binding).
 *	  Returns true on install, false if overlay full / unavailable.
 */
/*
 * Counter getters for spec-3.5 SUBCOMMITTED path (always linked).
 */
extern uint64 cluster_tt_status_get_subcommitted_install_count(void);
extern uint64 cluster_tt_status_get_subcommitted_lookup_hit_count(void);
extern uint64 cluster_tt_status_get_parent_chain_follow_count(void);

#endif /* CLUSTER_TT_STATUS_H */

/*-------------------------------------------------------------------------
 *
 * cluster_runtime_visibility.c
 *	  pgrac spec-6.12 wave 6.12i (缺口 A) — D-i1 undo-block CF fetch
 *	  orchestration + the runtime live-authority gate wrapper.
 *
 *	  Active runtime has no materialized marker to admit the by-xid
 *	  durable-TT resolution of a recycled remote ITL slot, so the origin's
 *	  LMS co-samples a live authority triple {origin_epoch, live_hwm_lsn,
 *	  tt_generation} into the very undo-block reply that carries its TT
 *	  (spec-6.12 §2.11 "live authority source").  This file is the
 *	  requester-side consumer: it rides the spec-6.12b CR-server wire
 *	  (cluster_gcs_block_undo_tt_fetch_and_wait), caches the fetched
 *	  block + authority PAIR (L2 CR pool bytes + a per-backend authority
 *	  memo, Q-i5), and exposes the runtime covers() gate.
 *
 *	  The bytes and the authority are only ever served TOGETHER, exactly
 *	  as co-sampled: a cache hit returns the authority sampled with the
 *	  cached bytes, never a newer one — a scan over the bytes may only
 *	  claim the coverage window of ITS OWN sample, or a 0-match inside a
 *	  later window would be mistaken for proof (D-i2 condition (c)).
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_runtime_visibility.c
 *
 * NOTES
 *	  This is a pgrac-original file.  Compiled only in --enable-cluster
 *	  builds.  Every miss path returns false so the caller keeps the
 *	  pre-existing 53R97 fail-closed boundary (规则 8.A: this wave only
 *	  widens "resolve when provable", never "resolve when unprovable").
 *	  Spec: spec-6.12-crossnode-cache-fusion-perf-optimization.md (wave i)
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#ifdef USE_PGRAC_CLUSTER

#include "access/clog.h"
#include "access/htup_details.h"
#include "access/subtrans.h"
#include "access/transam.h"
#include "access/twophase.h"
#include "access/xlog.h"
#include "cluster/cluster_cr.h"
#include "cluster/cluster_cr_cache.h"
#include "cluster/cluster_cr_pool.h"
#include "cluster/cluster_cr_server.h"
#include "cluster/cluster_conf.h"
#include "cluster/cluster_cssd.h" /* cluster_cssd_get_peer_state (D3-3 Q9 serve-gate) */
#include "cluster/cluster_elog.h" /* cluster_node_id */
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_inject.h"
#include "cluster/cluster_mode.h" /* cluster_peer_mode_enabled (D3-2) */
#include "cluster/cluster_membership.h"
#include "cluster/cluster_multixact_current.h"
#include "cluster/cluster_reconfig.h"
#include "cluster/cluster_runtime_visibility.h"
#include "cluster/cluster_savepoint_reader.h"
#include "cluster/cluster_mx_history_record.h"
#include "cluster/cluster_r4_operation.h"
#include "cluster/cluster_recovery_merge.h"
#include "cluster/cluster_qvotec.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_sf_dep.h" /* peer HELLO D4-capability gate (D4-6) */
#include "cluster/cluster_terminal_ref_census.h"
#include "cluster/cluster_tt_durable.h"
#include "cluster/cluster_tt_local.h"
#include "cluster/cluster_tt_slot.h"
#include "cluster/cluster_tt_status.h"
#include "cluster/cluster_tx_identity_trace.h"
#include "cluster/cluster_tx_resolve.h"
#include "cluster/cluster_uba.h"
#include "cluster/cluster_undo_authority.h" /* dead-owner serve authority (D4-4) */
#include "cluster/cluster_undo_gcs.h"		/* cluster_undo_block_acquire_shared (D3-2) */
#include "cluster/cluster_undo_resid.h"		/* cluster_undo_resid_encode (D3-2) */
#include "cluster/cluster_undo_record.h"
#include "cluster/cluster_undo_record_api.h"
#include "cluster/cluster_undo_segment.h"
#include "cluster/cluster_undo_verdict.h" /* verdict taxonomy + entry (D3-3/D3-4) */
#include "cluster/cluster_undo_horizon.h" /* D5-8 read admission (spec-5.22e) */
#include "cluster/cluster_xid_stripe.h"
#include "cluster/storage/cluster_undo_block0_current.h"
#include "cluster/storage/cluster_undo_buf.h"
#include "miscadmin.h"
#include "portability/instr_time.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/procarray.h"
#include "utils/snapmgr.h"

#ifdef USE_ASSERT_CHECKING
void (*cluster_runtime_visibility_test_copy_hook)(const char *caller, TransactionId xid) = NULL;
#endif

static XidStatus
cluster_runtime_visibility_direct_xid_status(TransactionId xid)
{
	XLogRecPtr xid_lsn;

	return TransactionIdGetStatus(xid, &xid_lsn);
}

/* Ordinary visibility must not expose a recovered owner's physical slot
 * before the durable OPEN proof has been re-observed.  Startup itself owns
 * cold recovery and remains allowed to sample its private inputs. */
static bool
cluster_runtime_visibility_recovered_open_admitted(void)
{
	if (MyBackendType == B_STARTUP || !cluster_shared_config
		|| cluster_semantic_normal_start_state() != CLUSTER_NORMAL_START_EXISTING_OTHER)
		return true;
	return cluster_semantic_activation_recovered_open_current();
}

void
cluster_runtime_visibility_ensure_exit_hooks(void)
{
	cluster_undo_block0_current_ensure_exit_hooks();
}

/* The Stage-8 clean four-node formation legitimately keeps epoch zero.  A
 * fresh-ref pair at that epoch is usable only while the ordinary R4 TARGET
 * admission is exact-current; the token is held across the complete wire or
 * origin proof so a cutover cannot turn an epoch-zero syntax match into
 * authority.  The caller owns cluster_semantic_activation_leave(). */
bool
cluster_runtime_visibility_zero_epoch_pair_admission_enter(ClusterSemanticAdmissionToken *token)
{
	ClusterSemanticAdmissionResult result;

	if (token != NULL)
		memset(token, 0, sizeof(*token));
	if (token == NULL || cluster_conf_node_count() != 4 || !cluster_storage_mode_enabled()
		|| cluster_recmerge_window_active || cluster_epoch_get_current() != 0)
		return false;
	result = cluster_semantic_activation_enter(CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
											   CLUSTER_SEMANTIC_TARGET_SIDE, token);
	if (result != CLUSTER_SEMANTIC_ADMISSION_OK)
		return false;
	if (token->record_generation == 0 || token->formation_epoch != 0
		|| !cluster_semantic_activation_recheck(token)) {
		cluster_semantic_activation_leave(token);
		memset(token, 0, sizeof(*token));
		return false;
	}
	return true;
}

static bool
cluster_runtime_visibility_direct_xid_committed(TransactionId xid)
{
	return cluster_runtime_visibility_direct_xid_status(xid) == TRANSACTION_STATUS_COMMITTED;
}

typedef struct ClusterRuntimeSubtransSample {
	TransactionId xids[CLUSTER_R4_SUBTRANS_MAX_DEPTH];
	int count;
} ClusterRuntimeSubtransSample;

/*
 * Complete the native CLOG/pg_twophase/CLOG bracket for a live xid.  A
 * terminal second CLOG observation always wins over the prepared predicate;
 * callers still need an exact durable TT commit SCN before publishing a
 * COMMITTED result.
 */
static XidStatus
cluster_runtime_visibility_recheck_prepared(TransactionId xid, XidStatus first_status,
											bool *prepared_out)
{
	bool prepared;
	XidStatus second_status;

	Assert(prepared_out != NULL);
	*prepared_out = false;
	if (first_status != TRANSACTION_STATUS_IN_PROGRESS)
		return first_status;

	prepared = TwoPhaseTransactionIdIsPrepared(xid);
	second_status = cluster_runtime_visibility_direct_xid_status(xid);
	if (second_status == TRANSACTION_STATUS_IN_PROGRESS)
		*prepared_out = prepared;
	return second_status;
}

/*
 * Sample every immediate pg_subtrans edge, including the top->Invalid edge.
 * SubTransGetParent() owns native SLRU locking and ERROR behavior; deliberately
 * do not wrap it in PG_TRY, so physical I/O/corruption failures propagate.
 */
static bool
cluster_runtime_visibility_sample_subtrans(TransactionId child,
										   ClusterRuntimeSubtransSample *sample,
										   ClusterTxResolveReason *reason_out)
{
	TransactionId current = child;
	uint32 previous_distance = 0;
	int depth;

	Assert(sample != NULL);
	Assert(reason_out != NULL);
	memset(sample, 0, sizeof(*sample));

	for (depth = 0; depth < CLUSTER_R4_SUBTRANS_MAX_DEPTH; depth++) {
		TransactionId parent;
		uint32 parent_distance;

		if (TransactionIdPrecedes(current, TransactionXmin)) {
			*reason_out = CLUSTER_TX_RESOLVE_COVERAGE_GAP;
			return false;
		}

		parent = SubTransGetParent(current);
		sample->xids[depth] = current;
		sample->count = depth + 1;

		if (!TransactionIdIsValid(parent))
			return true;
		if (!TransactionIdIsNormal(parent)) {
			*reason_out = CLUSTER_TX_RESOLVE_COVERAGE_GAP;
			return false;
		}
		parent_distance = (uint32)(child - parent);
		if (parent_distance == 0 || parent_distance >= ((uint32)0x80000000U)
			|| parent_distance <= previous_distance) {
			*reason_out = CLUSTER_TX_RESOLVE_SUBTRANS_CYCLE;
			return false;
		}
		previous_distance = parent_distance;
		current = parent;
	}

	*reason_out = CLUSTER_TX_RESOLVE_SUBTRANS_DEPTH;
	return false;
}

static bool
cluster_runtime_visibility_recheck_subtrans(const ClusterRuntimeSubtransSample *sample,
											ClusterTxResolveReason *reason_out)
{
	int i;

	Assert(sample != NULL);
	Assert(reason_out != NULL);
	for (i = 0; i < sample->count; i++) {
		TransactionId expected_parent;
		TransactionId parent;

		if (TransactionIdPrecedes(sample->xids[i], TransactionXmin)) {
			*reason_out = CLUSTER_TX_RESOLVE_COVERAGE_GAP;
			return false;
		}
		parent = SubTransGetParent(sample->xids[i]);
		expected_parent = i + 1 < sample->count ? sample->xids[i + 1] : InvalidTransactionId;
		if (!TransactionIdEquals(parent, expected_parent)) {
			*reason_out = CLUSTER_TX_RESOLVE_SUBTRANS_CHANGED;
			return false;
		}
	}
	return true;
}

typedef struct ClusterRuntimeCandidateCleanup {
	ClusterUndoBlock0CurrentGuard *guard;
	bool active;
} ClusterRuntimeCandidateCleanup;

static void
cluster_runtime_visibility_candidate_cleanup(int code, Datum arg)
{
	ClusterRuntimeCandidateCleanup *cleanup
		= (ClusterRuntimeCandidateCleanup *)DatumGetPointer(arg);

	(void)code;
	if (cleanup != NULL && cleanup->active && cleanup->guard != NULL) {
		cluster_undo_block0_current_cancel(cleanup->guard);
		cleanup->active = false;
	}
}

static ClusterUndoBlock0CurrentStep
cluster_runtime_visibility_candidate_acquire_until(const ClusterUndoBlock0LogicalKey *logical,
												   const ClusterSemanticAdmissionToken *admission,
												   ClusterUndoBlock0CurrentGuard *guard,
												   ClusterRuntimeCandidateCleanup *cleanup,
												   ClusterUndoBlock0Result *failure,
												   TimestampTz deadline)
{
	ClusterUndoBlock0CurrentStep step;
	int timeout_ms = 0;

	if (deadline != 0) {
		TimestampTz now = GetCurrentTimestamp();
		TimestampTz remaining_us;

		if (now >= deadline) {
			cluster_vis_evidence_note(CLUSTER_VIS_METRIC_AUTHORITY_TIMEOUT);
			return CLUSTER_UNDO_BLOCK0_CURRENT_FAILED;
		}
		remaining_us = deadline - now;
		timeout_ms
			= remaining_us / 1000 >= INT_MAX ? INT_MAX : (int)Max((remaining_us + 999) / 1000, 1);
	}

	step = cluster_undo_block0_current_acquire_begin_admitted(
		logical, CLUSTER_UNDO_BLOCK0_SCUR, timeout_ms, admission, guard, failure);
	if (cleanup != NULL
		&& (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING
			|| step == CLUSTER_UNDO_BLOCK0_CURRENT_HELD))
		cleanup->active = true;
	while (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING) {
		cluster_vis_evidence_note(CLUSTER_VIS_METRIC_TRANSIENT_PENDING);
		CHECK_FOR_INTERRUPTS();
		if (deadline != 0 && GetCurrentTimestamp() >= deadline) {
			cluster_vis_evidence_note(CLUSTER_VIS_METRIC_AUTHORITY_TIMEOUT);
			cluster_undo_block0_current_cancel(guard);
			if (cleanup != NULL)
				cleanup->active = false;
			return CLUSTER_UNDO_BLOCK0_CURRENT_FAILED;
		}
		step = cluster_undo_block0_current_acquire_poll(guard, failure);
		if (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING
			&& !cluster_undo_block0_current_wait_reply(
				guard, CLUSTER_UNDO_BLOCK0_WAIT_RUNTIME_VIS_ACQUIRE))
			pg_usleep(1000L);
	}
	if (step != CLUSTER_UNDO_BLOCK0_CURRENT_HELD && cleanup != NULL && cleanup->active) {
		cluster_undo_block0_current_cancel(guard);
		cleanup->active = false;
	}
	/* A synchronous candidate must never leak an unfinished observation. */
	if (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING) {
		cluster_vis_evidence_note(CLUSTER_VIS_METRIC_PREMATURE_EXIT);
		Assert(false);
	}
	return step;
}

static ClusterUndoBlock0CurrentStep
cluster_runtime_visibility_candidate_acquire(const ClusterUndoBlock0LogicalKey *logical,
											 const ClusterSemanticAdmissionToken *admission,
											 ClusterUndoBlock0CurrentGuard *guard,
											 ClusterRuntimeCandidateCleanup *cleanup,
											 ClusterUndoBlock0Result *failure)
{
	return cluster_runtime_visibility_candidate_acquire_until(logical, admission, guard, cleanup,
															  failure, 0);
}

static ClusterUndoBlock0CurrentStep
cluster_runtime_visibility_candidate_release_until(ClusterUndoBlock0CurrentGuard *guard,
												   ClusterUndoBlock0Result *failure,
												   TimestampTz deadline)
{
	ClusterUndoBlock0CurrentStep step;

	step = cluster_undo_block0_current_release_begin(guard, failure);
	while (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING) {
		cluster_vis_evidence_note(CLUSTER_VIS_METRIC_TRANSIENT_PENDING);
		CHECK_FOR_INTERRUPTS();
		if (deadline != 0 && GetCurrentTimestamp() >= deadline) {
			cluster_vis_evidence_note(CLUSTER_VIS_METRIC_AUTHORITY_TIMEOUT);
			cluster_undo_block0_current_cancel(guard);
			return CLUSTER_UNDO_BLOCK0_CURRENT_FAILED;
		}
		step = cluster_undo_block0_current_release_poll(guard, failure);
		if (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING
			&& !cluster_undo_block0_current_wait_reply(
				guard, CLUSTER_UNDO_BLOCK0_WAIT_RUNTIME_VIS_RELEASE))
			pg_usleep(1000L);
	}
	if (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING) {
		cluster_vis_evidence_note(CLUSTER_VIS_METRIC_PREMATURE_EXIT);
		Assert(false);
	}
	return step;
}

static ClusterUndoBlock0CurrentStep
cluster_runtime_visibility_candidate_release(ClusterUndoBlock0CurrentGuard *guard,
											 ClusterUndoBlock0Result *failure)
{
	return cluster_runtime_visibility_candidate_release_until(guard, failure, 0);
}

static bool
cluster_runtime_visibility_candidate_root_matches(const ClusterUndoBlock0ResolvedRoot *left,
												  const ClusterUndoBlock0ResolvedRoot *right)
{
	return left != NULL && right != NULL && left->intent == right->intent
		   && left->root_id == right->root_id && left->root_generation == right->root_generation;
}

static bool
cluster_runtime_visibility_slot_is_preabort(const TTSlot *slot)
{
	return slot->status == TT_SLOT_ABORTED && slot->flags == TT_FLAGS_RESERVED
		   && slot->commit_scn == InvalidScn && UBA_is_invalid(slot->first_undo_block);
}

static ClusterTxOutcome
cluster_runtime_visibility_candidate_decide(const ClusterTxLocator *locator,
											ClusterTxResolveMode mode, const TTSlot *exact_slot,
											TransactionId *top_xid_out,
											ClusterTxProofKind *proof_kind_out, SCN *commit_scn_out,
											ClusterTxResolveReason *reason_out,
											ClusterRuntimeVisibilityCanonicalDiagnostic *diagnostic,
											bool *current_commit_gap_out)
{
	XidStatus native_status;
	TransactionId top_xid = locator->xid;
	ClusterTxProofKind proof_kind = CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG;
	SCN commit_scn = InvalidScn;
	bool prepared = false;
	bool direct_committed;

	*current_commit_gap_out = false;
	if (diagnostic != NULL) {
		diagnostic->locator_xid = locator->xid;
		diagnostic->locator_wrap = locator->tt_wrap;
		diagnostic->slot_status = exact_slot->status;
		diagnostic->slot_xid = exact_slot->xid;
		diagnostic->slot_wrap = exact_slot->wrap;
		diagnostic->slot_commit_scn = exact_slot->commit_scn;
	}
	if (exact_slot->status > TT_SLOT_RECYCLABLE) {
		if (diagnostic != NULL)
			diagnostic->first_failure = CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_SLOT_DOMAIN;
		*reason_out = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
		return CLUSTER_TX_UNKNOWN;
	}
	if (exact_slot->xid != locator->xid || exact_slot->wrap != locator->tt_wrap) {
		if (diagnostic != NULL)
			diagnostic->first_failure = CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_SLOT_IDENTITY;
		*reason_out = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
		return CLUSTER_TX_UNKNOWN;
	}

	native_status = cluster_runtime_visibility_direct_xid_status(locator->xid);
	direct_committed = native_status == TRANSACTION_STATUS_COMMITTED;
	if (diagnostic != NULL) {
		diagnostic->native_sampled = true;
		diagnostic->native_status = native_status;
	}
	if (native_status == TRANSACTION_STATUS_SUB_COMMITTED) {
		ClusterRuntimeSubtransSample subtrans;

		if (!cluster_runtime_visibility_sample_subtrans(locator->xid, &subtrans, reason_out))
			return CLUSTER_TX_UNKNOWN;
		top_xid = subtrans.xids[subtrans.count - 1];
		native_status = cluster_runtime_visibility_direct_xid_status(top_xid);
		native_status
			= cluster_runtime_visibility_recheck_prepared(top_xid, native_status, &prepared);
		if (diagnostic != NULL) {
			diagnostic->prepared_sampled = true;
			diagnostic->prepared = prepared;
			diagnostic->native_status = native_status;
		}
		if (!cluster_runtime_visibility_recheck_subtrans(&subtrans, reason_out))
			return CLUSTER_TX_UNKNOWN;
		proof_kind = CLUSTER_TX_PROOF_ORIGIN_SUBTRANS_TOP;
		if (native_status == TRANSACTION_STATUS_COMMITTED) {
			*reason_out = exact_slot->status == TT_SLOT_ABORTED
							  ? CLUSTER_TX_RESOLVE_AUTHORITY_CONFLICT
							  : CLUSTER_TX_RESOLVE_COVERAGE_GAP;
			return CLUSTER_TX_UNKNOWN;
		}
	} else if (native_status == TRANSACTION_STATUS_IN_PROGRESS) {
		native_status
			= cluster_runtime_visibility_recheck_prepared(locator->xid, native_status, &prepared);
		if (diagnostic != NULL) {
			diagnostic->prepared_sampled = true;
			diagnostic->prepared = prepared;
			diagnostic->native_status = native_status;
		}
		if (prepared)
			proof_kind = CLUSTER_TX_PROOF_ORIGIN_TWOPHASE;
	}

	if (native_status == TRANSACTION_STATUS_ABORTED) {
		if (exact_slot->status == TT_SLOT_COMMITTED) {
			*reason_out = CLUSTER_TX_RESOLVE_AUTHORITY_CONFLICT;
			return CLUSTER_TX_UNKNOWN;
		}
		*top_xid_out = top_xid;
		*proof_kind_out = proof_kind;
		*commit_scn_out = InvalidScn;
		return CLUSTER_TX_ABORTED;
	}
	if (native_status == TRANSACTION_STATUS_COMMITTED) {
		if (exact_slot->status == TT_SLOT_ABORTED) {
			*reason_out = CLUSTER_TX_RESOLVE_AUTHORITY_CONFLICT;
			return CLUSTER_TX_UNKNOWN;
		}
		if (exact_slot->status != TT_SLOT_COMMITTED || !SCN_VALID(exact_slot->commit_scn)) {
			*reason_out = CLUSTER_TX_RESOLVE_COVERAGE_GAP;
			*current_commit_gap_out = direct_committed;
			return CLUSTER_TX_UNKNOWN;
		}
		commit_scn = exact_slot->commit_scn;
		*top_xid_out = top_xid;
		*proof_kind_out = proof_kind;
		*commit_scn_out = commit_scn;
		return CLUSTER_TX_COMMITTED;
	}
	if (native_status == TRANSACTION_STATUS_IN_PROGRESS) {
		if (prepared
			&& (exact_slot->status == TT_SLOT_ACTIVE || exact_slot->status == TT_SLOT_ABORTED)) {
			*top_xid_out = top_xid;
			*proof_kind_out = proof_kind;
			*commit_scn_out = InvalidScn;
			return CLUSTER_TX_PREPARED;
		}
		if (!prepared && mode == CLUSTER_TX_RESOLVE_VISIBILITY
			&& (exact_slot->status == TT_SLOT_ACTIVE
				|| (exact_slot->status == TT_SLOT_COMMITTED
					&& SCN_VALID(exact_slot->commit_scn))
				|| cluster_runtime_visibility_slot_is_preabort(exact_slot))) {
			*top_xid_out = top_xid;
			*proof_kind_out = proof_kind;
			*commit_scn_out = InvalidScn;
			return CLUSTER_TX_IN_PROGRESS;
		}
	}

	if (diagnostic != NULL)
		diagnostic->first_failure = CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_NATIVE_OUTCOME;
	*reason_out = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	return CLUSTER_TX_UNKNOWN;
}

/* Finite read-only observations of the actual private copies. No lookup,
 * mutation or publication uses these fields. write_stderr cannot PG ERROR
 * while the caller owns a guard. A truncated trace cannot prove a matrix cell. */
static void
cluster_runtime_visibility_canonical_trace(
	const char *phase, const char *caller, uint32 segment_id, const ClusterTxLocator *locator,
	uint16 slot_offset, const ClusterUndoBlock0ResolvedRoot *root,
	const ClusterUndoBlock0Generation *generation, const TTSlot *slot,
	const ClusterRuntimeVisibilityCanonicalDiagnostic *diagnostic, ClusterTxOutcome outcome)
{
	static unsigned count;

	if (!cluster_trace_tx_identity || count > 256)
		return;
	if (count++ == 256) {
		write_stderr("TX_CANONICAL phase=LIMIT pid=%d authoritative=0 evidence_complete=0\n",
					 MyProcPid);
		return;
	}
	write_stderr("TX_CANONICAL phase=%s caller=%s pid=%d origin=%d "
				 "xid=%u segment=%u slot=%u wrap=%u generation_known=%d generation=%u "
				 "root=" UINT64_FORMAT " root_generation=" UINT64_FORMAT " "
				 "tt_xid=%u tt_wrap=%u tt_status=%u tt_flags=%u tt_scn=" UINT64_FORMAT " "
				 "undo_invalid=%d native_known=%d native_status=%u outcome=%d authoritative=0\n",
				 phase, caller, MyProcPid, cluster_node_id, locator->xid, segment_id, slot_offset,
				 locator->tt_wrap, generation != NULL && generation->known,
				 generation != NULL ? generation->value : 0, root != NULL ? root->root_id : 0,
				 root != NULL ? root->root_generation : 0, slot->xid, slot->wrap, slot->status,
				 slot->flags, (uint64)slot->commit_scn, UBA_is_invalid(slot->first_undo_block),
				 diagnostic != NULL && diagnostic->native_sampled,
				 diagnostic != NULL ? diagnostic->native_status : 0, outcome);
}

/* A private ACTIVE copy can precede the native COMMITTED observation.  Copy
 * once more under the same guard and generation; only a complete terminal
 * successor can close that gap.  The caller still owns every final fence.
 */
static ClusterTxOutcome
cluster_runtime_visibility_candidate_decide_current(
	const char *caller, uint32 segment_id, const ClusterTxLocator *locator,
	ClusterTxResolveMode mode, uint16 slot_offset, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, const ClusterUndoBlock0Generation *generation,
	TTSlot *exact_slot, TransactionId *top_xid_out, ClusterTxProofKind *proof_kind_out,
	SCN *commit_scn_out, ClusterTxResolveReason *reason_out,
	ClusterRuntimeVisibilityCanonicalDiagnostic *diagnostic)
{
	ClusterUndoBlock0Generation observed = { false, 0 };
	ClusterTxResolveReason reason;
	ClusterTxOutcome outcome;
	ClusterTxProofKind proof_kind = CLUSTER_TX_PROOF_NONE;
	TransactionId top_xid = InvalidTransactionId;
	SCN commit_scn = InvalidScn;
	PGAlignedBlock block0;
	TTSlot successor;
	bool current_commit_gap = false;
	ClusterRuntimeVisibilityCanonicalDiagnostic local_diagnostic = { 0 };

	if (diagnostic == NULL && cluster_trace_tx_identity)
		diagnostic = &local_diagnostic;
	cluster_runtime_visibility_canonical_trace("COPY", caller, segment_id, locator, slot_offset,
											   root, generation, exact_slot, NULL,
											   CLUSTER_TX_UNKNOWN);
	/* All callers have copied the original slot but have not yet sampled
	 * native status. This test seam changes scheduling only. */
	if (exact_slot->status == TT_SLOT_ACTIVE) {
#ifdef USE_ASSERT_CHECKING
		if (cluster_runtime_visibility_test_copy_hook != NULL)
			cluster_runtime_visibility_test_copy_hook(caller, locator->xid);
#endif
		CLUSTER_INJECTION_PAUSE("cluster-tx-canonical-copy");
	}
	outcome = cluster_runtime_visibility_candidate_decide(
		locator, mode, exact_slot, top_xid_out, proof_kind_out, commit_scn_out, reason_out,
		diagnostic, &current_commit_gap);
	cluster_runtime_visibility_canonical_trace("NATIVE", caller, segment_id, locator, slot_offset,
											   root, generation, exact_slot, diagnostic, outcome);
	if (outcome != CLUSTER_TX_UNKNOWN || *reason_out != CLUSTER_TX_RESOLVE_COVERAGE_GAP
		|| exact_slot->status != TT_SLOT_ACTIVE || exact_slot->commit_scn != InvalidScn
		|| !current_commit_gap)
		return outcome;

	if (guard == NULL || root == NULL || generation == NULL || !generation->known
		|| generation->value == UINT32_MAX || slot_offset >= TT_SLOTS_PER_SEGMENT
		|| cluster_undo_block0_current_sample_generation(guard, root, &observed)
			   != CLUSTER_UNDO_BLOCK0_OK
		|| !observed.known || observed.value != generation->value
		|| cluster_undo_block0_current_copy_resident(guard, root, generation, block0.data)
			   != CLUSTER_UNDO_BLOCK0_OK)
		return CLUSTER_TX_UNKNOWN;

	successor = ((const UndoSegmentHeaderData *)block0.data)->tt_slots[slot_offset];
	cluster_runtime_visibility_canonical_trace("RECOPY", caller, segment_id, locator, slot_offset,
											   root, generation, &successor, diagnostic,
											   CLUSTER_TX_UNKNOWN);
	reason = *reason_out;
	outcome = cluster_runtime_visibility_candidate_decide(locator, mode, &successor, &top_xid,
														  &proof_kind, &commit_scn, &reason,
														  diagnostic, &current_commit_gap);
	cluster_runtime_visibility_canonical_trace("DECIDE", caller, segment_id, locator, slot_offset,
											   root, generation, &successor, diagnostic, outcome);
	if (outcome != CLUSTER_TX_COMMITTED) {
		if (outcome == CLUSTER_TX_UNKNOWN)
			*reason_out = reason;
		return CLUSTER_TX_UNKNOWN;
	}
	*exact_slot = successor;
	*top_xid_out = top_xid;
	*proof_kind_out = proof_kind;
	*commit_scn_out = commit_scn;
	return outcome;
}

static bool
cluster_runtime_visibility_admission_current(ClusterTxResolveMode mode,
											 const ClusterSemanticAdmissionToken *admission)
{
	if (mode == CLUSTER_TX_RESOLVE_VISIBILITY)
		return cluster_semantic_activation_recheck(admission);
	if (mode == CLUSTER_TX_RESOLVE_TERMINAL_CENSUS)
		return cluster_semantic_activation_recheck_r4_terminal_census(admission);
	return false;
}

static bool
cluster_runtime_visibility_resolve_root_admitted(ClusterTxResolveMode mode,
												 const ClusterSemanticAdmissionToken *admission,
												 ClusterUndoPathIntent intent,
												 uint32 owner_instance, uint32 segment_id,
												 ClusterUndoBlock0ResolvedRoot *out)
{
	if (mode == CLUSTER_TX_RESOLVE_VISIBILITY)
		return cluster_semantic_activation_resolve_shared_undo_root(
			admission, intent, owner_instance, segment_id, out);
	if (mode == CLUSTER_TX_RESOLVE_TERMINAL_CENSUS)
		return cluster_semantic_activation_resolve_shared_undo_root_r4_terminal_census(
			admission, intent, owner_instance, segment_id, out);
	return false;
}

static bool
cluster_runtime_visibility_current_owner_shape_valid(TransactionId xid,
													 const ClusterTTSlotCurrentOwner *owner)
{
	if (owner == NULL || cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES
		|| !TransactionIdIsNormal(xid) || owner->xid != xid || owner->segment_id == 0
		|| owner->segment_id > UINT16_MAX || owner->slot_offset >= TT_SLOTS_PER_SEGMENT
		|| owner->wrap == TT_WRAP_INVALID || owner->reserved8[0] != 0 || owner->reserved8[1] != 0
		|| owner->reserved8[2] != 0)
		return false;
	switch ((ClusterTTSlotAllocStatus)owner->status) {
	case CTS_ACTIVE:
	case CTS_ABORTED:
		return owner->commit_scn == InvalidScn;
	case CTS_COMMITTED:
		return SCN_VALID(owner->commit_scn);
	case CTS_FREE:
		break;
	}
	return false;
}

static bool
cluster_runtime_visibility_current_owner_slot_matches(const ClusterTTSlotCurrentOwner *owner,
													  const TTSlot *slot, ClusterTxOutcome outcome,
													  SCN commit_scn)
{
	if (owner == NULL || slot == NULL || slot->xid != owner->xid || slot->wrap != owner->wrap)
		return false;
	switch ((ClusterTTSlotAllocStatus)owner->status) {
	case CTS_ACTIVE:
		return outcome == CLUSTER_TX_IN_PROGRESS
			   && (slot->status == TT_SLOT_ACTIVE
				   || (slot->status == TT_SLOT_COMMITTED && SCN_VALID(slot->commit_scn))
				   || cluster_runtime_visibility_slot_is_preabort(slot))
			   && commit_scn == InvalidScn;
	case CTS_COMMITTED:
		return outcome == CLUSTER_TX_COMMITTED && slot->status == TT_SLOT_COMMITTED
			   && SCN_VALID(commit_scn) && commit_scn == slot->commit_scn
			   && commit_scn == owner->commit_scn;
	case CTS_ABORTED:
		return outcome == CLUSTER_TX_ABORTED && slot->status == TT_SLOT_ABORTED
			   && commit_scn == InvalidScn;
	case CTS_FREE:
		break;
	}
	return false;
}

static bool
cluster_runtime_visibility_physical_locator_shape_valid(const ClusterTTSlotPhysicalLocator *locator)
{
	return locator != NULL && cluster_node_id >= 0 && cluster_node_id < CLUSTER_MAX_NODES
		   && locator->segment_id > 0 && locator->segment_id <= UINT16_MAX
		   && TransactionIdIsNormal(locator->xid) && locator->slot_offset < TT_SLOTS_PER_SEGMENT
		   && locator->wrap != TT_WRAP_INVALID && locator->reserved32 == 0;
}

static bool
cluster_runtime_visibility_physical_locator_owner_matches(
	const ClusterTTSlotPhysicalLocator *locator, const ClusterTTSlotCurrentOwner *owner)
{
	return locator != NULL && owner != NULL && locator->segment_id == owner->segment_id
		   && locator->xid == owner->xid && locator->slot_offset == owner->slot_offset
		   && locator->wrap == owner->wrap
		   && cluster_runtime_visibility_current_owner_shape_valid(locator->xid, owner);
}

static bool
cluster_runtime_visibility_physical_locator_slot_matches(
	const ClusterTTSlotPhysicalLocator *locator, const TTSlot *slot, ClusterTxOutcome outcome,
	SCN commit_scn)
{
	if (locator == NULL || slot == NULL || slot->xid != locator->xid || slot->wrap != locator->wrap)
		return false;
	switch (outcome) {
	case CLUSTER_TX_IN_PROGRESS:
		return commit_scn == InvalidScn
			   && (slot->status == TT_SLOT_ACTIVE
				   || (slot->status == TT_SLOT_COMMITTED && SCN_VALID(slot->commit_scn))
				   || cluster_runtime_visibility_slot_is_preabort(slot));
	case CLUSTER_TX_COMMITTED:
		return slot->status == TT_SLOT_COMMITTED && SCN_VALID(commit_scn)
			   && commit_scn == slot->commit_scn;
	case CLUSTER_TX_ABORTED:
		return slot->status == TT_SLOT_ABORTED && commit_scn == InvalidScn;
	case CLUSTER_TX_UNKNOWN:
	case CLUSTER_TX_PREPARED:
		break;
	}
	return false;
}

static ClusterTxOutcome cluster_runtime_visibility_terminal_lookup(
	TransactionId xid, uint16 wrap, uint32 segment_id, uint32 generation, uint16 slot_offset,
	const ClusterUndoBlock0ResolvedRoot *root, const TTSlot *exact_slot, TransactionId *top_xid_out,
	ClusterTxProofKind *proof_kind_out, SCN *commit_scn_out,
	ClusterRuntimeVisibilityCanonicalDiagnostic *diagnostic);
static void cluster_runtime_visibility_terminal_publish_physical(
	const ClusterTTSlotPhysicalLocator *locator, uint32 generation,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxOutcome outcome,
	ClusterTxProofKind proof_kind, TransactionId top_xid, SCN commit_scn);
static bool cluster_runtime_visibility_tt_identity_matches_live(
	const ClusterTTSlotCurrentOwner *owner, const ClusterUndoBlock0Generation *generation,
	const ClusterUndoBlock0ResolvedRoot *root, const ClusterSemanticAdmissionToken *admission,
	FullTransactionId persisted_original);

bool
cluster_runtime_visibility_physical_locator_sample_held(
	const ClusterTTSlotPhysicalLocator *locator, const ClusterSemanticAdmissionToken *admission,
	ClusterUndoBlock0CurrentGuard *guard, const ClusterUndoBlock0ResolvedRoot *root,
	ClusterTTStatusKey *key_out, ClusterTTStatusResult *result_out, bool *ctrc_physical_active_out,
	bool *precommit_retry_out)
{
	ClusterUndoBlock0Generation generation = { false, 0 };
	ClusterUndoBlock0Generation final_generation = { false, 0 };
	ClusterUndoBlock0ResolvedRoot final_root;
	ClusterTTSlotCurrentOwner current_owner;
	ClusterTTSlotCurrentOwner final_owner;
	ClusterTTSlotCurrentOwner physical_owner = {0};
	ClusterTxLocator tx_locator;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	ClusterTxOutcome outcome;
	ClusterTxProofKind proof_kind = CLUSTER_TX_PROOF_NONE;
	TransactionId top_xid = InvalidTransactionId;
	SCN commit_scn = InvalidScn;
	PGAlignedBlock block0;
	TTSlot exact_slot;
	FullTransactionId persisted_original = InvalidFullTransactionId;
	uint32 current_segment;
	uint32 final_current_segment;
	uint64 epoch;
	bool current_allocator_exact;
	bool current_owner_found = false;
	bool final_owner_found = false;

	if (key_out != NULL)
		memset(key_out, 0, sizeof(*key_out));
	if (result_out != NULL) {
		memset(result_out, 0, sizeof(*result_out));
		result_out->status = CLUSTER_TT_STATUS_UNKNOWN;
		result_out->commit_scn = InvalidScn;
	}
	if (ctrc_physical_active_out != NULL)
		*ctrc_physical_active_out = false;
	if (precommit_retry_out != NULL)
		*precommit_retry_out = false;
	memset(&final_root, 0, sizeof(final_root));
	memset(&current_owner, 0, sizeof(current_owner));
	memset(&final_owner, 0, sizeof(final_owner));
	memset(&tx_locator, 0, sizeof(tx_locator));
	if (key_out == NULL || result_out == NULL || admission == NULL || guard == NULL || root == NULL
		|| root->intent != CLUSTER_UNDO_PATH_RUNTIME_SHARED
		|| !cluster_runtime_visibility_physical_locator_shape_valid(locator)
		|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY, admission))
		return false;
	epoch = cluster_epoch_get_current();
	if (epoch > UINT32_MAX || admission->formation_epoch != epoch)
		return false;

	/* The allocator is a locator/reuse corroborator only.  An old physical
	 * segment is admissible when the allocator has stably rolled elsewhere;
	 * if this is the current segment, its exact owner must still match. */
	current_segment = cluster_tt_slot_current_segment(cluster_node_id);
	if (current_segment == 0)
		return false;
	current_allocator_exact = current_segment == locator->segment_id;
	if (current_allocator_exact) {
		current_owner_found
			= cluster_tt_slot_current_owner_by_xid(cluster_node_id, locator->xid, &current_owner);
		if (current_owner_found
			&& !cluster_runtime_visibility_physical_locator_owner_matches(locator, &current_owner))
			return false;
	}

	if (cluster_undo_block0_current_sample_generation(guard, root, &generation)
			!= CLUSTER_UNDO_BLOCK0_OK
		|| !generation.known || generation.value == UINT32_MAX
		|| cluster_undo_block0_current_copy_resident(guard, root, &generation, block0.data)
			   != CLUSTER_UNDO_BLOCK0_OK)
		return false;
	if (!cluster_vis_tt_block_slot_read(block0.data, locator->segment_id,
			(uint8)((uint32)cluster_node_id + 1), generation.value, locator->slot_offset,
			&exact_slot, &persisted_original))
		return false;
	physical_owner.segment_id = locator->segment_id;
	physical_owner.xid = locator->xid;
	physical_owner.slot_offset = locator->slot_offset;
	physical_owner.wrap = locator->wrap;
	if (!cluster_runtime_visibility_tt_identity_matches_live(&physical_owner, &generation,
			root, admission, persisted_original))
		return false;
	tx_locator.xid = locator->xid;
	tx_locator.tt_wrap = locator->wrap;
	outcome = cluster_runtime_visibility_terminal_lookup(
		locator->xid, locator->wrap, locator->segment_id, generation.value, locator->slot_offset,
		root, &exact_slot, &top_xid, &proof_kind, &commit_scn, NULL);
	if (outcome == CLUSTER_TX_UNKNOWN)
		outcome = cluster_runtime_visibility_candidate_decide_current(
			"physical", locator->segment_id, &tx_locator, CLUSTER_TX_RESOLVE_VISIBILITY,
			locator->slot_offset, guard, root, &generation, &exact_slot, &top_xid, &proof_kind,
			&commit_scn, &reason, NULL);
	if (outcome == CLUSTER_TX_UNKNOWN || outcome == CLUSTER_TX_PREPARED || top_xid != locator->xid
		|| !cluster_tx_outcome_proof_is_valid(outcome, proof_kind)
		|| !cluster_runtime_visibility_physical_locator_slot_matches(locator, &exact_slot, outcome,
																	 commit_scn)
		|| (current_allocator_exact
			&& ((outcome == CLUSTER_TX_IN_PROGRESS && !current_owner_found)
				|| (current_owner_found
					&& !cluster_runtime_visibility_current_owner_slot_matches(
						&current_owner, &exact_slot, outcome, commit_scn))))
		|| cluster_undo_block0_current_sample_generation(guard, root, &final_generation)
			   != CLUSTER_UNDO_BLOCK0_OK
		|| !final_generation.known || final_generation.value != generation.value)
		return false;

	final_current_segment = cluster_tt_slot_current_segment(cluster_node_id);
	if (final_current_segment != current_segment)
		return false;
	if (current_allocator_exact) {
		final_owner_found
			= cluster_tt_slot_current_owner_by_xid(cluster_node_id, locator->xid, &final_owner);
		if (final_owner_found != current_owner_found
			|| (current_owner_found
				&& memcmp(&final_owner, &current_owner, sizeof(final_owner)) != 0))
			return false;
	}
	if (!cluster_runtime_visibility_resolve_root_admitted(
			CLUSTER_TX_RESOLVE_VISIBILITY, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
			(uint32)cluster_node_id + 1, locator->segment_id, &final_root)
		|| !cluster_runtime_visibility_candidate_root_matches(root, &final_root)
		|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY, admission))
		return false;

	cluster_runtime_visibility_terminal_publish_physical(locator, generation.value, root, outcome,
														 proof_kind, top_xid, commit_scn);
	key_out->origin_node_id = (uint16)cluster_node_id;
	key_out->undo_segment_id = (uint16)locator->segment_id;
	key_out->tt_slot_id = cluster_tt_slot_offset_to_id(locator->slot_offset);
	key_out->cluster_epoch = (uint32)epoch;
	key_out->local_xid = locator->xid;
	result_out->status_epoch = (uint32)epoch;
	result_out->authoritative = true;
	switch (outcome) {
	case CLUSTER_TX_IN_PROGRESS:
		result_out->status = CLUSTER_TT_STATUS_IN_PROGRESS;
		break;
	case CLUSTER_TX_COMMITTED:
		result_out->status = CLUSTER_TT_STATUS_COMMITTED;
		result_out->commit_scn = commit_scn;
		break;
	case CLUSTER_TX_ABORTED:
		result_out->status = CLUSTER_TT_STATUS_ABORTED;
		break;
	case CLUSTER_TX_UNKNOWN:
	case CLUSTER_TX_PREPARED:
		return false;
	}
	if (ctrc_physical_active_out != NULL)
		*ctrc_physical_active_out
			= exact_slot.xid == locator->xid && exact_slot.wrap == locator->wrap
			  && exact_slot.status == TT_SLOT_ACTIVE && exact_slot.commit_scn == InvalidScn;
	if (precommit_retry_out != NULL)
		*precommit_retry_out = outcome == CLUSTER_TX_IN_PROGRESS
							   && exact_slot.status == TT_SLOT_COMMITTED
							   && SCN_VALID(exact_slot.commit_scn);
	return true;
}

static bool
cluster_runtime_visibility_current_owner_from_local_binding(
	TransactionId xid, const ClusterCanonicalTxnBinding *binding, ClusterTTSlotCurrentOwner *owner)
{
	if (binding == NULL || owner == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES || binding->segment_id == 0
		|| binding->segment_id > UINT16_MAX || binding->segment_generation == UINT32_MAX
		|| binding->xid != xid || binding->slot_offset >= TT_SLOTS_PER_SEGMENT
		|| binding->slot_wrap == TT_WRAP_INVALID
		|| binding->origin_instance != (uint8)((uint32)cluster_node_id + 1)
		|| binding->publish_state != CLUSTER_CANONICAL_TXN_PUBLISHED || binding->reserved16 != 0
		|| XLogRecPtrIsInvalid(binding->active_lsn))
		return false;

	memset(owner, 0, sizeof(*owner));
	owner->segment_id = binding->segment_id;
	owner->xid = binding->xid;
	owner->commit_scn = InvalidScn;
	owner->slot_offset = binding->slot_offset;
	owner->wrap = binding->slot_wrap;
	owner->status = CTS_ACTIVE;
	return true;
}

static bool
cluster_runtime_visibility_current_owner_recheck(TransactionId xid,
												 const ClusterTTSlotCurrentOwner *expected_owner,
												 const ClusterCanonicalTxnBinding *expected_binding)
{
	ClusterTTSlotCurrentOwner final_owner;

	memset(&final_owner, 0, sizeof(final_owner));
	if (expected_binding != NULL) {
		ClusterCanonicalTxnBinding final_binding;

		memset(&final_binding, 0, sizeof(final_binding));
		if (!cluster_tt_local_get_published_binding(xid, &final_binding)
			|| final_binding.segment_id != expected_binding->segment_id
			|| final_binding.segment_generation != expected_binding->segment_generation
			|| final_binding.xid != expected_binding->xid
			|| final_binding.slot_offset != expected_binding->slot_offset
			|| final_binding.slot_wrap != expected_binding->slot_wrap
			|| final_binding.origin_instance != expected_binding->origin_instance
			|| final_binding.publish_state != expected_binding->publish_state
			|| final_binding.reserved16 != expected_binding->reserved16
			|| final_binding.active_lsn != expected_binding->active_lsn
			|| !cluster_runtime_visibility_current_owner_from_local_binding(xid, &final_binding,
																			&final_owner))
			return false;
	} else if (!cluster_tt_slot_current_owner_by_xid(cluster_node_id, xid, &final_owner))
		return false;

	return memcmp(&final_owner, expected_owner, sizeof(final_owner)) == 0;
}

static bool
cluster_runtime_visibility_current_owner_sample_held_internal(
	TransactionId xid, const ClusterTTSlotCurrentOwner *expected_owner,
	const ClusterCanonicalTxnBinding *expected_binding,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTTStatusKey *key_out,
	ClusterTTStatusResult *result_out, bool *ctrc_physical_active_out)
{
	ClusterUndoBlock0Generation generation;
	ClusterUndoBlock0Generation final_generation;
	ClusterUndoBlock0ResolvedRoot final_root;
	ClusterTxLocator locator;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	ClusterTxOutcome outcome;
	ClusterTxProofKind proof_kind = CLUSTER_TX_PROOF_NONE;
	TransactionId top_xid = InvalidTransactionId;
	SCN commit_scn = InvalidScn;
	PGAlignedBlock block0;
	TTSlot exact_slot;
	FullTransactionId persisted_original = InvalidFullTransactionId;
	uint64 epoch;

	if (key_out != NULL)
		memset(key_out, 0, sizeof(*key_out));
	if (result_out != NULL) {
		memset(result_out, 0, sizeof(*result_out));
		result_out->status = CLUSTER_TT_STATUS_UNKNOWN;
		result_out->commit_scn = InvalidScn;
	}
	if (ctrc_physical_active_out != NULL)
		*ctrc_physical_active_out = false;
	memset(&generation, 0, sizeof(generation));
	memset(&final_generation, 0, sizeof(final_generation));
	memset(&final_root, 0, sizeof(final_root));
	memset(&locator, 0, sizeof(locator));
	if (key_out == NULL || result_out == NULL || admission == NULL || guard == NULL || root == NULL
		|| root->intent != CLUSTER_UNDO_PATH_RUNTIME_SHARED
		|| !cluster_runtime_visibility_current_owner_shape_valid(xid, expected_owner)
		|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY, admission))
		return false;
	epoch = cluster_epoch_get_current();
	if (epoch > UINT32_MAX || admission->formation_epoch != epoch)
		return false;
	if (cluster_undo_block0_current_sample_generation(guard, root, &generation)
			!= CLUSTER_UNDO_BLOCK0_OK
		|| !generation.known || generation.value == UINT32_MAX
		|| (expected_binding != NULL && generation.value != expected_binding->segment_generation)
		|| cluster_undo_block0_current_copy_resident(guard, root, &generation, block0.data)
			   != CLUSTER_UNDO_BLOCK0_OK)
		return false;
	if (!cluster_vis_tt_block_slot_read(block0.data, expected_owner->segment_id,
			(uint8)((uint32)cluster_node_id + 1), generation.value, expected_owner->slot_offset,
			&exact_slot, &persisted_original)
		|| !cluster_runtime_visibility_tt_identity_matches_live(expected_owner, &generation,
			root, admission, persisted_original))
		return false;
	locator.xid = xid;
	locator.tt_wrap = expected_owner->wrap;
	outcome = cluster_runtime_visibility_candidate_decide_current(
		"owner", expected_owner->segment_id, &locator, CLUSTER_TX_RESOLVE_VISIBILITY,
		expected_owner->slot_offset, guard, root, &generation, &exact_slot, &top_xid, &proof_kind,
		&commit_scn, &reason, NULL);
	if (outcome == CLUSTER_TX_UNKNOWN || outcome == CLUSTER_TX_PREPARED || top_xid != xid
		|| !cluster_tx_outcome_proof_is_valid(outcome, proof_kind)
		|| !cluster_runtime_visibility_current_owner_slot_matches(expected_owner, &exact_slot,
																  outcome, commit_scn)
		|| cluster_undo_block0_current_sample_generation(guard, root, &final_generation)
			   != CLUSTER_UNDO_BLOCK0_OK
		|| !final_generation.known || final_generation.value != generation.value
		|| !cluster_runtime_visibility_current_owner_recheck(xid, expected_owner, expected_binding)
		|| !cluster_runtime_visibility_resolve_root_admitted(
			CLUSTER_TX_RESOLVE_VISIBILITY, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
			(uint32)cluster_node_id + 1, expected_owner->segment_id, &final_root)
		|| !cluster_runtime_visibility_candidate_root_matches(root, &final_root)
		|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY, admission))
		return false;

	key_out->origin_node_id = (uint16)cluster_node_id;
	key_out->undo_segment_id = (uint16)expected_owner->segment_id;
	key_out->tt_slot_id = cluster_tt_slot_offset_to_id(expected_owner->slot_offset);
	key_out->cluster_epoch = (uint32)epoch;
	key_out->local_xid = xid;
	result_out->status_epoch = (uint32)epoch;
	result_out->authoritative = true;
	switch (outcome) {
	case CLUSTER_TX_IN_PROGRESS:
		result_out->status = CLUSTER_TT_STATUS_IN_PROGRESS;
		break;
	case CLUSTER_TX_COMMITTED:
		result_out->status = CLUSTER_TT_STATUS_COMMITTED;
		result_out->commit_scn = commit_scn;
		break;
	case CLUSTER_TX_ABORTED:
		result_out->status = CLUSTER_TT_STATUS_ABORTED;
		break;
	case CLUSTER_TX_UNKNOWN:
	case CLUSTER_TX_PREPARED:
		return false;
	}
	if (ctrc_physical_active_out != NULL)
		*ctrc_physical_active_out = exact_slot.xid == xid && exact_slot.wrap == expected_owner->wrap
									&& exact_slot.status == TT_SLOT_ACTIVE
									&& exact_slot.commit_scn == InvalidScn;
	return true;
}

bool
cluster_runtime_visibility_current_owner_sample_held(
	TransactionId xid, const ClusterTTSlotCurrentOwner *expected_owner,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTTStatusKey *key_out,
	ClusterTTStatusResult *result_out, bool *ctrc_physical_active_out)
{
	return cluster_runtime_visibility_current_owner_sample_held_internal(
		xid, expected_owner, NULL, admission, guard, root, key_out, result_out,
		ctrc_physical_active_out);
}

static bool
cluster_runtime_visibility_ctrc_key_fill(const ClusterTTSlotCurrentOwner *owner,
										 const ClusterUndoBlock0Generation *generation,
										 const ClusterUndoBlock0ResolvedRoot *root,
										 const ClusterSemanticAdmissionToken *admission,
										 ClusterCtrcTxnKeyV1 *key)
{
	uint64 epoch;
	uint64 boot_incarnation;
	uint64 system_identifier;

	if (owner == NULL || generation == NULL || root == NULL || admission == NULL || key == NULL
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_CTRC_MAX_PARTICIPANTS
		|| !generation->known || generation->value == UINT32_MAX
		|| admission->record_generation == 0 || root->root_id == 0 || root->root_generation == 0)
		return false;
	epoch = cluster_epoch_get_current();
	boot_incarnation = cluster_qvotec_get_self_incarnation();
	system_identifier = GetSystemIdentifier();
	if (epoch > UINT32_MAX || boot_incarnation == 0 || system_identifier == 0
		|| admission->formation_epoch != epoch)
		return false;

	memset(key, 0, sizeof(*key));
	key->format_version = CLUSTER_CTRC_FORMAT_VERSION;
	key->owner_instance = (uint8)((uint32)cluster_node_id + 1);
	key->origin_node_id = (uint16)cluster_node_id;
	key->segment_id = owner->segment_id;
	key->segment_generation = generation->value;
	key->slot_offset = owner->slot_offset;
	key->slot_wrap = owner->wrap;
	key->xid = owner->xid;
	key->cluster_epoch = (uint32)epoch;
	key->system_identifier = system_identifier;
	key->origin_boot_incarnation = boot_incarnation;
	key->formation_epoch = admission->formation_epoch;
	key->admission_record_generation = admission->record_generation;
	key->root_descriptor_incarnation = root->root_generation;
	key->root_id = root->root_id;
	key->root_generation = root->root_generation;
	return true;
}

/* The held status readers must not discard a TT40 identity conflict before
 * their native/memo lookup. Live sources are optional corroboration only;
 * no source, companion or grant is created here. The caller retains SCUR
 * and performs its original final generation/owner/ROOT/admission checks. */
static bool
cluster_runtime_visibility_tt_identity_matches_live(
	const ClusterTTSlotCurrentOwner *owner, const ClusterUndoBlock0Generation *generation,
	const ClusterUndoBlock0ResolvedRoot *root, const ClusterSemanticAdmissionToken *admission,
	FullTransactionId persisted_original)
{
	ClusterCtrcTxnKeyV1 key;
	FullTransactionId origin = InvalidFullTransactionId;
	FullTransactionId retained = InvalidFullTransactionId;
	bool origin_found;
	bool retained_found;

	/* TT32 has no persistent FullXid; preserve its existing status contract. */
	if (!FullTransactionIdIsValid(persisted_original))
		return true;
	if (!FullTransactionIdIsNormal(persisted_original)
		|| U64FromFullTransactionId(persisted_original) == UINT64_MAX
		|| XidFromFullTransactionId(persisted_original) != owner->xid
		|| !cluster_runtime_visibility_ctrc_key_fill(owner, generation, root, admission, &key))
		return false;
	origin_found = cluster_ctrc_origin_original_full_xid_shared(&key, &origin);
	retained_found = cluster_tt_slot_origin_identity_read(&key, &retained);
	return (!origin_found || FullTransactionIdEquals(origin, persisted_original))
		   && (!retained_found || FullTransactionIdEquals(retained, persisted_original))
		   && cluster_qvotec_get_self_incarnation() == key.origin_boot_incarnation;
}

/* Identity is sampled before the caller's original final generation/root/
 * admission checks, while its canonical guard remains held. Persisted TT40
 * conflicts refuse the attempt; absent optional live sources do not. */
static bool
cluster_runtime_visibility_origin_original_full_xid(
	ClusterTxResolution *candidate, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0ResolvedRoot *root, bool operation_aware,
	FullTransactionId persisted_original)
{
	ClusterTTSlotCurrentOwner owner = {0};
	ClusterUndoBlock0Generation generation = {false, 0};
	ClusterCtrcTxnKeyV1 key;
	FullTransactionId original = InvalidFullTransactionId;
	FullTransactionId retained = InvalidFullTransactionId;
	bool persisted = FullTransactionIdIsValid(persisted_original);
	bool origin_found;
	bool retained_found = false;

	if (candidate != NULL) {
		candidate->local_original_full_xid = InvalidFullTransactionId;
	}

	/* Optional local observation only. Its absence must not change the
	 * transaction verdict or invoke another TT/DATA read or acquisition. */
	if ((mode != CLUSTER_TX_RESOLVE_TERMINAL_CENSUS
		 && (!operation_aware || mode != CLUSTER_TX_RESOLVE_VISIBILITY)) || candidate == NULL
		|| admission == NULL || root == NULL || !admission->entered
		|| (candidate->outcome != CLUSTER_TX_COMMITTED
			&& !(operation_aware
				 && (candidate->outcome == CLUSTER_TX_ABORTED
					 || (candidate->outcome == CLUSTER_TX_IN_PROGRESS
						 && mode == CLUSTER_TX_RESOLVE_VISIBILITY))))
		|| candidate->proof_kind != CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG
		|| (candidate->outcome == CLUSTER_TX_COMMITTED
				? !SCN_VALID(candidate->commit_scn) : candidate->commit_scn != InvalidScn)
		|| !candidate->local_canonical_valid
		|| candidate->top_xid != candidate->locator_echo.xid
		|| candidate->local_canonical.xid != candidate->locator_echo.xid
		|| candidate->local_canonical.wrap != candidate->locator_echo.tt_wrap
		|| candidate->local_canonical.wrap == TT_WRAP_INVALID
		|| candidate->local_canonical.wrap > TT_WRAP_MAX
		|| candidate->local_canonical.reserved32 != 0
		|| (!persisted && candidate->local_canonical_generation == 0)
		|| candidate->local_canonical_generation == UINT32_MAX
		|| candidate->local_canonical.segment_id == 0
		|| candidate->local_canonical.segment_id > UINT16_MAX
		|| candidate->local_canonical.slot_offset >= TT_SLOTS_PER_SEGMENT
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES
		|| (candidate->local_canonical.segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE
			!= (uint32) cluster_node_id)
		return true;
	owner.segment_id = candidate->local_canonical.segment_id;
	owner.xid = candidate->local_canonical.xid;
	owner.slot_offset = candidate->local_canonical.slot_offset;
	owner.wrap = candidate->local_canonical.wrap;
	generation.known = true;
	generation.value = candidate->local_canonical_generation;
	if (!cluster_runtime_visibility_ctrc_key_fill(&owner, &generation, root, admission, &key))
		return true;
	/* TT40 is the historical source. Existing live sources remain optional,
	 * but every source that returns a value must agree with its full identity.
	 * Read both on TT40 so an origin hit cannot hide a conflicting ACTIVE handoff. */
	origin_found = cluster_ctrc_origin_original_full_xid_shared(&key, &original);
	if (persisted || !origin_found)
		retained_found = cluster_tt_slot_origin_identity_read(&key, &retained);
	if (persisted) {
		if ((origin_found && !FullTransactionIdEquals(original, persisted_original))
			|| (retained_found && !FullTransactionIdEquals(retained, persisted_original)))
			return false;
		original = persisted_original;
	} else if (!origin_found) {
		if (!retained_found)
			return true;
		original = retained;
	}
	if (!FullTransactionIdIsNormal(original)
		|| U64FromFullTransactionId(original) == UINT64_MAX
		|| XidFromFullTransactionId(original) != owner.xid)
		return !persisted;
	if (cluster_qvotec_get_self_incarnation() != key.origin_boot_incarnation)
		return true;
	candidate->local_original_full_xid = original;
	return true;
}

/* A raw-xid-only scan needs a caller-owned interpretation scope. */
typedef struct ClusterTtLocateScope {
	FullTransactionId full_xid;
	uint64 formation_epoch;
	uint64 system_identifier;
	uint64 boot_incarnation;
	uint32 current_segment;
	int origin_node_id;
} ClusterTtLocateScope;

static bool
cluster_runtime_visibility_locate_scope_capture(TransactionId xid,
												const ClusterSemanticAdmissionToken *admission,
												ClusterTtLocateScope *scope)
{
	FullTransactionId next;
	TransactionId oldest_clog;

	if (scope == NULL || admission == NULL || !TransactionIdIsNormal(xid)
		|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY, admission))
		return false;

	/* No lock spans the durable scan or SCUR acquisition.  A subsequent
	 * capture must still place this xid in the retained native interval.
	 * Beyond the first raw wrap, the locator cannot establish which full
	 * xid its disk candidate denotes; do not infer an era from proximity. */
	next = ReadNextFullTransactionId();
	if (!FullTransactionIdIsValid(next) || EpochFromFullTransactionId(next) != 0
		|| xid >= XidFromFullTransactionId(next))
		return false;
	LWLockAcquire(XactTruncationLock, LW_SHARED);
	oldest_clog = ShmemVariableCache->oldestClogXid;
	LWLockRelease(XactTruncationLock);
	if (!TransactionIdIsNormal(oldest_clog) || xid < oldest_clog
		|| cluster_xid_origin_slot(xid) != cluster_node_id)
		return false;

	memset(scope, 0, sizeof(*scope));
	scope->full_xid = FullTransactionIdFromEpochAndXid(0, xid);
	scope->formation_epoch = cluster_epoch_get_current();
	scope->system_identifier = GetSystemIdentifier();
	scope->boot_incarnation = cluster_qvotec_get_self_incarnation();
	scope->current_segment = cluster_tt_slot_current_segment(cluster_node_id);
	scope->origin_node_id = cluster_node_id;
	return scope->formation_epoch == admission->formation_epoch
		   && scope->formation_epoch <= UINT32_MAX && scope->system_identifier != 0
		   && scope->boot_incarnation != 0 && scope->current_segment != 0
		   && cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY,
														   admission);
}

static bool
cluster_runtime_visibility_locate_scope_current(TransactionId xid,
												const ClusterSemanticAdmissionToken *admission,
												const ClusterTtLocateScope *expected)
{
	ClusterTtLocateScope current;

	return expected != NULL
		   && cluster_runtime_visibility_locate_scope_capture(xid, admission, &current)
		   && FullTransactionIdEquals(current.full_xid, expected->full_xid)
		   && current.formation_epoch == expected->formation_epoch
		   && current.system_identifier == expected->system_identifier
		   && current.boot_incarnation == expected->boot_incarnation
		   && current.current_segment == expected->current_segment
		   && current.origin_node_id == expected->origin_node_id;
}

static bool
cluster_runtime_visibility_current_owner_lookup_internal(
	TransactionId xid, ClusterTTStatusKey *key_out, ClusterTTStatusResult *result_out,
	bool ctrc_required, uint32 *ctrc_grant_out, ClusterCtrcTxnKeyV1 *ctrc_key_out,
	ClusterCtrcParticipantIdentity *participant_out)
{
	ClusterSemanticAdmissionToken admission;
	ClusterTTSlotCurrentOwner owner;
	ClusterUndoBlock0LogicalKey logical;
	ClusterUndoBlock0ResolvedRoot root;
	ClusterUndoBlock0ResolvedRoot final_root;
	ClusterUndoBlock0Generation ctrc_generation = { false, 0 };
	ClusterUndoBlock0Generation final_generation = { false, 0 };
	ClusterUndoBlock0CurrentGuard guard = { 0 };
	ClusterRuntimeCandidateCleanup cleanup = { &guard, false };
	ClusterCtrcTxnKeyV1 ctrc_key;
	ClusterCtrcParticipantIdentity participant;
	ClusterCanonicalTxnBinding local_binding;
	ClusterTTSlotPhysicalLocator physical_locator = { 0 };
	ClusterTtLocateScope locate_scope;
	const ClusterCanonicalTxnBinding *expected_binding = NULL;
	bool located_physical = false;
	ClusterUndoBlock0Result current_result = CLUSTER_UNDO_BLOCK0_AUTHORITY_DENIED;
	bool sampled = false;
	bool ctrc_physical_active = false;
	uint32 grant = 0;

	if (key_out != NULL)
		memset(key_out, 0, sizeof(*key_out));
	if (result_out != NULL) {
		memset(result_out, 0, sizeof(*result_out));
		result_out->status = CLUSTER_TT_STATUS_UNKNOWN;
		result_out->commit_scn = InvalidScn;
	}
	if (ctrc_grant_out != NULL)
		*ctrc_grant_out = 0;
	if (ctrc_key_out != NULL)
		memset(ctrc_key_out, 0, sizeof(*ctrc_key_out));
	if (participant_out != NULL)
		memset(participant_out, 0, sizeof(*participant_out));
	memset(&admission, 0, sizeof(admission));
	memset(&owner, 0, sizeof(owner));
	memset(&logical, 0, sizeof(logical));
	memset(&root, 0, sizeof(root));
	memset(&final_root, 0, sizeof(final_root));
	memset(&ctrc_key, 0, sizeof(ctrc_key));
	memset(&participant, 0, sizeof(participant));
	memset(&local_binding, 0, sizeof(local_binding));
	if (key_out == NULL || result_out == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES || (ctrc_required && ctrc_grant_out == NULL)
		|| cluster_xid_origin_slot(xid) != cluster_node_id
		|| !cluster_runtime_visibility_recovered_open_admitted()
		|| cluster_semantic_activation_enter(CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
											 CLUSTER_SEMANTIC_TARGET_SIDE, &admission)
			   != CLUSTER_SEMANTIC_ADMISSION_OK)
		return false;
	/* The borrowed guard must unwind before this caller-owned admission. */
	PG_TRY();
	{
		if (cluster_tt_local_get_published_binding(xid, &local_binding)) {
			if (!cluster_runtime_visibility_current_owner_from_local_binding(xid, &local_binding,
																			 &owner))
				goto done;
			expected_binding = &local_binding;
		} else if (cluster_tt_slot_current_owner_by_xid(cluster_node_id, xid, &owner)) {
			if (!cluster_runtime_visibility_current_owner_shape_valid(xid, &owner))
				goto done;
		} else {
			uint16 segment = 0;
			uint16 slot = TT_SLOTS_PER_SEGMENT;
			uint16 wrap = TT_WRAP_INVALID;

			if (!cluster_runtime_visibility_locate_scope_capture(xid, &admission, &locate_scope)
				|| cluster_tt_slot_durable_locate_any_by_xid_origin_profiled(
				   CLUSTER_TT_LOCATOR_RUNTIME_ACTIVE, cluster_node_id, xid, &segment, &slot, &wrap,
				   NULL)
					   != CLUSTER_TT_DURABLE_LOCATE_FOUND)
				goto done;
			physical_locator.segment_id = segment;
			physical_locator.xid = xid;
			physical_locator.slot_offset = slot;
			physical_locator.wrap = wrap;
			if (!cluster_runtime_visibility_physical_locator_shape_valid(&physical_locator)
				|| !cluster_runtime_visibility_locate_scope_current(xid, &admission, &locate_scope))
				goto done;
			/* Only identity is reused for the CTRC key.  Disk status is not a
			 * verdict, and the CURRENT-only recheck is inapplicable to old slots. */
			memset(&owner, 0, sizeof(owner));
			owner.segment_id = segment;
			owner.xid = xid;
			owner.slot_offset = slot;
			owner.wrap = wrap;
			located_physical = true;
		}
		logical.owner_instance = (uint8)((uint32)cluster_node_id + 1);
		logical.segment_id = owner.segment_id;
		if (!cluster_runtime_visibility_resolve_root_admitted(
				CLUSTER_TX_RESOLVE_VISIBILITY, &admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
				logical.owner_instance, logical.segment_id, &root)
			|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY, &admission))
			goto done;

		cluster_runtime_visibility_ensure_exit_hooks();
		PG_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_candidate_cleanup,
								PointerGetDatum(&cleanup));
		{
			if (cluster_runtime_visibility_candidate_acquire(&logical, &admission, &guard, &cleanup,
															 &current_result)
				== CLUSTER_UNDO_BLOCK0_CURRENT_HELD) {
				if (located_physical)
					sampled = cluster_runtime_visibility_physical_locator_sample_held(
								  &physical_locator, &admission, &guard, &root, key_out, result_out,
								  &ctrc_physical_active, NULL)
							  && cluster_runtime_visibility_locate_scope_current(xid, &admission,
																				 &locate_scope);
				else
					sampled = cluster_runtime_visibility_current_owner_sample_held_internal(
						xid, &owner, expected_binding, &admission, &guard, &root, key_out, result_out,
						&ctrc_physical_active);
			}
			if (sampled && ctrc_required && !ctrc_physical_active)
				sampled = false;
			if (sampled && ctrc_required && result_out->status == CLUSTER_TT_STATUS_IN_PROGRESS) {
				ClusterCtrcTouchResult touch_result;

				if (admission.record_generation > UINT32_MAX
					|| cluster_undo_block0_current_sample_generation(&guard, &root, &ctrc_generation)
						   != CLUSTER_UNDO_BLOCK0_OK
					|| !cluster_runtime_visibility_ctrc_key_fill(&owner, &ctrc_generation, &root,
																 &admission, &ctrc_key))
					sampled = false;
				else {
					participant.node_id = (uint16)cluster_node_id;
					participant.capability_record_generation = (uint32)admission.record_generation;
					participant.boot_incarnation = ctrc_key.origin_boot_incarnation;
					participant.formation_epoch = admission.formation_epoch;
					participant.admission_record_generation = admission.record_generation;
					touch_result = cluster_ctrc_origin_touch_exact(&ctrc_key, &participant,
																   CTRC_PROOF_ACTIVE, &grant);
					sampled = touch_result == CLUSTER_CTRC_TOUCH_RECORDED
							  || touch_result == CLUSTER_CTRC_TOUCH_DUPLICATE;
					if (sampled
						&& (grant == 0
							|| cluster_undo_block0_current_sample_generation(&guard, &root,
																			 &final_generation)
								   != CLUSTER_UNDO_BLOCK0_OK
							|| !final_generation.known
							|| final_generation.value != ctrc_generation.value
							|| !cluster_runtime_visibility_resolve_root_admitted(
								CLUSTER_TX_RESOLVE_VISIBILITY, &admission,
								CLUSTER_UNDO_PATH_RUNTIME_SHARED, (uint32)cluster_node_id + 1,
								owner.segment_id, &final_root)
							|| !cluster_runtime_visibility_candidate_root_matches(&root, &final_root)
							|| !cluster_runtime_visibility_admission_current(
								CLUSTER_TX_RESOLVE_VISIBILITY, &admission)
							|| cluster_qvotec_get_self_incarnation()
								   != ctrc_key.origin_boot_incarnation))
						sampled = false;
				}
			}
			if (cleanup.active) {
				if (cluster_runtime_visibility_candidate_release(&guard, &current_result)
					!= CLUSTER_UNDO_BLOCK0_CURRENT_RELEASED) {
					cluster_undo_block0_current_cancel(&guard);
					sampled = false;
				}
				cleanup.active = false;
			}
		}
		PG_END_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_candidate_cleanup,
									PointerGetDatum(&cleanup));
		/* Release can wait: every source must still identify the sampled slot
		 * before its verdict or ACTIVE grant escapes.  These checks stay local. */
		if (sampled)
			sampled
				= located_physical
					  ? cluster_runtime_visibility_locate_scope_current(xid, &admission, &locate_scope)
					  : cluster_runtime_visibility_current_owner_recheck(xid, &owner, expected_binding);
		if (sampled
			&& (!cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY, &admission)
				|| !cluster_runtime_visibility_resolve_root_admitted(
					CLUSTER_TX_RESOLVE_VISIBILITY, &admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
					logical.owner_instance, logical.segment_id, &final_root)
				|| !cluster_runtime_visibility_candidate_root_matches(&root, &final_root)
				|| (ctrc_required
					&& cluster_qvotec_get_self_incarnation() != ctrc_key.origin_boot_incarnation)))
			sampled = false;

		done:;
	}
	PG_FINALLY();
	{
		cluster_semantic_activation_leave(&admission);
	}
	PG_END_TRY();
	if (!sampled) {
		memset(key_out, 0, sizeof(*key_out));
		memset(result_out, 0, sizeof(*result_out));
		result_out->status = CLUSTER_TT_STATUS_UNKNOWN;
		result_out->commit_scn = InvalidScn;
		grant = 0;
	}
	if (ctrc_grant_out != NULL)
		*ctrc_grant_out = grant;
	if (sampled && ctrc_required) {
		if (ctrc_key_out != NULL)
			*ctrc_key_out = ctrc_key;
		if (participant_out != NULL)
			*participant_out = participant;
	}
	return sampled;
}

bool
cluster_runtime_visibility_current_owner_lookup_exact(TransactionId xid,
													  ClusterTTStatusKey *key_out,
													  ClusterTTStatusResult *result_out)
{
	return cluster_runtime_visibility_current_owner_lookup_internal(xid, key_out, result_out, false,
																	NULL, NULL, NULL);
}

bool
cluster_runtime_visibility_current_owner_lookup_exact_ctrc(TransactionId xid,
														   ClusterTTStatusKey *key_out,
														   ClusterTTStatusResult *result_out,
														   uint32 *ctrc_grant_out)
{
	return cluster_runtime_visibility_current_owner_lookup_internal(xid, key_out, result_out, true,
																	ctrc_grant_out, NULL, NULL);
}

bool
cluster_runtime_visibility_current_owner_lookup_exact_ctrc_full(
	TransactionId xid, ClusterTTStatusKey *key_out, ClusterTTStatusResult *result_out,
	uint32 *ctrc_grant_out, ClusterCtrcTxnKeyV1 *ctrc_key_out,
	ClusterCtrcParticipantIdentity *participant_out)
{
	if (ctrc_key_out == NULL || participant_out == NULL)
		return false;
	return cluster_runtime_visibility_current_owner_lookup_internal(
		xid, key_out, result_out, true, ctrc_grant_out, ctrc_key_out, participant_out);
}


/*
 * Sample a local current-MX terminal member from its exact physical TT slot.
 *
 * The current allocator is only a locator/reuse corroborator.  A terminal
 * owner may already have retired from the current index or may live in a
 * rolled segment, so locate the unique durable physical identity and then
 * apply the same resident block0/generation/root/admission bracket used by
 * the remote origin path.  This function deliberately rejects IN_PROGRESS:
 * positive ACTIVE/SELF must use _current_owner_lookup_exact_ctrc_full(),
 * which records the participant touch and returns a nonzero grant.
 */
bool
cluster_runtime_visibility_local_terminal_lookup_exact(TransactionId xid,
													   ClusterTTStatusKey *key_out,
													   ClusterTTStatusResult *result_out,
													   bool *precommit_retry_out)
{
	ClusterSemanticAdmissionToken admission;
	ClusterUndoBlock0LogicalKey logical;
	ClusterUndoBlock0ResolvedRoot root;
	ClusterUndoBlock0CurrentGuard guard = { 0 };
	ClusterRuntimeCandidateCleanup cleanup = { &guard, false };
	ClusterUndoBlock0Result current_result = CLUSTER_UNDO_BLOCK0_AUTHORITY_DENIED;
	ClusterTTSlotPhysicalLocator locator;
	ClusterTTDurableLocate locate_result;
	ClusterTtLocateScope locate_scope;
	ClusterUndoBlock0ResolvedRoot final_root;
	uint16 segment_id = 0;
	uint16 slot_offset = 0;
	uint16 slot_wrap = TT_WRAP_INVALID;
	bool sampled = false;
	bool precommit_retry = false;
	bool physical_active = false;

	if (precommit_retry_out != NULL)
		*precommit_retry_out = false;
	if (key_out != NULL)
		MemSet(key_out, 0, sizeof(*key_out));
	if (result_out != NULL) {
		MemSet(result_out, 0, sizeof(*result_out));
		result_out->status = CLUSTER_TT_STATUS_UNKNOWN;
		result_out->commit_scn = InvalidScn;
	}
	MemSet(&admission, 0, sizeof(admission));
	MemSet(&logical, 0, sizeof(logical));
	MemSet(&root, 0, sizeof(root));
	MemSet(&locator, 0, sizeof(locator));
	MemSet(&locate_scope, 0, sizeof(locate_scope));
	MemSet(&final_root, 0, sizeof(final_root));
	if (key_out == NULL || result_out == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES || !TransactionIdIsNormal(xid)
		|| cluster_xid_origin_slot(xid) != cluster_node_id
		|| !cluster_runtime_visibility_recovered_open_admitted())
		return false;
	if (cluster_semantic_activation_enter(CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
										  CLUSTER_SEMANTIC_TARGET_SIDE, &admission)
			!= CLUSTER_SEMANTIC_ADMISSION_OK)
		return false;
	/* The borrowed guard must unwind before this caller-owned admission. */
	PG_TRY();
	{
		if (!cluster_runtime_visibility_locate_scope_capture(xid, &admission, &locate_scope))
			goto done;
		/* The raw-xid locator supplies identity only within this admitted native
		 * interval.  Epoch zero remains valid; no native lock spans disk I/O. */
		locate_result = cluster_tt_slot_durable_locate_any_by_xid_origin_profiled(
			CLUSTER_TT_LOCATOR_RUNTIME_TERMINAL, cluster_node_id, xid, &segment_id, &slot_offset,
			&slot_wrap, NULL);
		if (locate_result != CLUSTER_TT_DURABLE_LOCATE_FOUND || segment_id == 0
			|| slot_offset >= TT_SLOTS_PER_SEGMENT || slot_wrap == TT_WRAP_INVALID
			|| !cluster_runtime_visibility_locate_scope_current(xid, &admission, &locate_scope))
			goto done;
		locator.segment_id = segment_id;
		locator.xid = xid;
		locator.slot_offset = slot_offset;
		locator.wrap = slot_wrap;

		logical.owner_instance = (uint8)((uint32)cluster_node_id + 1);
		logical.segment_id = segment_id;
		if (!cluster_runtime_visibility_resolve_root_admitted(
				CLUSTER_TX_RESOLVE_VISIBILITY, &admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
				logical.owner_instance, logical.segment_id, &root)
			|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY, &admission))
			goto done;

		cluster_runtime_visibility_ensure_exit_hooks();
		PG_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_candidate_cleanup,
								PointerGetDatum(&cleanup));
		{
			if (cluster_runtime_visibility_candidate_acquire(&logical, &admission, &guard, &cleanup,
															 &current_result)
				== CLUSTER_UNDO_BLOCK0_CURRENT_HELD)
				sampled = cluster_runtime_visibility_physical_locator_sample_held(
					&locator, &admission, &guard, &root, key_out, result_out, &physical_active,
					&precommit_retry);
			if (sampled
				&& (physical_active
					|| (result_out->status != CLUSTER_TT_STATUS_COMMITTED
						&& result_out->status != CLUSTER_TT_STATUS_ABORTED)))
				sampled = false;
			if (cleanup.active) {
				if (cluster_runtime_visibility_candidate_release(&guard, &current_result)
					!= CLUSTER_UNDO_BLOCK0_CURRENT_RELEASED) {
					cluster_undo_block0_current_cancel(&guard);
					sampled = false;
					precommit_retry = false;
				}
				cleanup.active = false;
			}
		}
		PG_END_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_candidate_cleanup,
									PointerGetDatum(&cleanup));
		if ((sampled || precommit_retry)
			&& (!cluster_runtime_visibility_locate_scope_current(xid, &admission, &locate_scope)
				|| !cluster_runtime_visibility_resolve_root_admitted(
					CLUSTER_TX_RESOLVE_VISIBILITY, &admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
					logical.owner_instance, logical.segment_id, &final_root)
				|| !cluster_runtime_visibility_candidate_root_matches(&root, &final_root)
				|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY,
																 &admission))) {
			sampled = false;
			precommit_retry = false;
		}

		done:;
	}
	PG_FINALLY();
	{
		cluster_semantic_activation_leave(&admission);
	}
	PG_END_TRY();
	if (!sampled) {
		MemSet(key_out, 0, sizeof(*key_out));
		MemSet(result_out, 0, sizeof(*result_out));
		result_out->status = CLUSTER_TT_STATUS_UNKNOWN;
		result_out->commit_scn = InvalidScn;
	}
	if (precommit_retry_out != NULL)
		*precommit_retry_out = precommit_retry;
	return sampled;
}

bool
cluster_runtime_visibility_active_proof_ctrc_identity_exact(
	const ClusterCurrentMemberProofKey *proof_key, uint32 ctrc_grant,
	uint32 requester_capability_generation, ClusterCtrcTxnKeyV1 *ctrc_key_out,
	ClusterCtrcParticipantIdentity *participant_out)
{
	ClusterSemanticAdmissionToken admission;
	ClusterUndoBlock0LogicalKey logical;
	ClusterUndoBlock0ResolvedRoot root;
	ClusterUndoBlock0ResolvedRoot final_root;
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcParticipantIdentity participant;
	uint16 segment_id = 0;
	uint16 slot_offset = 0;
	uint64 origin_boot = 0;
	uint64 observed_generation = 0;
	uint64 participant_boot;
	uint64 system_identifier;
	uint64 epoch;
	bool entered = false;
	bool valid = false;

	if (ctrc_key_out != NULL)
		memset(ctrc_key_out, 0, sizeof(*ctrc_key_out));
	if (participant_out != NULL)
		memset(participant_out, 0, sizeof(*participant_out));
	memset(&admission, 0, sizeof(admission));
	memset(&logical, 0, sizeof(logical));
	memset(&root, 0, sizeof(root));
	memset(&final_root, 0, sizeof(final_root));
	memset(&key, 0, sizeof(key));
	memset(&participant, 0, sizeof(participant));
	if (proof_key == NULL || ctrc_key_out == NULL || participant_out == NULL || ctrc_grant == 0
		|| requester_capability_generation == 0 || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_CTRC_MAX_PARTICIPANTS
		|| proof_key->origin_node_id >= CLUSTER_CTRC_MAX_PARTICIPANTS
		|| proof_key->undo_segment_id == 0 || proof_key->tt_slot_id == 0
		|| !TransactionIdIsNormal(proof_key->local_xid)
		|| proof_key->binding_version != CLUSTER_CURRENT_MEMBER_PROOF_BINDING_VERSION
		|| proof_key->segment_generation == UINT32_MAX || proof_key->slot_wrap > TT_WRAP_MAX
		|| cluster_xid_origin_slot(proof_key->local_xid) != proof_key->origin_node_id)
		return false;
	epoch = cluster_epoch_get_current();
	if (epoch > UINT32_MAX || proof_key->cluster_epoch != (uint32)epoch)
		return false;

	/* The member origin sampled canonical block-0 under SCUR and bound its
	 * exact incarnation into this private proof.  The requester rechecks the
	 * surrounding admission/root/membership identities, but never acquires or
	 * installs a foreign live-owner block-0 image. */
	segment_id = proof_key->undo_segment_id;
	if (proof_key->tt_slot_id > TT_SLOTS_PER_SEGMENT)
		return false;
	slot_offset = cluster_tt_slot_id_to_offset(proof_key->tt_slot_id);

	if (cluster_semantic_activation_enter(CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
										  CLUSTER_SEMANTIC_TARGET_SIDE, &admission)
		!= CLUSTER_SEMANTIC_ADMISSION_OK)
		return false;
	entered = true;
	if (admission.record_generation == 0 || admission.formation_epoch != epoch)
		goto done;
	logical.owner_instance = (uint8)(proof_key->origin_node_id + 1);
	logical.segment_id = segment_id;
	if (!cluster_runtime_visibility_resolve_root_admitted(
			CLUSTER_TX_RESOLVE_VISIBILITY, &admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
			logical.owner_instance, logical.segment_id, &root))
		goto done;

	participant_boot = cluster_qvotec_get_self_incarnation();
	system_identifier = GetSystemIdentifier();
	if (proof_key->origin_node_id == (uint16)cluster_node_id)
		origin_boot = participant_boot;
	else if (!cluster_reconfig_get_observed_slot(proof_key->origin_node_id, &origin_boot,
												 &observed_generation)
			 || origin_boot == 0 || observed_generation == 0
			 || cluster_reconfig_get_observed_epoch(proof_key->origin_node_id) != epoch
			 || cluster_membership_get_last_admitted_incarnation(proof_key->origin_node_id)
					!= origin_boot)
		goto done;
	if (participant_boot == 0 || origin_boot == 0 || system_identifier == 0)
		goto done;

	if (root.root_id == 0 || root.root_generation == 0)
		goto done;
	key.format_version = CLUSTER_CTRC_FORMAT_VERSION;
	key.owner_instance = logical.owner_instance;
	key.origin_node_id = proof_key->origin_node_id;
	key.segment_id = segment_id;
	key.segment_generation = proof_key->segment_generation;
	key.slot_offset = slot_offset;
	key.slot_wrap = proof_key->slot_wrap;
	key.xid = proof_key->local_xid;
	key.cluster_epoch = (uint32)epoch;
	key.system_identifier = system_identifier;
	key.origin_boot_incarnation = origin_boot;
	key.formation_epoch = admission.formation_epoch;
	key.admission_record_generation = admission.record_generation;
	key.root_descriptor_incarnation = root.root_generation;
	key.root_id = root.root_id;
	key.root_generation = root.root_generation;
	participant.node_id = (uint16)cluster_node_id;
	participant.capability_record_generation = requester_capability_generation;
	participant.boot_incarnation = participant_boot;
	participant.formation_epoch = admission.formation_epoch;
	participant.admission_record_generation = admission.record_generation;
	if (!cluster_runtime_visibility_resolve_root_admitted(
			CLUSTER_TX_RESOLVE_VISIBILITY, &admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
			logical.owner_instance, logical.segment_id, &final_root)
		|| !cluster_runtime_visibility_candidate_root_matches(&root, &final_root)
		|| cluster_epoch_get_current() != epoch
		|| cluster_qvotec_get_self_incarnation() != participant_boot
		|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY, &admission))
		goto done;
	valid = true;
	if (proof_key->origin_node_id != (uint16)cluster_node_id) {
		uint64 final_origin_boot = 0;
		uint64 final_observed_generation = 0;

		if (!cluster_reconfig_get_observed_slot(proof_key->origin_node_id, &final_origin_boot,
												&final_observed_generation)
			|| final_origin_boot != origin_boot || final_observed_generation != observed_generation
			|| cluster_reconfig_get_observed_epoch(proof_key->origin_node_id) != epoch
			|| cluster_membership_get_last_admitted_incarnation(proof_key->origin_node_id)
				   != origin_boot)
			valid = false;
	}

done:
	if (entered)
		cluster_semantic_activation_leave(&admission);
	if (!valid)
		return false;
	*ctrc_key_out = key;
	*participant_out = participant;
	return true;
}

/* The memo stores proven terminal outcomes, never raw TT commit stamps or
 * row locators. Every consumer must sample its exact TT carrier under the
 * ordinary current guards. DATA publishers also check their DATA carrier;
 * physical publishers require the final allocator/root/admission fences. */
#define CLUSTER_RUNTIME_VISIBILITY_TERMINAL_MEMO_SLOTS 64

typedef struct ClusterRuntimeVisibilityTerminalKey {
	int32 origin_node;
	uint32 segment_id;
	uint32 segment_generation;
	uint16 slot_offset;
	uint16 wrap;
	TransactionId xid;
	uint64 epoch;
	ClusterUndoBlock0ResolvedRoot root;
} ClusterRuntimeVisibilityTerminalKey;

typedef struct ClusterRuntimeVisibilityTerminalEntry {
	bool valid;
	ClusterRuntimeVisibilityTerminalKey key;
	ClusterTxOutcome outcome;
	ClusterTxProofKind proof_kind;
	TransactionId top_xid;
	SCN commit_scn;
} ClusterRuntimeVisibilityTerminalEntry;

static ClusterRuntimeVisibilityTerminalEntry
	rtvis_terminal_memo[CLUSTER_RUNTIME_VISIBILITY_TERMINAL_MEMO_SLOTS];
static ClusterRuntimeVisibilityCounters rtvis_exact_counters;

void
cluster_runtime_visibility_exact_counters_reset(void)
{
	memset(rtvis_terminal_memo, 0, sizeof(rtvis_terminal_memo));
	memset(&rtvis_exact_counters, 0, sizeof(rtvis_exact_counters));
}

void
cluster_runtime_visibility_exact_counters_snapshot(ClusterRuntimeVisibilityCounters *out)
{
	if (out != NULL)
		*out = rtvis_exact_counters;
}

static bool
cluster_runtime_visibility_terminal_key(TransactionId xid, uint16 wrap, uint32 segment_id,
										uint32 generation, uint16 slot_offset,
										const ClusterUndoBlock0ResolvedRoot *root,
										ClusterRuntimeVisibilityTerminalKey *out)
{
	if (root == NULL || out == NULL || cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES
		|| !TransactionIdIsNormal(xid) || segment_id == 0 || segment_id > UINT16_MAX
		|| ((segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) != (uint32)cluster_node_id
		|| generation == UINT32_MAX || slot_offset >= TT_SLOTS_PER_SEGMENT
		|| wrap == TT_WRAP_INVALID || wrap > TT_WRAP_MAX)
		return false;
	memset(out, 0, sizeof(*out));
	out->origin_node = cluster_node_id;
	out->segment_id = segment_id;
	out->segment_generation = generation;
	out->slot_offset = slot_offset;
	out->wrap = wrap;
	out->xid = xid;
	out->epoch = cluster_epoch_get_current();
	out->root = *root;
	return true;
}

static bool
cluster_runtime_visibility_terminal_key_matches(const ClusterRuntimeVisibilityTerminalKey *left,
												const ClusterRuntimeVisibilityTerminalKey *right)
{
	return left->origin_node == right->origin_node && left->segment_id == right->segment_id
		   && left->segment_generation == right->segment_generation
		   && left->slot_offset == right->slot_offset && left->wrap == right->wrap
		   && left->xid == right->xid && left->epoch == right->epoch
		   && cluster_runtime_visibility_candidate_root_matches(&left->root, &right->root);
}

static ClusterRuntimeVisibilityTerminalEntry *
cluster_runtime_visibility_terminal_entry(const ClusterRuntimeVisibilityTerminalKey *key)
{
	uint64 hash = key->xid ^ ((uint64)key->segment_id << 32)
				  ^ ((uint64)key->segment_generation << 16) ^ ((uint64)key->wrap << 48)
				  ^ key->slot_offset ^ key->epoch ^ key->root.root_id ^ key->root.root_generation;

	hash ^= hash >> 33;
	hash *= UINT64CONST(0xff51afd7ed558ccd);
	hash ^= hash >> 33;
	return &rtvis_terminal_memo[hash % CLUSTER_RUNTIME_VISIBILITY_TERMINAL_MEMO_SLOTS];
}

static void
cluster_runtime_visibility_terminal_store(const ClusterRuntimeVisibilityTerminalKey *key,
										  ClusterTxOutcome outcome, ClusterTxProofKind proof_kind,
										  TransactionId top_xid, SCN commit_scn)
{
	ClusterRuntimeVisibilityTerminalEntry *entry = cluster_runtime_visibility_terminal_entry(key);

	if (entry->valid && cluster_runtime_visibility_terminal_key_matches(&entry->key, key)
		&& entry->outcome == outcome && entry->proof_kind == proof_kind && entry->top_xid == top_xid
		&& entry->commit_scn == commit_scn)
		return;
	entry->key = *key;
	entry->outcome = outcome;
	entry->proof_kind = proof_kind;
	entry->top_xid = top_xid;
	entry->commit_scn = commit_scn;
	entry->valid = true;
	rtvis_exact_counters.local_memo_publishes++;
}

/* The caller has rechecked its exact physical carrier, generation, current
 * allocator owner, runtime root and admission. A TT commit stamp alone is
 * still precommit; only a direct native terminal proof can be retained. */
static void
cluster_runtime_visibility_terminal_publish_physical(const ClusterTTSlotPhysicalLocator *locator,
													 uint32 generation,
													 const ClusterUndoBlock0ResolvedRoot *root,
													 ClusterTxOutcome outcome,
													 ClusterTxProofKind proof_kind,
													 TransactionId top_xid, SCN commit_scn)
{
	ClusterRuntimeVisibilityTerminalKey key;

	if (top_xid != locator->xid || proof_kind != CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG
		|| !((outcome == CLUSTER_TX_COMMITTED && SCN_VALID(commit_scn))
			 || (outcome == CLUSTER_TX_ABORTED && commit_scn == InvalidScn))
		|| !cluster_runtime_visibility_terminal_key(locator->xid, locator->wrap,
													locator->segment_id, generation,
													locator->slot_offset, root, &key))
		return;
	cluster_runtime_visibility_terminal_store(&key, outcome, proof_kind, top_xid, commit_scn);
}

static ClusterTxOutcome
cluster_runtime_visibility_terminal_lookup(TransactionId xid, uint16 wrap, uint32 segment_id,
										   uint32 generation, uint16 slot_offset,
										   const ClusterUndoBlock0ResolvedRoot *root,
										   const TTSlot *exact_slot, TransactionId *top_xid_out,
										   ClusterTxProofKind *proof_kind_out, SCN *commit_scn_out,
										   ClusterRuntimeVisibilityCanonicalDiagnostic *diagnostic)
{
	ClusterRuntimeVisibilityTerminalKey key;
	ClusterRuntimeVisibilityTerminalEntry *entry;

	if (cluster_runtime_visibility_terminal_key(xid, wrap, segment_id, generation, slot_offset,
												root, &key)) {
		entry = cluster_runtime_visibility_terminal_entry(&key);
		if (entry->valid && cluster_runtime_visibility_terminal_key_matches(&entry->key, &key)
			&& exact_slot->xid == xid && exact_slot->wrap == wrap
			&& ((entry->outcome == CLUSTER_TX_COMMITTED && exact_slot->status == TT_SLOT_COMMITTED
				 && exact_slot->commit_scn == entry->commit_scn)
				|| (entry->outcome == CLUSTER_TX_ABORTED
					&& (exact_slot->status == TT_SLOT_ACTIVE
						|| exact_slot->status == TT_SLOT_ABORTED)))) {
			*top_xid_out = entry->top_xid;
			*proof_kind_out = entry->proof_kind;
			*commit_scn_out = entry->commit_scn;
			if (diagnostic != NULL) {
				diagnostic->locator_xid = xid;
				diagnostic->locator_wrap = wrap;
				diagnostic->slot_status = exact_slot->status;
				diagnostic->slot_xid = exact_slot->xid;
				diagnostic->slot_wrap = exact_slot->wrap;
				diagnostic->slot_commit_scn = exact_slot->commit_scn;
			}
			rtvis_exact_counters.local_memo_hits++;
			return entry->outcome;
		}
	}
	return CLUSTER_TX_UNKNOWN;
}

static ClusterTxOutcome
cluster_runtime_visibility_origin_candidate_decide(
	const char *caller, const ClusterTxLocator *locator, ClusterTxResolveMode mode,
	uint32 segment_id, uint32 generation, uint16 slot_offset,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterUndoBlock0CurrentGuard *guard,
	TTSlot *exact_slot, TransactionId *top_xid_out, ClusterTxProofKind *proof_kind_out,
	SCN *commit_scn_out, ClusterTxResolveReason *reason_out,
	ClusterRuntimeVisibilityCanonicalDiagnostic *diagnostic)
{
	ClusterTxOutcome outcome = CLUSTER_TX_UNKNOWN;
	ClusterUndoBlock0Generation expected_generation = { true, generation };

	if (uba_origin_node_id(locator->uba) == (NodeId)cluster_node_id)
		outcome = cluster_runtime_visibility_terminal_lookup(
			locator->xid, locator->tt_wrap, segment_id, generation, slot_offset, root, exact_slot,
			top_xid_out, proof_kind_out, commit_scn_out, diagnostic);
	if (outcome != CLUSTER_TX_UNKNOWN)
		return outcome;
	return cluster_runtime_visibility_candidate_decide_current(
		caller, segment_id, locator, mode, slot_offset, guard, root, &expected_generation,
		exact_slot, top_xid_out, proof_kind_out, commit_scn_out, reason_out, diagnostic);
}

/* Called only once the continuation's DATA/TT identity checks have passed.
 * The recycled-abort fallback has no exact current slot and cannot publish. */
static void
cluster_runtime_visibility_terminal_publish(const ClusterTxResolution *candidate,
											const ClusterUndoBlock0ResolvedRoot *root,
											bool recycled_abort)
{
	ClusterRuntimeVisibilityTerminalKey key;

	if (recycled_abort || !candidate->local_canonical_valid
		|| candidate->local_canonical.xid != candidate->locator_echo.xid
		|| candidate->local_canonical.wrap != candidate->locator_echo.tt_wrap
		|| !TransactionIdIsNormal(candidate->top_xid)
		|| !cluster_tx_outcome_proof_is_valid(candidate->outcome, candidate->proof_kind)
		|| !((candidate->outcome == CLUSTER_TX_COMMITTED && SCN_VALID(candidate->commit_scn))
			 || (candidate->outcome == CLUSTER_TX_ABORTED && candidate->commit_scn == InvalidScn))
		|| !((candidate->proof_kind == CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG
			  && candidate->top_xid == candidate->locator_echo.xid)
			 || (candidate->proof_kind == CLUSTER_TX_PROOF_ORIGIN_SUBTRANS_TOP
				 && candidate->outcome == CLUSTER_TX_ABORTED))
		|| candidate->authority.origin_epoch != cluster_epoch_get_current()
		|| XLogRecPtrIsInvalid(candidate->authority.live_hwm_lsn)
		|| !SCN_VALID(candidate->authority.authority_scn)
		|| uba_origin_node_id(candidate->locator_echo.uba) != (NodeId)cluster_node_id
		|| !cluster_runtime_visibility_terminal_key(
			candidate->locator_echo.xid, candidate->locator_echo.tt_wrap,
			candidate->local_canonical.segment_id, candidate->local_canonical_generation,
			candidate->local_canonical.slot_offset, root, &key))
		return;
	cluster_runtime_visibility_terminal_store(&key, candidate->outcome, candidate->proof_kind,
											  candidate->top_xid, candidate->commit_scn);
}

#define CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC UINT32_C(0x52564f50)
#define ORIGIN_PLAN_OPERATION 1
#define ORIGIN_PLAN_HISTORY_V1_UNKNOWN 2
#define ORIGIN_PLAN_HISTORY_V1_OWNER 3
#define ORIGIN_PLAN_HISTORY_OPERATION 4
#define ORIGIN_PLAN_HISTORY_CONTROL 5

typedef struct ClusterRuntimeVisibilityOriginPlanData {
	uint32 magic;
	bool valid;
	bool candidate_valid;
	bool candidate_recycled_abort;
	uint8 operation_plan;
	ClusterSavepointReaderIdentity operation;
	ClusterTxResolveMode mode;
	ClusterTxLocator locator;
	ClusterTxLocator canonical_locator;
	ClusterUndoBlock0LogicalKey data_logical;
	ClusterUndoBlock0LogicalKey tt_logical;
	ClusterUndoBlock0ResolvedRoot data_root;
	ClusterUndoBlock0ResolvedRoot canonical_root;
	ClusterUndoBlock0Generation data_generation;
	uint32 data_block_no;
	uint16 tt_slot_offset;
	uint16 record_offset;
	size_t record_length;
	ClusterRuntimeVisibilityCanonicalDiagnostic canonical_diagnostic;
	ClusterTxResolution candidate;
	PGAlignedBlock record_buf;
} ClusterRuntimeVisibilityOriginPlanData;

StaticAssertDecl(sizeof(ClusterRuntimeVisibilityOriginPlanData)
					 <= CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_BYTES,
				 "exact origin continuation must fit its process-local envelope");

static ClusterRuntimeVisibilityOriginPlanData *
cluster_runtime_visibility_origin_plan_data(ClusterRuntimeVisibilityOriginPlan *plan)
{
	return plan == NULL ? NULL : (ClusterRuntimeVisibilityOriginPlanData *)plan->opaque;
}

static const ClusterRuntimeVisibilityOriginPlanData *
cluster_runtime_visibility_origin_plan_data_const(const ClusterRuntimeVisibilityOriginPlan *plan)
{
	return plan == NULL ? NULL : (const ClusterRuntimeVisibilityOriginPlanData *)plan->opaque;
}

static void
cluster_runtime_visibility_origin_candidate_stamp(ClusterTxResolution *candidate,
												  const ClusterSemanticAdmissionToken *admission)
{
	candidate->authority.origin_epoch = cluster_epoch_get_current();
	candidate->authority.live_hwm_lsn = GetFlushRecPtr(NULL);
	candidate->authority.tt_generation = cluster_undo_tt_retention_rollover_count();
	candidate->authority.authority_scn = cluster_scn_current();
	(void)admission;
}

/* Only the origin's literal, untruncated ABORTED byte is admitted. The
 * existing drain prevents raw-xid reuse through this proof's selection;
 * epoch zero and the latched own stripe exclude adopted/foreign aliases.
 * Never infer an outcome from a missing ProcArray entry or recursive CLOG. */
static bool
cluster_runtime_visibility_origin_recycled_abort_sample(
	const ClusterTxLocator *locator, ClusterRuntimeVisibilityCanonicalDiagnostic *diagnostic)
{
	volatile bool native_locked = false;
	volatile bool xact_locked = false;
	volatile bool aborted = false;

	if (cluster_node_id < 0 || uba_origin_node_id(locator->uba) != (NodeId)cluster_node_id)
		return false;
	PG_TRY();
	{
		cluster_cr_native_prehistory_reader_lock();
		native_locked = true;
		if (cluster_cr_native_origin_epoch0_provable(locator->xid)) {
			LWLockAcquire(XactTruncationLock, LW_SHARED);
			xact_locked = true;
			if (!TransactionIdPrecedes(locator->xid, ShmemVariableCache->oldestClogXid)) {
				XidStatus status = cluster_runtime_visibility_direct_xid_status(locator->xid);

				if (diagnostic != NULL) {
					diagnostic->native_sampled = true;
					diagnostic->native_status = status;
				}
				aborted = status == TRANSACTION_STATUS_ABORTED;
			}
			LWLockRelease(XactTruncationLock);
			xact_locked = false;
			aborted = aborted && cluster_cr_native_origin_epoch0_provable(locator->xid);
		}
	}
	PG_FINALLY();
	{
		if (xact_locked)
			LWLockRelease(XactTruncationLock);
		if (native_locked)
			cluster_cr_native_prehistory_reader_unlock();
	}
	PG_END_TRY();
	return aborted;
}

/* This is a terminal-only extension of the origin DATA/physical-TT proof,
 * not a replacement for candidate_decide's exact identity guard. Whole-
 * segment rebirth clears slots and restarts their wraps. Neither an empty
 * slot nor a newer occupant proves the old transaction's status: the old
 * ABORT must be proved independently at its origin. Terminal census consumes
 * exactly that same proof; it must not strand an aborted ITL after TT reuse.
 * This does not admit nonterminal outcomes to the census publication filter. */
static bool
cluster_runtime_visibility_origin_recycled_abort_candidate(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode, const TTSlot *slot,
	uint32 sampled_generation, ClusterRuntimeVisibilityCanonicalDiagnostic *diagnostic)
{
	if ((mode != CLUSTER_TX_RESOLVE_VISIBILITY && mode != CLUSTER_TX_RESOLVE_TERMINAL_CENSUS)
		|| !TransactionIdIsNormal(locator->xid) || locator->tt_wrap > TT_WRAP_MAX)
		return false;
	if (slot->status == TT_SLOT_UNUSED) {
		const TTSlot empty = { 0 };

		if (sampled_generation == 0 || sampled_generation == UINT32_MAX
			|| memcmp(slot, &empty, sizeof(empty)) != 0)
			return false;
		return cluster_runtime_visibility_origin_recycled_abort_sample(locator, diagnostic);
	}
	if (!TransactionIdIsNormal(slot->xid) || slot->xid <= locator->xid
		|| slot->xid % CLUSTER_XID_STRIDE != locator->xid % CLUSTER_XID_STRIDE
		|| slot->wrap > TT_WRAP_MAX || slot->status < TT_SLOT_ACTIVE
		|| slot->status > TT_SLOT_RECYCLABLE
		|| (slot->status == TT_SLOT_COMMITTED ? !SCN_VALID(slot->commit_scn)
											  : slot->commit_scn != InvalidScn))
		return false;
	if (slot->wrap <= locator->tt_wrap
		&& (sampled_generation == 0 || sampled_generation == UINT32_MAX))
		return false;
	return cluster_runtime_visibility_origin_recycled_abort_sample(locator, diagnostic);
}

/* The held DATA SCUR and the caller's generation checks bracket this read.
 * A synchronous local consumer may fill cold DATA; a split LMS callback
 * cannot. No pool pin/content lock survives into the canonical TT phase. */
static bool
cluster_runtime_visibility_origin_data_copy(uint32 segment_id, uint8 owner, uint32 block_no,
											char data_out[BLCKSZ], bool allow_readthrough,
											ClusterUndoBufResidentCopyResult *copy_result)
{
	ClusterUndoBufPin pin;
	char *page;

	if (cluster_undo_buf_copy_resident_observed(segment_id, owner, block_no, data_out, copy_result))
		return true;
	if (!allow_readthrough)
		return false;
	page = cluster_undo_buf_pin(segment_id, owner, block_no, CLUSTER_UNDO_BUF_SHARED, &pin);
	if (page == NULL)
		return false;
	memcpy(data_out, page, BLCKSZ);
	cluster_undo_buf_unpin(&pin);
	return true;
}

/*
 * Project only the final, exact DATA record already checked by the held plan.
 * This process-local target does not establish original FullXid provenance,
 * and failure here must not turn a valid transaction verdict into UNKNOWN.
 */
static void
cluster_runtime_visibility_origin_aborted_xmax_target(const char *record_bytes,
													size_t record_length, ClusterTxResolution *candidate)
{
	UndoRecordHeader record;
	UndoItlHistoryTrailer history;
	ClusterTxModificationTarget target = {0};
	const char *payload;
	uint16 body_length, old_length, old_offset;
	uint8 old_hoff;

	memset(&candidate->local_aborted_xmax_target, 0,
		sizeof(candidate->local_aborted_xmax_target));
	if (candidate->outcome != CLUSTER_TX_ABORTED || !candidate->local_canonical_valid
		|| record_bytes == NULL || record_length < sizeof(record) || record_length > BLCKSZ)
		return;
	memcpy(&record, record_bytes, sizeof(record));
	if (record.xid != candidate->locator_echo.xid
		|| !RelFileNumberIsValid(record.target_locator.relNumber)
		|| record.target_fork != MAIN_FORKNUM || record.target_block == InvalidBlockNumber
		|| !OffsetNumberIsValid(record.target_offset)
		|| record.target_offset > MaxHeapTuplesPerPage)
		return;
	payload = record_bytes + sizeof(record);
	if (!cluster_undo_record_decode_payload(&record, payload, record_length - sizeof(record),
											&body_length, &history))
		return;

	switch (record.record_type) {
	case UNDO_RECORD_UPDATE: {
		UndoUpdatePayload update;

		if (body_length < sizeof(update))
			return;
		memcpy(&update, payload, sizeof(update));
		if (update.new_block == InvalidBlockNumber || !OffsetNumberIsValid(update.new_offset)
			|| update.new_offset > MaxHeapTuplesPerPage)
			return;
		old_length = update.old_tuple_length;
		old_offset = update.old_tuple_offset;
		break;
	}
	case UNDO_RECORD_DELETE: {
		UndoDeletePayload deleted;

		if (body_length < sizeof(deleted))
			return;
		memcpy(&deleted, payload, sizeof(deleted));
		old_length = deleted.full_tuple_length;
		old_offset = deleted.full_tuple_offset;
		break;
	}
	default:
		return;
	}
	if (old_length < SizeofHeapTupleHeader || old_length > BLCKSZ - SizeOfPageHeaderData
		|| old_offset > body_length || old_length > body_length - old_offset)
		return;
	memcpy(&old_hoff, payload + old_offset + offsetof(HeapTupleHeaderData, t_hoff),
		sizeof(old_hoff));
	if (old_hoff < SizeofHeapTupleHeader || old_hoff > old_length)
		return;

	/* UPDATE's header names the old row, never the replacement. This is
	 * physical input only: ABORTED does not establish rollback completion. */
	target.locator = record.target_locator;
	target.fork = MAIN_FORKNUM;
	target.block = record.target_block;
	target.offset = record.target_offset;
	target.tuple_length = old_length;
	target.valid = true;
	candidate->local_aborted_xmax_target = target;
}

static void
cluster_runtime_visibility_origin_creation_target(const char *record_bytes, size_t record_length,
												  ClusterTxResolution *candidate)
{
	UndoRecordHeader record;
	UndoItlHistoryTrailer history;
	ClusterTxCreationTarget target = {0};
	const char *payload;
	uint16 body_length;

	memset(&candidate->local_creation_target, 0, sizeof(candidate->local_creation_target));
	if (candidate->outcome != CLUSTER_TX_COMMITTED || !candidate->local_canonical_valid
		|| record_bytes == NULL || record_length < sizeof(record) || record_length > BLCKSZ)
		return;
	memcpy(&record, record_bytes, sizeof(record));
	if (record.xid != candidate->locator_echo.xid
		|| !RelFileNumberIsValid(record.target_locator.relNumber)
		|| record.target_fork != MAIN_FORKNUM || record.target_block == InvalidBlockNumber
		|| !OffsetNumberIsValid(record.target_offset)
		|| record.target_offset > MaxHeapTuplesPerPage)
		return;
	payload = record_bytes + sizeof(record);
	if (!cluster_undo_record_decode_payload(&record, payload, record_length - sizeof(record),
											&body_length, &history))
		return;

	target.locator = record.target_locator;
	target.fork = MAIN_FORKNUM;
	switch (record.record_type) {
	case UNDO_RECORD_INSERT: {
		UndoInsertPayload insert;

		memcpy(&insert, payload, sizeof(insert));
		if (insert.inserted_tuple_len < SizeofHeapTupleHeader
			|| insert.inserted_tuple_len > BLCKSZ - SizeOfPageHeaderData)
			return;
		target.block = record.target_block;
		target.offset = record.target_offset;
		target.tuple_length = insert.inserted_tuple_len;
		break;
	}
	case UNDO_RECORD_UPDATE: {
		UndoUpdatePayload update;

		memcpy(&update, payload, sizeof(update));
		/* The header names the old tuple; only the payload names its replacement. */
		if (update.new_block == InvalidBlockNumber || !OffsetNumberIsValid(update.new_offset)
			|| update.new_offset > MaxHeapTuplesPerPage)
			return;
		target.block = update.new_block;
		target.offset = update.new_offset;
		break;
	}
	default:
		return;
	}
	target.valid = true;
	candidate->local_creation_target = target;
}

static ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_freeze_data_internal(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolution *out, ClusterTxResolveReason *reason_out, bool allow_readthrough,
	ClusterRuntimeVisibilityDataDiagnostic *diagnostic)
{
	ClusterRuntimeVisibilityOriginPlanData *plan_data;
	ClusterUndoBlock0ResolvedRoot final_root;
	ClusterUndoBlock0Generation generation;
	ClusterUndoBlock0Generation final_generation;
	ClusterTxLocator canonical_locator;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	ClusterTxOutcome outcome;
	ClusterTxProofKind proof_kind = CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG;
	PGAlignedBlock block0;
	PGAlignedBlock data_page;
	PGAlignedBlock record_buf;
	const UndoRecordHeader *record;
	TTSlot exact_slot;
	FullTransactionId persisted_original = InvalidFullTransactionId;
	TransactionId top_xid = InvalidTransactionId;
	SCN commit_scn = InvalidScn;
	NodeId origin = InvalidNodeId;
	uint32 segment_id = 0;
	uint32 block_no = 0;
	uint16 tt_slot_offset = 0;
	uint16 row_offset = 0;
	size_t record_length = 0;
	uint32 tt_segment_id = 0;
	ClusterRuntimeVisibilityDataFailure failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_INPUT;
	ClusterUndoBlock0Result generation_result;
	ClusterUndoBlock0Result resident_copy_result;
	ClusterUndoBufResidentCopyResult data_copy_result = CLUSTER_UNDO_BUF_RESIDENT_NOT_ATTEMPTED;
	bool copied;
	bool extracted;

	if (diagnostic != NULL) {
		memset(diagnostic, 0, sizeof(*diagnostic));
		diagnostic->valid = true;
		diagnostic->generation_result = -1;
		diagnostic->resident_copy_result = -1;
	}

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (plan != NULL)
		memset(plan, 0, sizeof(*plan));
	if (reason_out != NULL)
		*reason_out = reason;
	memset(&final_root, 0, sizeof(final_root));
	memset(&generation, 0, sizeof(generation));
	memset(&final_generation, 0, sizeof(final_generation));
	memset(&canonical_locator, 0, sizeof(canonical_locator));

	if (locator == NULL || out == NULL || admission == NULL || guard == NULL || root == NULL
		|| plan == NULL
		|| (mode != CLUSTER_TX_RESOLVE_VISIBILITY && mode != CLUSTER_TX_RESOLVE_TERMINAL_CENSUS)) {
		reason = locator == NULL ? CLUSTER_TX_RESOLVE_BAD_LOCATOR : CLUSTER_TX_RESOLVE_PROTOCOL;
		goto failed;
	}
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_ADMISSION;
	if (!cluster_runtime_visibility_admission_current(mode, admission)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_UBA;
	if (!uba_decode(locator->uba, &segment_id, &block_no, &tt_slot_offset, &row_offset)
		|| block_no == 0) {
		reason = CLUSTER_TX_RESOLVE_BAD_UBA;
		goto failed;
	}
	origin = uba_origin_node_id(locator->uba);
	if (origin == InvalidNodeId) {
		reason = CLUSTER_TX_RESOLVE_BAD_UBA;
		goto failed;
	}
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_ORIGIN;
	if (cluster_node_id < 0 || origin != (NodeId)cluster_node_id)
		goto failed;

	plan_data = cluster_runtime_visibility_origin_plan_data(plan);
	plan_data->data_logical.owner_instance = (uint8)((uint32)origin + 1);
	plan_data->data_logical.segment_id = segment_id;
	generation_result = cluster_undo_block0_current_sample_generation(guard, root, &generation);
	if (diagnostic != NULL) {
		diagnostic->generation_result = generation_result;
		diagnostic->generation_known = generation.known;
		diagnostic->generation_value = generation.value;
	}
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_GENERATION_SAMPLE;
	if (generation_result != CLUSTER_UNDO_BLOCK0_OK)
		goto failed;
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_GENERATION_UNKNOWN;
	if (!generation.known)
		goto failed;
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_GENERATION_OVERFLOW;
	if (generation.value == UINT32_MAX)
		goto failed;
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_EXPECTED_GENERATION;
	if (expected_generation != NULL
		&& (!expected_generation->known || expected_generation->value == UINT32_MAX
			|| expected_generation->value != generation.value))
		goto failed;
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_RESIDENT_COPY;
	resident_copy_result
		= cluster_undo_block0_current_copy_resident(guard, root, &generation, block0.data);
	if (diagnostic != NULL)
		diagnostic->resident_copy_result = resident_copy_result;
	if (resident_copy_result != CLUSTER_UNDO_BLOCK0_OK)
		goto failed;
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_DATA_COPY;
	copied = cluster_runtime_visibility_origin_data_copy(
		segment_id, plan_data->data_logical.owner_instance, block_no, data_page.data,
		allow_readthrough, diagnostic != NULL ? &data_copy_result : NULL);
	if (diagnostic != NULL) {
		diagnostic->data_copy_attempted = true;
		diagnostic->data_copied = copied;
		diagnostic->data_copy_result = data_copy_result;
	}
	if (!copied)
		goto failed;
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_RECORD_EXTRACT;
	extracted = cluster_cr_r4_extract_resident_record(data_page.data, locator, record_buf.data,
													  &record_length, &canonical_locator);
	if (diagnostic != NULL) {
		diagnostic->record_extract_attempted = true;
		diagnostic->record_extracted = extracted;
		diagnostic->record_length = record_length;
	}
	if (!extracted)
		goto failed;
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_RECORD_SHORT;
	if (record_length < sizeof(UndoRecordHeader))
		goto failed;

	record = (const UndoRecordHeader *)record_buf.data;
	tt_segment_id = record->tt_slot_segment_id;
	if (diagnostic != NULL)
		diagnostic->tt_segment_id = tt_segment_id;
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_TT_DOMAIN;
	if (tt_segment_id == 0 || tt_segment_id > UINT16_MAX
		|| ((tt_segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) + 1
			   != plan_data->data_logical.owner_instance
		|| tt_slot_offset >= TT_SLOTS_PER_SEGMENT)
		goto failed;

	plan_data->magic = CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC;
	plan_data->valid = true;
	plan_data->mode = mode;
	plan_data->locator = *locator;
	plan_data->canonical_locator = canonical_locator;
	plan_data->data_root = *root;
	plan_data->data_generation = generation;
	plan_data->data_block_no = block_no;
	plan_data->tt_slot_offset = tt_slot_offset;
	plan_data->record_length = record_length;
	memcpy(plan_data->record_buf.data, record_buf.data, record_length);
	plan_data->tt_logical.owner_instance = plan_data->data_logical.owner_instance;
	plan_data->tt_logical.segment_id = tt_segment_id;
	if (tt_segment_id != segment_id) {
		if (reason_out != NULL)
			*reason_out = CLUSTER_TX_RESOLVE_NONE;
		return CLUSTER_RUNTIME_VISIBILITY_ORIGIN_NEEDS_CANONICAL;
	}

	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_CANONICAL;
	if (!cluster_vis_tt_block_slot_read(block0.data, plan_data->tt_logical.segment_id,
			plan_data->tt_logical.owner_instance, generation.value, tt_slot_offset,
			&exact_slot, &persisted_original))
		goto failed;
	outcome = cluster_runtime_visibility_origin_candidate_decide(
		"freeze_data", &canonical_locator, mode, tt_segment_id, generation.value, tt_slot_offset,
		root, guard, &exact_slot, &top_xid, &proof_kind, &commit_scn, &reason, NULL);
	if (outcome == CLUSTER_TX_UNKNOWN
		&& cluster_runtime_visibility_origin_recycled_abort_candidate(
			&canonical_locator, mode, &exact_slot, generation.value, NULL)) {
		outcome = CLUSTER_TX_ABORTED;
		top_xid = canonical_locator.xid;
		proof_kind = CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG;
		commit_scn = InvalidScn;
		plan_data->candidate_recycled_abort = true;
	}
	if (outcome == CLUSTER_TX_UNKNOWN)
		goto failed;
	plan_data->candidate.locator_echo = canonical_locator;
	plan_data->candidate.top_xid = top_xid;
	plan_data->candidate.outcome = outcome;
	plan_data->candidate.proof_kind = proof_kind;
	plan_data->candidate.commit_scn = commit_scn;
	cluster_runtime_visibility_origin_candidate_stamp(&plan_data->candidate, admission);
	/* Already sampled canonical identity; no extra lookup or authority. */
	plan_data->candidate.local_canonical.segment_id = plan_data->tt_logical.segment_id;
	plan_data->candidate.local_canonical.xid = plan_data->canonical_locator.xid;
	plan_data->candidate.local_canonical.slot_offset = plan_data->tt_slot_offset;
	plan_data->candidate.local_canonical.wrap = plan_data->canonical_locator.tt_wrap;
	plan_data->candidate.local_canonical_generation = generation.value;
	plan_data->candidate.local_canonical_valid = true;
	if (!cluster_runtime_visibility_origin_original_full_xid(
			&plan_data->candidate, mode, admission, root, false, persisted_original))
		goto failed;
	failure = CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_FINAL_RECHECK;
	if (plan_data->candidate.authority.origin_epoch != admission->formation_epoch
		|| XLogRecPtrIsInvalid(plan_data->candidate.authority.live_hwm_lsn)
		|| !SCN_VALID(plan_data->candidate.authority.authority_scn)
		|| cluster_undo_block0_current_sample_generation(guard, root, &final_generation)
			   != CLUSTER_UNDO_BLOCK0_OK
		|| !final_generation.known || final_generation.value != generation.value
		|| !cluster_runtime_visibility_resolve_root_admitted(
			mode, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
			plan_data->data_logical.owner_instance, plan_data->data_logical.segment_id, &final_root)
		|| !cluster_runtime_visibility_candidate_root_matches(root, &final_root)
		|| !cluster_runtime_visibility_admission_current(mode, admission)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	plan_data->canonical_root = *root;
	cluster_runtime_visibility_origin_creation_target(plan_data->record_buf.data,
													 plan_data->record_length, &plan_data->candidate);
	cluster_runtime_visibility_origin_aborted_xmax_target(plan_data->record_buf.data,
													 plan_data->record_length, &plan_data->candidate);
	cluster_runtime_visibility_terminal_publish(&plan_data->candidate, &plan_data->canonical_root,
												 plan_data->candidate_recycled_abort);
	*out = plan_data->candidate;
	plan_data->candidate_valid = true;
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return CLUSTER_RUNTIME_VISIBILITY_ORIGIN_COMPLETE;

failed:
	if (diagnostic != NULL)
		diagnostic->first_failure = failure;
	if (plan != NULL)
		memset(plan, 0, sizeof(*plan));
	if (reason_out != NULL)
		*reason_out = reason;
	return CLUSTER_RUNTIME_VISIBILITY_ORIGIN_FAILED;
}

ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_freeze_data_held(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolution *out, ClusterTxResolveReason *reason_out)
{
	return cluster_runtime_visibility_origin_plan_freeze_data_internal(
		locator, mode, admission, expected_generation, guard, root, plan, out, reason_out, false,
		NULL);
}

ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_freeze_data_observed_held(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolution *out, ClusterTxResolveReason *reason_out,
	ClusterRuntimeVisibilityDataDiagnostic *diagnostic)
{
	return cluster_runtime_visibility_origin_plan_freeze_data_internal(
		locator, mode, admission, expected_generation, guard, root, plan, out, reason_out, false,
		diagnostic);
}

/* Discovery contributes identity only. The canonical sample must precede a
 * subsequent original DATA current acquisition, even for the same segment. */
static ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_freeze_operation_internal(
	const ClusterTxLocator *locator, const ClusterSavepointOperation *expected,
	const ClusterSavepointReaderIdentity *retained, const ClusterItlSlotData *head,
	const BufferTag *tag, ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolveReason *reason_out, bool allow_readthrough,
	const ClusterSavepointOperationKey *mx_key)
{
	ClusterRuntimeVisibilityOriginPlanData *data;
	ClusterUndoBlock0Generation generation = { 0 };
	ClusterSavepointReaderRecord decoded;
	bool discovered;
	PGAlignedBlock page;
	uint32 segment, block;
	uint16 slot, row;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;

	if (plan != NULL)
		memset(plan, 0, sizeof(*plan));
	if (locator == NULL || (mx_key == NULL && expected == NULL && (head == NULL || tag == NULL))
		|| admission == NULL
		|| (mx_key != NULL && (expected != NULL || retained != NULL || head != NULL || tag != NULL))
		|| (expected != NULL && retained != NULL) || guard == NULL || root == NULL || plan == NULL
		|| (mode != CLUSTER_TX_RESOLVE_VISIBILITY && mode != CLUSTER_TX_RESOLVE_TERMINAL_CENSUS)) {
		reason = CLUSTER_TX_RESOLVE_PROTOCOL;
		goto failed;
	}
	if (!cluster_runtime_visibility_admission_current(mode, admission)
		|| !uba_decode_record(locator->uba, &segment, &block, &slot, &row) || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES
		|| uba_origin_node_id(locator->uba) != (NodeId)cluster_node_id)
		goto failed;
	data = cluster_runtime_visibility_origin_plan_data(plan);
	data->data_logical.owner_instance = (uint8)(cluster_node_id + 1);
	data->data_logical.segment_id = segment;
	if (cluster_undo_block0_current_sample_generation(guard, root, &generation)
			!= CLUSTER_UNDO_BLOCK0_OK
		|| !generation.known || generation.value == UINT32_MAX
		|| (expected_generation != NULL
			&& (!expected_generation->known || expected_generation->value != generation.value))
		|| !cluster_runtime_visibility_origin_data_copy(segment, data->data_logical.owner_instance,
														block, page.data, allow_readthrough, NULL))
		goto failed;
	if (mx_key != NULL)
		discovered
			= cluster_savepoint_reader_discover_mx_operation(mx_key, page.data, &data->operation);
	else if (retained != NULL)
		discovered = cluster_savepoint_reader_discover_retained_head(retained, head, tag, locator,
																	 page.data, &data->operation);
	else if (expected != NULL)
		discovered = expected->operation_sequence == 0
						 ? cluster_savepoint_reader_discover_own_head(expected, head, tag, locator,
																	  page.data, &data->operation)
						 : cluster_savepoint_reader_identity_from_operation(expected, locator,
																			&data->operation);
	else
		discovered = cluster_savepoint_reader_discover_head(head, tag, locator, page.data,
															&data->operation);
	if (!discovered)
		goto failed;
	data->locator = data->canonical_locator = *locator;
	data->locator.tt_wrap = data->canonical_locator.tt_wrap = data->operation.canonical.wrap;
	if (!cluster_savepoint_reader_extract_identity(&data->operation, &data->locator, page.data,
												   data->record_buf.data, &data->record_length,
												   &decoded))
		goto failed;
	data->magic = CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC;
	data->valid = true;
	data->operation_plan = true;
	data->mode = mode;
	data->data_root = *root;
	data->data_generation = generation;
	data->data_block_no = block;
	data->tt_slot_offset = slot;
	data->tt_logical.segment_id = data->operation.canonical.segment_id;
	data->tt_logical.owner_instance
		= (uint8)((data->tt_logical.segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE + 1);
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return CLUSTER_RUNTIME_VISIBILITY_ORIGIN_NEEDS_CANONICAL;

failed:
	if (plan != NULL)
		memset(plan, 0, sizeof(*plan));
	if (reason_out != NULL)
		*reason_out = reason;
	return CLUSTER_RUNTIME_VISIBILITY_ORIGIN_FAILED;
}

ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_freeze_operation_held(
	const ClusterTxLocator *locator, const ClusterSavepointOperation *expected,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolveReason *reason_out)
{
	return cluster_runtime_visibility_origin_plan_freeze_operation_internal(
		locator, expected, NULL, NULL, NULL, mode, admission, expected_generation, guard, root,
		plan, reason_out, false, NULL);
}

ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_discover_operation_head_held(
	const ClusterTxLocator *locator, const ClusterItlSlotData *head, const BufferTag *tag,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolveReason *reason_out)
{
	return cluster_runtime_visibility_origin_plan_freeze_operation_internal(
		locator, NULL, NULL, head, tag, mode, admission, expected_generation, guard, root, plan,
		reason_out, false, NULL);
}

ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_discover_peer_held(
	const ClusterTxLocator *locator, const ClusterR4OperationRequest *request,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolveReason *reason_out)
{
	if (!ClusterR4OperationRequestValid(request)) {
		if (reason_out != NULL)
			*reason_out = CLUSTER_TX_RESOLVE_PROTOCOL;
		return CLUSTER_RUNTIME_VISIBILITY_ORIGIN_FAILED;
	}
	return cluster_runtime_visibility_origin_plan_freeze_operation_internal(
		locator, NULL, request->retained ? &request->identity : NULL, &request->head, &request->tag,
		mode, admission, expected_generation, guard, root, plan, reason_out, false, NULL);
}

bool
cluster_runtime_visibility_origin_plan_canonical_logical(
	const ClusterRuntimeVisibilityOriginPlan *plan, ClusterUndoBlock0LogicalKey *logical_out)
{
	const ClusterRuntimeVisibilityOriginPlanData *plan_data
		= cluster_runtime_visibility_origin_plan_data_const(plan);

	if (plan_data == NULL || logical_out == NULL
		|| plan_data->magic != CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC || !plan_data->valid
		|| plan_data->candidate_valid
		|| (!plan_data->operation_plan
			&& plan_data->tt_logical.segment_id == plan_data->data_logical.segment_id))
		return false;
	*logical_out = plan_data->tt_logical;
	return true;
}

bool
cluster_runtime_visibility_origin_plan_canonical_physical(
	const ClusterRuntimeVisibilityOriginPlan *plan, ClusterTTSlotPhysicalLocator *locator_out,
	bool *same_segment_out)
{
	const ClusterRuntimeVisibilityOriginPlanData *plan_data
		= cluster_runtime_visibility_origin_plan_data_const(plan);

	if (locator_out != NULL)
		memset(locator_out, 0, sizeof(*locator_out));
	if (same_segment_out != NULL)
		*same_segment_out = false;
	if (plan_data == NULL || locator_out == NULL || same_segment_out == NULL
		|| plan_data->magic != CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC || !plan_data->valid
		|| plan_data->tt_logical.segment_id == 0
		|| !TransactionIdIsNormal(plan_data->canonical_locator.xid)
		|| plan_data->canonical_locator.tt_wrap == TT_WRAP_INVALID
		|| plan_data->canonical_locator.tt_wrap > TT_WRAP_MAX
		|| plan_data->tt_slot_offset >= TT_SLOTS_PER_SEGMENT)
		return false;

	locator_out->segment_id = plan_data->tt_logical.segment_id;
	locator_out->xid = plan_data->canonical_locator.xid;
	locator_out->slot_offset = plan_data->tt_slot_offset;
	locator_out->wrap = plan_data->canonical_locator.tt_wrap;
	*same_segment_out = plan_data->tt_logical.segment_id == plan_data->data_logical.segment_id;
	return true;
}

bool
cluster_runtime_visibility_origin_plan_sample_canonical_held(
	ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolveReason *reason_out)
{
	ClusterRuntimeVisibilityOriginPlanData *plan_data
		= cluster_runtime_visibility_origin_plan_data(plan);
	ClusterUndoBlock0ResolvedRoot final_root;
	ClusterUndoBlock0Generation generation;
	ClusterUndoBlock0Generation final_generation;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	ClusterTxOutcome outcome;
	ClusterTxProofKind proof_kind = CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG;
	PGAlignedBlock block0;
	TTSlot exact_slot;
	FullTransactionId persisted_original = InvalidFullTransactionId;
	TransactionId top_xid = InvalidTransactionId;
	SCN commit_scn = InvalidScn;
	ClusterUndoBlock0Result generation_result;
	ClusterUndoBlock0Result resident_copy_result;
	bool root_sampled;
	bool admission_current;

	if (reason_out != NULL)
		*reason_out = reason;
	memset(&final_root, 0, sizeof(final_root));
	memset(&generation, 0, sizeof(generation));
	memset(&final_generation, 0, sizeof(final_generation));
	if (plan_data == NULL || admission == NULL || guard == NULL || root == NULL
		|| plan_data->magic != CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC || !plan_data->valid
		|| plan_data->candidate_valid || plan_data->mode != mode
		|| (!plan_data->operation_plan
			&& plan_data->tt_logical.segment_id == plan_data->data_logical.segment_id)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	memset(&plan_data->canonical_diagnostic, 0, sizeof(plan_data->canonical_diagnostic));
	plan_data->canonical_diagnostic.valid = true;
	plan_data->canonical_diagnostic.resident_copy_result = -1;
	plan_data->canonical_diagnostic.locator_xid = plan_data->canonical_locator.xid;
	plan_data->canonical_diagnostic.locator_wrap = plan_data->canonical_locator.tt_wrap;
	plan_data->canonical_diagnostic.tt_slot_offset = plan_data->tt_slot_offset;
	plan_data->canonical_diagnostic.root_id = root->root_id;
	plan_data->canonical_diagnostic.root_generation = root->root_generation;
	admission_current = cluster_runtime_visibility_admission_current(mode, admission);
	plan_data->canonical_diagnostic.initial_admission_current = admission_current;
	if (!admission_current) {
		plan_data->canonical_diagnostic.first_failure
			= CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_PLAN_CURRENT;
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	generation_result = cluster_undo_block0_current_sample_generation(guard, root, &generation);
	plan_data->canonical_diagnostic.generation_result = generation_result;
	plan_data->canonical_diagnostic.generation_known = generation.known;
	plan_data->canonical_diagnostic.generation_value = generation.value;
	if (generation_result != CLUSTER_UNDO_BLOCK0_OK) {
		plan_data->canonical_diagnostic.first_failure
			= CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_GENERATION_SAMPLE;
		goto failed;
	}
	if (!generation.known) {
		plan_data->canonical_diagnostic.first_failure
			= CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_GENERATION_UNKNOWN;
		goto failed;
	}
	if (generation.value == UINT32_MAX) {
		plan_data->canonical_diagnostic.first_failure
			= CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_GENERATION_OVERFLOW;
		goto failed;
	}
	resident_copy_result
		= cluster_undo_block0_current_copy_resident(guard, root, &generation, block0.data);
	plan_data->canonical_diagnostic.resident_copy_result = resident_copy_result;
	if (resident_copy_result != CLUSTER_UNDO_BLOCK0_OK) {
		plan_data->canonical_diagnostic.first_failure
			= CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_RESIDENT_COPY;
		goto failed;
	}
	if (!cluster_vis_tt_block_slot_read(block0.data, plan_data->tt_logical.segment_id,
			plan_data->tt_logical.owner_instance, generation.value, plan_data->tt_slot_offset,
			&exact_slot, &persisted_original)) {
		plan_data->canonical_diagnostic.first_failure
			= CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_SLOT_DOMAIN;
		goto failed;
	}
	/* Never admit a recycled/raw-xid fallback or another native parent as
	 * the canonical owner of this independently qualified operation. */
	if (plan_data->operation_plan
		&& ((plan_data->operation_plan != ORIGIN_PLAN_HISTORY_V1_UNKNOWN
			 && generation.value != plan_data->operation.canonical_generation)
			|| exact_slot.xid != plan_data->operation.canonical.xid
			|| exact_slot.wrap != plan_data->operation.canonical.wrap
			|| exact_slot.status < TT_SLOT_ACTIVE || exact_slot.status > TT_SLOT_ABORTED))
		goto failed;
	outcome = cluster_runtime_visibility_origin_candidate_decide(
		"sample_canonical", &plan_data->canonical_locator, mode, plan_data->tt_logical.segment_id,
		generation.value, plan_data->tt_slot_offset, root, guard, &exact_slot, &top_xid,
		&proof_kind, &commit_scn, &reason, &plan_data->canonical_diagnostic);
	if (outcome == CLUSTER_TX_UNKNOWN && !plan_data->operation_plan
		&& cluster_runtime_visibility_origin_recycled_abort_candidate(
			&plan_data->canonical_locator, mode, &exact_slot, generation.value,
			&plan_data->canonical_diagnostic)) {
		outcome = CLUSTER_TX_ABORTED;
		top_xid = plan_data->canonical_locator.xid;
		proof_kind = CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG;
		commit_scn = InvalidScn;
		plan_data->candidate_recycled_abort = true;
	}
	if (outcome == CLUSTER_TX_UNKNOWN)
		goto failed;
	if (plan_data->operation_plan
		&& (top_xid != plan_data->operation.canonical.xid
			|| proof_kind == CLUSTER_TX_PROOF_ORIGIN_SUBTRANS_TOP))
		goto failed;
	memset(&plan_data->candidate, 0, sizeof(plan_data->candidate));
	plan_data->candidate.locator_echo = plan_data->canonical_locator;
	plan_data->candidate.top_xid = top_xid;
	plan_data->candidate.outcome = outcome;
	plan_data->candidate.proof_kind = proof_kind;
	plan_data->candidate.commit_scn = commit_scn;
	cluster_runtime_visibility_origin_candidate_stamp(&plan_data->candidate, admission);
	/* Already sampled canonical identity; no extra lookup or authority. */
	plan_data->candidate.local_canonical.segment_id = plan_data->tt_logical.segment_id;
	plan_data->candidate.local_canonical.xid = plan_data->canonical_locator.xid;
	plan_data->candidate.local_canonical.slot_offset = plan_data->tt_slot_offset;
	plan_data->candidate.local_canonical.wrap = plan_data->canonical_locator.tt_wrap;
	plan_data->candidate.local_canonical_generation = generation.value;
	plan_data->candidate.local_canonical_valid = true;
	if (!cluster_runtime_visibility_origin_original_full_xid(
			&plan_data->candidate, mode, admission, root, plan_data->operation_plan != 0, persisted_original)) {
		plan_data->canonical_diagnostic.first_failure
			= CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_SLOT_IDENTITY;
		goto failed;
	}
	if (plan_data->candidate.authority.origin_epoch != admission->formation_epoch
		|| XLogRecPtrIsInvalid(plan_data->candidate.authority.live_hwm_lsn)
		|| !SCN_VALID(plan_data->candidate.authority.authority_scn)) {
		plan_data->canonical_diagnostic.first_failure
			= CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_AUTHORITY_STAMP;
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	generation_result
		= cluster_undo_block0_current_sample_generation(guard, root, &final_generation);
	if (generation_result != CLUSTER_UNDO_BLOCK0_OK || !final_generation.known
		|| final_generation.value != generation.value) {
		plan_data->canonical_diagnostic.first_failure
			= CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_GENERATION_RECHECK;
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	root_sampled = cluster_runtime_visibility_resolve_root_admitted(
		mode, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, plan_data->tt_logical.owner_instance,
		plan_data->tt_logical.segment_id, &final_root);
	plan_data->canonical_diagnostic.final_root_sampled = root_sampled;
	if (root_sampled) {
		plan_data->canonical_diagnostic.final_root_id = final_root.root_id;
		plan_data->canonical_diagnostic.final_root_generation = final_root.root_generation;
	}
	if (!root_sampled || !cluster_runtime_visibility_candidate_root_matches(root, &final_root)) {
		plan_data->canonical_diagnostic.first_failure
			= CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_ROOT_RECHECK;
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	admission_current = cluster_runtime_visibility_admission_current(mode, admission);
	plan_data->canonical_diagnostic.final_admission_current = admission_current;
	if (!admission_current) {
		plan_data->canonical_diagnostic.first_failure
			= CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_ADMISSION_RECHECK;
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	plan_data->canonical_diagnostic.first_failure
		= CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_NONE;
	plan_data->canonical_root = *root;
	plan_data->candidate_valid = true;
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return true;

failed:
	if (reason_out != NULL)
		*reason_out = reason;
	return false;
}

bool
cluster_runtime_visibility_origin_plan_canonical_diagnostic(
	const ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterRuntimeVisibilityCanonicalDiagnostic *out)
{
	const ClusterRuntimeVisibilityOriginPlanData *plan_data
		= cluster_runtime_visibility_origin_plan_data_const(plan);

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (plan_data == NULL || out == NULL
		|| plan_data->magic != CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC || !plan_data->valid
		|| !plan_data->canonical_diagnostic.valid)
		return false;
	*out = plan_data->canonical_diagnostic;
	return true;
}

static ClusterTxOutcome
cluster_runtime_visibility_origin_plan_recheck_data_internal(
	ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolution *out, char *data_out,
	ClusterTxResolveReason *reason_out, bool allow_readthrough)
{
	ClusterRuntimeVisibilityOriginPlanData *plan_data
		= cluster_runtime_visibility_origin_plan_data(plan);
	ClusterUndoBlock0ResolvedRoot final_root;
	ClusterUndoBlock0Generation generation;
	ClusterUndoBlock0Generation final_generation;
	ClusterTxLocator rechecked_locator;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	PGAlignedBlock data_page;
	PGAlignedBlock record_buf;
	size_t record_length = 0;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (reason_out != NULL)
		*reason_out = reason;
	memset(&final_root, 0, sizeof(final_root));
	memset(&generation, 0, sizeof(generation));
	memset(&final_generation, 0, sizeof(final_generation));
	memset(&rechecked_locator, 0, sizeof(rechecked_locator));
	if (plan_data == NULL || admission == NULL || guard == NULL || root == NULL || out == NULL
		|| plan_data->magic != CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC || !plan_data->valid
		|| plan_data->operation_plan || !plan_data->candidate_valid || plan_data->mode != mode
		|| !cluster_runtime_visibility_candidate_root_matches(&plan_data->data_root, root)
		|| !cluster_runtime_visibility_admission_current(mode, admission)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	if (cluster_undo_block0_current_sample_generation(guard, root, &generation)
			!= CLUSTER_UNDO_BLOCK0_OK
		|| !generation.known || generation.value != plan_data->data_generation.value
		|| !cluster_runtime_visibility_origin_data_copy(
			plan_data->data_logical.segment_id, plan_data->data_logical.owner_instance,
			plan_data->data_block_no, data_page.data, allow_readthrough, NULL)
		|| !cluster_cr_r4_extract_resident_record(data_page.data, &plan_data->locator,
												  record_buf.data, &record_length,
												  &rechecked_locator)
		|| record_length != plan_data->record_length
		|| memcmp(record_buf.data, plan_data->record_buf.data, record_length) != 0
		|| memcmp(&rechecked_locator, &plan_data->canonical_locator, sizeof(rechecked_locator)) != 0
		|| cluster_undo_block0_current_sample_generation(guard, root, &final_generation)
			   != CLUSTER_UNDO_BLOCK0_OK
		|| !final_generation.known || final_generation.value != plan_data->data_generation.value
		|| !cluster_runtime_visibility_resolve_root_admitted(
			mode, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
			plan_data->data_logical.owner_instance, plan_data->data_logical.segment_id, &final_root)
		|| !cluster_runtime_visibility_candidate_root_matches(root, &final_root)
		|| !cluster_runtime_visibility_admission_current(mode, admission)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	if (plan_data->candidate_recycled_abort
		&& !cluster_runtime_visibility_origin_recycled_abort_sample(
			&plan_data->canonical_locator, &plan_data->canonical_diagnostic))
		goto failed;
	cluster_runtime_visibility_origin_creation_target(record_buf.data, record_length,
													 &plan_data->candidate);
	cluster_runtime_visibility_origin_aborted_xmax_target(record_buf.data, record_length,
													 &plan_data->candidate);
	cluster_runtime_visibility_terminal_publish(&plan_data->candidate, &plan_data->canonical_root,
												 plan_data->candidate_recycled_abort);
	*out = plan_data->candidate;
	if (data_out != NULL)
		memcpy(data_out, data_page.data, BLCKSZ);
	plan_data->valid = false;
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return out->outcome;

failed:
	if (reason_out != NULL)
		*reason_out = reason;
	return CLUSTER_TX_UNKNOWN;
}

ClusterTxOutcome
cluster_runtime_visibility_origin_plan_recheck_data_held(
	ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolution *out,
	ClusterTxResolveReason *reason_out)
{
	return cluster_runtime_visibility_origin_plan_recheck_data_internal(
		plan, mode, admission, guard, root, out, NULL, reason_out, false);
}

ClusterTxOutcome
cluster_runtime_visibility_origin_plan_copy_data_held(
	ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolution *out, char data_out[BLCKSZ],
	ClusterTxResolveReason *reason_out)
{
	if (data_out == NULL) {
		if (out != NULL)
			memset(out, 0, sizeof(*out));
		if (reason_out != NULL)
			*reason_out = CLUSTER_TX_RESOLVE_PROTOCOL;
		return CLUSTER_TX_UNKNOWN;
	}
	return cluster_runtime_visibility_origin_plan_recheck_data_internal(
		plan, mode, admission, guard, root, out, data_out, reason_out, false);
}

/* Only the single disposition byte may change, and never DISCARDED->LIVE.
 * Both records have already passed the exact operation decoder. */
static bool
cluster_runtime_visibility_operation_record_matches(
	const ClusterRuntimeVisibilityOriginPlanData *plan, const char *current, size_t length)
{
	size_t effect;
	uint8 previous;
	uint8 next;

	if (plan->operation.operation_sequence == 0)
		return length == plan->record_length && memcmp(plan->record_buf.data, current, length) == 0;
	if (length != plan->record_length || length < sizeof(UndoOperationTrailer))
		return false;
	effect = length - sizeof(UndoOperationTrailer) + offsetof(UndoOperationTrailer, effect_state);
	previous = (uint8)plan->record_buf.data[effect];
	next = (uint8)current[effect];
	return (previous == CLUSTER_SAVEPOINT_EFFECT_LIVE || previous == next)
		   && memcmp(plan->record_buf.data, current, effect) == 0
		   && memcmp(plan->record_buf.data + effect + 1, current + effect + 1, length - effect - 1)
				  == 0;
}

static ClusterTxOutcome
cluster_runtime_visibility_origin_plan_copy_operation_internal(
	ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolution *top_out,
	ClusterSavepointReaderRecord *operation_out, char data_out[BLCKSZ],
	ClusterTxResolveReason *reason_out, bool allow_readthrough)
{
	ClusterRuntimeVisibilityOriginPlanData *data
		= cluster_runtime_visibility_origin_plan_data(plan);
	ClusterUndoBlock0ResolvedRoot final_root;
	ClusterUndoBlock0Generation generation = { 0 }, final_generation = { 0 };
	ClusterSavepointReaderRecord decoded;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
	PGAlignedBlock page;
	PGAlignedBlock record;
	size_t length;

	if (top_out != NULL)
		memset(top_out, 0, sizeof(*top_out));
	if (operation_out != NULL)
		memset(operation_out, 0, sizeof(*operation_out));
	if (data == NULL || admission == NULL || guard == NULL || root == NULL || top_out == NULL
		|| operation_out == NULL || data_out == NULL
		|| data->magic != CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC || !data->valid
		|| data->operation_plan != ORIGIN_PLAN_OPERATION || !data->candidate_valid
		|| data->candidate_recycled_abort || data->mode != mode
		|| !cluster_runtime_visibility_candidate_root_matches(&data->data_root, root)
		|| !cluster_runtime_visibility_admission_current(mode, admission))
		goto failed;
	if (cluster_undo_block0_current_sample_generation(guard, root, &generation)
			!= CLUSTER_UNDO_BLOCK0_OK
		|| !generation.known || generation.value != data->data_generation.value
		|| !cluster_runtime_visibility_origin_data_copy(
			data->data_logical.segment_id, data->data_logical.owner_instance, data->data_block_no,
			page.data, allow_readthrough, NULL)
		|| !cluster_savepoint_reader_extract_identity(&data->operation, &data->locator, page.data,
													  record.data, &length, &decoded)
		|| !cluster_runtime_visibility_operation_record_matches(data, record.data, length)
		|| cluster_undo_block0_current_sample_generation(guard, root, &final_generation)
			   != CLUSTER_UNDO_BLOCK0_OK
		|| !final_generation.known || final_generation.value != data->data_generation.value
		|| !cluster_runtime_visibility_resolve_root_admitted(
			mode, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, data->data_logical.owner_instance,
			data->data_logical.segment_id, &final_root)
		|| !cluster_runtime_visibility_candidate_root_matches(root, &final_root)
		|| !cluster_runtime_visibility_admission_current(mode, admission))
		goto failed;
	/* Publish the sampled top and newly read disposition together. Do not
	 * upgrade ACTIVE, synthesize child ABORTED, or populate ordinary memo/
	 * creation/xmax projections whose consumers cannot interpret operations. */
	*top_out = data->candidate;
	*operation_out = decoded;
	memcpy(data_out, page.data, BLCKSZ);
	data->valid = false;
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return top_out->outcome;

failed:
	if (reason_out != NULL)
		*reason_out = reason;
	return CLUSTER_TX_UNKNOWN;
}

ClusterTxOutcome
cluster_runtime_visibility_origin_plan_copy_operation_held(
	ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolution *top_out,
	ClusterSavepointReaderRecord *operation_out, char data_out[BLCKSZ],
	ClusterTxResolveReason *reason_out)
{
	return cluster_runtime_visibility_origin_plan_copy_operation_internal(
		plan, mode, admission, guard, root, top_out, operation_out, data_out, reason_out, false);
}

ClusterTxOutcome
cluster_runtime_visibility_origin_plan_copy_peer_held(
	ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolution *top_out,
	ClusterR4PeerOperationProof *peer_out, char data_out[BLCKSZ],
	ClusterTxResolveReason *reason_out)
{
	ClusterRuntimeVisibilityOriginPlanData *data
		= cluster_runtime_visibility_origin_plan_data(plan);
	ClusterSavepointReaderRecord decoded;
	ClusterTxOutcome outcome;
	if (peer_out != NULL)
		memset(peer_out, 0, sizeof(*peer_out));
	/* The DATA tail is a compare challenge, never its own FullXid source.
	 * F's exact original/retained source must have been sampled under TT;
	 * absence cannot cause another acquisition or a raw-xid fallback. */
	if (data == NULL || peer_out == NULL || top_out == NULL
		|| data->magic != CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC || !data->valid
		|| data->operation_plan != ORIGIN_PLAN_OPERATION || !data->candidate_valid
		|| !FullTransactionIdIsNormal(data->candidate.local_original_full_xid)
		|| !FullTransactionIdEquals(data->candidate.local_original_full_xid,
									data->operation.top_fxid)) {
		if (top_out != NULL)
			memset(top_out, 0, sizeof(*top_out));
		if (reason_out != NULL)
			*reason_out = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
		return CLUSTER_TX_UNKNOWN;
	}
	outcome = cluster_runtime_visibility_origin_plan_copy_operation_held(
		plan, mode, admission, guard, root, top_out, &decoded, data_out, reason_out);
	if (outcome == CLUSTER_TX_UNKNOWN)
		return outcome;
	peer_out->identity = data->operation;
	peer_out->flags = data->operation.operation_sequence != 0 ? CLUSTER_R4_OPERATION_CHILD
															  : CLUSTER_R4_OPERATION_V1;
	peer_out->effect = data->operation.operation_sequence != 0 ? decoded.operation.effect_state : 0;
	peer_out->record_format = data->operation.operation_sequence != 0 ? 2 : 1;
	peer_out->outcome = outcome;
	peer_out->proof_kind = top_out->proof_kind;
	peer_out->commit_scn = top_out->commit_scn;
	peer_out->admission_generation = admission->record_generation;
	peer_out->uba = data->locator.uba;
	return outcome;
}

#define CLUSTER_OPERATION_ORIGIN_READ_MAGIC UINT32_C(0x4f505244)

/* History is a strategy of the original plan, not a second authority
 * service. A V1 DATA capture intentionally has no original FullXid. */
static bool
cluster_runtime_visibility_history_scope_current(const ClusterMxHistoryRequest *request,
												 ClusterTxResolveMode mode,
												 const ClusterSemanticAdmissionToken *admission)
{
	return request != NULL && admission != NULL
		   && (mode == CLUSTER_TX_RESOLVE_VISIBILITY || mode == CLUSTER_TX_RESOLVE_TERMINAL_CENSUS)
		   && (request->edge_kind != CMXH_CREATOR_ROOT
			   || mode == CLUSTER_TX_RESOLVE_TERMINAL_CENSUS)
		   && !(request->flags & CLUSTER_MX_HISTORY_CANCEL)
		   && request->feature_bit == admission->feature_bit
		   && request->admission_generation == admission->record_generation
		   && request->read_epoch == admission->formation_epoch
		   && request->forward.epoch == admission->formation_epoch
		   && request->forward.master_node == cluster_node_id
		   && cluster_runtime_visibility_admission_current(mode, admission);
}

static bool
cluster_runtime_visibility_history_plan(const ClusterRuntimeVisibilityOriginPlanData *data)
{
	return data != NULL && data->magic == CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC
		   && data->operation_plan >= ORIGIN_PLAN_HISTORY_V1_UNKNOWN
		   && data->operation_plan <= ORIGIN_PLAN_HISTORY_CONTROL;
}

static ClusterHistoryColdStats history_cold_stats;
StaticAssertDecl(sizeof(ClusterHistoryColdStats) == 128, "history cold observation size");
static const uint64 history_cold_bounds_us[CLUSTER_HISTORY_COLD_HIST_BUCKETS]
	= { 10, 50, 100, 500, 1000, 5000, 10000, 50000, 100000, 1000000, UINT64_MAX };

static ClusterHistoryDataStep
cluster_runtime_visibility_history_prepare_locator_held(const ClusterTxLocator *locator,
	bool expect_generation, uint32 expected_generation, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, volatile bool *cold_read_available)
{
	ClusterUndoBlock0Generation generation = { false, 0 }, final_generation = { false, 0 };
	ClusterUndoBlock0ResolvedRoot current_root;
	ClusterUndoBufPin pin;
	volatile ClusterUndoBufReadObservation observation = { false, 0 };
	volatile bool pool_ok = false;
	PGAlignedBlock page;
	instr_time start, elapsed;
	uint32 segment, block;
	uint16 slot, row;
	uint8 owner;

	if (CritSectionCount != 0 || locator == NULL || cold_read_available == NULL
		|| guard == NULL || root == NULL
		|| !uba_decode_record(locator->uba, &segment, &block, &slot, &row)
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES
		|| uba_origin_node_id(locator->uba) != (NodeId)cluster_node_id)
		return CLUSTER_HISTORY_DATA_FAILED;
	owner = (uint8)(cluster_node_id + 1);
	if (!cluster_runtime_visibility_resolve_root_admitted(
			mode, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner, segment, &current_root)
		|| !cluster_runtime_visibility_candidate_root_matches(root, &current_root)
		|| cluster_undo_block0_current_sample_generation(guard, root, &generation)
			   != CLUSTER_UNDO_BLOCK0_OK
		|| !generation.known || generation.value == UINT32_MAX
		|| (expect_generation && expected_generation != generation.value))
		return CLUSTER_HISTORY_DATA_FAILED;
	if (cluster_undo_buf_copy_resident(segment, owner, block, page.data))
		return CLUSTER_HISTORY_DATA_READY;
	if (!*cold_read_available)
		return CLUSTER_HISTORY_DATA_DEFERRED;
	/* Consume before the call: ERROR and cache races cannot reset the budget. */
	*cold_read_available = false;
	INSTR_TIME_SET_CURRENT(start);
	PG_TRY();
	{
		char *bytes = cluster_undo_buf_pin_observed(segment, owner, block, CLUSTER_UNDO_BUF_SHARED,
													&pin, &observation);
		if (bytes != NULL) {
			cluster_undo_buf_unpin(&pin);
			pool_ok = true;
		}
	}
	PG_FINALLY();
	{
		INSTR_TIME_SET_CURRENT(elapsed);
		INSTR_TIME_SUBTRACT(elapsed, start);
		history_cold_stats.drain_ns += Max(INT64CONST(0), INSTR_TIME_GET_NANOSEC(elapsed));
		if (observation.read_started) {
			uint64 us = observation.read_ns / 1000 + (observation.read_ns % 1000 != 0);
			history_cold_stats.reads++;
			history_cold_stats.read_failures += !pool_ok;
			history_cold_stats.read_ns += observation.read_ns;
			history_cold_stats.max_read_ns
				= Max(history_cold_stats.max_read_ns, observation.read_ns);
			for (int i = 0; i < CLUSTER_HISTORY_COLD_HIST_BUCKETS; i++)
				if (us <= history_cold_bounds_us[i]) {
					history_cold_stats.histogram[i]++;
					break;
				}
		}
	}
	PG_END_TRY();
	if (!pool_ok
		|| cluster_undo_block0_current_sample_generation(guard, root, &final_generation)
			   != CLUSTER_UNDO_BLOCK0_OK
		|| !final_generation.known || final_generation.value != generation.value
		|| !cluster_runtime_visibility_resolve_root_admitted(
			mode, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner, segment, &current_root)
		|| !cluster_runtime_visibility_candidate_root_matches(root, &current_root))
		return CLUSTER_HISTORY_DATA_FAILED;
	return CLUSTER_HISTORY_DATA_READY;
}

ClusterHistoryDataStep
cluster_runtime_visibility_history_prepare_data_held(const ClusterMxHistoryRequest *request,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterUndoBlock0CurrentGuard *guard, const ClusterUndoBlock0ResolvedRoot *root,
	volatile bool *cold_read_available)
{
	ClusterHistoryDataStep step;
	if (!cluster_runtime_visibility_history_scope_current(request, mode, admission))
		return CLUSTER_HISTORY_DATA_FAILED;
	step = cluster_runtime_visibility_history_prepare_locator_held(&request->locator,
		(request->flags & CLUSTER_MX_HISTORY_EXPECT_DATA_GENERATION) != 0,
		request->expected_data_generation, mode, admission, guard, root, cold_read_available);
	return step == CLUSTER_HISTORY_DATA_READY
		&& !cluster_runtime_visibility_history_scope_current(request, mode, admission)
		? CLUSTER_HISTORY_DATA_FAILED : step;
}

ClusterHistoryDataStep
cluster_runtime_visibility_mx_history_prepare_data_held(const ClusterTxLocator *locator,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterUndoBlock0CurrentGuard *guard, const ClusterUndoBlock0ResolvedRoot *root,
	volatile bool *cold_read_available)
{
	ClusterHistoryDataStep step;
	if ((mode != CLUSTER_TX_RESOLVE_VISIBILITY && mode != CLUSTER_TX_RESOLVE_TERMINAL_CENSUS)
		|| !cluster_runtime_visibility_admission_current(mode, admission))
		return CLUSTER_HISTORY_DATA_FAILED;
	step = cluster_runtime_visibility_history_prepare_locator_held(locator, false, 0,
		mode, admission, guard, root, cold_read_available);
	return step == CLUSTER_HISTORY_DATA_READY
		&& !cluster_runtime_visibility_admission_current(mode, admission)
		? CLUSTER_HISTORY_DATA_FAILED : step;
}

void
cluster_runtime_visibility_history_cold_snapshot(ClusterHistoryColdStats *out)
{
	if (out != NULL)
		*out = history_cold_stats;
}

static uint64
history_cold_quantile_upper_us(unsigned percent)
{
	uint64 rank = (history_cold_stats.reads / 100) * percent
				  + ((history_cold_stats.reads % 100) * percent + 99) / 100;
	uint64 count = 0;
	uint64 max_us
		= history_cold_stats.max_read_ns / 1000 + (history_cold_stats.max_read_ns % 1000 != 0);
	if (rank == 0)
		return 0;
	for (int i = 0; i < CLUSTER_HISTORY_COLD_HIST_BUCKETS; i++) {
		count += history_cold_stats.histogram[i];
		if (count >= rank)
			return Min(history_cold_bounds_us[i], max_us);
	}
	return max_us;
}

void
cluster_runtime_visibility_history_cold_dump(char *out, Size capacity)
{
	if (out == NULL || capacity == 0)
		return;
	snprintf(out, capacity,
			 "reads=" UINT64_FORMAT " read_failures=" UINT64_FORMAT " read_ns=" UINT64_FORMAT
			 " drain_ns=" UINT64_FORMAT " p50_le_us=" UINT64_FORMAT " p99_le_us=" UINT64_FORMAT
			 " max_read_ns=" UINT64_FORMAT,
			 history_cold_stats.reads, history_cold_stats.read_failures, history_cold_stats.read_ns,
			 history_cold_stats.drain_ns, history_cold_quantile_upper_us(50),
			 history_cold_quantile_upper_us(99), history_cold_stats.max_read_ns);
}

ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_freeze_history_held(
	const ClusterMxHistoryRequest *request, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterMxHistoryRecord *record_out, ClusterTxResolveReason *reason_out)
{
	ClusterRuntimeVisibilityOriginPlanData *data;
	ClusterUndoBlock0Generation generation = { false, 0 }, final_generation = { false, 0 };
	ClusterMxHistoryRecord record;
	PGAlignedBlock page;
	uint32 segment, block;
	uint16 slot, row;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;

	if (record_out != NULL)
		memset(record_out, 0, sizeof(*record_out));
	if (plan != NULL)
		memset(plan, 0, sizeof(*plan));
	if (plan == NULL || guard == NULL || root == NULL
		|| !cluster_runtime_visibility_history_scope_current(request, mode, admission)
		|| !uba_decode_record(request->locator.uba, &segment, &block, &slot, &row)
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES
		|| uba_origin_node_id(request->locator.uba) != (NodeId)cluster_node_id)
		goto failed;
	data = cluster_runtime_visibility_origin_plan_data(plan);
	data->data_logical.owner_instance = (uint8)(cluster_node_id + 1);
	data->data_logical.segment_id = segment;
	if (cluster_undo_block0_current_sample_generation(guard, root, &generation)
			!= CLUSTER_UNDO_BLOCK0_OK
		|| !generation.known || generation.value == UINT32_MAX
		|| ((request->flags & CLUSTER_MX_HISTORY_EXPECT_DATA_GENERATION)
			&& request->expected_data_generation != generation.value)
		|| !cluster_runtime_visibility_origin_data_copy(segment, data->data_logical.owner_instance,
														block, page.data, false, NULL)
		|| !cluster_mx_history_record_capture(request, page.data, data->record_buf.data, &record)
		|| cluster_undo_block0_current_sample_generation(guard, root, &final_generation)
			   != CLUSTER_UNDO_BLOCK0_OK
		|| !final_generation.known || generation.value != final_generation.value
		|| !cluster_runtime_visibility_history_scope_current(request, mode, admission))
		goto failed;
	data->operation = record.identity;
	data->operation_plan
		= record.record_class == CMXH_V1_TOP
			  ? (record.canonical_generation_known ? ORIGIN_PLAN_HISTORY_V1_OWNER
												   : ORIGIN_PLAN_HISTORY_V1_UNKNOWN)
			  : (record.record_class == CMXH_OPERATION ? ORIGIN_PLAN_HISTORY_OPERATION
													   : ORIGIN_PLAN_HISTORY_CONTROL);
	data->locator = data->canonical_locator = request->locator;
	data->locator.tt_wrap = data->canonical_locator.tt_wrap = record.identity.canonical.wrap;
	data->magic = CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC;
	data->valid = true;
	data->mode = mode;
	data->data_root = *root;
	data->data_generation = generation;
	data->data_block_no = block;
	data->record_offset = record.record_offset;
	data->record_length = record.record_length;
	data->tt_slot_offset = slot;
	data->tt_logical.segment_id = record.identity.canonical.segment_id;
	data->tt_logical.owner_instance
		= (uint8)((data->tt_logical.segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE + 1);
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	if (record_out != NULL)
		*record_out = record;
	return CLUSTER_RUNTIME_VISIBILITY_ORIGIN_NEEDS_CANONICAL;
failed:
	if (plan != NULL)
		memset(plan, 0, sizeof(*plan));
	if (reason_out != NULL)
		*reason_out = reason;
	return CLUSTER_RUNTIME_VISIBILITY_ORIGIN_FAILED;
}

bool
cluster_runtime_visibility_origin_plan_sample_history_held(
	ClusterRuntimeVisibilityOriginPlan *plan, const ClusterMxHistoryRequest *request,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterUndoBlock0CurrentGuard *guard, const ClusterUndoBlock0ResolvedRoot *root,
	ClusterTxResolution *top_out, ClusterTxResolveReason *reason_out)
{
	ClusterRuntimeVisibilityOriginPlanData *data
		= cluster_runtime_visibility_origin_plan_data(plan);
	ClusterMxHistoryRecord record = { 0 };
	ClusterSavepointReaderIdentity identity;
	if (top_out != NULL)
		memset(top_out, 0, sizeof(*top_out));
	if (!cluster_runtime_visibility_history_plan(data) || top_out == NULL
		|| !cluster_runtime_visibility_history_scope_current(request, mode, admission)
		|| !cluster_tx_locator_reply_matches(&request->locator, &data->locator))
		goto failed;
	if (!cluster_runtime_visibility_origin_plan_sample_canonical_held(plan, mode, admission, guard,
																	  root, reason_out))
		return false;
	if (request->edge_kind == CMXH_CREATOR_ROOT) {
		XLogRecPtr commit_lsn;
		ClusterUndoBlock0Generation generation = { false, 0 };
		ClusterUndoBlock0ResolvedRoot final_root;
		/* Native CLOG's group LSN covers this exact xid's commit record.
		 * Zero means synchronous/already-persisted CLOG, not an arbitrary flush
		 * pointer. Never flush or wait in LMS to make precommit evidence pass. */
		if (data->candidate.outcome != CLUSTER_TX_COMMITTED
			|| TransactionIdGetStatus(data->candidate.top_xid, &commit_lsn)
				   != TRANSACTION_STATUS_COMMITTED
			|| commit_lsn > GetFlushRecPtr(NULL)
			|| cluster_undo_block0_current_sample_generation(guard, root, &generation)
				   != CLUSTER_UNDO_BLOCK0_OK
			|| !generation.known || generation.value != data->candidate.local_canonical_generation
			|| !cluster_runtime_visibility_resolve_root_admitted(
				mode, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, data->tt_logical.owner_instance,
				data->tt_logical.segment_id, &final_root)
			|| !cluster_runtime_visibility_candidate_root_matches(root, &final_root))
			goto failed;
	}
	record.identity = data->operation;
	record.record_class
		= data->operation_plan <= ORIGIN_PLAN_HISTORY_V1_OWNER
			  ? CMXH_V1_TOP
			  : (data->operation_plan == ORIGIN_PLAN_HISTORY_OPERATION ? CMXH_OPERATION
																	   : CMXH_ROLLBACK_CONTROL);
	record.canonical_generation_known = data->operation_plan != ORIGIN_PLAN_HISTORY_V1_UNKNOWN;
	if (!cluster_mx_history_record_bind_top(request, &record, &data->candidate, &identity)
		|| !cluster_runtime_visibility_history_scope_current(request, mode, admission))
		goto failed;
	data->operation = identity;
	*top_out = data->candidate;
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return true;
failed:
	if (cluster_runtime_visibility_history_plan(data))
		data->candidate_valid = false;
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	return false;
}

ClusterTxOutcome
cluster_runtime_visibility_origin_plan_copy_history_held(
	ClusterRuntimeVisibilityOriginPlan *plan, const ClusterMxHistoryRequest *request,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterUndoBlock0CurrentGuard *guard, const ClusterUndoBlock0ResolvedRoot *root,
	ClusterTxResolution *top_out, ClusterMxHistoryRecord *record_out, uint32 *data_generation_out,
	char data_out[BLCKSZ], ClusterTxResolveReason *reason_out)
{
	ClusterRuntimeVisibilityOriginPlanData *data
		= cluster_runtime_visibility_origin_plan_data(plan);
	ClusterMxHistoryRecord first = { 0 }, record;
	ClusterSavepointReaderIdentity identity;
	ClusterUndoBlock0Generation generation = { false, 0 }, final_generation = { false, 0 };
	ClusterUndoBlock0ResolvedRoot final_root;
	PGAlignedBlock page, bytes;

	if (top_out != NULL)
		memset(top_out, 0, sizeof(*top_out));
	if (record_out != NULL)
		memset(record_out, 0, sizeof(*record_out));
	if (data_generation_out != NULL)
		*data_generation_out = 0;
	if (!cluster_runtime_visibility_history_plan(data) || !data->valid || !data->candidate_valid
		|| data->candidate_recycled_abort || data->mode != mode || guard == NULL || root == NULL
		|| top_out == NULL || record_out == NULL || data_generation_out == NULL || data_out == NULL
		|| !cluster_runtime_visibility_history_scope_current(request, mode, admission)
		|| !cluster_tx_locator_reply_matches(&request->locator, &data->locator)
		|| !cluster_runtime_visibility_candidate_root_matches(&data->data_root, root))
		goto failed;
	first.record_offset = data->record_offset;
	first.record_length = data->record_length;
	if (cluster_undo_block0_current_sample_generation(guard, root, &generation)
			!= CLUSTER_UNDO_BLOCK0_OK
		|| !generation.known || generation.value != data->data_generation.value
		|| !cluster_runtime_visibility_origin_data_copy(data->data_logical.segment_id,
														data->data_logical.owner_instance,
														data->data_block_no, page.data, false, NULL)
		|| !cluster_mx_history_record_recheck(request, &first, data->record_buf.data,
											  data->record_length, page.data, bytes.data, &record)
		|| !cluster_mx_history_record_bind_top(request, &record, &data->candidate, &identity)
		|| cluster_undo_block0_current_sample_generation(guard, root, &final_generation)
			   != CLUSTER_UNDO_BLOCK0_OK
		|| !final_generation.known || final_generation.value != generation.value
		|| !cluster_runtime_visibility_resolve_root_admitted(
			mode, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, data->data_logical.owner_instance,
			data->data_logical.segment_id, &final_root)
		|| !cluster_runtime_visibility_candidate_root_matches(root, &final_root)
		|| !cluster_runtime_visibility_history_scope_current(request, mode, admission))
		goto failed;
	record.identity = identity;
	record.canonical_generation_known = true;
	*top_out = data->candidate;
	*record_out = record;
	*data_generation_out = generation.value;
	memcpy(data_out, page.data, BLCKSZ);
	data->valid = false;
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return top_out->outcome;
failed:
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	return CLUSTER_TX_UNKNOWN;
}

typedef enum ClusterOperationOriginPhase {
	OPERATION_ORIGIN_ACQUIRE = 0,
	OPERATION_ORIGIN_ACQUIRE_POLL,
	OPERATION_ORIGIN_OBSERVE,
	OPERATION_ORIGIN_RELEASE,
	OPERATION_ORIGIN_RELEASE_POLL,
	OPERATION_ORIGIN_FINISH
} ClusterOperationOriginPhase;

typedef struct ClusterOperationOriginRead {
	uint32 magic;
	ClusterOperationOriginPhase state;
	int phase;
	bool active;
	bool observed;
	bool has_expected;
	bool has_head;
	bool has_retained;
	bool has_mx_key;
	bool has_history;
	bool allow_readthrough;
	bool wait_pending;
	ClusterTxLocator locator;
	ClusterSavepointOperationKey mx_key;
	ClusterMxHistoryRequestWire history;
	ClusterSavepointOperation expected;
	ClusterItlSlotData head;
	BufferTag tag;
	ClusterSavepointReaderIdentity identity;
	ClusterSemanticAdmissionToken admission;
	ClusterTxResolveMode mode;
	ClusterTxResolveReason reason;
	ClusterUndoBlock0LogicalKey data_logical;
	ClusterUndoBlock0LogicalKey tt_logical;
	ClusterUndoBlock0ResolvedRoot data_root;
	ClusterUndoBlock0ResolvedRoot root;
	ClusterUndoBlock0CurrentGuard guard;
	ClusterRuntimeVisibilityOriginPlan plan;
	ClusterTxResolution top;
	ClusterSavepointReaderRecord operation;
	PGAlignedBlock page;
} ClusterOperationOriginRead;

StaticAssertDecl(sizeof(ClusterOperationOriginRead)
					 <= CLUSTER_RUNTIME_VISIBILITY_OPERATION_READ_BYTES,
				 "operation origin continuation exceeds its process-local envelope");

static ClusterOperationOriginRead *
cluster_runtime_visibility_operation_read_data(ClusterRuntimeVisibilityOperationRead *read)
{
	return (ClusterOperationOriginRead *)read;
}

void
cluster_runtime_visibility_operation_origin_read_cancel(ClusterRuntimeVisibilityOperationRead *read)
{
	ClusterOperationOriginRead *data = cluster_runtime_visibility_operation_read_data(read);

	if (data == NULL)
		return;
	if (data->magic == CLUSTER_OPERATION_ORIGIN_READ_MAGIC && data->active)
		cluster_undo_block0_current_cancel(&data->guard);
	memset(read, 0, sizeof(*read));
}

static void
cluster_runtime_visibility_operation_read_cleanup(int code, Datum arg)
{
	(void)code;
	cluster_runtime_visibility_operation_origin_read_cancel(
		(ClusterRuntimeVisibilityOperationRead *)DatumGetPointer(arg));
}

static bool
cluster_runtime_visibility_operation_read_begin_internal(
	ClusterRuntimeVisibilityOperationRead *state, const ClusterTxLocator *locator,
	const ClusterSavepointOperation *expected, const ClusterSavepointReaderIdentity *retained,
	const ClusterItlSlotData *head, const BufferTag *tag, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterTxResolveReason *reason_out,
	bool allow_readthrough, const ClusterSavepointOperationKey *mx_key,
	const ClusterMxHistoryRequestWire *history)
{
	ClusterOperationOriginRead *read = cluster_runtime_visibility_operation_read_data(state);
	uint32 segment, block;
	uint16 slot, row;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_PROTOCOL;

	if (state == NULL || locator == NULL
		|| (history == NULL && mx_key == NULL && expected == NULL && (head == NULL || tag == NULL))
		|| (history != NULL
			&& (mx_key != NULL || expected != NULL || retained != NULL || head != NULL
				|| tag != NULL))
		|| (mx_key != NULL && (expected != NULL || retained != NULL || head != NULL || tag != NULL))
		|| admission == NULL || read->magic != 0 || (expected != NULL && retained != NULL)
		|| (mode != CLUSTER_TX_RESOLVE_VISIBILITY && mode != CLUSTER_TX_RESOLVE_TERMINAL_CENSUS))
		goto failed;
	reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	if (cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES
		|| !uba_decode_record(locator->uba, &segment, &block, &slot, &row)
		|| uba_origin_node_id(locator->uba) != (NodeId)cluster_node_id
		|| !cluster_runtime_visibility_admission_current(mode, admission))
		goto failed;
	memset(state, 0, sizeof(*state));
	read->magic = CLUSTER_OPERATION_ORIGIN_READ_MAGIC;
	read->locator = *locator;
	read->has_history = history != NULL;
	if (history != NULL)
		read->history = *history;
	read->has_mx_key = mx_key != NULL;
	if (mx_key != NULL)
		read->mx_key = *mx_key;
	read->has_expected = expected != NULL;
	read->has_retained = retained != NULL;
	if (retained != NULL)
		read->identity = *retained;
	read->has_head = head != NULL && tag != NULL;
	if (expected != NULL)
		read->expected = *expected;
	if (read->has_head) {
		read->head = *head;
		read->tag = *tag;
	}
	read->mode = mode;
	read->admission = *admission;
	read->allow_readthrough = allow_readthrough;
	read->data_logical.owner_instance = (uint8)(cluster_node_id + 1);
	read->data_logical.segment_id = segment;
	read->reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	cluster_runtime_visibility_ensure_exit_hooks();
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return true;

failed:
	if (reason_out != NULL)
		*reason_out = reason;
	return false;
}

bool
cluster_runtime_visibility_operation_origin_read_begin(
	ClusterRuntimeVisibilityOperationRead *read, const ClusterTxLocator *locator,
	const ClusterSavepointOperation *expected, const ClusterItlSlotData *head, const BufferTag *tag,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterTxResolveReason *reason_out)
{
	return cluster_runtime_visibility_operation_read_begin_internal(
		read, locator, expected, NULL, head, tag, mode, admission, reason_out, false, NULL, NULL);
}

bool
cluster_runtime_visibility_mx_operation_origin_read_begin(
	ClusterRuntimeVisibilityOperationRead *state, const ClusterSavepointOperationKey *key,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterTxResolveReason *reason_out)
{
	return cluster_runtime_visibility_operation_read_begin_internal(
		state, key != NULL ? &key->locator : NULL, NULL, NULL, NULL, NULL, mode, admission,
		reason_out, false, key, NULL);
}

/* Retained canonical compare inputs, without a fabricated backend binding. */
bool
cluster_runtime_visibility_operation_origin_read_begin_retained(
	ClusterRuntimeVisibilityOperationRead *read, const ClusterTxLocator *locator,
	const ClusterSavepointReaderIdentity *owner, const ClusterItlSlotData *head,
	const BufferTag *tag, ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterTxResolveReason *reason_out)
{
	if (owner == NULL) {
		if (reason_out != NULL)
			*reason_out = CLUSTER_TX_RESOLVE_PROTOCOL;
		return false;
	}
	return cluster_runtime_visibility_operation_read_begin_internal(
		read, locator, NULL, owner, head, tag, mode, admission, reason_out, false, NULL, NULL);
}

static bool
cluster_runtime_visibility_history_request_decode(const ClusterMxHistoryRequestWire *wire,
												  ClusterTxResolveMode mode,
												  const ClusterSemanticAdmissionToken *admission,
												  ClusterMxHistoryRequest *request)
{
	/* Claimed source is only a codec comparison here. GCS owns authenticated
	 * transport/capability/participant qualification before calling us. */
	return wire != NULL && admission != NULL
		   && cluster_mx_history_request_decode(
			   wire, sizeof(*wire), (int32)ClusterR4WireReadU32(wire->bytes + 36), cluster_node_id,
			   admission->formation_epoch, request)
		   && cluster_runtime_visibility_history_scope_current(request, mode, admission);
}

bool
cluster_runtime_visibility_history_origin_read_begin(ClusterRuntimeVisibilityOperationRead *state,
													 const ClusterMxHistoryRequestWire *wire,
													 ClusterTxResolveMode mode,
													 const ClusterSemanticAdmissionToken *admission,
													 ClusterTxResolveReason *reason_out)
{
	ClusterMxHistoryRequest request;
	if (!cluster_runtime_visibility_history_request_decode(wire, mode, admission, &request)) {
		if (reason_out != NULL)
			*reason_out = CLUSTER_TX_RESOLVE_PROTOCOL;
		return false;
	}
	return cluster_runtime_visibility_operation_read_begin_internal(
		state, &request.locator, NULL, NULL, NULL, NULL, mode, admission, reason_out, false, NULL,
		wire);
}

/* Three held observations share the original acquire/release/cancel FSM. */
static bool
cluster_runtime_visibility_history_origin_observe(ClusterOperationOriginRead *read)
{
	ClusterMxHistoryRequest request;
	ClusterMxHistoryRecord record;
	uint32 generation;
	if (!cluster_runtime_visibility_history_request_decode(&read->history, read->mode,
														   &read->admission, &request)) {
		read->reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		return false;
	}
	if (read->phase == 0) {
		read->data_root = read->root;
		return cluster_runtime_visibility_origin_plan_freeze_history_held(
				   &request, read->mode, &read->admission, &read->guard, &read->root, &read->plan,
				   NULL, &read->reason)
				   == CLUSTER_RUNTIME_VISIBILITY_ORIGIN_NEEDS_CANONICAL
			   && cluster_runtime_visibility_origin_plan_canonical_logical(&read->plan,
																		   &read->tt_logical);
	}
	if (read->phase == 1)
		return cluster_runtime_visibility_origin_plan_sample_history_held(
			&read->plan, &request, read->mode, &read->admission, &read->guard, &read->root,
			&read->top, &read->reason);
	return read->phase == 2
		   && cluster_runtime_visibility_origin_plan_copy_history_held(
				  &read->plan, &request, read->mode, &read->admission, &read->guard, &read->root,
				  &read->top, &record, &generation, read->page.data, &read->reason)
				  != CLUSTER_TX_UNKNOWN;
}

/* These are the original held-only operations. No guard or DATA pin spans
 * phases, including DATA and TT in the same segment. */
static bool
cluster_runtime_visibility_operation_origin_observe(ClusterOperationOriginRead *read)
{
	if (read->has_history)
		return cluster_runtime_visibility_history_origin_observe(read);
	if (read->phase == 0) {
		bool frozen;

		read->data_root = read->root;
		frozen
			= cluster_runtime_visibility_origin_plan_freeze_operation_internal(
				  &read->locator, read->has_expected ? &read->expected : NULL,
				  read->has_retained ? &read->identity : NULL, read->has_head ? &read->head : NULL,
				  read->has_head ? &read->tag : NULL, read->mode, &read->admission, NULL,
				  &read->guard, &read->root, &read->plan, &read->reason, read->allow_readthrough,
				  read->has_mx_key ? &read->mx_key : NULL)
				  == CLUSTER_RUNTIME_VISIBILITY_ORIGIN_NEEDS_CANONICAL
			  && cluster_runtime_visibility_origin_plan_canonical_logical(&read->plan,
																		  &read->tt_logical);
		if (frozen)
			read->identity = cluster_runtime_visibility_origin_plan_data(&read->plan)->operation;
		return frozen;
	}
	if (read->phase == 1) {
		const ClusterRuntimeVisibilityOriginPlanData *data;
		if (!cluster_runtime_visibility_origin_plan_sample_canonical_held(
				&read->plan, read->mode, &read->admission, &read->guard, &read->root,
				&read->reason))
			return false;
		data = cluster_runtime_visibility_origin_plan_data(&read->plan);
		/* The first DATA tail is only a challenge. Original TT provenance,
		 * never that tail/raw xid, must independently bind the high epoch. */
		if (read->has_mx_key
			&& (!FullTransactionIdIsNormal(data->candidate.local_original_full_xid)
				|| !FullTransactionIdEquals(data->candidate.local_original_full_xid,
											read->mx_key.top_fxid))) {
			read->reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
			return false;
		}
		return true;
	}
	return cluster_runtime_visibility_origin_plan_copy_operation_internal(
			   &read->plan, read->mode, &read->admission, &read->guard, &read->root, &read->top,
			   &read->operation, read->page.data, &read->reason, read->allow_readthrough)
		   != CLUSTER_TX_UNKNOWN;
}

static ClusterUndoBlock0CurrentStep
cluster_runtime_visibility_operation_read_acquire(ClusterOperationOriginRead *read)
{
	const ClusterUndoBlock0LogicalKey *logical
		= read->phase == 1 ? &read->tt_logical : &read->data_logical;
	ClusterUndoBlock0Result failure;
	ClusterUndoBlock0CurrentStep step;

	if (!cluster_runtime_visibility_resolve_root_admitted(
			read->mode, &read->admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, logical->owner_instance,
			logical->segment_id, &read->root)
		|| (read->phase == 2
			&& !cluster_runtime_visibility_candidate_root_matches(&read->data_root, &read->root)))
		return CLUSTER_UNDO_BLOCK0_CURRENT_FAILED;
	memset(&read->guard, 0, sizeof(read->guard));
	/* ERROR after registration still detaches this address-stable guard. */
	read->active = true;
	step = cluster_undo_block0_current_acquire_begin_admitted(
		logical, CLUSTER_UNDO_BLOCK0_SCUR, 0, &read->admission, &read->guard, &failure);
	if (step == CLUSTER_UNDO_BLOCK0_CURRENT_FAILED)
		read->active = false;
	return step;
}

/* One invocation performs at most one current begin/poll or held observation.
 * A wake is not a grant; neither acquisition nor release is retried inline. */
static ClusterRuntimeVisibilityOperationStep
cluster_runtime_visibility_operation_read_advance(ClusterOperationOriginRead *read)
{
	ClusterUndoBlock0CurrentStep step;
	ClusterUndoBlock0Result failure;

	read->wait_pending = false;
	if (!cluster_runtime_visibility_admission_current(read->mode, &read->admission)) {
		read->reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		return CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;
	}
	switch (read->state) {
	case OPERATION_ORIGIN_ACQUIRE:
	case OPERATION_ORIGIN_ACQUIRE_POLL:
		read->reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
		if (read->state == OPERATION_ORIGIN_ACQUIRE)
			step = cluster_runtime_visibility_operation_read_acquire(read);
		else
			step = cluster_undo_block0_current_acquire_poll(&read->guard, &failure);
		if (step == CLUSTER_UNDO_BLOCK0_CURRENT_FAILED)
			return CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;
		if (step != CLUSTER_UNDO_BLOCK0_CURRENT_HELD
			&& step != CLUSTER_UNDO_BLOCK0_CURRENT_PENDING) {
			read->reason = CLUSTER_TX_RESOLVE_PROTOCOL;
			return CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;
		}
		read->wait_pending = read->state == OPERATION_ORIGIN_ACQUIRE_POLL
							 && step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING;
		read->state = step == CLUSTER_UNDO_BLOCK0_CURRENT_HELD ? OPERATION_ORIGIN_OBSERVE
															   : OPERATION_ORIGIN_ACQUIRE_POLL;
		break;
	case OPERATION_ORIGIN_OBSERVE:
		read->observed = cluster_runtime_visibility_operation_origin_observe(read);
		read->state = OPERATION_ORIGIN_RELEASE;
		break;
	case OPERATION_ORIGIN_RELEASE:
	case OPERATION_ORIGIN_RELEASE_POLL:
		if (read->state == OPERATION_ORIGIN_RELEASE)
			step = cluster_undo_block0_current_release_begin(&read->guard, &failure);
		else
			step = cluster_undo_block0_current_release_poll(&read->guard, &failure);
		if (step == CLUSTER_UNDO_BLOCK0_CURRENT_FAILED)
			return CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;
		if (step != CLUSTER_UNDO_BLOCK0_CURRENT_RELEASED
			&& step != CLUSTER_UNDO_BLOCK0_CURRENT_PENDING) {
			read->reason = CLUSTER_TX_RESOLVE_PROTOCOL;
			return CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;
		}
		read->wait_pending = read->state == OPERATION_ORIGIN_RELEASE_POLL
							 && step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING;
		read->state = OPERATION_ORIGIN_RELEASE_POLL;
		if (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING)
			break;
		read->active = false;
		if (!read->observed)
			return CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;
		read->state = ++read->phase == 3 ? OPERATION_ORIGIN_FINISH : OPERATION_ORIGIN_ACQUIRE;
		break;
	case OPERATION_ORIGIN_FINISH:
		return CLUSTER_RUNTIME_VISIBILITY_OPERATION_COMPLETE;
	default:
		read->reason = CLUSTER_TX_RESOLVE_PROTOCOL;
		return CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;
	}
	return CLUSTER_RUNTIME_VISIBILITY_OPERATION_PENDING;
}

ClusterRuntimeVisibilityOperationStep
cluster_runtime_visibility_operation_origin_read_poll(ClusterRuntimeVisibilityOperationRead *state,
													  ClusterSavepointReaderIdentity *identity_out,
													  ClusterTxResolution *top_out,
													  ClusterSavepointReaderRecord *operation_out,
													  char data_out[BLCKSZ],
													  ClusterTxResolveReason *reason_out)
{
	ClusterOperationOriginRead *read = cluster_runtime_visibility_operation_read_data(state);
	ClusterRuntimeVisibilityOperationStep step = CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_PROTOCOL;

	if (identity_out != NULL)
		memset(identity_out, 0, sizeof(*identity_out));
	if (top_out != NULL)
		memset(top_out, 0, sizeof(*top_out));
	if (operation_out != NULL)
		memset(operation_out, 0, sizeof(*operation_out));
	if (read == NULL || read->magic != CLUSTER_OPERATION_ORIGIN_READ_MAGIC || read->has_history
		|| identity_out == NULL || top_out == NULL || operation_out == NULL || data_out == NULL)
		goto failed;
	PG_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_operation_read_cleanup,
							PointerGetDatum(state));
	{
		step = cluster_runtime_visibility_operation_read_advance(read);
	}
	PG_END_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_operation_read_cleanup,
								PointerGetDatum(state));
	if (step == CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED) {
		reason = read->reason == CLUSTER_TX_RESOLVE_NONE ? CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE
														 : read->reason;
		goto failed;
	}
	if (step == CLUSTER_RUNTIME_VISIBILITY_OPERATION_COMPLETE) {
		*identity_out = read->identity;
		*top_out = read->top;
		*operation_out = read->operation;
		memcpy(data_out, read->page.data, BLCKSZ);
		cluster_runtime_visibility_operation_origin_read_cancel(state);
	}
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return step;

failed:
	cluster_runtime_visibility_operation_origin_read_cancel(state);
	if (reason_out != NULL)
		*reason_out = reason;
	return CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;
}

ClusterRuntimeVisibilityOperationStep
cluster_runtime_visibility_history_origin_read_poll(ClusterRuntimeVisibilityOperationRead *state,
													ClusterTxResolution *top_out,
													ClusterMxHistoryRecord *record_out,
													uint32 *data_generation_out,
													char data_out[BLCKSZ],
													ClusterTxResolveReason *reason_out)
{
	ClusterOperationOriginRead *read = cluster_runtime_visibility_operation_read_data(state);
	ClusterRuntimeVisibilityOperationStep step;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_PROTOCOL;
	ClusterMxHistoryRequest request;
	ClusterMxHistoryRecord record;
	ClusterSavepointReaderIdentity identity;
	PGAlignedBlock bytes;

	if (top_out != NULL)
		memset(top_out, 0, sizeof(*top_out));
	if (record_out != NULL)
		memset(record_out, 0, sizeof(*record_out));
	if (data_generation_out != NULL)
		*data_generation_out = 0;
	if (read == NULL || read->magic != CLUSTER_OPERATION_ORIGIN_READ_MAGIC || !read->has_history
		|| top_out == NULL || record_out == NULL || data_generation_out == NULL || data_out == NULL)
		goto failed;
	PG_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_operation_read_cleanup,
							PointerGetDatum(state));
	{
		step = cluster_runtime_visibility_operation_read_advance(read);
	}
	PG_END_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_operation_read_cleanup,
								PointerGetDatum(state));
	if (step == CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED) {
		reason = read->reason == CLUSTER_TX_RESOLVE_NONE ? CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE
														 : read->reason;
		goto failed;
	}
	if (step == CLUSTER_RUNTIME_VISIBILITY_OPERATION_COMPLETE) {
		/* The page is the private final protected snapshot, not another DATA
		 * fetch. Publish only after original final release/admission. */
		if (!cluster_runtime_visibility_history_request_decode(&read->history, read->mode,
															   &read->admission, &request)
			|| !cluster_mx_history_record_capture(&request, read->page.data, bytes.data, &record)
			|| !cluster_mx_history_record_bind_top(&request, &record, &read->top, &identity)
			|| !cluster_runtime_visibility_history_scope_current(&request, read->mode,
																 &read->admission)) {
			reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
			goto failed;
		}
		record.identity = identity;
		record.canonical_generation_known = true;
		*record_out = record;
		*top_out = read->top;
		*data_generation_out
			= cluster_runtime_visibility_origin_plan_data(&read->plan)->data_generation.value;
		memcpy(data_out, read->page.data, BLCKSZ);
		cluster_runtime_visibility_operation_origin_read_cancel(state);
	}
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return step;
failed:
	cluster_runtime_visibility_operation_origin_read_cancel(state);
	if (reason_out != NULL)
		*reason_out = reason;
	return CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;
}

ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_freeze_mx_operation_held(
	const ClusterSavepointOperationKey *key, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolveReason *reason)
{
	if (key == NULL) {
		if (plan != NULL)
			memset(plan, 0, sizeof(*plan));
		if (reason != NULL)
			*reason = CLUSTER_TX_RESOLVE_PROTOCOL;
		return CLUSTER_RUNTIME_VISIBILITY_ORIGIN_FAILED;
	}
	return cluster_runtime_visibility_origin_plan_freeze_operation_internal(
		&key->locator, NULL, NULL, NULL, NULL, mode, admission, NULL, guard, root, plan,
		reason, false, key);
}

bool
cluster_runtime_visibility_origin_plan_sample_mx_operation_held(
	ClusterRuntimeVisibilityOriginPlan *plan, const ClusterSavepointOperationKey *key,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterUndoBlock0CurrentGuard *guard, const ClusterUndoBlock0ResolvedRoot *root,
	bool *live, ClusterTxResolveReason *reason)
{
	const ClusterRuntimeVisibilityOriginPlanData *data;
	UndoOperationTrailer tail;

	if (live != NULL)
		*live = false;
	if (live == NULL || key == NULL
		|| !cluster_runtime_visibility_origin_plan_sample_canonical_held(
			plan, mode, admission, guard, root, reason))
		return false;
	data = cluster_runtime_visibility_origin_plan_data_const(plan);
	if (!FullTransactionIdIsNormal(data->candidate.local_original_full_xid)
		|| !FullTransactionIdEquals(data->candidate.local_original_full_xid, key->top_fxid)
		|| data->record_length < sizeof(UndoOperationTrailer)) {
		if (reason != NULL)
			*reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
		return false;
	}
	/* Already decoded and identity-bound in the first DATA phase. Packed
	 * record bodies do not guarantee the trailer's native alignment. */
	memcpy(&tail, data->record_buf.data + data->record_length - sizeof(tail), sizeof(tail));
	*live = tail.effect_state == CLUSTER_SAVEPOINT_EFFECT_LIVE;
	return true;
}

bool
cluster_runtime_visibility_origin_plan_mx_sampled_top(
	const ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolution *top,
	bool *physical_active)
{
	const ClusterRuntimeVisibilityOriginPlanData *data
		= cluster_runtime_visibility_origin_plan_data_const(plan);
	if (top != NULL)
		memset(top, 0, sizeof(*top));
	if (physical_active != NULL)
		*physical_active = false;
	if (data == NULL || top == NULL || physical_active == NULL
		|| data->magic != CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_MAGIC || !data->valid
		|| data->operation_plan != ORIGIN_PLAN_OPERATION || !data->candidate_valid
		|| !FullTransactionIdIsNormal(data->candidate.local_original_full_xid)
		|| !FullTransactionIdEquals(data->candidate.local_original_full_xid,
			data->operation.top_fxid))
		return false;
	*top = data->candidate;
	*physical_active = data->canonical_diagnostic.slot_status == TT_SLOT_ACTIVE
		&& data->canonical_diagnostic.slot_commit_scn == InvalidScn
		&& data->candidate.outcome == CLUSTER_TX_IN_PROGRESS;
	return true;
}

bool
cluster_runtime_visibility_origin_plan_copy_mx_operation_held(
	ClusterRuntimeVisibilityOriginPlan *plan, const ClusterSavepointOperationKey *key,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterUndoBlock0CurrentGuard *guard, const ClusterUndoBlock0ResolvedRoot *root,
	ClusterTxResolution *top, ClusterSavepointEffectProof *effect, ClusterTxResolveReason *reason)
{
	ClusterSavepointReaderRecord operation;
	PGAlignedBlock page;

	if (effect != NULL)
		memset(effect, 0, sizeof(*effect));
	if (key == NULL || effect == NULL || top == NULL
		|| cluster_runtime_visibility_origin_plan_copy_operation_held(plan, mode, admission,
			guard, root, top, &operation, page.data, reason) == CLUSTER_TX_UNKNOWN
		|| !cluster_savepoint_reader_mx_effect(key, top, page.data, effect)) {
		if (top != NULL)
			memset(top, 0, sizeof(*top));
		if (reason != NULL)
			*reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
		return false;
	}
	return true;
}

ClusterRuntimeVisibilityOperationStep
cluster_runtime_visibility_mx_operation_origin_read_poll(
	ClusterRuntimeVisibilityOperationRead *state, ClusterSavepointEffectProof *effect_out,
	ClusterTxResolveReason *reason_out)
{
	ClusterOperationOriginRead *read = cluster_runtime_visibility_operation_read_data(state);
	ClusterSavepointOperationKey key;
	ClusterSemanticAdmissionToken admission;
	ClusterTxResolveMode mode;
	ClusterSavepointReaderIdentity identity;
	ClusterTxResolution top;
	ClusterSavepointReaderRecord operation;
	ClusterSavepointEffectProof effect;
	ClusterRuntimeVisibilityOperationStep step;
	PGAlignedBlock page;

	if (effect_out != NULL)
		memset(effect_out, 0, sizeof(*effect_out));
	if (read == NULL || read->magic != CLUSTER_OPERATION_ORIGIN_READ_MAGIC || !read->has_mx_key
		|| effect_out == NULL) {
		cluster_runtime_visibility_operation_origin_read_cancel(state);
		if (reason_out != NULL)
			*reason_out = CLUSTER_TX_RESOLVE_PROTOCOL;
		return CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;
	}
	/* The original poll consumes its state after the final current release.
	 * Keep only these immutable begin inputs; publish no intermediate result. */
	key = read->mx_key;
	admission = read->admission;
	mode = read->mode;
	step = cluster_runtime_visibility_operation_origin_read_poll(state, &identity, &top, &operation,
																 page.data, reason_out);
	if (step != CLUSTER_RUNTIME_VISIBILITY_OPERATION_COMPLETE)
		return step;
	if (!cluster_savepoint_reader_mx_effect(&key, &top, page.data, &effect)
		|| !cluster_runtime_visibility_admission_current(mode, &admission)) {
		if (reason_out != NULL)
			*reason_out = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
		return CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;
	}
	*effect_out = effect;
	return CLUSTER_RUNTIME_VISIBILITY_OPERATION_COMPLETE;
}

/* Waiting belongs only to the existing blocking owner, outside every
 * resident-only poll. A wake always returns to the next original poll. */
static void
cluster_runtime_visibility_operation_read_wait(ClusterOperationOriginRead *read)
{
	ClusterUndoBlock0ReplyWaitSite site;

	CHECK_FOR_INTERRUPTS();
	if (!read->wait_pending)
		return;
	site = read->state == OPERATION_ORIGIN_ACQUIRE_POLL
			   ? CLUSTER_UNDO_BLOCK0_WAIT_RUNTIME_VIS_ACQUIRE
			   : CLUSTER_UNDO_BLOCK0_WAIT_RUNTIME_VIS_RELEASE;
	cluster_vis_evidence_note(CLUSTER_VIS_METRIC_TRANSIENT_PENDING);
	if (!cluster_undo_block0_current_wait_reply(&read->guard, site))
		pg_usleep(1000L);
}

bool
cluster_runtime_visibility_resolve_mx_operation_origin_admitted(
	const ClusterSavepointOperationKey *key, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterSavepointEffectProof *effect_out,
	ClusterTxResolveReason *reason_out)
{
	ClusterRuntimeVisibilityOperationRead state = { 0 };
	ClusterOperationOriginRead *read = cluster_runtime_visibility_operation_read_data(&state);
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_PROTOCOL;
	ClusterRuntimeVisibilityOperationStep step = CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;

	if (effect_out != NULL)
		memset(effect_out, 0, sizeof(*effect_out));
	if (effect_out == NULL
		|| !cluster_runtime_visibility_operation_read_begin_internal(
			&state, key != NULL ? &key->locator : NULL, NULL, NULL, NULL, NULL, mode, admission,
			&reason, true, key, NULL))
		goto done;
	PG_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_operation_read_cleanup,
							PointerGetDatum(&state));
	{
		do {
			step = cluster_runtime_visibility_mx_operation_origin_read_poll(&state, effect_out,
																			&reason);
			if (step == CLUSTER_RUNTIME_VISIBILITY_OPERATION_PENDING)
				cluster_runtime_visibility_operation_read_wait(read);
		} while (step == CLUSTER_RUNTIME_VISIBILITY_OPERATION_PENDING);
	}
	PG_END_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_operation_read_cleanup,
								PointerGetDatum(&state));

done:
	if (reason_out != NULL)
		*reason_out = reason;
	return step == CLUSTER_RUNTIME_VISIBILITY_OPERATION_COMPLETE;
}

/* Only the existing blocking owner waits or fills cold DATA. It shares every
 * state edge, output fence and cancellation path with the resident-only API. */
static ClusterTxOutcome
cluster_runtime_visibility_resolve_operation_origin_internal(
	const ClusterTxLocator *locator, const ClusterSavepointOperation *expected,
	const ClusterSavepointReaderIdentity *retained, const ClusterItlSlotData *head,
	const BufferTag *tag, ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterSavepointReaderIdentity *identity_out, ClusterTxResolution *top_out,
	ClusterSavepointReaderRecord *operation_out, char data_out[BLCKSZ],
	ClusterTxResolveReason *reason_out)
{
	ClusterRuntimeVisibilityOperationRead state = { 0 };
	ClusterOperationOriginRead *read = cluster_runtime_visibility_operation_read_data(&state);
	ClusterSavepointReaderIdentity identity;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_PROTOCOL;
	ClusterRuntimeVisibilityOperationStep step = CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED;

	if (identity_out != NULL)
		memset(identity_out, 0, sizeof(*identity_out));
	if (top_out != NULL)
		memset(top_out, 0, sizeof(*top_out));
	if (operation_out != NULL)
		memset(operation_out, 0, sizeof(*operation_out));
	if ((expected == NULL && identity_out == NULL) || top_out == NULL || operation_out == NULL
		|| data_out == NULL
		|| !cluster_runtime_visibility_operation_read_begin_internal(
			&state, locator, expected, retained, head, tag, mode, admission, &reason, true, NULL,
			NULL))
		goto done;
	PG_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_operation_read_cleanup,
							PointerGetDatum(&state));
	{
		do {
			step = cluster_runtime_visibility_operation_origin_read_poll(
				&state, &identity, top_out, operation_out, data_out, &reason);
			if (step == CLUSTER_RUNTIME_VISIBILITY_OPERATION_PENDING)
				cluster_runtime_visibility_operation_read_wait(read);
		} while (step == CLUSTER_RUNTIME_VISIBILITY_OPERATION_PENDING);
	}
	PG_END_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_operation_read_cleanup,
								PointerGetDatum(&state));
	if (step == CLUSTER_RUNTIME_VISIBILITY_OPERATION_COMPLETE && identity_out != NULL)
		*identity_out = identity;

done:
	if (reason_out != NULL)
		*reason_out = reason;
	return step == CLUSTER_RUNTIME_VISIBILITY_OPERATION_COMPLETE ? top_out->outcome
																 : CLUSTER_TX_UNKNOWN;
}

ClusterTxOutcome
cluster_runtime_visibility_resolve_operation_origin_admitted(
	const ClusterTxLocator *locator, const ClusterSavepointOperation *expected,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterTxResolution *top_out, ClusterSavepointReaderRecord *operation_out,
	char data_out[BLCKSZ], ClusterTxResolveReason *reason_out)
{
	return cluster_runtime_visibility_resolve_operation_origin_internal(
		locator, expected, NULL, NULL, NULL, mode, admission, NULL, top_out, operation_out,
		data_out, reason_out);
}

ClusterTxOutcome
cluster_runtime_visibility_resolve_operation_head_origin_admitted(
	const ClusterTxLocator *locator, const ClusterItlSlotData *head, const BufferTag *tag,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterSavepointReaderIdentity *identity_out, ClusterTxResolution *top_out,
	ClusterSavepointReaderRecord *operation_out, char data_out[BLCKSZ],
	ClusterTxResolveReason *reason_out)
{
	return cluster_runtime_visibility_resolve_operation_origin_internal(
		locator, NULL, NULL, head, tag, mode, admission, identity_out, top_out, operation_out,
		data_out, reason_out);
}

/* This opt-in keeps the old operation-only head readers unchanged. */
ClusterTxOutcome
cluster_runtime_visibility_resolve_own_operation_head_origin_admitted(
	const ClusterTxLocator *locator, const ClusterItlSlotData *head, const BufferTag *tag,
	const ClusterSavepointOperation *owner, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterSavepointReaderIdentity *identity_out,
	ClusterTxResolution *top_out, ClusterSavepointReaderRecord *operation_out,
	char data_out[BLCKSZ], ClusterTxResolveReason *reason_out)
{
	return cluster_runtime_visibility_resolve_operation_origin_internal(
		locator, owner, NULL, owner != NULL ? head : NULL, tag, mode, admission, identity_out,
		top_out, operation_out, data_out, reason_out);
}


/* NULL retained discovers an operation head; a later V1 link requires the
 * canonical identity already qualified by this same construction. */
ClusterTxOutcome
cluster_runtime_visibility_resolve_retained_operation_head_origin_admitted(
	const ClusterTxLocator *locator, const ClusterItlSlotData *head, const BufferTag *tag,
	const ClusterSavepointReaderIdentity *retained, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterSavepointReaderIdentity *identity_out,
	ClusterTxResolution *top_out, ClusterSavepointReaderRecord *operation_out,
	char data_out[BLCKSZ], ClusterTxResolveReason *reason_out)
{
	return cluster_runtime_visibility_resolve_operation_origin_internal(
		locator, NULL, retained, head, tag, mode, admission, identity_out, top_out, operation_out,
		data_out, reason_out);
}

bool
cluster_runtime_visibility_current_mx_updater_provenance_exact(
	const ClusterTxLocator *locator, TimestampTz deadline, ClusterTTStatusKey *key_out,
	ClusterTTStatusResult *result_out, uint32 *ctrc_grant_out,
	uint32 *participant_capability_generation_out, ClusterCtrcTxnKeyV1 *ctrc_key_out,
	ClusterTxLocator *canonical_locator_out, bool *cross_segment_out, bool *precommit_retry_out)
{
	ClusterSemanticAdmissionToken admission;
	ClusterUndoBlock0LogicalKey data_logical;
	ClusterUndoBlock0LogicalKey tt_logical;
	ClusterUndoBlock0ResolvedRoot data_root;
	ClusterUndoBlock0ResolvedRoot phase_root;
	ClusterUndoBlock0ResolvedRoot final_data_root;
	ClusterUndoBlock0ResolvedRoot final_tt_root;
	ClusterUndoBlock0CurrentGuard guard = { 0 };
	ClusterRuntimeCandidateCleanup cleanup = { &guard, false };
	ClusterRuntimeVisibilityOriginPlan plan;
	ClusterTTSlotPhysicalLocator physical;
	ClusterTTSlotCurrentOwner owner;
	ClusterTTStatusKey sampled_key;
	ClusterTTStatusResult sampled_result;
	ClusterTxResolution resolution;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	ClusterRuntimeVisibilityOriginStep origin_step;
	ClusterUndoBlock0Generation generation = { false, 0 };
	ClusterUndoBlock0Generation final_generation = { false, 0 };
	ClusterUndoBlock0Result current_result = CLUSTER_UNDO_BLOCK0_AUTHORITY_DENIED;
	ClusterCtrcTxnKeyV1 ctrc_key;
	ClusterCtrcParticipantIdentity participant;
	ClusterCtrcTouchResult touch_result;
	ClusterTxOutcome outcome = CLUSTER_TX_UNKNOWN;
	NodeId origin;
	uint32 data_segment;
	uint32 block_no;
	uint16 tt_slot_offset;
	uint16 row_offset;
	uint64 epoch;
	uint32 grant = 0;
	bool same_segment = false;
	bool physical_active = false;
	bool sampled = false;
	bool precommit_retry = false;

	if (precommit_retry_out != NULL)
		*precommit_retry_out = false;
	if (key_out != NULL)
		memset(key_out, 0, sizeof(*key_out));
	if (result_out != NULL) {
		memset(result_out, 0, sizeof(*result_out));
		result_out->status = CLUSTER_TT_STATUS_UNKNOWN;
		result_out->commit_scn = InvalidScn;
	}
	if (ctrc_grant_out != NULL)
		*ctrc_grant_out = 0;
	if (participant_capability_generation_out != NULL)
		*participant_capability_generation_out = 0;
	if (ctrc_key_out != NULL)
		memset(ctrc_key_out, 0, sizeof(*ctrc_key_out));
	if (canonical_locator_out != NULL)
		memset(canonical_locator_out, 0, sizeof(*canonical_locator_out));
	if (cross_segment_out != NULL)
		*cross_segment_out = false;
	memset(&admission, 0, sizeof(admission));
	memset(&data_logical, 0, sizeof(data_logical));
	memset(&tt_logical, 0, sizeof(tt_logical));
	memset(&data_root, 0, sizeof(data_root));
	memset(&phase_root, 0, sizeof(phase_root));
	memset(&final_data_root, 0, sizeof(final_data_root));
	memset(&final_tt_root, 0, sizeof(final_tt_root));
	memset(&plan, 0, sizeof(plan));
	memset(&physical, 0, sizeof(physical));
	memset(&owner, 0, sizeof(owner));
	memset(&sampled_key, 0, sizeof(sampled_key));
	memset(&sampled_result, 0, sizeof(sampled_result));
	sampled_result.status = CLUSTER_TT_STATUS_UNKNOWN;
	sampled_result.commit_scn = InvalidScn;
	memset(&resolution, 0, sizeof(resolution));
	memset(&ctrc_key, 0, sizeof(ctrc_key));
	memset(&participant, 0, sizeof(participant));

	if (locator == NULL || key_out == NULL || result_out == NULL || ctrc_grant_out == NULL
		|| participant_capability_generation_out == NULL || ctrc_key_out == NULL
		|| canonical_locator_out == NULL || cross_segment_out == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES || !TransactionIdIsNormal(locator->xid)
		|| locator->tt_wrap != TT_WRAP_INVALID
		|| !uba_decode(locator->uba, &data_segment, &block_no, &tt_slot_offset, &row_offset)
		|| block_no == 0 || tt_slot_offset >= TT_SLOTS_PER_SEGMENT
		|| (origin = uba_origin_node_id(locator->uba)) == InvalidNodeId
		|| origin != (NodeId)cluster_node_id
		|| cluster_xid_origin_slot(locator->xid) != cluster_node_id
		|| (deadline != 0 && GetCurrentTimestamp() >= deadline))
		return false;
	epoch = cluster_epoch_get_current();
	if (epoch > UINT32_MAX
		|| cluster_semantic_activation_enter(CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
											 CLUSTER_SEMANTIC_TARGET_SIDE, &admission)
			   != CLUSTER_SEMANTIC_ADMISSION_OK)
		return false;
	/* The borrowed guard must unwind before this caller-owned admission. */
	PG_TRY();
	{
		if (admission.formation_epoch != epoch)
			goto done;

		data_logical.owner_instance = (uint8)((uint32)origin + 1);
		data_logical.segment_id = data_segment;
		if (!cluster_runtime_visibility_resolve_root_admitted(
				CLUSTER_TX_RESOLVE_VISIBILITY, &admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
				data_logical.owner_instance, data_logical.segment_id, &data_root)
			|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY, &admission))
			goto done;

		cluster_runtime_visibility_ensure_exit_hooks();
		PG_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_candidate_cleanup,
								PointerGetDatum(&cleanup));
		{
			if (cluster_runtime_visibility_candidate_acquire_until(&data_logical, &admission, &guard,
																   &cleanup, &current_result, deadline)
				!= CLUSTER_UNDO_BLOCK0_CURRENT_HELD)
				goto protected_done;
			phase_root = data_root;
			origin_step = cluster_runtime_visibility_origin_plan_freeze_data_held(
				locator, CLUSTER_TX_RESOLVE_VISIBILITY, &admission, NULL, &guard, &phase_root, &plan,
				&resolution, &reason);
			if (origin_step == CLUSTER_RUNTIME_VISIBILITY_ORIGIN_FAILED
				|| !cluster_runtime_visibility_origin_plan_canonical_physical(&plan, &physical,
																			  &same_segment)
				|| (origin_step == CLUSTER_RUNTIME_VISIBILITY_ORIGIN_COMPLETE && !same_segment)
				|| (origin_step == CLUSTER_RUNTIME_VISIBILITY_ORIGIN_NEEDS_CANONICAL && same_segment))
				goto protected_done;

			if (!same_segment) {
				if (cluster_runtime_visibility_candidate_release_until(&guard, &current_result,
																	   deadline)
					!= CLUSTER_UNDO_BLOCK0_CURRENT_RELEASED)
					goto protected_done;
				cleanup.active = false;
				memset(&guard, 0, sizeof(guard));
				if (!cluster_runtime_visibility_origin_plan_canonical_logical(&plan, &tt_logical)
					|| !cluster_runtime_visibility_resolve_root_admitted(
						CLUSTER_TX_RESOLVE_VISIBILITY, &admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
						tt_logical.owner_instance, tt_logical.segment_id, &phase_root)
					|| cluster_runtime_visibility_candidate_acquire_until(
						   &tt_logical, &admission, &guard, &cleanup, &current_result, deadline)
						   != CLUSTER_UNDO_BLOCK0_CURRENT_HELD
					|| !cluster_runtime_visibility_origin_plan_sample_canonical_held(
						&plan, CLUSTER_TX_RESOLVE_VISIBILITY, &admission, &guard, &phase_root, &reason))
					goto protected_done;
			}

			if (!cluster_runtime_visibility_physical_locator_sample_held(
					&physical, &admission, &guard, &phase_root, &sampled_key, &sampled_result,
					&physical_active, &precommit_retry))
				goto protected_done;
			/* This observation cannot authorize a member or updater proof.  Let
			 * cleanup release SCUR before the caller can retry the whole batch. */
			if (precommit_retry)
				goto protected_done;
			if (sampled_result.status == CLUSTER_TT_STATUS_IN_PROGRESS) {
				owner.segment_id = physical.segment_id;
				owner.xid = physical.xid;
				owner.slot_offset = physical.slot_offset;
				owner.wrap = physical.wrap;
				if (!physical_active || admission.record_generation > UINT32_MAX
					|| cluster_undo_block0_current_sample_generation(&guard, &phase_root, &generation)
						   != CLUSTER_UNDO_BLOCK0_OK
					|| !cluster_runtime_visibility_ctrc_key_fill(&owner, &generation, &phase_root,
																 &admission, &ctrc_key))
					goto protected_done;
				participant.node_id = (uint16)cluster_node_id;
				participant.capability_record_generation = (uint32)admission.record_generation;
				participant.boot_incarnation = ctrc_key.origin_boot_incarnation;
				participant.formation_epoch = admission.formation_epoch;
				participant.admission_record_generation = admission.record_generation;
				touch_result = cluster_ctrc_origin_touch_exact(&ctrc_key, &participant,
															   CTRC_PROOF_ACTIVE, &grant);
				if ((touch_result != CLUSTER_CTRC_TOUCH_RECORDED
					 && touch_result != CLUSTER_CTRC_TOUCH_DUPLICATE)
					|| grant == 0
					|| cluster_undo_block0_current_sample_generation(&guard, &phase_root,
																	 &final_generation)
						   != CLUSTER_UNDO_BLOCK0_OK
					|| !final_generation.known || final_generation.value != generation.value
					|| !cluster_runtime_visibility_resolve_root_admitted(
						CLUSTER_TX_RESOLVE_VISIBILITY, &admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
						same_segment ? data_logical.owner_instance : tt_logical.owner_instance,
						physical.segment_id, &final_tt_root)
					|| !cluster_runtime_visibility_candidate_root_matches(&phase_root, &final_tt_root)
					|| cluster_qvotec_get_self_incarnation() != ctrc_key.origin_boot_incarnation)
					goto protected_done;
			} else if (physical_active
					   || (sampled_result.status != CLUSTER_TT_STATUS_COMMITTED
						   && sampled_result.status != CLUSTER_TT_STATUS_ABORTED))
				goto protected_done;

			if (!same_segment) {
				if (cluster_runtime_visibility_candidate_release_until(&guard, &current_result,
																	   deadline)
					!= CLUSTER_UNDO_BLOCK0_CURRENT_RELEASED)
					goto protected_done;
				cleanup.active = false;
				memset(&guard, 0, sizeof(guard));
				if (!cluster_runtime_visibility_resolve_root_admitted(
						CLUSTER_TX_RESOLVE_VISIBILITY, &admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
						data_logical.owner_instance, data_logical.segment_id, &final_data_root)
					|| !cluster_runtime_visibility_candidate_root_matches(&data_root, &final_data_root)
					|| cluster_runtime_visibility_candidate_acquire_until(
						   &data_logical, &admission, &guard, &cleanup, &current_result, deadline)
						   != CLUSTER_UNDO_BLOCK0_CURRENT_HELD)
					goto protected_done;
				phase_root = final_data_root;
			}
			outcome = cluster_runtime_visibility_origin_plan_recheck_data_held(
				&plan, CLUSTER_TX_RESOLVE_VISIBILITY, &admission, &guard, &phase_root, &resolution,
				&reason);
			if (outcome == CLUSTER_TX_UNKNOWN
				|| !cluster_tx_locator_reply_matches(locator, &resolution.locator_echo)
				|| (outcome == CLUSTER_TX_IN_PROGRESS
					&& sampled_result.status != CLUSTER_TT_STATUS_IN_PROGRESS)
				|| (outcome == CLUSTER_TX_COMMITTED
					&& sampled_result.status != CLUSTER_TT_STATUS_COMMITTED)
				|| (outcome == CLUSTER_TX_ABORTED && sampled_result.status != CLUSTER_TT_STATUS_ABORTED)
				|| (grant != 0
					&& !cluster_ctrc_origin_grant_publishable(&ctrc_key, &participant, grant)))
				goto protected_done;
			sampled = true;

		protected_done:
			if (cleanup.active) {
				if (cluster_runtime_visibility_candidate_release_until(&guard, &current_result,
																	   deadline)
					!= CLUSTER_UNDO_BLOCK0_CURRENT_RELEASED) {
					cluster_undo_block0_current_cancel(&guard);
					sampled = false;
					precommit_retry = false;
				}
				cleanup.active = false;
			}
		}
		PG_END_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_candidate_cleanup,
									PointerGetDatum(&cleanup));

		if ((sampled || precommit_retry)
			&& (cluster_epoch_get_current() != epoch
				|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_VISIBILITY,
																 &admission)
				|| (grant != 0
					&& !cluster_ctrc_origin_grant_publishable(&ctrc_key, &participant, grant)))) {
			sampled = false;
			precommit_retry = false;
		}

		done:;
	}
	PG_FINALLY();
	{
		cluster_semantic_activation_leave(&admission);
	}
	PG_END_TRY();
	if (precommit_retry_out != NULL)
		*precommit_retry_out = precommit_retry;
	if (!sampled)
		return false;
	*key_out = sampled_key;
	*result_out = sampled_result;
	*ctrc_grant_out = grant;
	*participant_capability_generation_out
		= grant == 0 ? 0 : participant.capability_record_generation;
	if (grant != 0)
		*ctrc_key_out = ctrc_key;
	*canonical_locator_out = resolution.locator_echo;
	*cross_segment_out = !same_segment;
	return true;
}

ClusterTxOutcome
cluster_runtime_visibility_resolve_exact_origin_held(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolution *out,
	ClusterTxResolveReason *reason_out)
{
	ClusterUndoBlock0LogicalKey logical;
	ClusterUndoBlock0LogicalKey tt_logical;
	ClusterUndoBlock0ResolvedRoot final_root;
	ClusterUndoBlock0ResolvedRoot tt_root;
	ClusterRuntimeCandidateCleanup phase_cleanup;
	ClusterRuntimeVisibilityOriginPlan plan;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	ClusterTxOutcome outcome = CLUSTER_TX_UNKNOWN;
	ClusterRuntimeVisibilityOriginStep origin_step;
	ClusterUndoBlock0Result current_result;
	NodeId origin;
	uint32 segment_id;
	uint32 block_no;
	uint16 tt_slot_offset;
	uint16 row_offset;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (reason_out != NULL)
		*reason_out = reason;
	memset(&final_root, 0, sizeof(final_root));
	memset(&tt_root, 0, sizeof(tt_root));
	memset(&plan, 0, sizeof(plan));
	phase_cleanup.guard = guard;
	phase_cleanup.active = false;

	if (locator == NULL || out == NULL || admission == NULL || guard == NULL || root == NULL
		|| (mode != CLUSTER_TX_RESOLVE_VISIBILITY && mode != CLUSTER_TX_RESOLVE_TERMINAL_CENSUS)) {
		reason = locator == NULL ? CLUSTER_TX_RESOLVE_BAD_LOCATOR : CLUSTER_TX_RESOLVE_PROTOCOL;
		goto done;
	}
	if (!cluster_runtime_visibility_admission_current(mode, admission)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto done;
	}
	if (!uba_decode(locator->uba, &segment_id, &block_no, &tt_slot_offset, &row_offset)
		|| block_no == 0) {
		reason = CLUSTER_TX_RESOLVE_BAD_UBA;
		goto done;
	}
	origin = uba_origin_node_id(locator->uba);
	if (origin == InvalidNodeId) {
		reason = CLUSTER_TX_RESOLVE_BAD_UBA;
		goto done;
	}
	if (cluster_node_id < 0 || origin != (NodeId)cluster_node_id) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
		goto done;
	}
	logical.owner_instance = (uint8)((uint32)origin + 1);
	logical.segment_id = segment_id;
	origin_step = cluster_runtime_visibility_origin_plan_freeze_data_internal(
		locator, mode, admission, expected_generation, guard, root, &plan, out, &reason, true,
		NULL);
	if (origin_step == CLUSTER_RUNTIME_VISIBILITY_ORIGIN_COMPLETE) {
		if (reason_out != NULL)
			*reason_out = CLUSTER_TX_RESOLVE_NONE;
		return out->outcome;
	}
	if (origin_step != CLUSTER_RUNTIME_VISIBILITY_ORIGIN_NEEDS_CANONICAL)
		goto done;

	/* Synchronous backend callers retain the original wrapper.  The LMS
	 * status-22 event loop uses the split functions directly and never enters
	 * these polling waits. */
	if (cluster_runtime_visibility_candidate_release(guard, &current_result)
		!= CLUSTER_UNDO_BLOCK0_CURRENT_RELEASED)
		goto done;
	memset(guard, 0, sizeof(*guard));
	if (!cluster_runtime_visibility_origin_plan_canonical_logical(&plan, &tt_logical)
		|| !cluster_runtime_visibility_resolve_root_admitted(
			mode, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, tt_logical.owner_instance,
			tt_logical.segment_id, &tt_root)
		|| !cluster_runtime_visibility_admission_current(mode, admission)
		|| cluster_runtime_visibility_candidate_acquire(&tt_logical, admission, guard,
														&phase_cleanup, &current_result)
			   != CLUSTER_UNDO_BLOCK0_CURRENT_HELD)
		goto done;
	if (!cluster_runtime_visibility_origin_plan_sample_canonical_held(&plan, mode, admission, guard,
																	  &tt_root, &reason))
		goto done;
	if (cluster_runtime_visibility_candidate_release(guard, &current_result)
		!= CLUSTER_UNDO_BLOCK0_CURRENT_RELEASED)
		goto done;
	phase_cleanup.active = false;
	memset(guard, 0, sizeof(*guard));
	if (!cluster_runtime_visibility_resolve_root_admitted(
			mode, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, logical.owner_instance,
			logical.segment_id, &final_root)
		|| !cluster_runtime_visibility_candidate_root_matches(root, &final_root)
		|| cluster_runtime_visibility_candidate_acquire(&logical, admission, guard, &phase_cleanup,
														&current_result)
			   != CLUSTER_UNDO_BLOCK0_CURRENT_HELD)
		goto done;
	outcome = cluster_runtime_visibility_origin_plan_recheck_data_internal(
		&plan, mode, admission, guard, &final_root, out, NULL, &reason, true);
	if (outcome != CLUSTER_TX_UNKNOWN) {
		if (reason_out != NULL)
			*reason_out = CLUSTER_TX_RESOLVE_NONE;
		return outcome;
	}

done:
	if (reason_out != NULL)
		*reason_out = reason;
	return CLUSTER_TX_UNKNOWN;
}

ClusterTxOutcome
cluster_runtime_visibility_resolve_exact_origin_admitted(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterTxResolution *out,
	ClusterTxResolveReason *reason_out)
{
	ClusterUndoBlock0CurrentGuard guard = { 0 };
	ClusterRuntimeCandidateCleanup cleanup = { &guard, false };
	ClusterUndoBlock0LogicalKey logical;
	ClusterUndoBlock0ResolvedRoot root;
	ClusterUndoBlock0Result current_result = CLUSTER_UNDO_BLOCK0_AUTHORITY_DENIED;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	ClusterTxOutcome outcome = CLUSTER_TX_UNKNOWN;
	NodeId origin;
	uint32 segment_id;
	uint32 block_no;
	uint16 tt_slot_offset;
	uint16 row_offset;
	bool held = false;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (reason_out != NULL)
		*reason_out = reason;
	memset(&root, 0, sizeof(root));
	if (locator == NULL || out == NULL || admission == NULL
		|| (mode != CLUSTER_TX_RESOLVE_VISIBILITY && mode != CLUSTER_TX_RESOLVE_TERMINAL_CENSUS)) {
		reason = locator == NULL ? CLUSTER_TX_RESOLVE_BAD_LOCATOR : CLUSTER_TX_RESOLVE_PROTOCOL;
		goto done;
	}
	if (!cluster_runtime_visibility_admission_current(mode, admission)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto done;
	}
	if (!uba_decode(locator->uba, &segment_id, &block_no, &tt_slot_offset, &row_offset)
		|| block_no == 0) {
		reason = CLUSTER_TX_RESOLVE_BAD_UBA;
		goto done;
	}
	origin = uba_origin_node_id(locator->uba);
	if (origin == InvalidNodeId || cluster_node_id < 0) {
		reason = CLUSTER_TX_RESOLVE_BAD_UBA;
		goto done;
	}
	/* A foreign SCUR grant does not publish a local header image. Ask the
	 * exact origin to select and freeze DATA generation under its own guard;
	 * never transmit a failed local sample's zero as a known generation. */
	if (origin != (NodeId)cluster_node_id) {
		outcome = cluster_gcs_block_r4_tx_resolve_fetch_and_wait(
			(int32)origin, locator, UINT32_MAX, admission->formation_epoch, out, &reason);
		/* This metadata belongs to an in-process origin call, never a peer. */
		memset(&out->local_canonical, 0, sizeof(out->local_canonical));
		out->local_canonical_generation = 0;
		out->local_canonical_valid = false;
		out->local_original_full_xid = InvalidFullTransactionId;
		memset(&out->local_creation_target, 0, sizeof(out->local_creation_target));
		memset(&out->local_aborted_xmax_target, 0, sizeof(out->local_aborted_xmax_target));
		goto recheck;
	}
	logical.owner_instance = (uint8)((uint32)origin + 1);
	logical.segment_id = segment_id;
	if (!cluster_runtime_visibility_resolve_root_admitted(
			mode, admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, logical.owner_instance,
			logical.segment_id, &root))
		goto done;

	cluster_runtime_visibility_ensure_exit_hooks();
	PG_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_candidate_cleanup,
							PointerGetDatum(&cleanup));
	{
		if (cluster_runtime_visibility_candidate_acquire(&logical, admission, &guard, &cleanup,
														 &current_result)
			!= CLUSTER_UNDO_BLOCK0_CURRENT_HELD)
			goto candidate_done;
		held = true;
		outcome = cluster_runtime_visibility_resolve_exact_origin_held(
			locator, mode, admission, NULL, &guard, &root, out, &reason);

	candidate_done:
		if (cleanup.active) {
			if (cluster_runtime_visibility_candidate_release(&guard, &current_result)
				!= CLUSTER_UNDO_BLOCK0_CURRENT_RELEASED) {
				cluster_undo_block0_current_cancel(&guard);
				outcome = CLUSTER_TX_UNKNOWN;
				reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
				held = false;
			}
			cleanup.active = false;
		}
	}
	PG_END_ENSURE_ERROR_CLEANUP(cluster_runtime_visibility_candidate_cleanup,
								PointerGetDatum(&cleanup));

	if (!held)
		goto done;

recheck:
	if (outcome != CLUSTER_TX_UNKNOWN) {
		if (!cluster_runtime_visibility_admission_current(mode, admission)) {
			reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
			goto done;
		}
		if (reason_out != NULL)
			*reason_out = CLUSTER_TX_RESOLVE_NONE;
		cluster_tx_identity_trace_origin(locator, out, origin, admission->formation_epoch);
		return outcome;
	}

done:
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (reason_out != NULL)
		*reason_out = reason;
	return CLUSTER_TX_UNKNOWN;
}

/* Retained NEEDS_CLEANOUT terminal proof.  The page supplies the exact
 * physical {origin, segment, slot, xid} and pre-commit SCN; the origin's
 * existing C1b/no-raw-reuse pair is the only fallback when the DATA record
 * is no longer resident.  A bound, live result, mismatched SCN, or any
 * admission drift remains UNKNOWN. */
static ClusterTxOutcome
cluster_runtime_visibility_resolve_terminal_census_retained_remote_exact(
	const ClusterTxLocator *locator, SCN retained_commit_scn,
	const ClusterSemanticAdmissionToken *admission, ClusterTxResolution *out,
	ClusterTxResolveReason *reason_out)
{
	ClusterUndoVerdictResult verdict;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	NodeId origin;
	uint32 segment_id;
	uint32 block_no;
	uint16 tt_slot_offset;
	uint16 row_offset;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (reason_out != NULL)
		*reason_out = reason;
	if (locator == NULL || out == NULL || admission == NULL
		|| locator->itl_kind != ITL_FLAG_NEEDS_CLEANOUT || locator->tt_wrap != TT_WRAP_INVALID
		|| !TransactionIdIsNormal(locator->xid) || !SCN_VALID(retained_commit_scn)
		|| admission->formation_epoch > UINT32_MAX) {
		reason = locator == NULL ? CLUSTER_TX_RESOLVE_BAD_LOCATOR : CLUSTER_TX_RESOLVE_PROTOCOL;
		goto failed;
	}
	if (!cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_TERMINAL_CENSUS,
													  admission)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	if (!uba_decode(locator->uba, &segment_id, &block_no, &tt_slot_offset, &row_offset)
		|| block_no == 0 || segment_id == 0 || segment_id > UINT16_MAX
		|| tt_slot_offset >= TT_SLOTS_PER_SEGMENT) {
		reason = CLUSTER_TX_RESOLVE_BAD_UBA;
		goto failed;
	}
	origin = uba_origin_node_id(locator->uba);
	if (origin == InvalidNodeId || cluster_node_id < 0 || origin == (NodeId)cluster_node_id) {
		reason = CLUSTER_TX_RESOLVE_BAD_UBA;
		goto failed;
	}

	verdict = cluster_undo_verdict_resolve_freshref_c1b_pair(
		(int)origin, segment_id, locator->xid, locator->xid, (uint32)tt_slot_offset + 1,
		(uint32)admission->formation_epoch, retained_commit_scn, InvalidScn);
	if (verdict.kind != CLUSTER_UNDO_VERDICT_COMMITTED_EXACT
		|| verdict.commit_scn != retained_commit_scn)
		goto failed;
	if (!cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_TERMINAL_CENSUS,
													  admission)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}

	out->locator_echo = *locator;
	out->top_xid = locator->xid;
	out->outcome = CLUSTER_TX_COMMITTED;
	out->proof_kind = CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG;
	out->commit_scn = retained_commit_scn;
	cluster_runtime_visibility_origin_candidate_stamp(out, admission);
	if (out->authority.origin_epoch != admission->formation_epoch
		|| XLogRecPtrIsInvalid(out->authority.live_hwm_lsn)
		|| !SCN_VALID(out->authority.authority_scn)
		|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_TERMINAL_CENSUS,
														 admission)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return CLUSTER_TX_COMMITTED;

failed:
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (reason_out != NULL)
		*reason_out = reason;
	return CLUSTER_TX_UNKNOWN;
}

/*
 * R4 exact durable-origin provider boundary.  The consumer is now wired to
 * this exact-locator surface, but target semantics remain fail-closed until
 * the origin-side exact undo/TT/native-state producer and its V3 remote arm
 * land.  The legacy xid-scan verdict path is intentionally not used here: it
 * cannot prove or echo the caller-selected UBA/slot/wrap identity.
 */
ClusterTxOutcome
cluster_runtime_visibility_resolve_exact_origin(const ClusterTxLocator *locator,
												ClusterTxResolveMode mode, uint64 formation_epoch,
												ClusterTxResolution *out,
												ClusterTxResolveReason *reason_out)
{
	PGAlignedBlock record_buf;
	const UndoRecordHeader *record;
	ClusterTxResolution candidate;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	ClusterTxOutcome outcome = CLUSTER_TX_UNKNOWN;
	ClusterTxProofKind proof_kind = CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG;
	ClusterLiveAuthority authority;
	TTSlot exact_slot;
	XidStatus native_status;
	NodeId origin_node;
	TransactionId top_xid;
	size_t record_size;
	SCN commit_scn = InvalidScn;
	uint16 tt_slot_offset;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	memset(&candidate, 0, sizeof(candidate));
	memset(&authority, 0, sizeof(authority));
	memset(&exact_slot, 0, sizeof(exact_slot));

	if (locator == NULL) {
		reason = CLUSTER_TX_RESOLVE_BAD_LOCATOR;
		goto unknown;
	}
	if (out == NULL || (unsigned int)mode > (unsigned int)CLUSTER_TX_RESOLVE_TERMINAL_CENSUS) {
		reason = CLUSTER_TX_RESOLVE_PROTOCOL;
		goto unknown;
	}
	if (cluster_epoch_get_current() != formation_epoch) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto unknown;
	}

	origin_node = uba_origin_node_id(locator->uba);
	if (origin_node == InvalidNodeId) {
		reason = CLUSTER_TX_RESOLVE_BAD_UBA;
		goto unknown;
	}
	if (cluster_node_id < 0 || origin_node != (NodeId)cluster_node_id) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
		goto unknown;
	}

	record_size = cluster_undo_get_record(locator->uba, record_buf.data, sizeof(record_buf.data));
	if (record_size < sizeof(UndoRecordHeader)) {
		reason = CLUSTER_TX_RESOLVE_IO_ERROR;
		goto unknown;
	}
	record = (const UndoRecordHeader *)record_buf.data;
	if (!cluster_undo_record_validate_identity(locator, locator->uba, record, &reason))
		goto unknown;

	tt_slot_offset = cluster_tt_slot_id_to_offset(record->tt_slot_id);
	top_xid = locator->xid;
	if (cluster_tt_slot_durable_lookup_committed_stable(
			record->tt_slot_segment_id, tt_slot_offset, locator->xid, locator->tt_wrap,
			cluster_runtime_visibility_direct_xid_committed, &commit_scn)
		&& SCN_VALID(commit_scn)) {
		outcome = CLUSTER_TX_COMMITTED;
	} else {
		if (!cluster_tt_slot_durable_read_exact_stable(record->tt_slot_segment_id, tt_slot_offset,
													   locator->xid, locator->tt_wrap,
													   &exact_slot)) {
			reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
			goto unknown;
		}

		native_status = cluster_runtime_visibility_direct_xid_status(locator->xid);
		if ((exact_slot.status == TT_SLOT_COMMITTED && native_status == TRANSACTION_STATUS_ABORTED)
			|| (exact_slot.status == TT_SLOT_ABORTED
				&& native_status == TRANSACTION_STATUS_COMMITTED)) {
			reason = CLUSTER_TX_RESOLVE_AUTHORITY_CONFLICT;
			goto unknown;
		}
		if (native_status == TRANSACTION_STATUS_ABORTED) {
			outcome = CLUSTER_TX_ABORTED;
			commit_scn = InvalidScn;
		} else if (native_status == TRANSACTION_STATUS_SUB_COMMITTED) {
			ClusterRuntimeSubtransSample subtrans;
			bool prepared = false;

			if (!cluster_runtime_visibility_sample_subtrans(locator->xid, &subtrans, &reason))
				goto unknown;
			top_xid = subtrans.xids[subtrans.count - 1];
			native_status = cluster_runtime_visibility_direct_xid_status(top_xid);
			native_status
				= cluster_runtime_visibility_recheck_prepared(top_xid, native_status, &prepared);
			if (!cluster_runtime_visibility_recheck_subtrans(&subtrans, &reason))
				goto unknown;

			proof_kind = CLUSTER_TX_PROOF_ORIGIN_SUBTRANS_TOP;
			commit_scn = InvalidScn;
			if (native_status == TRANSACTION_STATUS_COMMITTED) {
				if (exact_slot.status == TT_SLOT_ABORTED) {
					reason = CLUSTER_TX_RESOLVE_AUTHORITY_CONFLICT;
					goto unknown;
				}
				/* No exact top locator/TT commit SCN is carried in this batch. */
				reason = CLUSTER_TX_RESOLVE_COVERAGE_GAP;
				goto unknown;
			}
			if (native_status == TRANSACTION_STATUS_ABORTED) {
				if (exact_slot.status == TT_SLOT_COMMITTED) {
					reason = CLUSTER_TX_RESOLVE_AUTHORITY_CONFLICT;
					goto unknown;
				}
				outcome = CLUSTER_TX_ABORTED;
			} else if (native_status == TRANSACTION_STATUS_IN_PROGRESS) {
				if (prepared
					&& (exact_slot.status == TT_SLOT_ACTIVE
						|| exact_slot.status == TT_SLOT_ABORTED))
					outcome = CLUSTER_TX_PREPARED;
				else if (!prepared && exact_slot.status == TT_SLOT_ACTIVE)
					outcome = CLUSTER_TX_IN_PROGRESS;
				else {
					reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
					goto unknown;
				}
			} else {
				reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
				goto unknown;
			}
		} else if (native_status == TRANSACTION_STATUS_IN_PROGRESS) {
			bool prepared = false;

			native_status = cluster_runtime_visibility_recheck_prepared(locator->xid, native_status,
																		&prepared);
			commit_scn = InvalidScn;
			if (native_status == TRANSACTION_STATUS_COMMITTED) {
				if (exact_slot.status == TT_SLOT_ABORTED) {
					reason = CLUSTER_TX_RESOLVE_AUTHORITY_CONFLICT;
					goto unknown;
				}
				/* Retry will acquire a stable exact TT/CLOG/TT commit sample. */
				reason = CLUSTER_TX_RESOLVE_COVERAGE_GAP;
				goto unknown;
			}
			if (native_status == TRANSACTION_STATUS_ABORTED) {
				if (exact_slot.status == TT_SLOT_COMMITTED) {
					reason = CLUSTER_TX_RESOLVE_AUTHORITY_CONFLICT;
					goto unknown;
				}
				outcome = CLUSTER_TX_ABORTED;
			} else if (native_status == TRANSACTION_STATUS_IN_PROGRESS) {
				if (prepared
					&& (exact_slot.status == TT_SLOT_ACTIVE
						|| exact_slot.status == TT_SLOT_ABORTED)) {
					outcome = CLUSTER_TX_PREPARED;
					proof_kind = CLUSTER_TX_PROOF_ORIGIN_TWOPHASE;
				} else if (!prepared && exact_slot.status == TT_SLOT_ACTIVE)
					outcome = CLUSTER_TX_IN_PROGRESS;
				else {
					reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
					goto unknown;
				}
			} else {
				reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
				goto unknown;
			}
		} else if (native_status == TRANSACTION_STATUS_COMMITTED) {
			/* A matching valid commit SCN was not proved by the stable helper. */
			reason = CLUSTER_TX_RESOLVE_COVERAGE_GAP;
			goto unknown;
		} else {
			reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
			goto unknown;
		}
	}

	authority.origin_epoch = cluster_epoch_get_current();
	authority.live_hwm_lsn = GetFlushRecPtr(NULL);
	authority.tt_generation = cluster_undo_tt_retention_rollover_count();
	authority.authority_scn = cluster_scn_current();
	if (authority.origin_epoch != formation_epoch
		|| cluster_epoch_get_current() != authority.origin_epoch) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto unknown;
	}
	if (XLogRecPtrIsInvalid(authority.live_hwm_lsn) || !SCN_VALID(authority.authority_scn)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
		goto unknown;
	}

	candidate.locator_echo = *locator;
	candidate.top_xid = top_xid;
	candidate.outcome = outcome;
	candidate.proof_kind = proof_kind;
	candidate.commit_scn = commit_scn;
	candidate.authority = authority;
	*out = candidate;
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return outcome;

unknown:
	if (reason_out != NULL)
		*reason_out = reason;
	return CLUSTER_TX_UNKNOWN;
}

/*
 * cluster_vis_live_authority_covers
 *
 * Runtime D-i2 window gate: the pure policy under the CURRENT membership
 * epoch.  An epoch bump (origin fail-stop / any reconfig, D-i3) makes every
 * previously sampled authority fail this gate immediately — the in-flight
 * recycled resolution degrades to the unchanged 53R97 fail-closed.
 */
bool
cluster_vis_live_authority_covers(SCN demand_scn, ClusterLiveAuthority auth)
{
	return cluster_vis_live_authority_covers_policy(demand_scn, auth, cluster_epoch_get_current());
}


/*
 * Per-backend memo of the authority CO-SAMPLED with the block bytes last
 * installed into the L2 CR pool for one (origin, segment) — the pool stores
 * only page bytes, and a hit is unusable without the authority of exactly
 * those bytes (banner).  Direct-mapped, exact-match validated; a collision
 * only costs a re-fetch.  Backend-local by design: no locks, no torn
 * triples, and the fetch path is backend-context anyway.
 */
#define RTVIS_AUTH_MEMO_SLOTS 8

typedef struct RtvisAuthMemo {
	bool valid;
	int origin_node;
	uint32 segment_id;
	ClusterLiveAuthority auth;
} RtvisAuthMemo;

static RtvisAuthMemo rtvis_auth_memo[RTVIS_AUTH_MEMO_SLOTS];

static inline RtvisAuthMemo *
rtvis_auth_memo_slot(int origin_node, uint32 segment_id)
{
	uint32 h = (uint32)origin_node * 31u + segment_id;

	return &rtvis_auth_memo[h % RTVIS_AUTH_MEMO_SLOTS];
}

/*
 * Pool key for the cached undo header block.  Field reuse is deliberate and
 * documented: the CR pool key is an opaque discriminator tuple, so the
 * synthetic locator carries (magic, origin, segment) and the two identity
 * tails carry the epoch and TT generation the bytes were sampled under — a
 * reconfig or a TT rollover changes the key, leaving stale entries
 * unreachable (fail-closed by construction; LRU reclaims them).  The magic
 * spcOid keeps synthetic keys disjoint from every real-relation CR key.
 */
static ClusterCRCacheKey
rtvis_pool_key(int origin_node, uint32 segment_id, uint32 block_no, ClusterLiveAuthority auth)
{
	ClusterCRCacheKey key;

	memset(&key, 0, sizeof(key));
	key.rlocator.spcOid = GCS_BLOCK_UNDO_FETCH_TAG_MAGIC;
	key.rlocator.dbOid = (Oid)origin_node;
	key.rlocator.relNumber = (RelFileNumber)segment_id;
	key.forknum = MAIN_FORKNUM;
	key.blockno = (BlockNumber)block_no;
	key.read_scn = (SCN)auth.origin_epoch;				/* epoch discriminator */
	key.base_page_lsn = (XLogRecPtr)auth.tt_generation; /* generation discriminator */
	return key;
}

/*
 * cluster_undo_block_fetch_for_visibility — D-i1 (spec-6.12i CP2).
 *
 * See cluster_runtime_visibility.h for the contract.  Order of refusal
 * checks mirrors the origin-side serve so both ends agree on the slice
 * boundary (block 0 / TT header only).
 */
bool
cluster_undo_block_fetch_for_visibility(int origin_node, UBA uba, char *out_page,
										ClusterLiveAuthority *auth_out)
{
	uint32 segment_id = 0;
	uint32 block_no = 0;
	uint16 tt_slot_offset = 0;
	uint16 row_offset = 0;
	uint64 local_epoch;
	RtvisAuthMemo *memo;
	ClusterCRPoolHandle handle;

	if (out_page == NULL || auth_out == NULL)
		return false;
	memset(auth_out, 0, sizeof(*auth_out));

	if (!cluster_crossnode_runtime_visibility || origin_node < 0 || origin_node == cluster_node_id
		|| !uba_decode(uba, &segment_id, &block_no, &tt_slot_offset, &row_offset)
		|| block_no != 0) {
		cluster_rtvis_undo_fetch_note_failclosed();
		return false;
	}

	/*
	 * Cache leg (Q-i5): serve the pool bytes ONLY together with the
	 * same-epoch authority they were installed under.  The epoch equality
	 * check here is the D-i3 crash-shrink: after a reconfig the memo (and
	 * with it the pool key) is dead, so every path below re-fetches under
	 * the new epoch.
	 */
	local_epoch = cluster_epoch_get_current();
	memo = rtvis_auth_memo_slot(origin_node, segment_id);
	if (memo->valid && memo->origin_node == origin_node && memo->segment_id == segment_id
		&& memo->auth.origin_epoch == local_epoch) {
		ClusterCRCacheKey key = rtvis_pool_key(origin_node, segment_id, block_no, memo->auth);

		if (cluster_cr_pool_lookup_copy(&key, out_page)) {
			*auth_out = memo->auth;
			cluster_rtvis_undo_fetch_note_cache_hit();
			return true;
		}
	}

	/* Wire leg: fetch block + co-sampled authority from the origin. */
	if (!cluster_gcs_block_undo_tt_fetch_and_wait((int32)origin_node, segment_id, block_no,
												  out_page, auth_out)) {
		cluster_rtvis_undo_fetch_note_failclosed();
		return false;
	}
	cluster_rtvis_undo_fetch_note_wire();

	/*
	 * Install the PAIR: memo takes the reply authority verbatim (never a
	 * max-merge — the authority must stay the one sampled with these
	 * bytes), the pool takes the bytes under that authority's key.  A
	 * reserve refusal (pool off / full / already present) only loses the
	 * cache, never the result.
	 */
	memo->valid = true;
	memo->origin_node = origin_node;
	memo->segment_id = segment_id;
	memo->auth = *auth_out;

	{
		ClusterCRCacheKey key = rtvis_pool_key(origin_node, segment_id, block_no, *auth_out);

		if (cluster_cr_pool_reserve(&key, &handle))
			cluster_cr_pool_publish(&handle, out_page);
	}

	return true;
}

/*
 * Read a bounded set of exact slots from one owner-served header image.
 * Keep results private until every item matches; a refused batch must not
 * leak a preceding item's fact or an authority left by a failed fetch.
 * COMMITTED is still precommit evidence, not C1b finalization.
 */
bool
cluster_runtime_visibility_remote_exact_tt_batch(int origin_node, uint32 segment_id,
												 uint32 segment_generation,
												 const ClusterVisTtExactRequest *requests,
												 uint32 request_count, ClusterVisTtExactBatch *out)
{
	PGAlignedBlock page;
	ClusterVisTtExactBatch batch;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (out == NULL || requests == NULL || request_count == 0
		|| request_count > CLUSTER_VIS_TT_EXACT_BATCH_MAX || !cluster_crossnode_runtime_visibility
		|| origin_node < 0 || origin_node >= CLUSTER_MAX_NODES || origin_node == cluster_node_id
		|| segment_id == 0 || segment_id > UINT16_MAX || segment_generation == UINT32_MAX)
		return false;

	/* Validate the whole bounded input before entering the CR provider. */
	for (uint32 i = 0; i < request_count; i++) {
		if (requests[i].slot_offset >= TT_SLOTS_PER_SEGMENT
			|| !TransactionIdIsNormal(requests[i].xid) || requests[i].slot_wrap > TT_WRAP_MAX)
			return false;
	}

	memset(&batch, 0, sizeof(batch));
	if (!cluster_undo_block_fetch_for_visibility(origin_node, uba_encode(segment_id, 0, 0, 0),
												 page.data, &batch.authority))
		return false;

	for (uint32 i = 0; i < request_count; i++) {
		batch.proofs[i] = cluster_vis_tt_block_exact_fact(
			page.data, segment_id, (uint8)((uint32)origin_node + 1), segment_generation,
			requests[i].slot_offset, requests[i].xid, requests[i].slot_wrap, &batch.commit_scns[i],
			&batch.original_full_xids[i]);
		if (batch.proofs[i] == CLUSTER_VIS_TT_PROOF_NONE)
			return false;
	}

	batch.count = request_count;
	*out = batch;
	return true;
}

/*
 * cluster_runtime_visibility_remote_exact_tt_proof
 *
 * 2.14 M1 level-3 authority-separated leg.  The transaction owner serves
 * its undo segment header through the ordinary block-0 CR path above; that
 * path already pairs one wire fetch (or one same-epoch cache hit) with the
 * live authority trailer.  We then validate the exact segment generation and
 * TT slot identity supplied by the caller through the bounded batch provider.
 * No raw-xid scan or terminal memo is used.  The caller still establishes
 * provenance and applies C1b finalization, authority/SCN and final identity
 * gates before any lazy cleanout.
 */
bool
cluster_runtime_visibility_remote_exact_tt_proof(int origin_node, uint32 segment_id,
												 uint32 segment_generation, uint16 slot_offset,
												 TransactionId xid, uint16 slot_wrap,
												 ClusterVisTtProof *proof_out, SCN *commit_scn_out,
												 ClusterLiveAuthority *auth_out)
{
	const ClusterVisTtExactRequest request = {
		.slot_offset = slot_offset,
		.xid = xid,
		.slot_wrap = slot_wrap,
	};
	ClusterVisTtExactBatch batch;

	if (proof_out != NULL)
		*proof_out = CLUSTER_VIS_TT_PROOF_NONE;
	if (commit_scn_out != NULL)
		*commit_scn_out = InvalidScn;
	if (auth_out != NULL)
		memset(auth_out, 0, sizeof(*auth_out));

	if (proof_out == NULL || commit_scn_out == NULL || auth_out == NULL)
		return false;

	if (!cluster_runtime_visibility_remote_exact_tt_batch(origin_node, segment_id,
														  segment_generation, &request, 1, &batch))
		return false;

	*proof_out = batch.proofs[0];
	*commit_scn_out = batch.commit_scns[0];
	*auth_out = batch.authority;
	return true;
}

/*
 * rtvis_try_origin_verdict — CP5 (D-i4 / spec-6.15 D4) verdict fallback leg.
 *
 *	Reached when the single-block positive proof came back NONE (0-match /
 *	ambiguity) or COMMITTED (spec-7.1a hardening: a COMMITTED stamp is
 *	pre-commit evidence and only the origin can run the C1b CLOG cross-
 *	check on it): ask the ORIGIN for a complete own-TT by-xid verdict (the
 *	spec-3.22 retention theorem served cross-instance; see the header and
 *	cluster_cr_server.c lms_undo_verdict_serve for the origin-side legs).
 *
 *	The shipped horizon_scn / commit_scn are Lamport-observed BEFORE any
 *	admissibility decision (AD-008: an SCN that crossed the wire advances
 *	the local clock) — so even a leg-(e) refusal (read_scn behind the
 *	shipped horizon, the t/346 clock-skew case) self-heals: the NEXT
 *	snapshot's read_scn is at/after the observed horizon.
 *
 *	true only on a proven terminal verdict or an exact fresh-ref live proof;
 *	*out_commit_scn_is_bound marks a BELOW_HORIZON commit whose scn field is
 *	the horizon BOUND (valid against THIS read_scn only — never stamp/cache
 *	it).  false = fail-closed.
 */
static bool
rtvis_try_origin_verdict(int origin_node, uint32 undo_segment_id, TransactionId raw_xid,
						 uint32 expected_tt_slot_id, uint32 ref_epoch, SCN freshref_pair_scn,
						 SCN demand_scn, SCN read_scn, bool authoritative, bool *out_committed,
						 bool *out_in_progress, SCN *out_commit_scn, bool *out_commit_scn_is_bound)
{
	ClusterGcsUndoVerdictPage verdict;
	ClusterLiveAuthority auth;
	bool freshref_pair = SCN_VALID(freshref_pair_scn);

	/*
	 * Q9: owner-as-master serve-gate precheck (coherent regime only).  A dead
	 * owner or an in-flight remaster fails closed early — with no doomed
	 * verdict request on the wire — symmetric with the D2-5 acquire_shared
	 * serve-gate (keyed on the OWNER under owner-as-master, not a hash static
	 * master).  Dead-owner SERVE from shared storage is D4, never a D2/D3
	 * false-resolve (Rule 8.A).  Off the coherent gate the 6.12i best-effort
	 * verdict path is unchanged (回归安全).
	 */
	if (cluster_undo_gcs_coherence && cluster_peer_mode_enabled()
		&& !cluster_undo_serve_allowed(cluster_cssd_get_peer_state((int32)origin_node)
										   != CLUSTER_CSSD_PEER_DEAD,
									   cluster_grd_recovery_in_progress())) {
		cluster_rtvis_verdict_note_failclosed();
		return false;
	}

	cluster_rtvis_verdict_note_wire();
	if (freshref_pair ? !cluster_gcs_block_undo_freshref_c1b_pair_fetch_and_wait(
							(int32)origin_node, undo_segment_id, expected_tt_slot_id, raw_xid,
							ref_epoch, freshref_pair_scn, &verdict, &auth)
					  : !cluster_gcs_block_undo_verdict_fetch_and_wait(
							(int32)origin_node, undo_segment_id, expected_tt_slot_id, raw_xid,
							authoritative, &verdict, &auth)) {
		cluster_rtvis_verdict_note_failclosed();
		return false;
	}

	/* Lamport-observe every SCN that crossed the wire (AD-008), before any
	 * gate can refuse — the observe is what makes a refusal self-heal. */
	cluster_scn_observe((SCN)verdict.horizon_scn);
	cluster_scn_observe((SCN)verdict.commit_scn);
	cluster_scn_observe(auth.authority_scn);

	if (!cluster_vis_live_authority_covers(freshref_pair ? freshref_pair_scn : demand_scn, auth)) {
		cluster_vis_bump_covers_scn_refuse_count(); /* spec-7.1a D6 */
		cluster_vis53r97_note_covers_refuse();		/* spec-7.1 D0 census (union) */
		cluster_rtvis_verdict_note_failclosed();
		return false;
	}
	if (freshref_pair
		&& (verdict.verdict != (uint8)CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT
			|| verdict.commit_scn != freshref_pair_scn)) {
		cluster_rtvis_verdict_note_failclosed();
		return false;
	}

	switch (verdict.verdict) {
	case (uint8)CLUSTER_GCS_UNDO_VERDICT_IN_PROGRESS:
		/*
		 * S3-P0-13: positive, non-terminal origin liveness proof.  It is
		 * usable only as REMOTE/IN_PROGRESS by the fresh-ref current-DML
		 * consumer; there is no SCN/bound and no memo/hint side effect.
		 */
		if (!authoritative || expected_tt_slot_id < 1
			|| expected_tt_slot_id > TT_SLOTS_PER_SEGMENT) {
			cluster_rtvis_verdict_note_failclosed();
			return false;
		}
		*out_in_progress = true;
		elog(DEBUG1, "rtvis verdict: xid %u origin %d IN_PROGRESS exact segment %u slot %u",
			 raw_xid, origin_node, undo_segment_id, expected_tt_slot_id);
		return true;

	case (uint8)CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT:
		*out_committed = true;
		*out_commit_scn = (SCN)verdict.commit_scn;
		cluster_rtvis_verdict_note_exact();
		elog(DEBUG1,
			 "rtvis verdict: xid %u origin %d COMMITTED_EXACT scn " UINT64_FORMAT " wrap %u",
			 raw_xid, origin_node, (uint64)verdict.commit_scn, (unsigned)verdict.wrap);
		return true;

	case (uint8)CLUSTER_GCS_UNDO_VERDICT_ABORTED:
		*out_committed = false;
		cluster_rtvis_verdict_note_exact();
		elog(DEBUG1, "rtvis verdict: xid %u origin %d ABORTED", raw_xid, origin_node);
		return true;

	case (uint8)CLUSTER_GCS_UNDO_VERDICT_COMMITTED_BELOW_HORIZON:
		if (freshref_pair) {
			cluster_rtvis_verdict_note_failclosed();
			return false;
		}
		/*
		 * Requester leg (e) of the retention proof: the bound commit_scn <=
		 * horizon decides against read_scn only when the horizon is not
		 * newer than read_scn.  A terminal-state-only caller (read_scn
		 * invalid) consumes only the origin+CLOG-proven COMMITTED fact; the
		 * is_bound marker below still forbids stamping/caching the horizon.
		 */
		if (!cluster_vis_committed_bound_admissible((SCN)verdict.horizon_scn, read_scn)) {
			cluster_rtvis_verdict_note_inadmissible();
			elog(DEBUG1,
				 "rtvis verdict: xid %u origin %d BELOW_HORIZON " UINT64_FORMAT
				 " inadmissible for read_scn " UINT64_FORMAT " (observed; next snapshot heals)",
				 raw_xid, origin_node, (uint64)verdict.horizon_scn, (uint64)read_scn);
			return false;
		}
		*out_committed = true;
		*out_commit_scn = (SCN)verdict.horizon_scn;
		*out_commit_scn_is_bound = true;
		cluster_rtvis_verdict_note_below_horizon();
		elog(DEBUG1,
			 "rtvis verdict: xid %u origin %d COMMITTED_BELOW_HORIZON " UINT64_FORMAT
			 " admissible for read_scn " UINT64_FORMAT,
			 raw_xid, origin_node, (uint64)verdict.horizon_scn, (uint64)read_scn);
		return true;

	default:
		/* page_usable() already fenced the kind range; defense in depth. */
		cluster_rtvis_verdict_note_failclosed();
		return false;
	}
}

/*
 * rtvis_try_resolve_remote_internal — CP3 + CP5 (D-i2/D-i4 wiring body).
 *
 *	Active-runtime terminal resolution of a RECYCLED remote ITL ref:
 *	  fetch (D-i1, block 0 of the ref's segment)  ->  covers gate (D-i2,
 *	  co-sampled authority vs this tuple's page LSN)  ->  positive proof
 *	  (exact xid+wrap slot match on the SHIPPED bytes)  ->  on a proof NONE
 *	  or a proof COMMITTED (evidence only -- the stamp lands at pre-commit
 *	  and needs the origin's C1b CLOG cross-check, see the fast-leg banner
 *	  below), the CP5 origin-verdict leg (complete scan at the origin);
 *	  only a proof ABORTED short-circuits.
 *
 *	The proof scans the very bytes the authority was co-sampled with (also
 *	on a cache hit — the pool/memo only ever serve the pair as installed),
 *	so D-i2 condition (c) generation consistency is structural: there is no
 *	second read whose generation could diverge.  auth.tt_generation is kept
 *	for observability and any future cross-source check.
 *
 *	A nonzero expected_tt_slot_id lets the authoritative fresh-ref consumer
 *	carry an exact 1-based slot binding and receive a proven IN_PROGRESS
 *	answer through out_in_progress.  Slot 0 retains the terminal-only legacy
 *	contract.  Every unproven outcome returns false so classify_ref keeps the
 *	pre-existing STALE_OR_AMBIGUOUS -> 53R97 fail-closed (Rule 8.A: only
 *	"resolve when provable" is widened).
 */
static bool
rtvis_try_resolve_remote_internal(int origin_node, uint32 undo_segment_id,
								  uint32 expected_tt_slot_id, TransactionId raw_xid,
								  uint32 ref_epoch, SCN freshref_pair_scn, SCN read_scn,
								  bool authoritative, bool *out_committed, bool *out_in_progress,
								  SCN *out_commit_scn, bool *out_commit_scn_is_bound)
{
	PGAlignedBlock page;
	ClusterLiveAuthority auth;
	SCN demand_scn;
	bool got_block = false;

	if (out_committed != NULL)
		*out_committed = false;
	if (out_in_progress != NULL)
		*out_in_progress = false;
	if (out_commit_scn != NULL)
		*out_commit_scn = InvalidScn;

	/* spec-5.22e D5-8: inherently remote -- same admission as the verdict
	 * entry (53R60 on not-member/pre-join; false = mixed-cap fail-closed). */
	if (!cluster_undo_horizon_read_admission_enforce(read_scn))
		return false;
	if (out_commit_scn_is_bound != NULL)
		*out_commit_scn_is_bound = false;
	if (out_committed == NULL || out_in_progress == NULL || out_commit_scn == NULL
		|| out_commit_scn_is_bound == NULL)
		return false;

	if (!cluster_crossnode_runtime_visibility)
		return false;
	if (origin_node < 0 || origin_node == cluster_node_id)
		return false;

	/*
	 * uba_encode contract pre-validation (segment 0 is bootstrap-only and
	 * Assert-fenced there; a ref carrying it is not resolvable evidence).
	 */
	if (undo_segment_id == 0 || undo_segment_id > UINT16_MAX)
		return false;

	/*
	 * PGRAC: spec-7.1a D3 -- the covers demand.  Snapshot legs demand
	 * conclusiveness for their read_scn; no-snapshot legs (writer terminal
	 * resolution, read_scn = InvalidScn) demand the local clock AS OF NOW.
	 * Sampled BEFORE any fetch: the reply's SCNs are Lamport-observed below,
	 * so sampling after would trivially satisfy the gate and void it.
	 */
	demand_scn = SCN_VALID(read_scn) ? read_scn : cluster_scn_current();

	/*
	 * Single-block fast leg (CP3), entirely opportunistic since CP5: the
	 * ref's segment id names the CURRENT slot owner's segment, which under
	 * the spec-6.15 D4 xid-derived origin may not even exist on the node we
	 * are asking — a fetch miss there is a routing artifact, not evidence.
	 * Only an exact ABORTED proof still short-circuits the wire (an abort
	 * stamp is terminal and irreversible); a COMMITTED proof is EVIDENCE
	 * that must be finalized by the origin's C1b CLOG cross-check on the
	 * verdict leg, and a fetch miss or a proof NONE prove nothing — all
	 * three fall to the origin-verdict leg.
	 *
	 * Block0 acquisition (spec-5.22c D3-2): under cluster.undo_gcs_coherence
	 * + peer-mode the read goes through the D2 owner-as-master coherent
	 * S-grant (cluster_undo_block_acquire_shared -- owner-as-master routing +
	 * D2-5 serve-gate + epoch/generation admissibility; the owner ships the
	 * image and this peer never opens the foreign undo file, invariant #8).
	 * Off that gate it keeps the 6.12i best-effort authority-less fetch
	 * verbatim, so coherence off is byte-for-byte the old path (回归安全).
	 *
	 * Amendment-1 (generation): the requester has no independent source for
	 * the owner's current segment generation, so it encodes rid.field3 == gen
	 * (its own known value: a carried ITL-ref generation if any, else a
	 * neutral 0).  D2's generation_matches(rid, gen) then compares two equal
	 * caller values and is structurally true -- it is NOT the anti-ABA gate on
	 * this path.  The real anti-ABA is the slot-level xid+wrap positive proof
	 * below (content-based on the shipped bytes; a recycled segment changes
	 * the slot wrap, so the proof fails NONE -> fail-closed).
	 */
	if (cluster_undo_gcs_coherence && cluster_peer_mode_enabled()) {
		ClusterResId rid;
		ClusterUndoGrantResult res;
		uint32 gen = 0; /* Amendment-1: rid.field3 == gen, self-consistent */

		cluster_undo_resid_encode((int32)origin_node, undo_segment_id, 0 /* block0 */, gen, &rid);
		if (cluster_undo_block_acquire_shared(&rid, gen, page.data, &res)) {
			/* Reconstruct the co-sampled authority the SCN-covers gate below
			 * needs (D2 kept only the triple, not the struct).  The D2 grant
			 * wire predates the spec-7.1a authority_scn co-sample, so the
			 * clock rides as InvalidScn -- the covers gate then refuses
			 * conservatively and this leg falls to the verdict leg (fail-
			 * closed; the coherent fast leg re-arms once the grant wire
			 * carries the clock, merge-window follow-up). */
			auth.origin_epoch = res.origin_epoch;
			auth.live_hwm_lsn = res.live_hwm_lsn;
			auth.tt_generation = res.tt_generation;
			auth.authority_scn = InvalidScn;
			got_block = true;
		}
	} else
		got_block = cluster_undo_block_fetch_for_visibility(
			origin_node, uba_encode(undo_segment_id, 0, 0, 0), page.data, &auth);

	if (got_block) {
		/* Lamport-observe the co-sampled clock BEFORE the gate can refuse
		 * (AD-008) -- the observe is what makes a refusal self-heal.
		 * (InvalidScn from the S-grant leg is a no-op observe.) */
		cluster_scn_observe(auth.authority_scn);
		if (!cluster_vis_live_authority_covers(demand_scn, auth))
			cluster_vis_bump_covers_scn_refuse_count(); /* spec-7.1a D6 */
		else {
			switch (cluster_vis_tt_block_positive_proof(
				page.data, undo_segment_id, (uint8)(origin_node + 1), raw_xid, NULL, NULL)) {
			case CLUSTER_VIS_TT_PROOF_COMMITTED:

				/*
				 * PGRAC: spec-7.1a hardening (C1b) -- a shipped COMMITTED
				 * stamp is evidence, NOT a verdict.  The durable slot is
				 * stamped at pre-commit (2PC COMMIT PREPARED stamps before
				 * the commit record -- cluster_tt_durable.h), so an owner
				 * crash in that window leaves a COMMITTED stamp on an
				 * in-doubt xid; concluding committed here is a
				 * false-committed (Rule 8.A).  Only the origin can run the
				 * C1b CLOG cross-check (the foreign xid has no meaning in
				 * the LOCAL clog -- AD-012 例外 9), and it does so on the
				 * verdict leg (cluster_cr_server.c lms_undo_verdict_serve
				 * refuses !TransactionIdDidCommit): fall through to it.
				 */
				break;
			case CLUSTER_VIS_TT_PROOF_ABORTED:
				cluster_rtvis_resolve_note_aborted();
				return true;
			case CLUSTER_VIS_TT_PROOF_NONE:
			default:
				break; /* 0-match / ambiguity: fall to the verdict leg */
			}
		}
	}

	/*
	 * CP5 (D-i4) verdict leg: a single fetched TT block cannot prove
	 * recycled-or-aborted (the slot may live in another segment), and a
	 * fetch/covers miss proves nothing either — ask the origin for the
	 * complete own-TT verdict instead of failing closed outright.
	 */
	if (rtvis_try_origin_verdict(origin_node, undo_segment_id, raw_xid, expected_tt_slot_id,
								 ref_epoch, freshref_pair_scn, demand_scn, read_scn, authoritative,
								 out_committed, out_in_progress, out_commit_scn,
								 out_commit_scn_is_bound)) {
		if (*out_in_progress) {
			/* Non-terminal positive proof: do not fold it into either of the
			 * terminal committed/aborted census buckets. */
		} else if (*out_committed)
			cluster_rtvis_resolve_note_committed();
		else
			cluster_rtvis_resolve_note_aborted();
		return true;
	}
	cluster_rtvis_resolve_note_failclosed();
	return false;
}

/*
 * Legacy terminal-only entry.  It carries no physical slot binding, so even
 * an authoritative caller cannot request the S3-P0-13 live widening.
 */
bool
cluster_runtime_visibility_try_resolve_remote(int origin_node, uint32 undo_segment_id,
											  TransactionId raw_xid, SCN read_scn,
											  bool authoritative, bool *out_committed,
											  SCN *out_commit_scn, bool *out_commit_scn_is_bound)
{
	bool in_progress = false;

	if (!rtvis_try_resolve_remote_internal(origin_node, undo_segment_id, 0, raw_xid, 0, InvalidScn,
										   read_scn, authoritative, out_committed, &in_progress,
										   out_commit_scn, out_commit_scn_is_bound))
		return false;
	if (in_progress) {
		cluster_rtvis_resolve_note_failclosed();
		return false;
	}
	return true;
}

/*
 * rtvis_resolve_own_xid — D3-4 master==self local verdict resolve (Q5).
 *
 *	The owner resolving its OWN xid needs no network grant: its own durable TT
 *	+ own CLOG are the authority.  It must NOT take acquire_shared, which is
 *	fail-closed-forward-D6 for master==self (cluster_undo_gcs_grant.c:97).  The
 *	resolution reuses cluster_lms_undo_verdict_fill_page — the very function
 *	the origin serves foreign requesters with — so a node's self answer and
 *	its served answer over one xid can never diverge (Rule 8.A).  A
 *	COMMITTED_BOUND then applies the same admission as the foreign path:
 *	observe the horizon (Lamport self-heal); a snapshot admits only when
 *	read_scn is at/after it, while a terminal-state-only caller consumes only
 *	the proven COMMITTED fact and keeps the bound marker.
 */
static ClusterUndoVerdictResult
rtvis_resolve_own_xid(TransactionId raw_xid, SCN read_scn, bool ordinary_single)
{
	ClusterGcsUndoVerdictPage v;
	ClusterUndoVerdictResult r;
	ClusterUndoVerdictResult unknown
		= { .kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED, .commit_scn = InvalidScn, .wrap = 0 };

	memset(&v, 0, sizeof(v));
	/* master==self keeps the stripe self-check (authoritative=false): D6-7's
	 * physical-binding relaxation is for the FOREIGN fresh-ref serve only.
	 * That stripe check is separate from the ordinary/fresh consumer role. */
	if (!cluster_lms_undo_verdict_fill_page(raw_xid, false, ordinary_single, &v)) {
		cluster_rtvis_resolve_note_failclosed(); /* D3-6: self-path observability */
		return unknown;							 /* in-doubt / ambiguous / not-own -> fail-closed */
	}

	r = cluster_undo_verdict_from_wire_page(&v, raw_xid);

	if (r.kind == CLUSTER_UNDO_VERDICT_COMMITTED_BOUND) {
		cluster_scn_observe(r.commit_scn);
		if (!cluster_vis_committed_bound_admissible(r.commit_scn, read_scn)) {
			cluster_rtvis_resolve_note_failclosed();
			return unknown; /* bound inadmissible for this consumer; snapshot heals next */
		}
	}

	/* D3-6: count the self-path terminal outcome on the same rtvis resolve
	 * counters the foreign path uses (total verdict resolutions by outcome). */
	if (r.kind == CLUSTER_UNDO_VERDICT_COMMITTED_EXACT
		|| r.kind == CLUSTER_UNDO_VERDICT_COMMITTED_BOUND)
		cluster_rtvis_resolve_note_committed();
	else if (r.kind == CLUSTER_UNDO_VERDICT_ABORTED)
		cluster_rtvis_resolve_note_aborted();
	else
		cluster_rtvis_resolve_note_failclosed();
	return r;
}

static bool
rtvis_local_freshref_c1b_pair_eligible(int origin_node, uint32 undo_segment_id,
									   TransactionId raw_xid, TransactionId ref_xid,
									   uint32 expected_tt_slot_id, uint32 ref_epoch,
									   SCN retained_commit_scn)
{
	uint64 current_epoch = cluster_epoch_get_current();

	return origin_node == cluster_node_id && cluster_node_id >= 0
		   && cluster_node_id < CLUSTER_MAX_NODES && TransactionIdIsNormal(raw_xid)
		   && ref_xid == raw_xid && SCN_VALID(retained_commit_scn) && current_epoch <= UINT32_MAX
		   && ref_epoch == (uint32)current_epoch && undo_segment_id > 0
		   && undo_segment_id <= UINT16_MAX && expected_tt_slot_id >= 1
		   && expected_tt_slot_id <= TT_SLOTS_PER_SEGMENT;
}

static ClusterUndoVerdictResult
rtvis_resolve_own_xid_freshref_c1b_pair(TransactionId raw_xid, uint32 undo_segment_id,
										uint32 expected_tt_slot_id, SCN retained_commit_scn,
										SCN read_scn)
{
	ClusterUndoVerdictResult result
		= { .kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED, .commit_scn = InvalidScn, .wrap = 0 };
	uint16 wrap = 0;

	/* A local immutable read can consume an already-proved origin terminal.
	 * Preserve a same-stamp exact result before a later alias/slot lookup can
	 * lose it; keep snapshot-relative bounds marked as bounds. The terminal
	 * census caller passes no read SCN and retains its exact-pair-only path. */
	if (SCN_VALID(read_scn)) {
		uint64 epoch = cluster_epoch_get_current();
		ClusterUndoVerdictResult ordinary = rtvis_resolve_own_xid(raw_xid, read_scn, false);

		if (cluster_epoch_get_current() != epoch)
			return result;
		if (ordinary.kind == CLUSTER_UNDO_VERDICT_COMMITTED_BOUND
			|| (ordinary.kind == CLUSTER_UNDO_VERDICT_COMMITTED_EXACT
				&& SCN_VALID(ordinary.commit_scn) && ordinary.commit_scn == retained_commit_scn))
			return ordinary;
	}

	if (!cluster_cr_server_local_freshref_c1b_pair_exact(
			raw_xid, undo_segment_id, expected_tt_slot_id, retained_commit_scn, &wrap)) {
		cluster_rtvis_resolve_note_failclosed();
		return result;
	}
	result.kind = CLUSTER_UNDO_VERDICT_COMMITTED_EXACT;
	result.commit_scn = retained_commit_scn;
	result.wrap = wrap;
	cluster_rtvis_resolve_note_committed();
	return result;
}
/* The self arm keeps the request role even though it needs no wire exchange. */
static ClusterUndoVerdictResult
rtvis_resolve_self_verdict(TransactionId raw_xid, uint32 undo_segment_id,
						   uint32 expected_tt_slot_id, SCN read_scn, bool authoritative,
						   SCN freshref_pair_scn)
{
	if (SCN_VALID(freshref_pair_scn))
		return rtvis_resolve_own_xid_freshref_c1b_pair(
			raw_xid, undo_segment_id, expected_tt_slot_id, freshref_pair_scn, read_scn);
	return rtvis_resolve_own_xid(raw_xid, read_scn, !authoritative);
}

#ifdef USE_CLUSTER_UNIT
ClusterUndoVerdictResult
cluster_runtime_visibility_test_local_retained_read(TransactionId xid, uint32 segment, uint32 slot,
													SCN retained_scn, SCN read_scn);
ClusterUndoVerdictResult
cluster_runtime_visibility_test_local_retained_read(TransactionId xid, uint32 segment, uint32 slot,
													SCN retained_scn, SCN read_scn)
{
	return rtvis_resolve_own_xid_freshref_c1b_pair(xid, segment, slot, retained_scn, read_scn);
}
ClusterUndoVerdictResult
cluster_runtime_visibility_test_self_verdict_role(TransactionId xid, uint32 segment, uint32 slot,
												  SCN read_scn, bool authoritative,
												  SCN retained_scn);
ClusterUndoVerdictResult
cluster_runtime_visibility_test_self_verdict_role(TransactionId xid, uint32 segment, uint32 slot,
												  SCN read_scn, bool authoritative,
												  SCN retained_scn)
{
	return rtvis_resolve_self_verdict(xid, segment, slot, read_scn, authoritative, retained_scn);
}
#endif

/* Local-origin retained proof used by terminal census after its DATA record
 * has left the resident undo cache.  This consumes only the already-frozen
 * page identity and retained SCN; the origin C1b sampler holds the canonical
 * TT/no-raw-reuse bracket. */
ClusterTxOutcome
cluster_runtime_visibility_resolve_terminal_census_retained_local_exact(
	const ClusterTxLocator *locator, SCN retained_commit_scn,
	const ClusterSemanticAdmissionToken *admission, ClusterTxResolution *out,
	ClusterTxResolveReason *reason_out)
{
	ClusterUndoVerdictResult verdict;
	ClusterTxResolveReason reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	NodeId origin;
	uint32 segment_id;
	uint32 block_no;
	uint16 tt_slot_offset;
	uint16 row_offset;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (reason_out != NULL)
		*reason_out = reason;
	if (locator == NULL || out == NULL || admission == NULL
		|| locator->itl_kind != ITL_FLAG_NEEDS_CLEANOUT || locator->tt_wrap != TT_WRAP_INVALID
		|| !TransactionIdIsNormal(locator->xid) || !SCN_VALID(retained_commit_scn)
		|| admission->formation_epoch > UINT32_MAX) {
		reason = locator == NULL ? CLUSTER_TX_RESOLVE_BAD_LOCATOR : CLUSTER_TX_RESOLVE_PROTOCOL;
		goto failed;
	}
	if (!cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_TERMINAL_CENSUS,
													  admission)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	if (!uba_decode(locator->uba, &segment_id, &block_no, &tt_slot_offset, &row_offset)
		|| block_no == 0 || segment_id == 0 || segment_id > UINT16_MAX
		|| tt_slot_offset >= TT_SLOTS_PER_SEGMENT) {
		reason = CLUSTER_TX_RESOLVE_BAD_UBA;
		goto failed;
	}
	origin = uba_origin_node_id(locator->uba);
	if (origin == InvalidNodeId || cluster_node_id < 0 || origin != (NodeId)cluster_node_id
		|| !cluster_crossnode_runtime_visibility
		|| !rtvis_local_freshref_c1b_pair_eligible(
			(int)origin, segment_id, locator->xid, locator->xid, (uint32)tt_slot_offset + 1,
			(uint32)admission->formation_epoch, retained_commit_scn)) {
		reason = CLUSTER_TX_RESOLVE_BAD_UBA;
		goto failed;
	}

	verdict = rtvis_resolve_own_xid_freshref_c1b_pair(
		locator->xid, segment_id, (uint32)tt_slot_offset + 1, retained_commit_scn, InvalidScn);
	if (verdict.kind != CLUSTER_UNDO_VERDICT_COMMITTED_EXACT
		|| verdict.commit_scn != retained_commit_scn)
		goto failed;
	if (!cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_TERMINAL_CENSUS,
													  admission)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}

	out->locator_echo = *locator;
	out->top_xid = locator->xid;
	out->outcome = CLUSTER_TX_COMMITTED;
	out->proof_kind = CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG;
	out->commit_scn = retained_commit_scn;
	cluster_runtime_visibility_origin_candidate_stamp(out, admission);
	if (out->authority.origin_epoch != admission->formation_epoch
		|| XLogRecPtrIsInvalid(out->authority.live_hwm_lsn)
		|| !SCN_VALID(out->authority.authority_scn)
		|| !cluster_runtime_visibility_admission_current(CLUSTER_TX_RESOLVE_TERMINAL_CENSUS,
														 admission)) {
		reason = CLUSTER_TX_RESOLVE_AUTHORITY_STALE;
		goto failed;
	}
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
	return CLUSTER_TX_COMMITTED;

failed:
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (reason_out != NULL)
		*reason_out = reason;
	return CLUSTER_TX_UNKNOWN;
}

ClusterTxOutcome
cluster_runtime_visibility_resolve_terminal_census_retained_exact(
	const ClusterTxLocator *locator, SCN retained_commit_scn,
	const ClusterSemanticAdmissionToken *admission, ClusterTxResolution *out,
	ClusterTxResolveReason *reason_out)
{
	NodeId origin;

	if (locator == NULL) {
		if (out != NULL)
			memset(out, 0, sizeof(*out));
		if (reason_out != NULL)
			*reason_out = CLUSTER_TX_RESOLVE_BAD_LOCATOR;
		return CLUSTER_TX_UNKNOWN;
	}
	origin = uba_origin_node_id(locator->uba);
	if (cluster_node_id >= 0 && origin == (NodeId)cluster_node_id)
		return cluster_runtime_visibility_resolve_terminal_census_retained_local_exact(
			locator, retained_commit_scn, admission, out, reason_out);
	return cluster_runtime_visibility_resolve_terminal_census_retained_remote_exact(
		locator, retained_commit_scn, admission, out, reason_out);
}

/*
 * rtvis_authority_serve_block0 — D4-4 self-authority dead-owner block0 serve
 * (spec-5.22d §2.4, Route B), requester-leg wrapper.
 *
 *	Self IS the elected serve authority for a dead/absent owner's undo
 *	resource.  The read + coverage + proof runs in the SHARED prove core
 *	(cluster_undo_authority_block0_prove, D4-5) — the same core the
 *	wire-served LMS authority leg runs, so the self answer and the served
 *	answer over one (owner, segment, xid) can never diverge (Rule 8.A, the
 *	same discipline as cluster_lms_undo_verdict_fill_page on the live-owner
 *	path).  This wrapper only folds the outcome into the rtvis resolve
 *	counters; the prove core owns the undo_authority_* counters.
 */
static ClusterUndoVerdictResult
rtvis_authority_serve_block0(int origin_node, uint32 undo_segment_id, TransactionId raw_xid,
							 const ClusterUndoServeRoute *route)
{
	ClusterUndoVerdictResult r;

	/* serve_decide only emits SELF_BLOCK0 on an OK route */
	Assert(route->status == CLUSTER_UNDO_AUTHORITY_OK);

	r = cluster_undo_authority_block0_prove((int32)origin_node, undo_segment_id, raw_xid,
											route->reconfig_epoch);
	if (r.kind == CLUSTER_UNDO_VERDICT_COMMITTED_EXACT)
		cluster_rtvis_resolve_note_committed();
	else if (r.kind == CLUSTER_UNDO_VERDICT_ABORTED)
		cluster_rtvis_resolve_note_aborted();
	else
		cluster_rtvis_resolve_note_failclosed();
	return r;
}

/*
 * cluster_undo_verdict_resolve — D3 cross-node xid -> commit_scn verdict entry
 * (D3-3).  The D6 consumer calls this to decide a seed / fresh-ref tuple.
 *
 *	master==self (owner reads its own xid) routes to the local durable resolve
 *	(rtvis_resolve_own_xid); master!=self (a peer reading a foreign owner — the
 *	seed/joiner main scene) routes to the CP3 owner-as-master S-grant + CP5
 *	origin verdict (cluster_runtime_visibility_try_resolve_remote), whose
 *	outcome is folded into the taxonomy (Amendment-2 collapses is_bound into
 *	the kind, so a consumer never sees the side axis).  Every unproven path
 *	returns UNKNOWN_FAIL_CLOSED so the caller keeps its 53R97 boundary
 *	(Rule 8.A — never a false-visible edge).
 *
 *	The foreign-path result carries wrap == 0: the wrap is the anti-ABA
 *	evidence already consumed inside try_resolve_remote (proof + wrap-suspect
 *	gate), not a consumer output; the self path carries it verbatim from the
 *	verdict page.
 */
static ClusterUndoVerdictResult
cluster_undo_verdict_resolve_internal(int origin_node, uint32 undo_segment_id,
									  TransactionId raw_xid, uint32 expected_tt_slot_id,
									  SCN read_scn, bool authoritative, TransactionId ref_xid,
									  uint32 ref_epoch, SCN freshref_pair_scn)
{
	ClusterUndoVerdictResult unknown
		= { .kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED, .commit_scn = InvalidScn, .wrap = 0 };
	bool committed = false;
	bool in_progress = false;
	bool is_bound = false;
	SCN commit_scn = InvalidScn;
	bool freshref_pair = SCN_VALID(freshref_pair_scn);

	if (!cluster_crossnode_runtime_visibility)
		return unknown;
	if (!TransactionIdIsNormal(raw_xid) || origin_node < 0)
		return unknown;
	if (freshref_pair
		&& (!authoritative
			|| !(origin_node == cluster_node_id
					 ? rtvis_local_freshref_c1b_pair_eligible(origin_node, undo_segment_id, raw_xid,
															  ref_xid, expected_tt_slot_id,
															  ref_epoch, freshref_pair_scn)
					 : cluster_vis_freshref_c1b_pair_request_eligible(
						   raw_xid, ref_xid, true, freshref_pair_scn, ref_epoch,
						   cluster_epoch_get_current(), origin_node, cluster_node_id,
						   undo_segment_id, expected_tt_slot_id))))
		return unknown;

	/*
	 * spec-5.22e D5-8 read admission, FOREIGN arm only (own-instance reads
	 * below are untouched): a non-MEMBER or pre-join snapshot must not
	 * consult foreign undo (53R60 inside), and a mixed-capability cluster
	 * fails closed here (false return keeps the UNKNOWN/53R97 shape).
	 */
	if (origin_node != cluster_node_id && !cluster_undo_horizon_read_admission_enforce(read_scn))
		return unknown;

	/* master==self: own CLOG + own durable TT authority (Q5/D3-4). */
	if (origin_node == cluster_node_id) {
		return rtvis_resolve_self_verdict(raw_xid, undo_segment_id, expected_tt_slot_id, read_scn,
										  authoritative, freshref_pair_scn);
	}

	/*
	 * D4-4 precision chain (spec-5.22d §2.4): under the armed data plane,
	 * route by owner liveness BEFORE asking the owner.  A dead/absent owner
	 * cannot serve (its S-grant / verdict wire has nobody behind it); the
	 * elected survivor authority serves its block0 verdict instead.  Off the
	 * arm gate the chain is inert and the pre-D4 path below runs verbatim
	 * (回归安全, §2.6).
	 */
	if (cluster_undo_gcs_coherence && cluster_peer_mode_enabled()) {
		ClusterResId rid;
		ClusterUndoServeRoute route;

		cluster_undo_resid_encode((int32)origin_node, undo_segment_id, 0 /* block0 */, 0, &rid);
		route = cluster_undo_serve_authority(&rid, cluster_epoch_get_current());
		switch (cluster_undo_authority_serve_decide(&route, cluster_node_id)) {
		case CLUSTER_UNDO_AUTHORITY_SERVE_SELF_BLOCK0:
			if (freshref_pair)
				return unknown;
			/* self IS the elected authority for the dead owner */
			return rtvis_authority_serve_block0(origin_node, undo_segment_id, raw_xid, &route);
		case CLUSTER_UNDO_AUTHORITY_SERVE_PEER_BLOCK0: {
			ClusterUndoVerdictResult r;

			if (freshref_pair)
				return unknown;

			/*
			 * D4-6: a PEER is the elected authority — kind-4 wire serve.
			 * Capability gate first (约束/A.1③): never route kind 4 to a
			 * peer that did not advertise the D4 protocol bit; the election
			 * is deterministic and NOT re-run against a different node, so
			 * a non-capable authority means fail closed.  The fetch itself
			 * fails closed on timeout / DENIED / wrong sender / epoch moved
			 * / malformed or v1 page (8.A amend binding inside).
			 */
			if (!cluster_peer_supports_undo_authority_serve(route.destination_node)
				|| !cluster_gcs_block_undo_authority_verdict_fetch_and_wait(
					route.destination_node, origin_node, undo_segment_id, raw_xid, &r)) {
				cluster_undo_authority_note_failclosed();
				cluster_rtvis_resolve_note_failclosed();
				return unknown;
			}

			/* Lamport-observe the SCN that crossed the wire (AD-008);
			 * observe of InvalidScn (ABORTED) is a no-op. */
			cluster_scn_observe(r.commit_scn);
			if (r.kind == (uint8)CLUSTER_UNDO_VERDICT_COMMITTED_EXACT)
				cluster_rtvis_resolve_note_committed();
			else
				cluster_rtvis_resolve_note_aborted();
			return r;
		}
		case CLUSTER_UNDO_AUTHORITY_SERVE_OWNER_LIVE:
			break; /* live owner: unchanged CP3 + CP5 path below */
		case CLUSTER_UNDO_AUTHORITY_SERVE_FAIL_CLOSED:
		default:
			/* A temporarily stale MEMBER remains UNKNOWN, not OWNER_LIVE.
			 * An exact admitted peer/session can permit a terminal inquiry,
			 * without a CP3 block0 grant or borrowing survivor authority. */
			if (freshref_pair && route.status == CLUSTER_UNDO_AUTHORITY_UNKNOWN
				&& route.reason == CLUSTER_UNDO_ROUTE_MEMBER_OBSERVATION_STALE
				&& route.reconfig_epoch == (uint64)ref_epoch) {
				ClusterSemanticAdmissionToken admission;
				ClusterSemanticTerminalPeerSnapshot peer;
				volatile bool resolved = false;
				const uint32 caps = PGRAC_IC_HELLO_CAP_SEMANTIC_ACTIVATION_V1
									| PGRAC_IC_HELLO_CAP_R4_SYNC_CR_V1
									| PGRAC_IC_HELLO_CAP_CANDIDATE2_CORRECTED_A1_V1
									| PGRAC_IC_HELLO_CAP_UNDO_ROOT_DESCRIPTOR_V1;

				if (cluster_semantic_activation_enter(CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
													  CLUSTER_SEMANTIC_TARGET_SIDE, &admission)
					== CLUSTER_SEMANTIC_ADMISSION_OK) {
					PG_TRY();
					{
						if (admission.formation_epoch == route.reconfig_epoch
							&& cluster_epoch_get_current() == route.reconfig_epoch
							&& cluster_semantic_activation_terminal_peer_capture(
								&admission, origin_node, caps, &peer)
							&& rtvis_try_origin_verdict(
								origin_node, undo_segment_id, raw_xid, expected_tt_slot_id,
								ref_epoch, freshref_pair_scn, freshref_pair_scn, read_scn, true,
								&committed, &in_progress, &commit_scn, &is_bound)
							&& committed && !in_progress && !is_bound
							&& commit_scn == freshref_pair_scn
							&& cluster_semantic_activation_terminal_peer_current(&admission,
																				 &peer)) {
							ClusterUndoServeRoute after
								= cluster_undo_serve_authority(&rid, ref_epoch);

							/* The original transport/proof guard has returned, while
							 * this admission is still held. Recovered freshness is
							 * harmless; any new route or epoch is not. */
							resolved = cluster_epoch_get_current() == (uint64)ref_epoch
									   && ((after.status == CLUSTER_UNDO_AUTHORITY_UNKNOWN
											&& after.reason
												   == CLUSTER_UNDO_ROUTE_MEMBER_OBSERVATION_STALE)
										   || (after.status == CLUSTER_UNDO_AUTHORITY_OWNER_LIVE
											   && after.destination_node == origin_node));
						}
					}
					PG_FINALLY();
					{
						cluster_semantic_activation_leave(&admission);
					}
					PG_END_TRY();
				}
				if (resolved)
					return cluster_undo_verdict_from_resolve(true, true, freshref_pair_scn, false);
			}
			/*
			 * Owner liveness unproven / no derivable authority: fail
			 * closed, NEVER the native CLOG/hint path (Rule 8.A).
			 */
			cluster_undo_authority_note_failclosed();
			cluster_rtvis_resolve_note_failclosed();
			return unknown;
		}
	}

	/* master!=self, owner live (or data plane unarmed): CP3 S-grant + CP5
	 * origin verdict, byte-for-byte the pre-D4 path. */
	if (freshref_pair) {
		/*
		 * S8 happy path: freshref exact-live verdict precedes terminal C1b pair.
		 *
		 * A pre-commit ITL stamp can already carry COMMITTED + cached SCN while
		 * the same exact origin {xid, segment, slot} remains in ProcArray.  The
		 * C1b pair is deliberately terminal-only and must keep rejecting its
		 * IN_PROGRESS CLOG row; routing directly to it would therefore turn a
		 * proven live writer into 53R97.  Ask the existing ordinary authoritative
		 * exact-slot verdict first.  Only an unproved result falls through to the
		 * unchanged pair request below.  This creates no new proof kind, authority
		 * or state, and a generic bound remains a bound.
		 */
		if (rtvis_try_resolve_remote_internal(origin_node, undo_segment_id, expected_tt_slot_id,
											  raw_xid, 0, InvalidScn, read_scn, true, &committed,
											  &in_progress, &commit_scn, &is_bound)) {
			if (in_progress) {
				ClusterUndoVerdictResult live = { .kind = CLUSTER_UNDO_VERDICT_IN_PROGRESS,
												  .commit_scn = InvalidScn,
												  .wrap = 0 };

				return live;
			}
			return cluster_undo_verdict_from_resolve(true, committed, commit_scn, is_bound);
		}
	}
	if (rtvis_try_resolve_remote_internal(origin_node, undo_segment_id, expected_tt_slot_id,
										  raw_xid, ref_epoch, freshref_pair_scn, read_scn,
										  authoritative, &committed, &in_progress, &commit_scn,
										  &is_bound)) {
		if (in_progress) {
			ClusterUndoVerdictResult live
				= { .kind = CLUSTER_UNDO_VERDICT_IN_PROGRESS, .commit_scn = InvalidScn, .wrap = 0 };

			return live;
		}
		return cluster_undo_verdict_from_resolve(true, committed, commit_scn, is_bound);
	}
	return unknown;
}

ClusterUndoVerdictResult
cluster_undo_verdict_resolve(int origin_node, uint32 undo_segment_id, TransactionId raw_xid,
							 uint32 expected_tt_slot_id, SCN read_scn, bool authoritative)
{
	return cluster_undo_verdict_resolve_internal(origin_node, undo_segment_id, raw_xid,
												 expected_tt_slot_id, read_scn, authoritative,
												 InvalidTransactionId, 0, InvalidScn);
}

ClusterUndoVerdictResult
cluster_undo_verdict_resolve_freshref_c1b_pair(int origin_node, uint32 undo_segment_id,
											   TransactionId raw_xid, TransactionId ref_xid,
											   uint32 expected_tt_slot_id, uint32 ref_epoch,
											   SCN cached_commit_scn, SCN read_scn)
{
	return cluster_undo_verdict_resolve_internal(origin_node, undo_segment_id, raw_xid,
												 expected_tt_slot_id, read_scn, true, ref_xid,
												 ref_epoch, cached_commit_scn);
}

#endif /* USE_PGRAC_CLUSTER */

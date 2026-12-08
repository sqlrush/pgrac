/*-------------------------------------------------------------------------
 *
 * test_cluster_rtvis_g8.c
 *	  Host unit tests and microbenchmark for remote visibility performance:
 *	    1. Equivalence tests proving skipping the unconditionally-refused
 *	       coherent S-grant block0 RPC1 (where authority_scn is InvalidScn)
 *	       produces byte-identical outcomes for ABORTED, COMMITTED
 *	       (exact + below-horizon), IN_PROGRESS, and fail-closed refusal.
 *	    2. End-to-end recycled-ref, freshref, and overlay-miss memo tests
 *	       linking the real cluster_visibility_resolve,
 *	       cluster_runtime_visibility, and cluster_xnode_lever objects:
 *	       positive exact/bound hits, bound admissibility & upgrade/tighter-
 *	       bound overwrite, cross-branch reuse, and negative cases
 *	       (IN_PROGRESS and fail-closed not cached, epoch/lxid invalidation,
 *	       COMMITTED vs ABORTED non-confusion, read-admission enforcement).
 *	    3. 469-shaped host microbenchmark comparing baseline (RPC1+RPC2,
 *	       no recycled memo) vs G8 (RPC1 skipped + recycled/freshref memo)
 *	       and reporting exact ClusterRtvisScanStats.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_rtvis_g8.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "access/transam.h"
#include "cluster/cluster_conf.h"
#include "cluster/cluster_cr.h"
#include "cluster/cluster_cr_pool.h"
#include "cluster/cluster_cr_server.h"
#include "cluster/cluster_cssd.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_grd.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_membership.h"
#include "cluster/cluster_mode.h"
#include "cluster/cluster_recovery_merge.h"
#include "cluster/cluster_remote_xact.h"
#include "cluster/cluster_runtime_visibility.h"
#include "cluster/cluster_scn.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_sf_dep.h"
#include "cluster/cluster_subtrans.h"
#include "cluster/cluster_touched_peers.h"
#include "cluster/cluster_tt_durable.h"
#include "cluster/cluster_tt_slot.h"
#include "cluster/cluster_tt_status.h"
#include "cluster/cluster_tx_resolve.h"
#include "cluster/cluster_undo_authority.h"
#include "cluster/cluster_undo_gcs.h"
#include "cluster/cluster_undo_horizon.h"
#include "cluster/cluster_undo_record_api.h"
#include "cluster/cluster_undo_resid.h"
#include "cluster/cluster_undo_segment.h"
#include "cluster/cluster_undo_verdict.h"
#include "cluster/cluster_visibility_resolve.h"
#include "cluster/cluster_xid_authority.h"
#include "cluster/cluster_xid_stripe.h"
#include "cluster/cluster_xnode_lever.h"
#include "cluster/cluster_xnode_profile.h"
#include "cluster/storage/cluster_undo_block0_current.h"
#include "miscadmin.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/shmem.h"

#undef printf
#undef fprintf
#undef snprintf
#undef sprintf
#undef vsnprintf
#undef vfprintf
#undef vprintf
#undef vsprintf

#include "unit_test.h"

UT_DEFINE_GLOBALS();

/* ============================================================
 * Shared globals and stubs for linking real product objects.
 * ============================================================ */

int cluster_node_id = 0;
int cluster_dg_role = CLUSTER_DG_ROLE_PRIMARY;
int cluster_subtrans_max_chain_depth = 32;
bool cluster_enabled = true;
bool cluster_enable_adg = false;
bool cluster_crossnode_runtime_visibility = true;
bool cluster_crossnode_write_write = false;
bool cluster_cf_terminal_authority = false;
bool cluster_undo_gcs_coherence = true;
bool cluster_page_scn_shortcut = true;
bool cluster_read_scache = false;
bool cluster_block_self_contained = false;
bool cluster_ges_bast = false;
bool cluster_past_image = false;
bool cluster_xnode_profile_enabled = false;
bool cluster_trace_tx_identity = false;
ClusterXnodeProfileShared *ClusterXnodeProfileCtl = NULL;
int MyProcPid = 4242;

static PGPROC ut_proc;
PGPROC *MyProc = &ut_proc;

static ClusterConf ut_conf = { .node_count = 4 };
ClusterConf *ClusterConfShmem = &ut_conf;

sigjmp_buf *PG_exception_stack = NULL;
ErrorContextCallback *error_context_stack = NULL;

/* Mock cluster state */
static uint64 ut_epoch = 1;
static SCN ut_scn_clock = 1000000;
static bool ut_read_admitted = true;
static bool ut_grd_recovering = false;
static bool ut_cssd_serve_ok = true;
static bool ut_populate_aborted_block0 = false;

/* Mock RPC counters */
static uint64 ut_acquire_shared_calls = 0;
static uint64 ut_legacy_tt_fetch_calls = 0;
static uint64 ut_verdict_fetch_calls = 0;
static uint64 ut_pair_fetch_calls = 0;
static uint64 ut_covers_refuse_calls = 0;
static uint64 ut_verdict_wire_calls = 0;
static uint64 ut_log_lines = 0;

/* Scriptable verdict reply (for equivalence tests and custom E2E tests) */
static bool ut_verdict_ok = true;
static uint8 ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT;
static SCN ut_verdict_commit_scn = 900100;
static SCN ut_verdict_horizon_scn = 800000;
static uint16 ut_verdict_wrap = 1;
static SCN ut_verdict_auth_scn = 1100000;
static uint64 ut_verdict_auth_epoch = 1;

/* Optional programmatic oracle for microbenchmark mode */
static bool ut_bench_oracle_enabled = false;
static uint32 ut_bench_exact_percent = 100;
static SCN ut_bench_read_scn = 5000000;

void
ExceptionalCondition(const char *conditionName, const char *fileName, int lineNumber)
{
	fprintf(stderr, "unexpected Assert: %s at %s:%d\n", conditionName, fileName, lineNumber);
	abort();
}

void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	abort();
}

/* Minimal errstart/errfinish stubs (counts LOG emissions without I/O) */
bool
errstart(int elevel, const char *domain pg_attribute_unused())
{
	if (elevel >= LOG)
		ut_log_lines++;
	return elevel >= ERROR;
}

bool
errstart_cold(int elevel, const char *domain pg_attribute_unused())
{
	if (elevel >= LOG)
		ut_log_lines++;
	return elevel >= ERROR;
}

void
errfinish(const char *filename pg_attribute_unused(), int lineno pg_attribute_unused(),
		  const char *funcname pg_attribute_unused())
{}

int
errcode(int sqlerrcode pg_attribute_unused())
{
	return 0;
}

int
errmsg(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

int
errmsg_internal(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

int
errdetail(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

void *
ShmemInitStruct(const char *name, Size size, bool *foundPtr)
{
	static union {
		uint64 align;
		char data[512];
	} lever_buf;
	static bool init = false;

	if (name != NULL && strcmp(name, "pgrac cluster xnode lever") == 0) {
		Assert(size <= sizeof(lever_buf.data));
		*foundPtr = init;
		init = true;
		return lever_buf.data;
	}
	*foundPtr = true;
	return NULL;
}

void cluster_shmem_register_region(const void *r);
void
cluster_shmem_register_region(const void *r pg_attribute_unused())
{}

uint64
cluster_epoch_get_current(void)
{
	return ut_epoch;
}

SCN
cluster_scn_current(void)
{
	return ut_scn_clock;
}

void
cluster_scn_observe(SCN remote_scn)
{
	if (SCN_VALID(remote_scn) && scn_time_cmp(remote_scn, ut_scn_clock) > 0)
		ut_scn_clock = remote_scn;
}

bool
cluster_undo_horizon_read_admission_enforce(SCN read_scn pg_attribute_unused())
{
	return ut_read_admitted;
}

bool
cluster_grd_recovery_in_progress(void)
{
	return ut_grd_recovering;
}

ClusterCssdPeerState
cluster_cssd_get_peer_state(int32 node_id pg_attribute_unused())
{
	return ut_cssd_serve_ok ? CLUSTER_CSSD_PEER_ALIVE : CLUSTER_CSSD_PEER_DEAD;
}

bool
cluster_undo_block_acquire_shared(const ClusterResId *rid, uint32 generation, char *out_page,
								  ClusterUndoGrantResult *out_res)
{
	int32 owner = 0;
	uint32 seg = 0;
	uint32 blk = 0;
	uint32 gen = 0;

	ut_acquire_shared_calls++;
	cluster_undo_resid_decode(rid, &owner, &seg, &blk, &gen);
	if (out_page != NULL) {
		memset(out_page, 0, BLCKSZ);
		if (ut_populate_aborted_block0) {
			UndoSegmentHeaderData *hdr = (UndoSegmentHeaderData *)out_page;

			hdr->segment_id = seg;
			hdr->segment_state = SEGMENT_ALLOCATED;
			hdr->owner_instance = (uint8)(owner + 1);
			hdr->tt_slots_count = TT_SLOTS_PER_SEGMENT;
			hdr->tt_slots[0].status = TT_SLOT_ABORTED;
			hdr->tt_slots[0].xid = (TransactionId)500001;
			hdr->tt_slots[0].wrap = 1;
			hdr->tt_slots[0].commit_scn = InvalidScn;
		}
	}
	if (out_res != NULL) {
		out_res->origin_epoch = ut_epoch;
		out_res->live_hwm_lsn = (XLogRecPtr)1024;
		out_res->tt_generation = generation;
		out_res->status = (uint8)GCS_BLOCK_REPLY_GRANTED_FROM_HOLDER;
	}
	return true;
}

bool
cluster_gcs_block_undo_tt_fetch_and_wait(int32 origin_node pg_attribute_unused(),
										 uint32 segment_id pg_attribute_unused(),
										 uint32 block_no pg_attribute_unused(), char *out_page,
										 ClusterLiveAuthority *auth_out)
{
	ut_legacy_tt_fetch_calls++;
	if (out_page != NULL)
		memset(out_page, 0, BLCKSZ);
	if (auth_out != NULL) {
		auth_out->origin_epoch = ut_epoch;
		auth_out->live_hwm_lsn = (XLogRecPtr)1024;
		auth_out->tt_generation = 0;
		auth_out->authority_scn = ut_verdict_auth_scn;
	}
	return false;
}

bool
cluster_cr_pool_lookup_copy(const ClusterCRCacheKey *key pg_attribute_unused(),
							char *out_page pg_attribute_unused())
{
	return false;
}

bool
cluster_cr_pool_reserve(const ClusterCRCacheKey *key pg_attribute_unused(),
						ClusterCRPoolHandle *out pg_attribute_unused())
{
	return false;
}

void
cluster_cr_pool_publish(const ClusterCRPoolHandle *h pg_attribute_unused(),
						const char *page pg_attribute_unused())
{}

bool
cluster_cr_server_local_freshref_c1b_pair_exact(TransactionId xid pg_attribute_unused(),
												uint32 expected_segment_id pg_attribute_unused(),
												uint32 expected_tt_slot_id pg_attribute_unused(),
												SCN proposed_scn pg_attribute_unused(),
												uint16 *out_wrap pg_attribute_unused())
{
	return false;
}

bool
cluster_lms_undo_verdict_fill_page(TransactionId xid pg_attribute_unused(),
								   bool authoritative pg_attribute_unused(),
								   bool ordinary_single pg_attribute_unused(),
								   ClusterGcsUndoVerdictPage *v pg_attribute_unused())
{
	return false;
}

ClusterUndoVerdictResult
cluster_undo_authority_block0_prove(int32 owner_node pg_attribute_unused(),
									uint32 segment_id pg_attribute_unused(),
									TransactionId raw_xid pg_attribute_unused(),
									uint64 claim_epoch pg_attribute_unused())
{
	ClusterUndoVerdictResult r;

	memset(&r, 0, sizeof(r));
	r.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
	r.commit_scn = InvalidScn;
	return r;
}

bool
cluster_xid_provably_foreign(TransactionId xid)
{
	int slot = cluster_xid_origin_slot(xid);

	return slot >= 0 && slot != cluster_node_id;
}

bool
TransactionIdPrecedes(TransactionId id1, TransactionId id2)
{
	return ((int32)(id1 - id2)) < 0;
}

void
cluster_rtvis_undo_fetch_note_cache_hit(void)
{}
void
cluster_rtvis_undo_fetch_note_wire(void)
{}
void
cluster_rtvis_undo_fetch_note_failclosed(void)
{}

static bool
fill_verdict_reply(int32 origin_node, TransactionId raw_xid, ClusterGcsUndoVerdictPage *verdict_out,
				   ClusterLiveAuthority *auth_out)
{
	memset(verdict_out, 0, sizeof(*verdict_out));
	memset(auth_out, 0, sizeof(*auth_out));

	if (ut_bench_oracle_enabled) {
		uint32 bucket = ((uint32)raw_xid / 16u) % 100u;

		auth_out->origin_epoch = ut_epoch;
		auth_out->live_hwm_lsn = (XLogRecPtr)4096;
		auth_out->tt_generation = 1;
		auth_out->authority_scn = ut_bench_read_scn + 1000;
		verdict_out->magic = CLUSTER_GCS_UNDO_VERDICT_MAGIC;
		verdict_out->version = CLUSTER_GCS_UNDO_VERDICT_VERSION;
		verdict_out->xid_echo = (uint64)raw_xid;
		verdict_out->wrap = 1;
		if (bucket < ut_bench_exact_percent) {
			if ((bucket % 20u) == 19u) {
				verdict_out->verdict = (uint8)CLUSTER_GCS_UNDO_VERDICT_ABORTED;
				verdict_out->commit_scn = InvalidScn;
			} else {
				verdict_out->verdict = (uint8)CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT;
				verdict_out->commit_scn = (SCN)(100000 + (uint64)raw_xid + (uint64)origin_node);
			}
		} else {
			verdict_out->verdict = (uint8)CLUSTER_GCS_UNDO_VERDICT_COMMITTED_BELOW_HORIZON;
			verdict_out->horizon_scn = ut_bench_read_scn - 500;
		}
		return true;
	}

	if (!ut_verdict_ok)
		return false;

	auth_out->origin_epoch = ut_verdict_auth_epoch;
	auth_out->live_hwm_lsn = (XLogRecPtr)4096;
	auth_out->tt_generation = 1;
	auth_out->authority_scn = ut_verdict_auth_scn;

	verdict_out->magic = CLUSTER_GCS_UNDO_VERDICT_MAGIC;
	verdict_out->version = CLUSTER_GCS_UNDO_VERDICT_VERSION;
	verdict_out->verdict = ut_verdict_kind;
	verdict_out->xid_echo = (uint64)raw_xid;
	verdict_out->wrap = ut_verdict_wrap;
	verdict_out->commit_scn = ut_verdict_commit_scn;
	verdict_out->horizon_scn = ut_verdict_horizon_scn;
	return true;
}

bool
cluster_gcs_block_undo_verdict_fetch_and_wait(int32 origin_node,
											  uint32 segment_id pg_attribute_unused(),
											  uint32 expected_tt_slot_id pg_attribute_unused(),
											  TransactionId xid,
											  bool authoritative pg_attribute_unused(),
											  ClusterGcsUndoVerdictPage *verdict_out,
											  ClusterLiveAuthority *auth_out)
{
	ut_verdict_fetch_calls++;
	return fill_verdict_reply(origin_node, xid, verdict_out, auth_out);
}

bool
cluster_gcs_block_undo_freshref_c1b_pair_fetch_and_wait(
	int32 origin_node, uint32 segment_id pg_attribute_unused(),
	uint32 expected_tt_slot_id pg_attribute_unused(), TransactionId xid,
	uint32 ref_epoch pg_attribute_unused(), SCN cached_commit_scn pg_attribute_unused(),
	ClusterGcsUndoVerdictPage *verdict_out, ClusterLiveAuthority *auth_out)
{
	ut_pair_fetch_calls++;
	return fill_verdict_reply(origin_node, xid, verdict_out, auth_out);
}

void
cluster_vis_bump_covers_scn_refuse_count(void)
{
	ut_covers_refuse_calls++;
}
void
cluster_vis53r97_note_covers_refuse(void)
{}
void
cluster_rtvis_verdict_note_wire(void)
{
	ut_verdict_wire_calls++;
}
void
cluster_rtvis_verdict_note_failclosed(void)
{}
void
cluster_rtvis_verdict_note_exact(void)
{}
void
cluster_rtvis_verdict_note_below_horizon(void)
{}
void
cluster_rtvis_verdict_note_inadmissible(void)
{}
void
cluster_rtvis_resolve_note_committed(void)
{}
void
cluster_rtvis_resolve_note_aborted(void)
{}
void
cluster_rtvis_resolve_note_failclosed(void)
{}
void
cluster_rtvis_note_underivable_failclosed(void)
{}
void
cluster_undo_authority_note_failclosed(void)
{}
void
cluster_undo_authority_note_serve_hit(void)
{}
void
cluster_rtvis_note_native_prehistory_local(void)
{}

/* Stubs for cluster_undo_verdict_resolve_internal (live-owner branch) */
ClusterUndoServeRoute
cluster_undo_serve_authority(const ClusterResId *undo_resid, uint64 reconfig_epoch)
{
	ClusterUndoServeRoute route;
	int32 owner = 0;
	uint32 seg = 0;
	uint32 blk = 0;
	uint32 gen = 0;

	memset(&route, 0, sizeof(route));
	cluster_undo_resid_decode(undo_resid, &owner, &seg, &blk, &gen);
	route.destination_node = owner;
	route.reconfig_epoch = reconfig_epoch;
	route.status = CLUSTER_UNDO_AUTHORITY_OWNER_LIVE;
	return route;
}

bool
cluster_peer_supports_undo_authority_serve(int32 node_id pg_attribute_unused())
{
	return false;
}

bool
cluster_gcs_block_undo_authority_verdict_fetch_and_wait(int32 authority_node pg_attribute_unused(),
														int32 owner_node pg_attribute_unused(),
														uint32 segment_id pg_attribute_unused(),
														TransactionId xid pg_attribute_unused(),
														ClusterUndoVerdictResult *verdict_out)
{
	if (verdict_out != NULL) {
		memset(verdict_out, 0, sizeof(*verdict_out));
		verdict_out->kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
		verdict_out->commit_scn = InvalidScn;
	}
	return false;
}

/* Stubs for cluster_visibility_resolve.c */
bool
cluster_touched_peers_stamp(int32 node_id pg_attribute_unused(),
							ClusterTouchKind kind pg_attribute_unused())
{
	return true;
}

int
cluster_xid_origin_slot(TransactionId xid)
{
	if (!TransactionIdIsNormal(xid) || xid < 400000)
		return -1;
	return (int)(xid % 4u);
}

uint64
cluster_cr_native_prehistory_covered_hw(void)
{
	return 0;
}

bool
cluster_xid_native_prehistory_provable_full(uint64 next_xid_full pg_attribute_unused(),
											uint64 covered_hw_full pg_attribute_unused(),
											TransactionId raw_xid pg_attribute_unused())
{
	return false;
}

FullTransactionId
ReadNextFullTransactionId(void)
{
	return FullTransactionIdFromU64(4000000ULL);
}

void
cluster_cr_native_prehistory_reader_lock(void)
{}
void
cluster_cr_native_prehistory_reader_unlock(void)
{}
bool
cluster_merged_instance_is_materialized(int node_id pg_attribute_unused())
{
	return false;
}
uint64
cluster_merged_instance_recovered_through(int node_id pg_attribute_unused())
{
	return 0;
}
bool
cluster_tt_recovery_remote_authority_covers(uint64 recovered_through pg_attribute_unused(),
											uint64 anchor_lsn pg_attribute_unused())
{
	return false;
}
void
cluster_tt_recovery_count_remote_active_failclosed(void)
{}
ClusterRemoteXactOutcome
cluster_remote_outcome_durable_checked(int origin_node pg_attribute_unused(),
									   TransactionId xid pg_attribute_unused(),
									   SCN *scn_out pg_attribute_unused())
{
	return CLUSTER_REMOTE_XACT_INDOUBT;
}
ClusterRemoteXactOutcome
cluster_remote_outcome_terminal_authorized(int origin_node pg_attribute_unused(),
										   TransactionId xid pg_attribute_unused(),
										   uint64 observed_epoch pg_attribute_unused(),
										   uint64 current_epoch pg_attribute_unused(),
										   bool retention_required pg_attribute_unused(),
										   bool retention_proven pg_attribute_unused(),
										   SCN *out_scn pg_attribute_unused())
{
	return CLUSTER_REMOTE_XACT_INDOUBT;
}
ClusterSemanticAdmissionResult
cluster_tt_status_source_dispatch(ClusterTTStatusSourceOp op pg_attribute_unused(),
								  const ClusterTTStatusSourceRequest *req pg_attribute_unused(),
								  ClusterTTStatusSourceResult *res pg_attribute_unused())
{
	return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
}
ClusterTTStatusResult
cluster_subtrans_lookup_parent(const ClusterTTStatusResult *child pg_attribute_unused(),
							   int depth pg_attribute_unused())
{
	ClusterTTStatusResult r;

	memset(&r, 0, sizeof(r));
	r.status = CLUSTER_TT_STATUS_UNKNOWN;
	return r;
}
ClusterTxOutcome
cluster_tx_resolve_exact(const ClusterTxLocator *locator pg_attribute_unused(),
						 ClusterTxResolveMode mode pg_attribute_unused(),
						 ClusterTxResolution *out pg_attribute_unused(),
						 ClusterTxResolveReason *reason_out)
{
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_PROTOCOL;
	return CLUSTER_TX_UNKNOWN;
}
const char *
cluster_tx_resolve_reason_name(ClusterTxResolveReason reason pg_attribute_unused())
{
	return "NONE";
}
void
cluster_vis_evidence_note(ClusterVisEvidenceMetric m pg_attribute_unused())
{}
void
cluster_vis_bump_overlay_refresh_count(void)
{}
void
cluster_vis_bump_vis_variant_unknown_failclosed_count(void)
{}
void
cluster_vis_freshref_verdict_note_resolved(void)
{}
void
cluster_vis_freshref_verdict_note_failclosed(void)
{}
bool
TransactionIdDidCommit(TransactionId xid pg_attribute_unused())
{
	return false;
}
bool
RecoveryInProgress(void)
{
	return false;
}
XLogRecPtr
GetFlushRecPtr(TimeLineID *insertTLI pg_attribute_unused())
{
	return (XLogRecPtr)0;
}
uint64
cluster_undo_tt_retention_rollover_count(void)
{
	return 0;
}
ClusterTTDurableResolve
cluster_tt_slot_durable_resolve_by_xid(TransactionId xid pg_attribute_unused(),
									   uint32 expected_wrap pg_attribute_unused(),
									   SCN *commit_scn pg_attribute_unused(),
									   uint16 *out_seg pg_attribute_unused(),
									   uint16 *out_slot pg_attribute_unused(),
									   uint16 *out_wrap pg_attribute_unused())
{
	return CLUSTER_TT_DURABLE_SCAN_UNAVAILABLE;
}
bool
TransactionIdDidAbort(TransactionId xid pg_attribute_unused())
{
	return false;
}
bool
TransactionIdIsInProgress(TransactionId xid pg_attribute_unused())
{
	return false;
}
ClusterSemanticAdmissionResult
cluster_semantic_activation_enter(uint64 feature pg_attribute_unused(),
								  ClusterSemanticAdmissionSide side pg_attribute_unused(),
								  ClusterSemanticAdmissionToken *token)
{
	if (token != NULL)
		memset(token, 0, sizeof(*token));
	return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
}
bool
cluster_semantic_activation_recheck(
	const ClusterSemanticAdmissionToken *token pg_attribute_unused())
{
	return false;
}
void
cluster_semantic_activation_leave(ClusterSemanticAdmissionToken *token pg_attribute_unused())
{}
bool
cluster_semantic_activation_terminal_peer_capture(
	const ClusterSemanticAdmissionToken *token pg_attribute_unused(),
	int32 peer pg_attribute_unused(), uint32 caps pg_attribute_unused(),
	ClusterSemanticTerminalPeerSnapshot *out pg_attribute_unused())
{
	return false;
}
bool
cluster_semantic_activation_terminal_peer_current(
	const ClusterSemanticAdmissionToken *token pg_attribute_unused(),
	const ClusterSemanticTerminalPeerSnapshot *snap pg_attribute_unused())
{
	return false;
}
void
cluster_undo_block0_current_ensure_exit_hooks(void)
{}
bool
cluster_xid_is_mine(TransactionId xid)
{
	return cluster_xid_origin_slot(xid) == cluster_node_id;
}
ClusterCrInvalidScnVerdict
cluster_cr_server_invalid_scn_verdict(bool clog_did_abort pg_attribute_unused())
{
	return CLUSTER_CR_INVALID_SCN_REFUSE;
}
bool
LWLockAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	return true;
}
void
LWLockRelease(LWLock *lock pg_attribute_unused())
{}
LWLockPadded *MainLWLockArray = NULL;
VariableCache ShmemVariableCache = NULL;
XidStatus
TransactionIdGetStatus(TransactionId xid pg_attribute_unused(),
					   XLogRecPtr *lsn pg_attribute_unused())
{
	return TRANSACTION_STATUS_IN_PROGRESS;
}

/* ============================================================
 * Fixture helpers.
 * ============================================================ */

static void
reset_fixture(LocalTransactionId lxid)
{
	cluster_node_id = 0;
	cluster_crossnode_runtime_visibility = true;
	cluster_crossnode_write_write = false;
	cluster_undo_gcs_coherence = true;
	cluster_page_scn_shortcut = true;
	cluster_trace_tx_identity = false;
	cluster_rtvis_test_force_coherent_sgrant_rpc1 = false;

	ut_epoch = 1;
	ut_scn_clock = 1000000;
	ut_read_admitted = true;
	ut_grd_recovering = false;
	ut_cssd_serve_ok = true;
	ut_populate_aborted_block0 = false;
	ut_bench_oracle_enabled = false;

	ut_acquire_shared_calls = 0;
	ut_legacy_tt_fetch_calls = 0;
	ut_verdict_fetch_calls = 0;
	ut_pair_fetch_calls = 0;
	ut_covers_refuse_calls = 0;
	ut_verdict_wire_calls = 0;
	ut_log_lines = 0;

	ut_verdict_ok = true;
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT;
	ut_verdict_commit_scn = 900100;
	ut_verdict_horizon_scn = 800000;
	ut_verdict_wrap = 1;
	ut_verdict_auth_scn = 1100000;
	ut_verdict_auth_epoch = 1;

	ut_proc.lxid = lxid;
	cluster_rtvis_scan_stats_reset();
}

typedef struct ResolveOutcome {
	bool ok;
	bool committed;
	bool in_progress;
	SCN commit_scn;
	bool is_bound;
} ResolveOutcome;

static ResolveOutcome
run_remote_resolve(bool force_rpc1, int origin, uint32 seg, uint32 slot, TransactionId xid,
				   SCN read_scn, bool authoritative)
{
	ResolveOutcome r;

	memset(&r, 0x5A, sizeof(r));
	cluster_rtvis_test_force_coherent_sgrant_rpc1 = force_rpc1;
	r.ok = cluster_rtvis_test_try_resolve_remote_internal(
		origin, seg, slot, xid, 0, InvalidScn, read_scn, authoritative, &r.committed,
		&r.in_progress, &r.commit_scn, &r.is_bound);
	return r;
}

static void
assert_outcomes_identical(const ResolveOutcome *a, const ResolveOutcome *b)
{
	UT_ASSERT_EQ(a->ok, b->ok);
	UT_ASSERT_EQ(a->committed, b->committed);
	UT_ASSERT_EQ(a->in_progress, b->in_progress);
	UT_ASSERT_EQ((uint64)a->commit_scn, (uint64)b->commit_scn);
	UT_ASSERT_EQ(a->is_bound, b->is_bound);
}

static ClusterUndoTTSlotRef
make_ref(uint16 origin, uint16 seg, uint32 slot, uint32 epoch, TransactionId slot_xid)
{
	ClusterUndoTTSlotRef ref;

	memset(&ref, 0, sizeof(ref));
	ref.origin_node_id = origin;
	ref.undo_segment_id = seg;
	ref.tt_slot_id = slot;
	ref.cluster_epoch = epoch;
	ref.local_xid = slot_xid;
	return ref;
}

/* ============================================================
 * 1. Equivalence tests: skipping wasted RPC1 vs sending RPC1.
 * ============================================================ */

UT_TEST(test_g8_trace_off_keeps_xid_seen_table_untouched)
{
	ClusterUndoTTSlotRef recycled;
	ClusterVisResolve out;
	ClusterRtvisScanStats stats;
	TransactionId xid1 = 400101; /* origin = 1 */
	TransactionId xid2 = 400102; /* origin = 2 */

	/* Must run before any test enables cluster_trace_tx_identity: proves
	 * normal non-traced remote visibility ticks integer counters without
	 * touching the 512 KiB rtvis_xid_seen table. */
	reset_fixture(99);
	UT_ASSERT(!cluster_trace_tx_identity);
	UT_ASSERT_EQ(cluster_rtvis_xid_seen_table_writes(), 0u);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT;
	ut_verdict_commit_scn = 910101;

	recycled = make_ref(2, 15, 7, 1, 499999);
	cluster_visibility_resolve_from_ref_scn(xid1, &recycled, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	cluster_visibility_resolve_from_ref_scn(xid1, &recycled, 2048, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	cluster_visibility_resolve_from_ref_scn(xid2, &recycled, 3072, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);

	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.rpc1_sent, 0u);
	UT_ASSERT_EQ(stats.rpc1_skipped, 2u);
	UT_ASSERT_EQ(stats.rpc2_sent, 2u);
	UT_ASSERT_EQ(stats.memo_hits, 1u);
	UT_ASSERT_EQ(stats.memo_installs, 2u);
	UT_ASSERT_EQ(stats.distinct_remote_xids, 0u);
	UT_ASSERT_EQ(stats.distinct_xid_overflow, 0u);
	UT_ASSERT_EQ(cluster_rtvis_xid_seen_table_writes(), 0u);
}

UT_TEST(test_g8_rpc1_skip_equivalence_aborted)
{
	ResolveOutcome with_rpc1, without_rpc1;
	ClusterRtvisScanStats stats;

	/* Even when block0 carries a real ABORTED TT slot, S-grant sets
	 * authority_scn = InvalidScn so covers() refuses 100% and falls to RPC2. */
	reset_fixture(101);
	ut_populate_aborted_block0 = true;
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_ABORTED;
	ut_verdict_commit_scn = InvalidScn;

	with_rpc1 = run_remote_resolve(true, 1, 7, 0, (TransactionId)500001, (SCN)1050000, false);
	UT_ASSERT_EQ(ut_acquire_shared_calls, 1);
	UT_ASSERT_EQ(ut_covers_refuse_calls, 1);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);
	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.rpc1_sent, 1);
	UT_ASSERT_EQ(stats.rpc1_skipped, 0);
	UT_ASSERT_EQ(stats.rpc2_sent, 1);

	reset_fixture(102);
	ut_populate_aborted_block0 = true;
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_ABORTED;
	ut_verdict_commit_scn = InvalidScn;
	cluster_trace_tx_identity = true;

	without_rpc1 = run_remote_resolve(false, 1, 7, 0, (TransactionId)500001, (SCN)1050000, false);
	UT_ASSERT_EQ(ut_acquire_shared_calls, 0);
	UT_ASSERT_EQ(ut_covers_refuse_calls, 0);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);
	UT_ASSERT(ut_log_lines >= 1);
	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.rpc1_sent, 0);
	UT_ASSERT_EQ(stats.rpc1_skipped, 1);
	UT_ASSERT_EQ(stats.rpc2_sent, 1);
	UT_ASSERT_EQ(stats.rpc2_exact_terminal, 1);
	UT_ASSERT_EQ(stats.distinct_remote_xids, 1);

	assert_outcomes_identical(&with_rpc1, &without_rpc1);
	UT_ASSERT(without_rpc1.ok);
	UT_ASSERT(!without_rpc1.committed);
	UT_ASSERT(!without_rpc1.in_progress);
	UT_ASSERT_EQ((uint64)without_rpc1.commit_scn, (uint64)InvalidScn);
}

UT_TEST(test_g8_rpc1_skip_equivalence_committed)
{
	ResolveOutcome with_rpc1, without_rpc1;
	ClusterRtvisScanStats stats;

	/* Exact COMMITTED */
	reset_fixture(103);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT;
	ut_verdict_commit_scn = 900777;
	with_rpc1 = run_remote_resolve(true, 2, 11, 0, (TransactionId)500002, (SCN)1050000, false);
	UT_ASSERT_EQ(ut_acquire_shared_calls, 1);

	reset_fixture(104);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT;
	ut_verdict_commit_scn = 900777;
	without_rpc1 = run_remote_resolve(false, 2, 11, 0, (TransactionId)500002, (SCN)1050000, false);
	UT_ASSERT_EQ(ut_acquire_shared_calls, 0);
	assert_outcomes_identical(&with_rpc1, &without_rpc1);
	UT_ASSERT(without_rpc1.ok && without_rpc1.committed && !without_rpc1.is_bound);
	UT_ASSERT_EQ((uint64)without_rpc1.commit_scn, 900777ULL);

	/* COMMITTED_BELOW_HORIZON (bound) */
	reset_fixture(105);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_BELOW_HORIZON;
	ut_verdict_horizon_scn = 800500;
	with_rpc1 = run_remote_resolve(true, 2, 11, 0, (TransactionId)500006, (SCN)1050000, false);
	UT_ASSERT_EQ(ut_acquire_shared_calls, 1);

	reset_fixture(106);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_BELOW_HORIZON;
	ut_verdict_horizon_scn = 800500;
	without_rpc1 = run_remote_resolve(false, 2, 11, 0, (TransactionId)500006, (SCN)1050000, false);
	UT_ASSERT_EQ(ut_acquire_shared_calls, 0);
	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.rpc1_skipped, 1);
	UT_ASSERT_EQ(stats.rpc2_below_horizon, 1);
	assert_outcomes_identical(&with_rpc1, &without_rpc1);
	UT_ASSERT(without_rpc1.ok && without_rpc1.committed && without_rpc1.is_bound);
	UT_ASSERT_EQ((uint64)without_rpc1.commit_scn, 800500ULL);
}

UT_TEST(test_g8_rpc1_skip_equivalence_in_progress)
{
	ResolveOutcome with_rpc1, without_rpc1;
	ClusterRtvisScanStats stats;

	reset_fixture(107);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_IN_PROGRESS;
	ut_verdict_commit_scn = InvalidScn;
	with_rpc1 = run_remote_resolve(true, 3, 5, 4, (TransactionId)500003, (SCN)1050000, true);
	UT_ASSERT_EQ(ut_acquire_shared_calls, 1);

	reset_fixture(108);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_IN_PROGRESS;
	ut_verdict_commit_scn = InvalidScn;
	without_rpc1 = run_remote_resolve(false, 3, 5, 4, (TransactionId)500003, (SCN)1050000, true);
	UT_ASSERT_EQ(ut_acquire_shared_calls, 0);
	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.rpc1_sent, 0);
	UT_ASSERT_EQ(stats.rpc1_skipped, 1);
	UT_ASSERT_EQ(stats.rpc2_sent, 1);
	UT_ASSERT_EQ(stats.rpc2_in_progress, 1);

	assert_outcomes_identical(&with_rpc1, &without_rpc1);
	UT_ASSERT(without_rpc1.ok && without_rpc1.in_progress && !without_rpc1.committed);
}

UT_TEST(test_g8_rpc1_skip_equivalence_refused)
{
	ResolveOutcome with_rpc1, without_rpc1;
	ClusterRtvisScanStats stats;

	/* Origin verdict transport denial -> fail-closed */
	reset_fixture(109);
	ut_verdict_ok = false;
	with_rpc1 = run_remote_resolve(true, 1, 9, 0, (TransactionId)500005, (SCN)1050000, false);
	UT_ASSERT_EQ(ut_acquire_shared_calls, 1);

	reset_fixture(110);
	ut_verdict_ok = false;
	without_rpc1 = run_remote_resolve(false, 1, 9, 0, (TransactionId)500005, (SCN)1050000, false);
	UT_ASSERT_EQ(ut_acquire_shared_calls, 0);
	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.rpc1_skipped, 1);
	UT_ASSERT_EQ(stats.rpc2_failclosed, 1);
	assert_outcomes_identical(&with_rpc1, &without_rpc1);
	UT_ASSERT(!without_rpc1.ok);

	/* Inadmissible horizon > read_scn -> fail-closed */
	reset_fixture(111);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_BELOW_HORIZON;
	ut_verdict_horizon_scn = 1200000;
	with_rpc1 = run_remote_resolve(true, 1, 9, 0, (TransactionId)500009, (SCN)1050000, false);

	reset_fixture(112);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_BELOW_HORIZON;
	ut_verdict_horizon_scn = 1200000;
	without_rpc1 = run_remote_resolve(false, 1, 9, 0, (TransactionId)500009, (SCN)1050000, false);
	assert_outcomes_identical(&with_rpc1, &without_rpc1);
	UT_ASSERT(!without_rpc1.ok);
}

UT_TEST(test_g8_coherence_off_keeps_legacy_rpc1_path)
{
	ResolveOutcome out;
	ClusterRtvisScanStats stats;

	reset_fixture(113);
	cluster_undo_gcs_coherence = false;
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT;
	ut_verdict_commit_scn = 911000;

	out = run_remote_resolve(false, 1, 3, 0, (TransactionId)500013, (SCN)1050000, false);
	UT_ASSERT(out.ok && out.committed);
	UT_ASSERT_EQ(ut_acquire_shared_calls, 0);
	UT_ASSERT_EQ(ut_legacy_tt_fetch_calls, 1);
	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.rpc1_sent, 1);
	UT_ASSERT_EQ(stats.rpc1_skipped, 0);
	UT_ASSERT_EQ(stats.rpc2_sent, 1);
}

/* ============================================================
 * 2. E2E recycled + freshref terminal memo tests (real objects).
 * ============================================================ */

UT_TEST(test_g8_e2e_recycled_and_freshref_terminal_memo_hits)
{
	ClusterUndoTTSlotRef recycled;
	ClusterUndoTTSlotRef fresh_other_slot;
	ClusterUndoTTSlotRef fresh_aborted;
	ClusterUndoTTSlotRef recycled_aborted;
	ClusterVisResolve out;
	ClusterRtvisScanStats stats;
	TransactionId xid_commit = 400001; /* origin = 1 */
	TransactionId xid_abort = 400002;  /* origin = 2 */

	reset_fixture(201);
	cluster_trace_tx_identity = true;
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT;
	ut_verdict_commit_scn = 920001;

	/* Recycled remote ref: 1st lookup misses memo, skips RPC1, runs RPC2, installs. */
	recycled = make_ref(2, 15, 7, 1, 499999); /* slot now owned by another xid on node 2 */
	cluster_visibility_resolve_from_ref_scn(xid_commit, &recycled, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 920001ULL);
	UT_ASSERT(!out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_acquire_shared_calls, 0);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	/* 2nd recycled lookup for same xid hits by-xid memo -> zero additional RPCs! */
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_commit, &recycled, 2048, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 920001ULL);
	UT_ASSERT(!out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	/* Cross-branch reuse: freshref on a different slot hits by-xid memo -> zero RPC2! */
	fresh_other_slot = make_ref(1, 22, 9, 1, xid_commit);
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_commit, &fresh_other_slot, 3072, (SCN)1050000,
											&out);
	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 920001ULL);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	/* Freshref ABORTED installs into exact + by-xid memo; recycled lookup then hits! */
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_ABORTED;
	ut_verdict_commit_scn = InvalidScn;
	fresh_aborted = make_ref(2, 18, 3, 1, xid_abort);
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_abort, &fresh_aborted, 4096, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_ABORTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, (uint64)InvalidScn);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 2);

	/* 2nd freshref hits exact memo; recycled lookup hits by-xid memo; RPC2 stays at 2. */
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_abort, &fresh_aborted, 4096, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_ABORTED);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 2);

	recycled_aborted = make_ref(3, 44, 12, 1, 499998);
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_abort, &recycled_aborted, 4096, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_ABORTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, (uint64)InvalidScn);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 2);

	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.rpc1_sent, 0);
	UT_ASSERT_EQ(stats.rpc1_skipped, 2);
	UT_ASSERT_EQ(stats.rpc2_sent, 2);
	UT_ASSERT_EQ(stats.memo_hits, 4);
	UT_ASSERT_EQ(stats.exact_memo_hits, 1);
	UT_ASSERT_EQ(stats.by_xid_memo_hits, 3);
	UT_ASSERT_EQ(stats.distinct_remote_xids, 2);
}

UT_TEST(test_g8_e2e_negative_in_progress_bound_epoch_and_polarity)
{
	ClusterUndoTTSlotRef ref;
	ClusterVisResolve out;
	TransactionId xid_live = 400013;  /* origin = 1 */
	TransactionId xid_bound = 400014; /* origin = 2 */
	TransactionId xid_ep = 400015;	  /* origin = 3 */
	TransactionId xid_c = 400017;	  /* origin = 1 */
	TransactionId xid_a = 400021;	  /* origin = 1 */

	/* 1. IN_PROGRESS on freshref is NEVER cached. */
	reset_fixture(202);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_IN_PROGRESS;
	ut_verdict_commit_scn = InvalidScn;
	ref = make_ref(1, 10, 5, 1, xid_live);
	cluster_visibility_resolve_from_ref_scn(xid_live, &ref, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_IN_PROGRESS);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	cluster_visibility_resolve_from_ref_scn(xid_live, &ref, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_IN_PROGRESS);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 2);

	/* 2. Epoch drift invalidates memo; reverting numeric epoch cannot resurrect. */
	reset_fixture(204);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT;
	ut_verdict_commit_scn = 930001;
	ref = make_ref(1, 14, 2, 1, 499991); /* recycled */
	cluster_visibility_resolve_from_ref_scn(xid_ep, &ref, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);
	cluster_visibility_resolve_from_ref_scn(xid_ep, &ref, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1); /* memo hit */

	ut_epoch = 2;
	ut_verdict_auth_epoch = 2;
	cluster_visibility_resolve_from_ref_scn(xid_ep, &ref, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 2); /* missed after epoch bump */

	ut_epoch = 1;
	ut_verdict_auth_epoch = 1;
	cluster_visibility_resolve_from_ref_scn(xid_ep, &ref, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 3); /* reverting epoch does NOT resurrect */

	/* 3. Fail-closed / inadmissible verdicts NEVER install into memo. */
	reset_fixture(203);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_BELOW_HORIZON;
	ut_verdict_horizon_scn = 1200000; /* > read_scn -> inadmissible fail-closed */
	ut_verdict_auth_scn = 1400000;
	ref = make_ref(3, 12, 6, 1, 499990);
	cluster_visibility_resolve_from_ref_scn(xid_bound, &ref, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_STALE_OR_AMBIGUOUS);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);
	/* Even with a larger read_scn next, nothing was cached -> must re-ask origin. */
	cluster_visibility_resolve_from_ref_scn(xid_bound, &ref, 1024, (SCN)1300000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 2);

	/* 4. COMMITTED and ABORTED on same origin never confuse each other;
	 * read admission refusal still fails closed even on a populated memo. */
	reset_fixture(205);
	ref = make_ref(2, 20, 4, 1, 499992);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT;
	ut_verdict_commit_scn = 940017;
	cluster_visibility_resolve_from_ref_scn(xid_c, &ref, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 940017ULL);

	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_ABORTED;
	ut_verdict_commit_scn = InvalidScn;
	cluster_visibility_resolve_from_ref_scn(xid_a, &ref, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_ABORTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, (uint64)InvalidScn);

	/* Re-probe both via memo */
	cluster_visibility_resolve_from_ref_scn(xid_c, &ref, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 940017ULL);
	cluster_visibility_resolve_from_ref_scn(xid_a, &ref, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_ABORTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, (uint64)InvalidScn);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 2);

	/* Admission failure fails closed even when xid_c is in memo. */
	ut_read_admitted = false;
	cluster_visibility_resolve_from_ref_scn(xid_c, &ref, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_STALE_OR_AMBIGUOUS);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 2);
}

UT_TEST(test_g8_e2e_committed_bound_memo_hit_miss_and_upgrade)
{
	ClusterUndoTTSlotRef recycled;
	ClusterUndoTTSlotRef fresh_pair;
	ClusterUndoTTSlotRef fresh_plain;
	ClusterVisResolve out;
	ClusterRtvisScanStats stats;
	TransactionId xid_bound = 400034;	  /* origin = 2 */
	TransactionId xid_fresh = 400037;	  /* origin = 1 */
	TransactionId xid_crossnode = 400039; /* origin = 3 */

	/* 1. Recycled COMMITTED_BOUND: hit for bound <= read_scn (incl. boundary ==),
	 * miss & overwrite with tighter bound, then upgrade to exact on miss. */
	reset_fixture(210);
	cluster_trace_tx_identity = true;
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_BELOW_HORIZON;
	ut_verdict_horizon_scn = 850000;
	recycled = make_ref(3, 12, 6, 1, 499990);

	/* First resolve: misses memo, runs RPC2, installs bound=850000. */
	cluster_visibility_resolve_from_ref_scn(xid_bound, &recycled, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 850000ULL);
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	/* Second resolve at read_scn=1050000 -> HIT (0 new RPC2, is_bound=true). */
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_bound, &recycled, 2048, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 850000ULL);
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	/* Exact boundary read_scn == bound (850000) -> HIT (0 new RPC2). */
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_bound, &recycled, 2048, (SCN)850000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 850000ULL);
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	/* Terminal-state-only caller (read_scn == InvalidScn) -> HIT with is_bound=true. */
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_bound, &recycled, 2048, InvalidScn, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 850000ULL);
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	/* Earlier read_scn=849999 (< 850000): cached bound cannot decide -> MISS,
	 * re-asks origin, which returns tighter bound 800000 -> overwrites cache. */
	ut_verdict_horizon_scn = 800000;
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_bound, &recycled, 2048, (SCN)849999, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 800000ULL);
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 2);

	/* Subsequent read_scn=820000 now hits the tighter bound=800000 (0 new RPC2). */
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_bound, &recycled, 2048, (SCN)820000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 800000ULL);
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 2);

	/* Earlier read_scn=799999 (< 800000): MISS -> origin answers exact 750000
	 * -> upgrades cache entry to exact (is_bound=false). */
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_EXACT;
	ut_verdict_commit_scn = 750000;
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_bound, &recycled, 2048, (SCN)799999, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 750000ULL);
	UT_ASSERT(!out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 3);

	/* Now even read_scn=700000 hits the exact entry (is_bound=false, 0 new RPC2). */
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_bound, &recycled, 2048, (SCN)700000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 750000ULL);
	UT_ASSERT(!out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 3);

	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.rpc2_sent, 3u);
	UT_ASSERT_EQ(stats.rpc2_below_horizon, 2u);
	UT_ASSERT_EQ(stats.rpc2_exact_terminal, 1u);
	UT_ASSERT_EQ(stats.bound_memo_hits, 4u);
	UT_ASSERT_EQ(stats.by_xid_memo_hits, 5u);
	UT_ASSERT_EQ(stats.exact_memo_hits, 0u);

	/* 2. Freshref (both pair-eligible and overlay_miss) bound caching & cross-branch reuse,
	 * plus read-admission fail-closed enforcement on bound hit. */
	reset_fixture(211);
	cluster_crossnode_write_write = true;
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_BELOW_HORIZON;
	ut_verdict_horizon_scn = 810000;
	fresh_pair = make_ref(1, 10, 4, 1, xid_fresh);
	fresh_pair.has_cached_status = true;
	fresh_pair.cached_commit_scn = 805000;

	cluster_visibility_resolve_from_ref_scn(xid_fresh, &fresh_pair, 1024, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, 810000ULL);
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	/* Recycled ref and unstamped freshref (overlay_miss) both hit the cached bound! */
	recycled = make_ref(3, 18, 7, 1, 499988);
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_fresh, &recycled, 2048, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	fresh_plain = make_ref(1, 10, 5, 1, xid_fresh);
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_fresh, &fresh_plain, 3072, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	/* Read-admission refusal MUST still fail closed on a freshref bound memo hit. */
	ut_read_admitted = false;
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(xid_fresh, &fresh_pair, 3072, (SCN)1050000, &out);
	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_STALE_OR_AMBIGUOUS);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_UNKNOWN);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	/* 3. Cross-node high-8-bit SCN bound check via scn_time_cmp, plus epoch & lxid drift. */
	reset_fixture(212);
	ut_verdict_kind = CLUSTER_GCS_UNDO_VERDICT_COMMITTED_BELOW_HORIZON;
	ut_verdict_horizon_scn = scn_encode(3, 500000);
	ut_verdict_auth_scn = scn_encode(3, 900000);
	recycled = make_ref(1, 14, 2, 1, 499987);

	cluster_visibility_resolve_from_ref_scn(xid_crossnode, &recycled, 1024, scn_encode(0, 600000),
											&out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)out.commit_scn, (uint64)scn_encode(3, 500000));
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	/* Hit: local 500000 <= local 500000 even though node bits differ (3 vs 0). */
	cluster_visibility_resolve_from_ref_scn(xid_crossnode, &recycled, 1024, scn_encode(0, 500000),
											&out);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 1);

	/* Miss: local 500000 > local 499999 even if node bits on read_scn are larger! */
	ut_verdict_horizon_scn = scn_encode(2, 450000);
	cluster_visibility_resolve_from_ref_scn(xid_crossnode, &recycled, 1024, scn_encode(3, 499999),
											&out);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 2);
	UT_ASSERT_EQ((uint64)out.commit_scn, (uint64)scn_encode(2, 450000));
	UT_ASSERT(out.commit_scn_is_bound);

	/* Epoch and lxid drift retire cached bounds. */
	ut_epoch = 2;
	ut_verdict_auth_epoch = 2;
	cluster_visibility_resolve_from_ref_scn(xid_crossnode, &recycled, 1024, scn_encode(0, 600000),
											&out);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 3);

	ut_proc.lxid = 213;
	cluster_visibility_resolve_from_ref_scn(xid_crossnode, &recycled, 1024, scn_encode(0, 600000),
											&out);
	UT_ASSERT_EQ(ut_verdict_fetch_calls, 4);
}

/* ============================================================
 * 3. Host microbenchmark (469-shaped full-table scan simulation).
 * ============================================================ */

static uint64
mono_ns(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64)ts.tv_sec * 1000000000ULL + (uint64)ts.tv_nsec;
}

typedef struct BenchResult {
	ClusterRtvisScanStats stats;
	uint64 elapsed_ns;
	uint64 total_checks;
} BenchResult;

static BenchResult
run_scan_bench(bool baseline_mode, uint32 exact_percent, LocalTransactionId lxid)
{
	const uint32 num_distinct = 12000;
	const uint32 checks_per_xid = 2; /* e.g. old-tuple xmax + new-tuple xmin */
	BenchResult br;
	uint64 t0, t1;
	uint32 pass, i;

	reset_fixture(lxid);
	cluster_trace_tx_identity = true;
	ut_bench_oracle_enabled = true;
	ut_bench_exact_percent = exact_percent;
	ut_bench_read_scn = 5000000;
	cluster_rtvis_test_force_coherent_sgrant_rpc1 = baseline_mode;
	/* Baseline simulates pre-G8 behavior on recycled refs (no by-xid memo)
	 * while G8 enables full exact + by-xid terminal memoization. */
	cluster_page_scn_shortcut = !baseline_mode;

	t0 = mono_ns();
	for (pass = 0; pass < checks_per_xid; pass++) {
		for (i = 0; i < num_distinct; i++) {
			uint16 origin = (uint16)(1u + (i % 3u)); /* remote origins 1, 2, 3 */
			TransactionId xid = (TransactionId)(400000u + (i * 4u) + origin);
			bool is_fresh = (i % 10u) == 0; /* 10% fresh ITL refs, 90% recycled */
			ClusterUndoTTSlotRef ref
				= is_fresh ? make_ref(origin, (uint16)(1 + (i % 16)), 1 + (i % 48), 1, xid)
						   : make_ref((uint16)(1 + ((i + 1) % 3)), (uint16)(1 + (i % 16)),
									  1 + (i % 48), 1, xid + 1000000u);
			ClusterVisResolve out;

			cluster_visibility_resolve_from_ref_scn(xid, &ref, (XLogRecPtr)(4096 + i * 8),
													ut_bench_read_scn, &out);
			UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
		}
	}
	t1 = mono_ns();

	cluster_rtvis_scan_stats_snapshot(&br.stats);
	br.elapsed_ns = t1 - t0;
	br.total_checks = (uint64)num_distinct * checks_per_xid;
	return br;
}

static bool ut_print_bench = false;

UT_TEST(test_g8_host_microbenchmark)
{
	static const uint32 mixes[] = { 100, 50, 0 };
	size_t idx;

	for (idx = 0; idx < lengthof(mixes); idx++) {
		uint32 exact_pct = mixes[idx];
		BenchResult base = run_scan_bench(true, exact_pct, (LocalTransactionId)(300 + idx * 2));
		BenchResult g8 = run_scan_bench(false, exact_pct, (LocalTransactionId)(301 + idx * 2));
		uint64 base_rpcs = base.stats.rpc1_sent + base.stats.rpc2_sent;
		uint64 g8_rpcs = g8.stats.rpc1_sent + g8.stats.rpc2_sent;

		/* Core G8.1 invariants:
		 *  - Baseline sends 2 RPCs per check (48,000 total for 24,000 checks).
		 *  - G8.1 sends 0 RPC1s on all scenarios.
		 *  - With bound caching in by-xid memo, ALL mixes (100%, 50%, AND 0%
		 *    exact / 100% COMMITTED_BOUND) reuse cached verdicts on pass 2 and
		 *    cut total RPCs by ~74%–75% vs baseline. */
		UT_ASSERT_EQ(base.stats.rpc1_sent, base.total_checks);
		UT_ASSERT_EQ(base.stats.rpc2_sent, base.total_checks);
		UT_ASSERT_EQ(base.stats.distinct_remote_xids, 12000u);

		UT_ASSERT_EQ(g8.stats.rpc1_sent, 0u);
		UT_ASSERT_EQ(g8.stats.distinct_remote_xids, 12000u);
		UT_ASSERT_EQ(g8.stats.distinct_xid_overflow, 0u);
		UT_ASSERT(g8.stats.memo_hits >= 11500u);
		UT_ASSERT(g8_rpcs <= 12500u);
		if (exact_pct == 0) {
			UT_ASSERT_EQ(g8.stats.exact_memo_hits, 0u);
			UT_ASSERT(g8.stats.bound_memo_hits >= 11500u);
		}

		if (ut_print_bench) {
			double rpc_reduction = 100.0 * (double)(base_rpcs - g8_rpcs) / (double)base_rpcs;

			printf("BENCH exact_pct=%3u%% | BASE: rpc1=%llu rpc2=%llu total_rpc=%llu "
				   "memo_hit=%llu distinct=%llu host_ms=%.2f | "
				   "G8.1: rpc1=%llu rpc1_skip=%llu rpc2=%llu (exact=%llu bound=%llu) "
				   "total_rpc=%llu memo_hit=%llu (exact=%llu by_xid=%llu bound=%llu) distinct=%llu "
				   "host_ms=%.2f | rpc_drop=%.1f%%\n",
				   exact_pct, (unsigned long long)base.stats.rpc1_sent,
				   (unsigned long long)base.stats.rpc2_sent, (unsigned long long)base_rpcs,
				   (unsigned long long)base.stats.memo_hits,
				   (unsigned long long)base.stats.distinct_remote_xids,
				   (double)base.elapsed_ns / 1e6, (unsigned long long)g8.stats.rpc1_sent,
				   (unsigned long long)g8.stats.rpc1_skipped,
				   (unsigned long long)g8.stats.rpc2_sent,
				   (unsigned long long)g8.stats.rpc2_exact_terminal,
				   (unsigned long long)g8.stats.rpc2_below_horizon, (unsigned long long)g8_rpcs,
				   (unsigned long long)g8.stats.memo_hits,
				   (unsigned long long)g8.stats.exact_memo_hits,
				   (unsigned long long)g8.stats.by_xid_memo_hits,
				   (unsigned long long)g8.stats.bound_memo_hits,
				   (unsigned long long)g8.stats.distinct_remote_xids, (double)g8.elapsed_ns / 1e6,
				   rpc_reduction);
		}
	}

	/* 469 N1-N3 shaped scan benchmark: ~15,500 distinct remote XIDs (32 hot
	 * seed INSERT xids checked 4,000x each + 15,468 UPDATE xids checked 2x
	 * each = 158,936 checks; 99% COMMITTED_BOUND / 1% exact; mixed recycled
	 * and freshref_pair slots).  Proves LRU + bound memo cuts RPC2 from
	 * ~159k down to ~15.5k (-90% vs G8-step1, -95% vs pre-G8 baseline). */
	{
		const uint32 num_seed = 32;
		const uint32 seed_reps = 4000;
		const uint32 num_upd = 15468;
		const uint32 total_checks = num_seed * seed_reps + num_upd * 2;
		ClusterRtvisScanStats stats;
		uint64 t0, t1;
		uint32 i, r;

		reset_fixture(320);
		cluster_trace_tx_identity = true;
		ut_bench_oracle_enabled = true;
		ut_bench_exact_percent = 1;
		ut_bench_read_scn = 5000000;

		t0 = mono_ns();
		for (r = 0; r < seed_reps; r++) {
			uint32 upd_base = r * 4u;
			for (i = 0; i < num_seed; i++) {
				TransactionId sxid = (TransactionId)(400001u + i * 4u); /* origin 1 */
				bool is_fresh = (r & 3u) == 0;
				ClusterUndoTTSlotRef ref = is_fresh
											   ? make_ref(1, 1, 1 + (i % 32), 1, sxid)
											   : make_ref(2, 769, 1 + (i % 32), 1, sxid + 500000u);
				ClusterVisResolve out;

				if (is_fresh) {
					ref.has_cached_status = true;
					ref.cached_commit_scn = 100000 + i;
				}
				cluster_visibility_resolve_from_ref_scn(sxid, &ref, (XLogRecPtr)(4096 + r * 8),
														ut_bench_read_scn, &out);
				UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
			}
			/* Interleave cold update xids (pass 1) so LRU eviction is exercised under pressure. */
			for (i = 0; i < 4 && (upd_base + i) < num_upd; i++) {
				uint32 u = upd_base + i;
				uint16 origin = (uint16)(1u + (u % 3u));
				TransactionId uxid = (TransactionId)(500000u + u * 4u + origin);
				ClusterUndoTTSlotRef ref = make_ref((uint16)(1u + ((u + 1u) % 3u)), 769,
													1 + (u % 48), 1, uxid + 900000u);
				ClusterVisResolve out;

				cluster_visibility_resolve_from_ref_scn(uxid, &ref, (XLogRecPtr)(8192 + u * 8),
														ut_bench_read_scn, &out);
				UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
			}
		}
		/* Second pass over all 15,468 update xids (remaining check per update xid). */
		for (i = 0; i < num_upd; i++) {
			uint16 origin = (uint16)(1u + (i % 3u));
			TransactionId uxid = (TransactionId)(500000u + i * 4u + origin);
			bool is_fresh = (i % 3u) == 0;
			ClusterUndoTTSlotRef ref = is_fresh ? make_ref(origin, 257, 1 + (i % 48), 1, uxid)
												: make_ref((uint16)(1u + ((i + 1u) % 3u)), 769,
														   1 + (i % 48), 1, uxid + 900000u);
			ClusterVisResolve out;

			if (is_fresh) {
				ref.has_cached_status = true;
				ref.cached_commit_scn = 200000 + i;
			}
			cluster_visibility_resolve_from_ref_scn(uxid, &ref, (XLogRecPtr)(16384 + i * 8),
													ut_bench_read_scn, &out);
			UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
		}
		t1 = mono_ns();

		cluster_rtvis_scan_stats_snapshot(&stats);
		UT_ASSERT_EQ(stats.rpc1_sent, 0u);
		UT_ASSERT_EQ(stats.distinct_remote_xids, (uint64)(num_seed + num_upd));
		UT_ASSERT_EQ(stats.distinct_xid_overflow, 0u);
		/* 158,936 checks across 15,500 distinct xids -> <= 16,500 RPC2s (>89.6% hit rate). */
		UT_ASSERT(stats.rpc2_sent <= 16500u);
		UT_ASSERT(stats.memo_hits >= 142000u);
		UT_ASSERT(stats.bound_memo_hits >= 120000u);

		if (ut_print_bench) {
			double drop_vs_step1
				= 100.0 * (double)(total_checks - stats.rpc2_sent) / (double)total_checks;
			double drop_vs_base = 100.0 * (double)(2ULL * total_checks - stats.rpc2_sent)
								  / (double)(2ULL * total_checks);

			printf("BENCH 469_N1_N3_SHAPED checks=%u distinct=%llu | G8.1: rpc1=%llu rpc2=%llu "
				   "(exact=%llu bound=%llu) memo_hit=%llu (by_xid=%llu bound=%llu) "
				   "host_ms=%.2f | rpc2_drop_vs_g8step1=%.1f%% total_rpc_drop_vs_base=%.1f%%\n",
				   total_checks, (unsigned long long)stats.distinct_remote_xids,
				   (unsigned long long)stats.rpc1_sent, (unsigned long long)stats.rpc2_sent,
				   (unsigned long long)stats.rpc2_exact_terminal,
				   (unsigned long long)stats.rpc2_below_horizon,
				   (unsigned long long)stats.memo_hits, (unsigned long long)stats.by_xid_memo_hits,
				   (unsigned long long)stats.bound_memo_hits, (double)(t1 - t0) / 1e6,
				   drop_vs_step1, drop_vs_base);
		}
	}
}

int
main(int argc, char *argv[])
{
	int i;

	for (i = 1; i < argc; i++) {
		if (strcmp(argv[i], "--bench") == 0)
			ut_print_bench = true;
	}

	cluster_xnode_lever_shmem_init();

	UT_PLAN(10);

	UT_RUN(test_g8_trace_off_keeps_xid_seen_table_untouched);
	UT_RUN(test_g8_rpc1_skip_equivalence_aborted);
	UT_RUN(test_g8_rpc1_skip_equivalence_committed);
	UT_RUN(test_g8_rpc1_skip_equivalence_in_progress);
	UT_RUN(test_g8_rpc1_skip_equivalence_refused);
	UT_RUN(test_g8_coherence_off_keeps_legacy_rpc1_path);
	UT_RUN(test_g8_e2e_recycled_and_freshref_terminal_memo_hits);
	UT_RUN(test_g8_e2e_negative_in_progress_bound_epoch_and_polarity);
	UT_RUN(test_g8_e2e_committed_bound_memo_hit_miss_and_upgrade);
	UT_RUN(test_g8_host_microbenchmark);

	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

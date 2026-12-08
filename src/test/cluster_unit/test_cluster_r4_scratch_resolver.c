/*-------------------------------------------------------------------------
 *
 * test_cluster_r4_scratch_resolver.c
 *	  Unit37 receipt for the real exact-ref visibility resolver.
 *
 * The test links a function-sectioned cluster_visibility_resolve.c and drives
 * its peer-origin, still-bound ITL-ref path into an exact-key memo hit.  Only
 * the backend-local memo is a fixture boundary.  Every overlay, wire, native
 * CLOG and durable-recovery alternative is trapped and must remain unused.
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 *-------------------------------------------------------------------------
 */
#define USE_CLUSTER_UNIT 1

#include "postgres.h"

#include "access/clog.h"
#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/multixact.h"
#include "access/xact.h"
#include "access/transam.h"
#include "access/xlog.h"
#include "cluster/cluster_cr.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_itl.h"
#include "cluster/cluster_itl_cleanout.h"
#include "cluster/cluster_catalog_stats.h"
#include "cluster/cluster_mxid_stripe.h"
#include "cluster/cluster_visibility_inject.h"
#include "cluster/cluster_recovery_merge.h"
#include "cluster/cluster_remote_xact.h"
#include "cluster/cluster_runtime_visibility.h"
#include "cluster/cluster_subtrans.h"
#include "cluster/cluster_touched_peers.h"
#include "cluster/cluster_tt_durable.h"
#include "cluster/cluster_tt_status.h"
#include "cluster/cluster_tx_resolve.h"
#include "cluster/cluster_undo_verdict.h"
#include "cluster/cluster_visibility_resolve.h"
#include "cluster/cluster_xid_authority.h"
#include "cluster/cluster_xid_stripe.h"
#include "cluster/cluster_xnode_lever.h"
#include "cluster/cluster_xnode_profile.h"
#include "storage/lwlock.h"
#include "storage/buf_internals.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "utils/combocid.h"
#include "utils/snapmgr.h"
#include "utils/wait_event.h"
#include "../../backend/access/heap/heapam_r4_private.h"

#include "unit_test.h"
#include "cluster_snapshot_test_stubs.h"
#include "cluster/cluster_space_storage.h"
#include "test_cluster_native_prehistory_proof.inc"

/* The resolver fixture never enters the shared hint writer. Link the current
 * visibility caller without manufacturing a successful SPACE mutation.
 * Author: SqlRush <sqlrush@gmail.com> */
ClusterSpaceHintResult
cluster_space_hint_begin(Buffer buffer, RfPageProducerBatchV1 *batch)
{
	abort();
}

void
cluster_space_hint_finish(Buffer buffer, bool standard, const RfPageProducerBatchV1 *batch)
{
	abort();
}

/* Exercise the real lossy-hint sender/receiver alongside the real resolver.
 * Function sections discard unrelated registration/shmem entry points. */
#include "../../backend/cluster/cluster_tt_status_hint.c"

UT_DEFINE_GLOBALS();

sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;
static sigjmp_buf ut_error_jump;
static bool ut_error_armed;

void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	/* The outer fixture catch remains active after product PG_FINALLY. */
	if (ut_error_armed)
		siglongjmp(ut_error_jump, 1);
	abort();
}

/* This fixture keeps its original non-writer HTSU entry. The new page-only
 * writer route is exercised with real UBA decoding in r4_lock_order. */
NodeId
uba_origin_node_id(UBA uba pg_attribute_unused())
{
	UT_ASSERT(false);
	return InvalidNodeId;
}

/* These scratch pages describe only the selected ref; there is no alternate
 * on-page DATA/lock selector. Keep that absence explicit at the fixture edge. */
bool
cluster_itl_find_data_slot_index_by_xid(Page page pg_attribute_unused(),
										TransactionId xid pg_attribute_unused(), uint8 *slot_index)
{
	*slot_index = CLUSTER_ITL_SLOT_UNALLOCATED;
	return false;
}

bool
cluster_itl_find_lock_slot_index_by_xmax(Page page pg_attribute_unused(),
										 TransactionId xid pg_attribute_unused(), uint8 *slot_index)
{
	*slot_index = CLUSTER_ITL_SLOT_UNALLOCATED;
	return false;
}

#define UT_SELF_NODE 3
#define UT_PEER_NODE 11
#define UT_UNDO_SEGMENT UINT16_C(0x1234)
#define UT_TT_SLOT UINT32_C(17)
#define UT_CLUSTER_EPOCH UINT32_C(0x10203040)
#define UT_RAW_XID ((TransactionId)UINT32_C(0x24681357))
#define UT_ANCHOR_LSN ((XLogRecPtr)UINT64_C(0x0102030405060708))
#define UT_READ_SCN ((SCN)UINT64_C(0x0011223344556677))
#define UT_COMMIT_SCN ((SCN)UINT64_C(0x0000000200000700))
#define UT_NATIVE_XID ((TransactionId)UINT32_C(798))
#define UT_NATIVE_HW UINT64_C(816)
#define UT_NEXT_FULL_XID UINT64_C(4195136)

/* Globals read by the retained real-resolver call graph. */
int cluster_node_id = UT_SELF_NODE;
int cluster_dg_role = CLUSTER_DG_ROLE_PRIMARY;
int cluster_subtrans_max_chain_depth = 32;
bool cluster_enable_adg = false;
bool cluster_crossnode_runtime_visibility = false;
bool cluster_crossnode_write_write = false;
bool cluster_cf_terminal_authority = false;
bool cluster_page_scn_shortcut = false;
bool cluster_shared_config = false;
ResourceOwner CurrentResourceOwner;
static SnapshotData ut_scratch_snapshot;
static bool ut_scratch_retained;
static bool ut_scratch_identity_valid;
static bool ut_scratch_drift_after_proof;

/* Explicit snapshot/retention boundary. Real native lifecycle is covered by
 * test_cluster_snapshot_admission; absent evidence never enables this memo. */
bool
cluster_snapshot_read_evidence_v1(SCN read_scn, Snapshot *actual, SCN *floor, const char **reason)
{
	*actual = &ut_scratch_snapshot;
	*floor = ut_scratch_retained ? read_scn : InvalidScn;
	*reason = ut_scratch_retained ? NULL : "unretained fixture";
	return ut_scratch_retained && read_scn == ut_scratch_snapshot.read_scn;
}

bool
cluster_snapshot_cr_identity_v1(Snapshot actual, uint64 *identity)
{
	if (!ut_scratch_retained || !ut_scratch_identity_valid || actual != &ut_scratch_snapshot
		|| actual->read_epoch != cluster_epoch_get_current())
		return false;
	*identity = actual->cluster_cr_identity;
	return *identity != 0;
}

static PGPROC ut_bound_proc;
PGPROC *MyProc = NULL;
static bool ut_bound_fixture;
static bool ut_bound_epoch_drift;
static ClusterUndoTTSlotRef ut_bound_ref;
static SCN ut_bound_read_scn;
bool cluster_xnode_profile_enabled = false;
ClusterXnodeProfileShared *ClusterXnodeProfileCtl = NULL;
static LWLockPadded ut_main_lwlocks[45];
static VariableCacheData ut_variable_cache;
LWLockPadded *MainLWLockArray = ut_main_lwlocks;
VariableCache ShmemVariableCache = &ut_variable_cache;

typedef struct ResolverReceiptCalls {
	int memo_probe;
	int memo_install;
	int resolve_note;
	int peer_stamp;
	int overlay;
	int wire;
	int clog;
	int durable;
	int pair_resolve;
	int exact_resolve;
	int prehistory_probe;
	int prehistory_lock;
	int prehistory_unlock;
	int prehistory_status;
	int prehistory_note;
	int truncation_lock;
	int truncation_unlock;
} ResolverReceiptCalls;

static ResolverReceiptCalls ut_calls;
static ClusterTTStatusKey ut_seen_key;
static ClusterTTStatusKey ut_installed_key;
static ClusterTTStatus ut_memo_status;
static SCN ut_memo_scn;
static uint8 ut_installed_status;
static SCN ut_installed_scn;
static ClusterUndoVerdictResult ut_pair_verdict;
static int32 ut_stamped_node;
static ClusterTouchKind ut_stamped_kind;
static bool ut_memo_saw_resolve_scope;
static bool ut_memo_hit;
static bool ut_native_prehistory_armed;
static bool ut_native_scratch;
static bool ut_native_disable_at_lock;
static bool ut_native_epoch_drift;
static uint64 ut_native_hw;
static uint64 ut_native_next;
static XidStatus ut_native_status;
static ClusterTxOutcome ut_native_deleter;
static bool ut_slotless_bound_armed;
static bool ut_overlay_hit;
static ClusterTTStatus ut_overlay_status;
static ClusterUndoVerdictResult ut_origin_verdict;
static int ut_origin_asks;
static int ut_recycled_asks;
static bool ut_recycled_proven;
static bool ut_recycled_committed;
static bool ut_recycled_bound;
static bool ut_recycled_foreign;
static bool ut_xid_memo_valid;
static uint16 ut_xid_memo_origin;
static uint32 ut_xid_memo_epoch;
static TransactionId ut_xid_memo_xid;
static uint8 ut_xid_memo_status;
static SCN ut_xid_memo_scn;
static bool ut_xid_memo_is_bound;
static int ut_xid_memo_probes;
static int ut_xid_memo_hits;
static int ut_xid_memo_installs;
bool cluster_trace_tx_identity = false;
static uint64 ut_evidence_metrics[CLUSTER_VIS_METRIC_COUNT];
bool cluster_enabled = true;
int cluster_tt_status_hint_outbound_capacity = 2;
int cluster_tt_status_hint_emit_mode = CLUSTER_TT_STATUS_HINT_EMIT_ALL_STATUS;
int cluster_multixact_member_overlay_max_members = 256;
int cluster_multixact_hint_outbound_slots = 2;
BackendType MyBackendType = B_LMON;
static bool ut_hint_install_succeeds;
static ClusterSemanticAdmissionResult ut_hint_admission;
static int ut_hint_installs;
static int ut_hint_wakes;
static int ut_hint_sends;
static ClusterTTStatusKey ut_hint_install_key;
static ClusterTTStatus ut_hint_install_status;
static SCN ut_hint_install_scn;
static ClusterNodeInfo ut_hint_nodes[4];
static ClusterConf ut_hint_conf = { .node_count = 4 };
ClusterConf *ClusterConfShmem = &ut_hint_conf;
static PGAlignedBlock ut_visibility_page;
static BufferDescPadded ut_visibility_buffer;
int NBuffers = 1;
int NLocBuffer = 0;
char *BufferBlocks = ut_visibility_page.data;
Block *LocalBufferBlockPointers;
BufferDescPadded *BufferDescriptors = &ut_visibility_buffer;
bool cluster_shared_catalog = false;
bool cluster_multi_xmax_remote_resolve = true;
bool cluster_test_force_visibility_cluster_path = false;
bool cluster_recmerge_window_active = false;
bool cluster_recmerge_apply_foreign = false;
uint64 cluster_recmerge_window_scn;
uint64 cluster_recmerge_window_own_lsn;
static uint32 ut_wait_event;
uint32 *my_wait_event_info = &ut_wait_event;
static bool ut_exit_fixture;
static ClusterUndoTTSlotRef ut_exit_ref;
static bool ut_exit_exact_proof;
static bool ut_full_scratch_fixture;
static int ut_full_scratch_scenario;
static int ut_history_origin;
static bool ut_history_memo_fixture;
static TransactionId ut_history_memo_xid;
static bool ut_history_read_admitted;
static int ut_history_read_admission_calls;
static uint64 ut_current_epoch;
static int ut_native_calls;
static int ut_hint_mutations;
static int ut_live_cr_gate_calls;
static int ut_error_level;
static int ut_error_code;
static char ut_error_detail[512];
static char ut_error_message[256];

int
cluster_conf_node_count(void)
{
	return 4;
}
const ClusterNodeInfo *
cluster_conf_lookup_node(int32 node_id)
{
	return node_id >= 0 && node_id < 4 ? &ut_hint_nodes[node_id] : NULL;
}
void
cluster_lmon_wakeup(void)
{}
void
cluster_lmon_duty_mark_dirty(ClusterLmonDuty duty pg_attribute_unused())
{}

void
cluster_ic_send_envelope_fanout(uint8 type, const void *payload pg_attribute_unused(),
								uint32 len pg_attribute_unused(), ClusterICFanoutResult per_peer[])
{
	int i;

	UT_ASSERT_EQ(type, PGRAC_IC_MSG_TT_STATUS_HINT);
	ut_hint_sends++;
	for (i = 0; i < CLUSTER_MAX_NODES; i++)
		per_peer[i] = CLUSTER_IC_FANOUT_PEER_DOWN;
	per_peer[0] = CLUSTER_IC_FANOUT_WOULD_BLOCK; /* admitted, not a drop */
	per_peer[1] = CLUSTER_IC_FANOUT_NOT_ADMITTED;
	per_peer[2] = CLUSTER_IC_FANOUT_HARD_ERROR;
}

void
cluster_txw_wake_waiters(const ClusterTTStatusKey *key pg_attribute_unused())
{
	UT_ASSERT(ut_hint_install_succeeds);
	UT_ASSERT(ut_hint_installs > 0);
	ut_hint_wakes++;
}

ClusterSemanticAdmissionResult
cluster_multixact_source_dispatch(ClusterMultiXactSourceOp op pg_attribute_unused(),
								  const ClusterMultiXactSourceRequest *request
									  pg_attribute_unused(),
								  ClusterMultiXactSourceResult *result pg_attribute_unused())
{
	return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
}

int
errcode(int code)
{
	ut_error_code = code;
	return 0;
}
int
errmsg(const char *fmt, ...)
{
	va_list args;
	va_start(args, fmt);
	vsnprintf(ut_error_message, sizeof(ut_error_message), fmt, args);
	va_end(args);
	return 0;
}
int
errdetail(const char *fmt, ...)
{
	va_list args;
	va_start(args, fmt);
	vsnprintf(ut_error_detail, sizeof(ut_error_detail), fmt, args);
	va_end(args);
	return 0;
}
int
errhint(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}
bool
errstart_cold(int level, const char *domain pg_attribute_unused())
{
	ut_error_level = level;
	return true;
}

void
cluster_vis_evidence_note(ClusterVisEvidenceMetric metric)
{
	UT_ASSERT((unsigned)metric < CLUSTER_VIS_METRIC_COUNT);
	ut_evidence_metrics[metric]++;
}

static ClusterUndoTTSlotRef
ut_exact_peer_ref(void)
{
	ClusterUndoTTSlotRef ref;

	memset(&ref, 0, sizeof(ref));
	ref.origin_node_id = UT_PEER_NODE;
	ref.undo_segment_id = UT_UNDO_SEGMENT;
	ref.tt_slot_id = UT_TT_SLOT;
	ref.cluster_epoch = UT_CLUSTER_EPOCH;
	ref.local_xid = UT_RAW_XID;
	ref.cached_commit_scn = InvalidScn;
	ref.has_cached_status = false;
	return ref;
}

static void
ut_reset(ClusterTTStatus status, SCN scn)
{
	UT_ASSERT(ut_snapshot_scope == NULL);
	cluster_vis_resolve_abort_reset();
	cluster_page_scn_shortcut = false;
	cluster_shared_config = false;
	CurrentResourceOwner = NULL;
	ut_scratch_retained = ut_scratch_identity_valid = false;
	ut_scratch_drift_after_proof = false;
	memset(&ut_scratch_snapshot, 0, sizeof(ut_scratch_snapshot));
	MyProc = NULL;
	ut_bound_fixture = false;
	ut_bound_epoch_drift = false;
	memset(&ut_calls, 0, sizeof(ut_calls));
	memset(&ut_seen_key, 0xA5, sizeof(ut_seen_key));
	memset(&ut_installed_key, 0xA5, sizeof(ut_installed_key));
	ut_memo_status = status;
	ut_memo_scn = scn;
	ut_installed_status = UINT8_MAX;
	ut_installed_scn = InvalidScn;
	memset(&ut_pair_verdict, 0, sizeof(ut_pair_verdict));
	ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
	ut_pair_verdict.commit_scn = InvalidScn;
	ut_stamped_node = -1;
	ut_stamped_kind = CLUSTER_TOUCH_KIND_COUNT;
	ut_memo_saw_resolve_scope = false;

	cluster_node_id = UT_SELF_NODE;
	cluster_dg_role = CLUSTER_DG_ROLE_PRIMARY;
	cluster_enable_adg = false;
	cluster_crossnode_runtime_visibility = false;
	cluster_crossnode_write_write = false;
	cluster_cf_terminal_authority = false;
	cluster_xnode_profile_enabled = false;
	ClusterXnodeProfileCtl = NULL;
	ut_memo_hit = true;
	ut_native_prehistory_armed = false;
	ut_native_scratch = false;
	ut_native_disable_at_lock = false;
	ut_native_epoch_drift = false;
	ut_native_hw = UT_NATIVE_HW;
	ut_native_next = UT_NEXT_FULL_XID;
	ut_native_status = TRANSACTION_STATUS_COMMITTED;
	ut_native_deleter = CLUSTER_TX_UNKNOWN;
	ut_slotless_bound_armed = false;
	ut_overlay_hit = false;
	ut_overlay_status = CLUSTER_TT_STATUS_UNKNOWN;
	memset(&ut_origin_verdict, 0, sizeof(ut_origin_verdict));
	ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
	ut_origin_asks = 0;
	ut_recycled_asks = 0;
	ut_recycled_proven = false;
	ut_recycled_committed = true;
	ut_recycled_bound = false;
	ut_recycled_foreign = false;
	ut_xid_memo_valid = false;
	ut_xid_memo_origin = 0;
	ut_xid_memo_epoch = 0;
	ut_xid_memo_xid = InvalidTransactionId;
	ut_xid_memo_status = CLUSTER_TT_STATUS_UNKNOWN;
	ut_xid_memo_scn = InvalidScn;
	ut_xid_memo_is_bound = false;
	ut_xid_memo_probes = 0;
	ut_xid_memo_hits = 0;
	ut_xid_memo_installs = 0;
	cluster_trace_tx_identity = false;
	ut_exit_fixture = false;
	ut_exit_exact_proof = false;
	ut_full_scratch_fixture = false;
	ut_full_scratch_scenario = 0;
	ut_history_origin = UT_PEER_NODE;
	ut_history_memo_fixture = false;
	ut_history_memo_xid = UT_RAW_XID;
	ut_history_read_admitted = true;
	ut_history_read_admission_calls = 0;
	ut_current_epoch = UT_CLUSTER_EPOCH;
	ut_native_calls = 0;
	ut_hint_mutations = 0;
	ut_live_cr_gate_calls = 0;
	ut_error_armed = false;
	ut_error_level = 0;
	ut_error_code = 0;
	ut_error_detail[0] = '\0';
	ut_error_message[0] = '\0';
	memset(ut_evidence_metrics, 0, sizeof(ut_evidence_metrics));
	memset(&ut_variable_cache, 0, sizeof(ut_variable_cache));
	ut_variable_cache.oldestClogXid = FirstNormalTransactionId;
}

/* Expected boundaries on the memo-hit path. */
bool
cluster_touched_peers_stamp(int32 node_id, ClusterTouchKind kind)
{
	ut_calls.peer_stamp++;
	ut_stamped_node = node_id;
	ut_stamped_kind = kind;
	return true;
}

void
cluster_lever_c_note_resolve(void)
{
	ut_calls.resolve_note++;
}

bool
cluster_vis_memo_probe(const ClusterTTStatusKey *key, uint8 *status_out, SCN *scn_out)
{
	ut_calls.memo_probe++;
	ut_seen_key = *key;
	ut_memo_saw_resolve_scope = cluster_vis_resolve_in_flight();
	if (!ut_memo_hit)
		return false;
	*status_out = (uint8)ut_memo_status;
	*scn_out = ut_memo_scn;
	return true;
}

/* Overlay/source fallbacks: none may execute after an exact memo hit. */
ClusterSemanticAdmissionResult
cluster_tt_status_source_dispatch(ClusterTTStatusSourceOp op,
								  const ClusterTTStatusSourceRequest *request,
								  ClusterTTStatusSourceResult *result)
{
	ut_calls.overlay++;
	if (op == CLUSTER_TT_SOURCE_INSTALL_LOCAL || op == CLUSTER_TT_SOURCE_INSTALL_SUBCOMMITTED) {
		ut_hint_installs++;
		ut_hint_install_key = *request->key;
		ut_hint_install_status = request->status;
		ut_hint_install_scn = request->commit_scn;
		memset(result, 0, sizeof(*result));
		result->bool_value
			= ut_hint_admission == CLUSTER_SEMANTIC_ADMISSION_OK && ut_hint_install_succeeds;
		return ut_hint_admission;
	}
	if (ut_overlay_hit) {
		UT_ASSERT_EQ(op, CLUSTER_TT_SOURCE_LOOKUP);
		UT_ASSERT_EQ(request->key->local_xid, UT_RAW_XID);
		memset(result, 0, sizeof(*result));
		result->bool_value = true;
		result->lookup.authoritative = true;
		result->lookup.status = ut_overlay_status;
		result->lookup.commit_scn = InvalidScn;
		return CLUSTER_SEMANTIC_ADMISSION_OK;
	}
	return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
}

ClusterTTStatusResult
cluster_subtrans_lookup_parent(const ClusterTTStatusResult *child_result pg_attribute_unused(),
							   int depth_remaining pg_attribute_unused())
{
	ClusterTTStatusResult result;

	ut_calls.overlay++;
	memset(&result, 0, sizeof(result));
	result.status = CLUSTER_TT_STATUS_UNKNOWN;
	return result;
}

void
cluster_vis_memo_install(const ClusterTTStatusKey *key, uint8 status, SCN commit_scn)
{
	ut_calls.memo_install++;
	ut_installed_key = *key;
	ut_installed_status = status;
	ut_installed_scn = commit_scn;
	ut_memo_status = (ClusterTTStatus)status;
	ut_memo_scn = commit_scn;
	ut_memo_hit = true;
}

bool
cluster_vis_memo_probe_by_xid(uint16 origin_node_id, uint32 cluster_epoch, TransactionId local_xid,
							  SCN read_scn, uint8 *status_out, SCN *scn_out, bool *is_bound_out)
{
	ut_xid_memo_probes++;
	if (!ut_xid_memo_valid || ut_xid_memo_origin != origin_node_id
		|| ut_xid_memo_epoch != cluster_epoch || ut_xid_memo_xid != local_xid || status_out == NULL
		|| scn_out == NULL || is_bound_out == NULL)
		return false;
	if (ut_xid_memo_is_bound && !cluster_vis_committed_bound_admissible(ut_xid_memo_scn, read_scn))
		return false;
	*status_out = ut_xid_memo_status;
	*scn_out = ut_xid_memo_scn;
	*is_bound_out = ut_xid_memo_is_bound;
	ut_xid_memo_hits++;
	return true;
}

void
cluster_vis_memo_install_by_xid(uint16 origin_node_id, uint32 cluster_epoch,
								TransactionId local_xid, uint8 status, SCN commit_scn,
								bool is_bound)
{
	SCN norm_scn = (status == (uint8)CLUSTER_TT_STATUS_COMMITTED) ? commit_scn : InvalidScn;

	if (is_bound) {
		if (status != (uint8)CLUSTER_TT_STATUS_COMMITTED || !SCN_VALID(commit_scn))
			return;
	} else if (status != (uint8)CLUSTER_TT_STATUS_ABORTED
			   && !(status == (uint8)CLUSTER_TT_STATUS_COMMITTED && SCN_VALID(commit_scn))) {
		return;
	}
	if (ut_xid_memo_valid && ut_xid_memo_origin == origin_node_id
		&& ut_xid_memo_epoch == cluster_epoch && ut_xid_memo_xid == local_xid) {
		if (!ut_xid_memo_is_bound && is_bound)
			return;
		if (ut_xid_memo_is_bound && is_bound && scn_time_cmp(norm_scn, ut_xid_memo_scn) >= 0)
			return;
	}
	ut_xid_memo_installs++;
	ut_xid_memo_valid = true;
	ut_xid_memo_origin = origin_node_id;
	ut_xid_memo_epoch = cluster_epoch;
	ut_xid_memo_xid = local_xid;
	ut_xid_memo_status = status;
	ut_xid_memo_scn = norm_scn;
	ut_xid_memo_is_bound = is_bound;
}

void
cluster_lever_c_note_tt_lookup(bool stamp_cached_present pg_attribute_unused(),
							   bool stamp_contradicted pg_attribute_unused())
{
	ut_calls.overlay++;
}

void
cluster_vis_bump_overlay_refresh_count(void)
{
	ut_calls.overlay++;
}

/* Runtime/wire fallbacks, including the synthetic UNKNOWN widening leg. */
bool
cluster_runtime_visibility_try_resolve_remote(int origin_node pg_attribute_unused(),
											  uint32 undo_segment_id pg_attribute_unused(),
											  TransactionId raw_xid pg_attribute_unused(),
											  SCN read_scn pg_attribute_unused(),
											  bool authoritative pg_attribute_unused(),
											  bool *out_committed, SCN *out_commit_scn,
											  bool *out_commit_scn_is_bound)
{
	ut_calls.wire++;
	ut_recycled_asks++;
	if (ut_recycled_proven) {
		UT_ASSERT_EQ(origin_node, UT_PEER_NODE);
		UT_ASSERT_EQ(raw_xid, UT_RAW_XID);
		UT_ASSERT(!authoritative);
		*out_committed = ut_recycled_committed;
		*out_commit_scn = ut_recycled_committed ? UT_COMMIT_SCN : InvalidScn;
		*out_commit_scn_is_bound = ut_recycled_committed && ut_recycled_bound;
		return true;
	}
	if (ut_slotless_bound_armed) {
		UT_ASSERT_EQ(origin_node, UT_PEER_NODE);
		UT_ASSERT_EQ(undo_segment_id, UT_UNDO_SEGMENT);
		UT_ASSERT_EQ(raw_xid, UT_RAW_XID);
		UT_ASSERT_EQ(read_scn, UT_READ_SCN);
		UT_ASSERT(!authoritative);
		*out_committed = true;
		*out_commit_scn = UT_COMMIT_SCN;
		*out_commit_scn_is_bound = true;
		return true;
	}
	if (out_committed != NULL)
		*out_committed = false;
	if (out_commit_scn != NULL)
		*out_commit_scn = InvalidScn;
	if (out_commit_scn_is_bound != NULL)
		*out_commit_scn_is_bound = false;
	return false;
}

ClusterUndoVerdictResult
cluster_undo_verdict_resolve(int origin_node pg_attribute_unused(),
							 uint32 undo_segment_id pg_attribute_unused(),
							 TransactionId raw_xid pg_attribute_unused(),
							 uint32 expected_tt_slot_id pg_attribute_unused(),
							 SCN read_scn pg_attribute_unused(),
							 bool authoritative pg_attribute_unused())
{
	ut_calls.wire++;
	ut_origin_asks++;
	if (ut_native_scratch)
		return ut_origin_verdict; /* No TT authority for the native creator. */
	if (ut_full_scratch_fixture && ut_full_scratch_scenario >= 30) {
		UT_ASSERT(cluster_vis_resolve_in_flight());
		UT_ASSERT_EQ(origin_node, ut_history_origin);
		UT_ASSERT(origin_node != ut_exit_ref.origin_node_id);
		UT_ASSERT_EQ(raw_xid, ut_history_memo_fixture ? ut_history_memo_xid : UT_RAW_XID);
		UT_ASSERT_EQ(undo_segment_id,
					 ut_history_memo_fixture ? ut_exit_ref.undo_segment_id : UT_UNDO_SEGMENT);
		UT_ASSERT_EQ(expected_tt_slot_id, 0);
		UT_ASSERT_EQ(read_scn,
					 ut_history_memo_fixture ? ut_scratch_snapshot.read_scn : UT_READ_SCN);
		UT_ASSERT(!authoritative);
		if (ut_full_scratch_scenario == 38)
			ut_current_epoch++;
		if (ut_full_scratch_scenario == 40)
			pg_re_throw();
		if (ut_history_memo_fixture && ut_scratch_drift_after_proof)
			ut_scratch_snapshot.cluster_cr_identity++;
		return ut_origin_verdict;
	}
	UT_ASSERT_EQ(origin_node, UT_PEER_NODE);
	UT_ASSERT_EQ(raw_xid, UT_RAW_XID);
	UT_ASSERT_EQ(expected_tt_slot_id, UT_TT_SLOT);
	UT_ASSERT(authoritative);
	return ut_origin_verdict;
}

ClusterUndoVerdictResult
cluster_undo_verdict_resolve_freshref_c1b_pair(int origin_node, uint32 undo_segment_id,
											   TransactionId raw_xid, TransactionId ref_xid,
											   uint32 expected_tt_slot_id, uint32 ref_epoch,
											   SCN cached_commit_scn, SCN read_scn)
{
	ut_calls.wire++;
	ut_calls.pair_resolve++;
	if (ut_scratch_drift_after_proof)
		ut_scratch_snapshot.cluster_cr_identity++;
	if (ut_bound_fixture) {
		UT_ASSERT_EQ(origin_node, ut_bound_ref.origin_node_id);
		UT_ASSERT_EQ(undo_segment_id, ut_bound_ref.undo_segment_id);
		UT_ASSERT_EQ(raw_xid, ut_bound_ref.local_xid);
		UT_ASSERT_EQ(ref_xid, ut_bound_ref.local_xid);
		UT_ASSERT_EQ(expected_tt_slot_id, ut_bound_ref.tt_slot_id);
		UT_ASSERT_EQ(ref_epoch, ut_bound_ref.cluster_epoch);
		UT_ASSERT_EQ(cached_commit_scn, ut_bound_ref.cached_commit_scn);
		UT_ASSERT_EQ(read_scn, ut_bound_read_scn);
		if (ut_bound_epoch_drift)
			ut_current_epoch++;
		return ut_pair_verdict;
	}
	if (ut_full_scratch_fixture && ut_full_scratch_scenario >= 12) {
		UT_ASSERT_EQ(origin_node, ut_exit_ref.origin_node_id);
		UT_ASSERT_EQ(raw_xid, UT_RAW_XID);
		UT_ASSERT_EQ(ref_xid, UT_RAW_XID);
		UT_ASSERT_EQ(undo_segment_id, UT_UNDO_SEGMENT);
		UT_ASSERT_EQ(expected_tt_slot_id, UT_TT_SLOT);
		UT_ASSERT_EQ(ref_epoch, ut_current_epoch);
		UT_ASSERT_EQ(cached_commit_scn, ut_exit_ref.cached_commit_scn);
		UT_ASSERT_EQ(read_scn, UT_READ_SCN);
		UT_ASSERT(cluster_vis_resolve_in_flight());
		if (ut_full_scratch_scenario == 19)
			ut_current_epoch++;
		if (ut_full_scratch_scenario == 20)
			pg_re_throw();
		return ut_pair_verdict;
	}
	UT_ASSERT_EQ(origin_node, UT_PEER_NODE);
	UT_ASSERT_EQ(undo_segment_id, UT_UNDO_SEGMENT);
	UT_ASSERT_EQ(raw_xid, UT_RAW_XID);
	UT_ASSERT_EQ(ref_xid, UT_RAW_XID);
	UT_ASSERT_EQ(expected_tt_slot_id, UT_TT_SLOT);
	UT_ASSERT_EQ(ref_epoch, UT_CLUSTER_EPOCH);
	UT_ASSERT_EQ(cached_commit_scn, UT_COMMIT_SCN);
	UT_ASSERT_EQ(read_scn, UT_READ_SCN);
	return ut_pair_verdict;
}

bool
cluster_vis_committed_bound_admissible(SCN horizon_scn, SCN read_scn)
{
	if (!SCN_VALID(horizon_scn))
		return false;
	if (!SCN_VALID(read_scn))
		return true;
	return scn_time_cmp(horizon_scn, read_scn) <= 0;
}

bool
cluster_vis_freshref_c1b_pair_request_eligible(TransactionId raw_xid, TransactionId ref_xid,
											   bool has_cached_status, SCN cached_commit_scn,
											   uint32 ref_epoch, uint64 current_epoch,
											   int32 origin_node, int32 local_node,
											   uint32 segment_id, uint32 expected_tt_slot_id)
{
	/* Script only the existing eligibility boundary, never the memo policy.
	 * The actual eligibility predicate has its separate production C suite. */
	if (ut_bound_fixture)
		return true;
	if (ut_full_scratch_fixture && ut_full_scratch_scenario >= 12)
		return raw_xid == UT_RAW_XID && ref_xid == UT_RAW_XID && has_cached_status
			   && SCN_VALID(cached_commit_scn) && ref_epoch == ut_current_epoch
			   && current_epoch == ut_current_epoch && origin_node == UT_PEER_NODE
			   && local_node == UT_SELF_NODE && segment_id == UT_UNDO_SEGMENT
			   && expected_tt_slot_id == UT_TT_SLOT;
	return raw_xid == UT_RAW_XID && ref_xid == UT_RAW_XID && has_cached_status
		   && cached_commit_scn == UT_COMMIT_SCN && ref_epoch == UT_CLUSTER_EPOCH
		   && current_epoch == UT_CLUSTER_EPOCH && origin_node == UT_PEER_NODE
		   && local_node == UT_SELF_NODE && segment_id == UT_UNDO_SEGMENT
		   && expected_tt_slot_id == UT_TT_SLOT;
}

int
cluster_xid_origin_slot(TransactionId xid pg_attribute_unused())
{
	ut_calls.wire++;
	if (ut_bound_fixture)
		return -1; /* Underivable below-floor xid exercises vis_snapshot_bound directly. */
	if (ut_native_scratch && xid != UT_RAW_XID)
		return -1; /* Native prehistory has no cluster-era stripe origin. */
	if (ut_full_scratch_fixture && ut_full_scratch_scenario >= 30) {
		UT_ASSERT_EQ(xid, ut_history_memo_fixture ? ut_history_memo_xid : UT_RAW_XID);
		return ut_full_scratch_scenario == 39 ? -1 : ut_history_origin;
	}
	return UT_PEER_NODE;
}

/* Existing foreign undo admission is a fixture boundary, not a terminal
 * verdict. Cached historical outcomes must still visit it. */
bool
cluster_undo_horizon_read_admission_enforce(SCN read_scn)
{
	UT_ASSERT(ut_history_memo_fixture);
	UT_ASSERT_EQ(read_scn, ut_scratch_snapshot.read_scn);
	ut_history_read_admission_calls++;
	return ut_history_read_admitted;
}

void
cluster_vis_freshref_verdict_note_resolved(void)
{
	ut_calls.wire++;
}

void
cluster_vis_freshref_verdict_note_failclosed(void)
{
	ut_calls.wire++;
}

void
cluster_rtvis_note_underivable_failclosed(void)
{
	ut_calls.wire++;
}

void
cluster_vis_bump_vis_variant_unknown_failclosed_count(void)
{
	ut_calls.wire++;
}

/* Native/ADG CLOG alternatives: the peer exact-ref leg must avoid all. */
bool
RecoveryInProgress(void)
{
	ut_calls.clog++;
	return false;
}

bool
TransactionIdDidCommit(TransactionId xid pg_attribute_unused())
{
	if (ut_exit_fixture)
		ut_native_calls++;
	ut_calls.clog++;
	return false;
}

XidStatus
TransactionIdGetStatus(TransactionId xid pg_attribute_unused(), XLogRecPtr *lsn)
{
	ut_calls.clog++;
	ut_calls.prehistory_status++;
	UT_ASSERT_EQ(ut_calls.prehistory_lock, ut_calls.prehistory_unlock + 1);
	UT_ASSERT_EQ(ut_calls.truncation_lock, ut_calls.truncation_unlock + 1);
	if (ut_native_epoch_drift)
		ut_current_epoch++;
	if (lsn != NULL)
		*lsn = InvalidXLogRecPtr;
	return ut_native_prehistory_armed ? ut_native_status : TRANSACTION_STATUS_IN_PROGRESS;
}

bool
TransactionIdPrecedes(TransactionId id1 pg_attribute_unused(),
					  TransactionId id2 pg_attribute_unused())
{
	ut_calls.clog++;
	return (int32)(id1 - id2) < 0;
}

FullTransactionId
ReadNextFullTransactionId(void)
{
	ut_calls.clog++;
	return FullTransactionIdFromU64(ut_native_next);
}

uint64
cluster_cr_native_prehistory_covered_hw(void)
{
	ut_calls.prehistory_probe++;
	return ut_native_prehistory_armed ? ut_native_hw : 0;
}

void
cluster_cr_native_prehistory_reader_lock(void)
{
	ut_calls.clog++;
	ut_calls.prehistory_lock++;
	if (ut_native_disable_at_lock)
		ut_native_prehistory_armed = false;
}

void
cluster_cr_native_prehistory_reader_unlock(void)
{
	ut_calls.clog++;
	ut_calls.prehistory_unlock++;
}

bool
cluster_xid_provably_foreign(TransactionId xid)
{
	if (ut_recycled_foreign) {
		UT_ASSERT_EQ(xid, UT_RAW_XID);
		return true;
	}
	ut_calls.clog++;
	return false;
}

void
cluster_rtvis_note_native_prehistory_local(void)
{
	ut_calls.clog++;
	ut_calls.prehistory_note++;
}

bool
LWLockAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	ut_calls.clog++;
	ut_calls.truncation_lock++;
	if (ut_native_scratch || ut_native_prehistory_armed) {
		UT_ASSERT(lock == XactTruncationLock);
		UT_ASSERT_EQ(mode, LW_SHARED);
	}
	return true;
}

void
LWLockRelease(LWLock *lock pg_attribute_unused())
{
	ut_calls.clog++;
	ut_calls.truncation_unlock++;
	if (ut_native_scratch || ut_native_prehistory_armed)
		UT_ASSERT(lock == XactTruncationLock);
}

/* Materialized/durable authority alternatives: also forbidden here. */
bool
cluster_merged_instance_is_materialized(int origin_node pg_attribute_unused())
{
	ut_calls.durable++;
	return false;
}

uint64
cluster_merged_instance_recovered_through(int origin_node pg_attribute_unused())
{
	ut_calls.durable++;
	return 0;
}

bool
cluster_tt_recovery_remote_authority_covers(uint64 recovered_through pg_attribute_unused(),
											uint64 anchor_lsn pg_attribute_unused())
{
	ut_calls.durable++;
	return false;
}

uint64
cluster_epoch_get_current(void)
{
	ut_calls.durable++;
	return ut_current_epoch;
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
	ut_calls.durable++;
	return CLUSTER_REMOTE_XACT_INDOUBT;
}

ClusterRemoteXactOutcome
cluster_remote_outcome_durable_checked(int origin_node pg_attribute_unused(),
									   TransactionId xid pg_attribute_unused(),
									   SCN *out_scn pg_attribute_unused())
{
	ut_calls.durable++;
	return CLUSTER_REMOTE_XACT_INDOUBT;
}

void
cluster_tt_recovery_count_remote_active_failclosed(void)
{
	ut_calls.durable++;
}

ClusterTxOutcome
cluster_tx_resolve_exact(const ClusterTxLocator *locator pg_attribute_unused(),
						 ClusterTxResolveMode mode pg_attribute_unused(), ClusterTxResolution *out,
						 ClusterTxResolveReason *reason_out)
{
	ut_calls.exact_resolve++;
	if (ut_native_scratch) {
		memset(out, 0, sizeof(*out));
		out->outcome = locator->xid == UT_RAW_XID ? ut_native_deleter : CLUSTER_TX_UNKNOWN;
		out->proof_kind = CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG;
		out->commit_scn = out->outcome == CLUSTER_TX_COMMITTED ? UT_COMMIT_SCN : InvalidScn;
		out->locator_echo = *locator;
		out->locator_echo.tt_wrap = 7;
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
		return out->outcome;
	}
	if (ut_full_scratch_fixture && ut_full_scratch_scenario >= 12) {
		memset(out, 0, sizeof(*out));
		UT_ASSERT(cluster_vis_resolve_in_flight());
		UT_ASSERT_EQ(locator->xid, UT_RAW_XID);
		if (ut_full_scratch_scenario == 21 || ut_full_scratch_scenario == 24) {
			out->outcome = CLUSTER_TX_IN_PROGRESS;
			out->locator_echo = *locator;
			*reason_out = CLUSTER_TX_RESOLVE_NONE;
			return CLUSTER_TX_IN_PROGRESS;
		}
		*reason_out = CLUSTER_TX_RESOLVE_XID_MISMATCH;
		return CLUSTER_TX_UNKNOWN; /* canonical TT already reused */
	}
	if (ut_exit_exact_proof) {
		UT_ASSERT_EQ(mode, CLUSTER_TX_RESOLVE_VISIBILITY);
		UT_ASSERT_EQ(locator->xid, UT_RAW_XID);
		UT_ASSERT_EQ(locator->tt_wrap, TT_WRAP_INVALID);
		if (ut_full_scratch_fixture) {
			const ClusterItlSlotData *slot = ClusterPageGetItlSlots(ut_visibility_page.data);

			UT_ASSERT_EQ(locator->uba.raw[0], slot->undo_segment_head.raw[0]);
			UT_ASSERT_EQ(locator->uba.raw[1], slot->undo_segment_head.raw[1]);
			UT_ASSERT_EQ(locator->itl_kind, ITL_FLAG_ACTIVE);
			UT_ASSERT_EQ(locator->itl_slot_index, 0);
			UT_ASSERT(cluster_vis_resolve_in_flight());
			if (ut_full_scratch_scenario == 7)
				pg_re_throw();
		}
		memset(out, 0, sizeof(*out));
		out->outcome = CLUSTER_TX_COMMITTED;
		out->proof_kind = CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG;
		out->commit_scn = UT_COMMIT_SCN;
		out->locator_echo = *locator;
		out->locator_echo.tt_wrap = 7;
		*reason_out = CLUSTER_TX_RESOLVE_NONE;
		if (ut_full_scratch_fixture) {
			if (ut_full_scratch_scenario == 1 || ut_full_scratch_scenario == 2) {
				out->outcome
					= ut_full_scratch_scenario == 1 ? CLUSTER_TX_ABORTED : CLUSTER_TX_IN_PROGRESS;
				out->commit_scn = InvalidScn;
			}
			if (ut_full_scratch_scenario == 3)
				out->commit_scn = UT_READ_SCN + 1;
			if (ut_full_scratch_scenario == 5)
				out->commit_scn = InvalidScn;
			if (ut_full_scratch_scenario == 6) {
				out->outcome = CLUSTER_TX_PREPARED;
				out->proof_kind = CLUSTER_TX_PROOF_ORIGIN_TWOPHASE;
				out->commit_scn = InvalidScn;
			}
			return out->outcome;
		}
		return CLUSTER_TX_COMMITTED;
	}
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (reason_out != NULL)
		*reason_out = CLUSTER_TX_RESOLVE_PROTOCOL;
	return CLUSTER_TX_UNKNOWN;
}

const char *
cluster_tx_resolve_reason_name(ClusterTxResolveReason reason pg_attribute_unused())
{
	return "PROTOCOL";
}

bool
errstart(int elevel, const char *domain pg_attribute_unused())
{
	ut_error_level = elevel;
	return true;
}

int
errmsg_internal(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

void
errfinish(const char *filename pg_attribute_unused(), int lineno pg_attribute_unused(),
		  const char *funcname pg_attribute_unused())
{
	if (ut_error_level >= ERROR) {
		UT_ASSERT(ut_error_armed);
		if (PG_exception_stack != NULL)
			pg_re_throw();
		if (ut_error_armed)
			siglongjmp(ut_error_jump, 1);
		abort();
	}
}

bool
cluster_itl_get_tt_ref(Page page, uint8 index, ClusterUndoTTSlotRef *out)
{
	UT_ASSERT(ut_exit_fixture);
	UT_ASSERT(page == ut_visibility_page.data);
	if (index != 0)
		return false;
	*out = ut_exit_ref;
	return true;
}

bool
cluster_itl_find_data_tt_ref_by_xid(Page page pg_attribute_unused(),
									TransactionId xid pg_attribute_unused(),
									ClusterUndoTTSlotRef *out pg_attribute_unused())
{
	return false;
}
bool
cluster_itl_find_lock_tt_ref_by_xmax(Page page pg_attribute_unused(),
									 TransactionId xid pg_attribute_unused(),
									 ClusterUndoTTSlotRef *out pg_attribute_unused())
{
	return false;
}
bool
cluster_itl_find_multixact_origin_by_xmax(Page page pg_attribute_unused(),
										  MultiXactId xid pg_attribute_unused(),
										  uint16 *out pg_attribute_unused())
{
	return false;
}
bool
cluster_tx_locator_from_itl(Page page, uint8 index, ClusterTxLocator *out,
							ClusterTxResolveReason *reason)
{
	UT_ASSERT(page == ut_visibility_page.data);
	UT_ASSERT_EQ(index, 0);
	if (ut_full_scratch_fixture
		&& (ut_full_scratch_scenario == 8 || ut_full_scratch_scenario == 42)) {
		*reason = CLUSTER_TX_RESOLVE_BAD_UBA;
		return false;
	}
	memset(out, 0, sizeof(*out));
	out->xid = UT_RAW_XID;
	out->tt_wrap = 7;
	if (ut_full_scratch_fixture || ut_native_scratch) {
		const ClusterItlSlotData *slot = ClusterPageGetItlSlots(page);

		out->uba = slot->undo_segment_head;
		out->itl_kind = slot->flags;
		out->itl_slot_index = index;
		if (ut_full_scratch_scenario >= 30 || ut_native_scratch)
			out->xid = slot->xid;
	}
	*reason = CLUSTER_TX_RESOLVE_NONE;
	return true;
}
void
BufferGetTag(Buffer buffer pg_attribute_unused(), RelFileLocator *rlocator, ForkNumber *fork,
			 BlockNumber *block)
{
	memset(rlocator, 0, sizeof(*rlocator));
	*fork = MAIN_FORKNUM;
	*block = 0;
}
void
cluster_catalog_stats_vis_resolve_inc(void)
{}
void
cluster_catalog_stats_vis_unknown_inc(void)
{}

/* Native transaction and page-mutation boundaries are traps in these legs.
 * The real resolver above supplies the status; these never manufacture it. */
bool
TransactionIdIsCurrentTransactionId(TransactionId xid pg_attribute_unused())
{
	return false;
}
bool
TransactionIdIsInProgress(TransactionId xid pg_attribute_unused())
{
	ut_native_calls++;
	return false;
}
bool
XidInMVCCSnapshot(TransactionId xid pg_attribute_unused(), Snapshot snapshot pg_attribute_unused())
{
	ut_native_calls++;
	return false;
}
bool
MultiXactIdIsRunning(MultiXactId xid pg_attribute_unused(), bool lock_only pg_attribute_unused())
{
	ut_native_calls++;
	return false;
}
TransactionId
HeapTupleGetUpdateXid(HeapTupleHeader header pg_attribute_unused())
{
	ut_native_calls++;
	return InvalidTransactionId;
}
CommandId
HeapTupleHeaderGetCmin(HeapTupleHeader header pg_attribute_unused())
{
	ut_native_calls++;
	return InvalidCommandId;
}
CommandId
HeapTupleHeaderGetCmax(HeapTupleHeader header pg_attribute_unused())
{
	ut_native_calls++;
	return InvalidCommandId;
}
XLogRecPtr
TransactionIdGetCommitLSN(TransactionId xid pg_attribute_unused())
{
	ut_native_calls++;
	return InvalidXLogRecPtr;
}
bool
BufferIsPermanent(Buffer buffer pg_attribute_unused())
{
	ut_hint_mutations++;
	return false;
}
XLogRecPtr
BufferGetLSNAtomic(Buffer buffer pg_attribute_unused())
{
	ut_hint_mutations++;
	return InvalidXLogRecPtr;
}
bool
XLogNeedsFlush(XLogRecPtr lsn pg_attribute_unused())
{
	ut_hint_mutations++;
	return false;
}
void
MarkBufferDirtyHint(Buffer buffer pg_attribute_unused(), bool standard pg_attribute_unused())
{
	ut_hint_mutations++;
}
bool
cluster_bufmgr_block_write_permitted(Buffer buffer pg_attribute_unused())
{
	UT_ASSERT(false); /* these read/committed-writer fixtures never normalize xmax */
	return false;
}
bool
cluster_itl_cleanout_lazy(Buffer buffer pg_attribute_unused(), uint8 index pg_attribute_unused(),
						  TransactionId xid pg_attribute_unused(), SCN scn pg_attribute_unused())
{
	ut_hint_mutations++;
	return false;
}
bool
cluster_itl_cleanout_batch_active_for(Buffer buf pg_attribute_unused(),
									  SCN snapshot_read_scn pg_attribute_unused())
{
	return false;
}
void
cluster_itl_cleanout_batch_note(Buffer buf pg_attribute_unused(),
								TransactionId xid pg_attribute_unused(),
								SCN proof_scn pg_attribute_unused(),
								uint8 slot_idx pg_attribute_unused(),
								bool cross_slot_ok pg_attribute_unused(),
								bool stamp_slot pg_attribute_unused())
{}
bool
ItemPointerEquals(ItemPointer a, ItemPointer b)
{
	return ItemPointerGetBlockNumber(a) == ItemPointerGetBlockNumber(b)
		   && ItemPointerGetOffsetNumber(a) == ItemPointerGetOffsetNumber(b);
}
bool
cluster_cr_no_peer_fastpath_eligible(Snapshot snapshot pg_attribute_unused())
{
	return false;
}
ClusterCrVerdict
cluster_cr_satisfies_mvcc(HeapTuple tuple pg_attribute_unused(),
						  Snapshot snapshot pg_attribute_unused(),
						  Buffer buffer pg_attribute_unused(), bool *visible pg_attribute_unused())
{
	ut_live_cr_gate_calls++;
	return CLUSTER_CR_NOT_APPLICABLE;
}
bool
cluster_xid_foreign_class_cheap(TransactionId xid)
{
	return xid == UT_RAW_XID;
}
bool
cluster_xid_is_mine(TransactionId xid pg_attribute_unused())
{
	return false;
}
int
cluster_mxid_origin_slot(MultiXactId mxid pg_attribute_unused())
{
	ut_native_calls++;
	return -1;
}
ClusterSemanticAdmissionResult
cluster_multixact_remote_xmax_visibility_dispatch(
	const ClusterMultiXactSourceRequest *request pg_attribute_unused(),
	ClusterMultiXactSourceResult *result pg_attribute_unused())
{
	ut_native_calls++;
	return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
}
bool
cluster_test_lookup_visibility_inject(TransactionId xid pg_attribute_unused(),
									  ClusterUndoTTSlotRef *ref pg_attribute_unused())
{
	return false;
}
void
cluster_vis53r97_note_multi_unresolvable(void)
{}
void
cluster_vis53r97_note_xmax_unprovable(void)
{}
void
cluster_vis53r97_note_xmin_overlay_verdict_ask(void)
{}
void
cluster_vis53r97_note_xmin_overlay_verdict_hit(void)
{}
void
cluster_vis_bump_vis_update_fork_count(void)
{}
void
cluster_vis_bump_xmax_resolved_count(void)
{}
int
scn_time_cmp(SCN a, SCN b)
{
	return scn_local(a) < scn_local(b) ? -1 : scn_local(a) > scn_local(b) ? 1 : 0;
}

/* Execute the actual MVCC body, not the HOT test's counted visibility seam.
 * A complete tuple proof must not ask CR to inspect a recycled DATA slot. */
static void
ut_complete_frozen_live_case(uint16 mask, uint64 epoch_delta, bool complete)
{
	HeapTupleData tuple = { 0 };
	SnapshotData snapshot = { 0 };
	HeapTupleHeader header;
	PGAlignedBlock before;
	volatile bool caught = false;
	volatile bool visible = false;

	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	ut_exit_fixture = true;
	ut_exit_ref = ut_exact_peer_ref();
	ut_exit_ref.local_xid++;
	ut_memo_hit = false;
	cluster_crossnode_runtime_visibility = true;
	memset(ut_visibility_page.data, 0, BLCKSZ);
	((PageHeader)ut_visibility_page.data)->pd_flags = PD_HAS_ITL;
	((PageHeader)ut_visibility_page.data)->pd_special = BLCKSZ - CLUSTER_ITL_SPECIAL_SIZE;
	((PageHeader)ut_visibility_page.data)->pd_upper = BLCKSZ - CLUSTER_ITL_SPECIAL_SIZE;
	((PageHeader)ut_visibility_page.data)->pd_lower = SizeOfPageHeaderData;
	((PageHeader)ut_visibility_page.data)->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	PageSetLSN(ut_visibility_page.data, UT_ANCHOR_LSN);
	header = (HeapTupleHeader)(ut_visibility_page.data + 1024);
	header->t_hoff = SizeofHeapTupleHeader;
	header->t_itl_slot_idx = 0;
	header->t_infomask = mask;
	HeapTupleHeaderSetXmin(header, UT_RAW_XID);
	HeapTupleHeaderSetXmax(header, (mask & HEAP_XMAX_INVALID) ? InvalidTransactionId : UT_RAW_XID);
	ItemPointerSet(&tuple.t_self, 0, 1);
	header->t_ctid = tuple.t_self;
	tuple.t_data = header;
	tuple.t_len = SizeofHeapTupleHeader;
	tuple.t_tableOid = FirstNormalObjectId;
	snapshot.snapshot_type = SNAPSHOT_MVCC;
	snapshot.cluster_source = SNAPSHOT_SOURCE_CLUSTER;
	snapshot.read_epoch = UT_CLUSTER_EPOCH + epoch_delta;
	snapshot.read_scn = UT_READ_SCN;
	memcpy(before.data, ut_visibility_page.data, BLCKSZ);
	ut_error_armed = true;
	if (sigsetjmp(ut_error_jump, 0) == 0)
		visible = cluster_heap_test_satisfies_mvcc(&tuple, &snapshot, 1);
	else
		caught = true;
	ut_error_armed = false;
	UT_ASSERT_EQ(caught, epoch_delta != 0 || !complete);
	UT_ASSERT_EQ(visible, epoch_delta == 0 && complete);
	UT_ASSERT_EQ(ut_live_cr_gate_calls, complete ? 0 : 1);
	if (epoch_delta != 0) {
		UT_ASSERT_EQ(ut_error_code, ERRCODE_CLUSTER_TT_STATUS_UNKNOWN);
		UT_ASSERT(strstr(ut_error_message, "snapshot stale across reconfig") != NULL);
	}
	UT_ASSERT_EQ(ut_native_calls, 0);
	UT_ASSERT_EQ(ut_hint_mutations, 0);
	UT_ASSERT_EQ(memcmp(before.data, ut_visibility_page.data, BLCKSZ), 0);
	ut_exit_fixture = false;
}

UT_TEST(test_complete_frozen_live_proof_precedes_legacy_cr)
{
	ut_complete_frozen_live_case(HEAP_XMIN_FROZEN | HEAP_XMAX_INVALID, 0, true);
}

UT_TEST(test_complete_frozen_live_proof_keeps_full_epoch_check)
{
	ut_complete_frozen_live_case(HEAP_XMIN_FROZEN | HEAP_XMAX_INVALID, 1, true);
	ut_complete_frozen_live_case(HEAP_XMIN_FROZEN | HEAP_XMAX_INVALID, UINT64_C(1) << 32, true);
}

UT_TEST(test_incomplete_live_proof_keeps_cr_and_authority_refusal)
{
	ut_complete_frozen_live_case(HEAP_XMIN_COMMITTED | HEAP_XMAX_INVALID, 0, false);
	ut_complete_frozen_live_case(HEAP_XMIN_FROZEN, 0, false);
}

static void
ut_bootstrap_live_case(TransactionId xmin, int leg, bool expect_error, bool expect_visible)
{
	HeapTupleData tuple = { 0 };
	SnapshotData snapshot = { 0 };
	HeapTupleHeader header;
	PGAlignedBlock before;
	volatile bool caught = false;
	volatile bool visible = false;

	ut_reset(leg == 3	? CLUSTER_TT_STATUS_ABORTED
			 : leg == 4 ? CLUSTER_TT_STATUS_UNKNOWN
						: CLUSTER_TT_STATUS_COMMITTED,
			 leg == 2 ? UT_READ_SCN + 1 : UT_COMMIT_SCN);
	ut_exit_fixture = true;
	ut_exit_ref = ut_exact_peer_ref();
	cluster_crossnode_runtime_visibility = true;
	memset(ut_visibility_page.data, 0, BLCKSZ);
	((PageHeader)ut_visibility_page.data)->pd_flags = PD_HAS_ITL;
	((PageHeader)ut_visibility_page.data)->pd_special = BLCKSZ - CLUSTER_ITL_SPECIAL_SIZE;
	((PageHeader)ut_visibility_page.data)->pd_upper = BLCKSZ - CLUSTER_ITL_SPECIAL_SIZE;
	((PageHeader)ut_visibility_page.data)->pd_lower = SizeOfPageHeaderData;
	((PageHeader)ut_visibility_page.data)->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	PageSetLSN(ut_visibility_page.data, UT_ANCHOR_LSN);
	header = (HeapTupleHeader)(ut_visibility_page.data + 1024);
	header->t_hoff = SizeofHeapTupleHeader;
	header->t_itl_slot_idx = leg == 6 ? CLUSTER_ITL_SLOT_UNALLOCATED : 0;
	header->t_infomask = leg == 0 || leg >= 5 ? HEAP_XMAX_INVALID : 0;
	HeapTupleHeaderSetXmin(header, xmin);
	HeapTupleHeaderSetXmax(header, leg == 0 || leg >= 5 ? InvalidTransactionId : UT_RAW_XID);
	ItemPointerSet(&tuple.t_self, 0, 1);
	header->t_ctid = tuple.t_self;
	tuple.t_data = header;
	tuple.t_len = SizeofHeapTupleHeader;
	tuple.t_tableOid = FirstNormalObjectId;
	snapshot.snapshot_type = SNAPSHOT_MVCC;
	snapshot.cluster_source = SNAPSHOT_SOURCE_CLUSTER;
	snapshot.read_epoch = UT_CLUSTER_EPOCH + (leg == 5 ? (UINT64_C(1) << 32) : 0);
	snapshot.read_scn = UT_READ_SCN;
	memcpy(before.data, ut_visibility_page.data, BLCKSZ);
	ut_error_armed = true;
	if (sigsetjmp(ut_error_jump, 0) == 0)
		visible = cluster_heap_test_satisfies_mvcc(&tuple, &snapshot, 1);
	else
		caught = true;
	ut_error_armed = false;
	UT_ASSERT_EQ(caught, expect_error);
	UT_ASSERT_EQ(visible, expect_visible);
	UT_ASSERT_EQ(ut_live_cr_gate_calls, 1);
	if (!expect_error) {
		UT_ASSERT_EQ(ut_calls.memo_probe, leg >= 1 && leg <= 4 ? 1 : 0);
		UT_ASSERT_EQ(ut_calls.peer_stamp, leg >= 1 && leg <= 4 ? 1 : 0);
	}
	UT_ASSERT_EQ(ut_native_calls, 0);
	UT_ASSERT_EQ(ut_hint_mutations, 0);
	UT_ASSERT_EQ(memcmp(before.data, ut_visibility_page.data, BLCKSZ), 0);
	ut_exit_fixture = false;
}

UT_TEST(test_live_bootstrap_creator_needs_no_old_slot)
{
	ut_bootstrap_live_case(BootstrapTransactionId, 0, false, true);
	ut_bootstrap_live_case(BootstrapTransactionId, 6, false, true);
}

UT_TEST(test_live_bootstrap_creator_keeps_exact_deleter_verdict)
{
	for (int leg = 1; leg <= 3; leg++)
		ut_bootstrap_live_case(BootstrapTransactionId, leg, false, leg != 1);
	ut_bootstrap_live_case(BootstrapTransactionId, 4, true, false);
}

UT_TEST(test_live_bootstrap_creator_keeps_epoch_fence)
{
	ut_bootstrap_live_case(BootstrapTransactionId, 5, true, false);
	UT_ASSERT(strstr(ut_error_message, "snapshot stale across reconfig") != NULL);
}

UT_TEST(test_live_bootstrap_does_not_admit_invalid_or_unknown_creator)
{
	ut_bootstrap_live_case(InvalidTransactionId, 0, true, false);
	ut_bootstrap_live_case(FrozenTransactionId, 0, true, false);
	ut_bootstrap_live_case(UT_RAW_XID + 1, 0, true, false);
}

UT_TEST(test_three_real_visibility_exits_route_recycle_and_unproven)
{
	static const char *exits[] = { "VIS_RECYCLED_XMIN", "VIS_RECYCLED_XMAX", "VIS_RECYCLED_XID" };
	volatile int exit_index;
	volatile int leg;

	/* Execute the real heap caller AND its real tuple/ref resolver.  The
	 * fixture substitutes only physical TT/read/transport boundaries. */
	for (exit_index = 0; exit_index < 3; exit_index++) {
		for (leg = 0; leg < 3; leg++) {
			HeapTupleData tuple = { 0 };
			HeapTupleHeader header;
			SnapshotData snapshot = { 0 };
			PGAlignedBlock before;
			volatile bool caught = false;

			ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
			ut_exit_fixture = true;
			ut_exit_ref = ut_exact_peer_ref();
			ut_exit_ref.local_xid += leg != 0;
			ut_exit_exact_proof = leg == 0;
			ut_recycled_proven = leg == 1;
			ut_memo_hit = false;
			cluster_crossnode_runtime_visibility = true;
			memset(ut_visibility_page.data, 0, BLCKSZ);
			((PageHeader)ut_visibility_page.data)->pd_flags = PD_HAS_ITL;
			((PageHeader)ut_visibility_page.data)->pd_lower = SizeOfPageHeaderData;
			((PageHeader)ut_visibility_page.data)->pd_special = BLCKSZ - CLUSTER_ITL_SPECIAL_SIZE;
			((PageHeader)ut_visibility_page.data)->pd_upper = BLCKSZ - CLUSTER_ITL_SPECIAL_SIZE;
			((PageHeader)ut_visibility_page.data)->pd_pagesize_version
				= BLCKSZ | PG_PAGE_LAYOUT_VERSION;
			PageSetLSN(ut_visibility_page.data, UT_ANCHOR_LSN);
			header = (HeapTupleHeader)(ut_visibility_page.data + 1024);
			header->t_hoff = SizeofHeapTupleHeader;
			header->t_itl_slot_idx = 0;
			header->t_infomask = exit_index == 1 ? HEAP_XMIN_FROZEN : HEAP_XMAX_INVALID;
			HeapTupleHeaderSetXmin(header, UT_RAW_XID);
			HeapTupleHeaderSetXmax(header, exit_index == 1 ? UT_RAW_XID : InvalidTransactionId);
			ItemPointerSet(&tuple.t_self, 0, 1);
			header->t_ctid = tuple.t_self;
			tuple.t_data = header;
			tuple.t_len = SizeofHeapTupleHeader;
			tuple.t_tableOid = FirstNormalObjectId;
			snapshot.snapshot_type = SNAPSHOT_MVCC;
			snapshot.cluster_source = SNAPSHOT_SOURCE_CLUSTER;
			snapshot.read_epoch = UT_CLUSTER_EPOCH;
			snapshot.read_scn = UT_READ_SCN;
			memcpy(before.data, ut_visibility_page.data, BLCKSZ);
			ut_error_armed = true;
			if (sigsetjmp(ut_error_jump, 0) == 0) {
				if (exit_index == 2)
					UT_ASSERT(cluster_heap_test_satisfies_mvcc(&tuple, &snapshot, 1));
				else
					UT_ASSERT_EQ(HeapTupleSatisfiesUpdate(&tuple, 1, 1),
								 exit_index == 1 ? TM_Deleted : TM_Ok);
			} else
				caught = true;
			ut_error_armed = false;
			UT_ASSERT_EQ(caught, leg == 2);
			if (leg == 2) {
				UT_ASSERT_EQ(ut_error_code, ERRCODE_CLUSTER_TT_STATUS_UNKNOWN);
				UT_ASSERT(strstr(ut_error_detail, exits[exit_index]) != NULL);
				UT_ASSERT(strstr(ut_error_detail, "RECYCLED_AUTHORITY_UNPROVABLE") != NULL);
			} else if (leg == 0) {
				UT_ASSERT_EQ(ut_calls.exact_resolve, 1);
				UT_ASSERT_EQ(ut_evidence_metrics[CLUSTER_VIS_METRIC_DURABLE_ROUTE_GAP], 1);
			} else
				UT_ASSERT_EQ(ut_evidence_metrics[CLUSTER_VIS_METRIC_RECYCLED_TERMINAL], 1);
			UT_ASSERT_EQ(ut_native_calls, 0);
			UT_ASSERT_EQ(ut_hint_mutations, 0);
			UT_ASSERT_EQ(memcmp(before.data, ut_visibility_page.data, BLCKSZ), 0);
		}
	}
	ut_exit_fixture = false;
}

void
ExceptionalCondition(const char *condition_name, const char *file_name, int line_number)
{
	fprintf(stderr, "unexpected Assert: %s at %s:%d\n", condition_name, file_name, line_number);
	abort();
}

static void
ut_assert_exact_key(void)
{
	UT_ASSERT_EQ(ut_seen_key.origin_node_id, UT_PEER_NODE);
	UT_ASSERT_EQ(ut_seen_key.undo_segment_id, UT_UNDO_SEGMENT);
	UT_ASSERT_EQ(ut_seen_key.tt_slot_id, UT_TT_SLOT);
	UT_ASSERT_EQ(ut_seen_key.cluster_epoch, UT_CLUSTER_EPOCH);
	UT_ASSERT_EQ(ut_seen_key.local_xid, UT_RAW_XID);
	UT_ASSERT_EQ(ut_seen_key._reserved, 0);
	UT_ASSERT_EQ(ut_seen_key._reserved2, 0);
}

static void
ut_assert_no_fallback(void)
{
	UT_ASSERT_EQ(ut_calls.overlay, 0);
	UT_ASSERT_EQ(ut_calls.memo_install, 0);
	UT_ASSERT_EQ(ut_calls.wire, 0);
	UT_ASSERT_EQ(ut_calls.clog, 0);
	UT_ASSERT_EQ(ut_calls.durable, 0);
}

static void
ut_run_memo_hit(ClusterTTStatus status, SCN memo_scn)
{
	ClusterUndoTTSlotRef ref = ut_exact_peer_ref();
	ClusterVisResolve out;

	ut_reset(status, memo_scn);
	memset(&out, 0xA5, sizeof(out));

	UT_ASSERT(!cluster_vis_resolve_in_flight());
	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT(!cluster_vis_resolve_in_flight());

	UT_ASSERT_EQ(ut_calls.peer_stamp, 1);
	UT_ASSERT_EQ(ut_stamped_node, UT_PEER_NODE);
	UT_ASSERT_EQ(ut_stamped_kind, CLUSTER_TOUCH_VISIBILITY);
	UT_ASSERT_EQ(ut_calls.resolve_note, 1);
	UT_ASSERT_EQ(ut_calls.memo_probe, 1);
	UT_ASSERT(ut_memo_saw_resolve_scope);
	ut_assert_exact_key();

	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
	UT_ASSERT_EQ(out.status, status);
	UT_ASSERT_EQ(out.commit_scn, memo_scn);
	UT_ASSERT(!out.commit_scn_is_bound);
	UT_ASSERT(memcmp(&out.ref, &ref, sizeof(ref)) == 0);
	ut_assert_no_fallback();
}

UT_TEST(test_peer_exact_memo_hit_propagates_committed)
{
	ut_run_memo_hit(CLUSTER_TT_STATUS_COMMITTED, UT_COMMIT_SCN);
}

UT_TEST(test_peer_exact_memo_hit_propagates_aborted)
{
	ut_run_memo_hit(CLUSTER_TT_STATUS_ABORTED, InvalidScn);
}

/*
 * The production memo accepts terminal values only.  This synthetic hit pins
 * the resolver's UNKNOWN propagation and, critically, proves that disabling
 * runtime visibility prevents UNKNOWN from re-entering the fresh-ref wire leg.
 */
UT_TEST(test_peer_exact_synthetic_unknown_hit_stays_failclosed_without_wire)
{
	ut_run_memo_hit(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
}

/*
 * Formal 4x1x3 at 0c507acf first failed on native seed xid 798: a peer
 * acquired a still-bound (fresh) ITL ref, skipped the recycled-ref-only
 * native-prehistory gate, then missed TT authority that cannot exist for an
 * enabled=off seed transaction.  Verified prehistory is the local terminal
 * authority for every provably native xid regardless of ref freshness.
 */
UT_TEST(test_peer_fresh_native_ref_uses_covered_prehistory_before_overlay)
{
	ClusterUndoTTSlotRef ref = ut_exact_peer_ref();
	ClusterVisResolve out;

	ref.local_xid = UT_NATIVE_XID;
	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	ut_memo_hit = false;
	ut_native_prehistory_armed = true;
	cluster_crossnode_runtime_visibility = true;
	memset(&out, 0xA5, sizeof(out));

	cluster_visibility_resolve_from_ref_scn(UT_NATIVE_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);

	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ(out.commit_scn, (SCN)1);
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_calls.peer_stamp, 1);
	UT_ASSERT(ut_calls.prehistory_probe >= 2);
	UT_ASSERT_EQ(ut_calls.prehistory_lock, 1);
	UT_ASSERT_EQ(ut_calls.prehistory_unlock, 1);
	UT_ASSERT_EQ(ut_calls.prehistory_status, 1);
	UT_ASSERT_EQ(ut_calls.prehistory_note, 1);
	UT_ASSERT_EQ(ut_calls.truncation_lock, 1);
	UT_ASSERT_EQ(ut_calls.truncation_unlock, 1);
	UT_ASSERT_EQ(ut_calls.overlay, 0);
	UT_ASSERT_EQ(ut_calls.wire, 0);
}

static void
ut_run_freshref_terminal_memo(ClusterUndoVerdictKind kind, ClusterTTStatus expected_status,
							  SCN verdict_scn)
{
	ClusterUndoTTSlotRef ref = ut_exact_peer_ref();
	ClusterVisResolve out;
	int first_pair_resolve;

	ref.has_cached_status = true;
	ref.cached_commit_scn = UT_COMMIT_SCN;
	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	ut_memo_hit = false;
	ut_pair_verdict.kind = kind;
	ut_pair_verdict.commit_scn = verdict_scn;
	cluster_crossnode_runtime_visibility = true;

	memset(&out, 0xA5, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
	UT_ASSERT_EQ(out.status, expected_status);
	UT_ASSERT_EQ(out.commit_scn, verdict_scn);
	UT_ASSERT(!out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_calls.memo_install, 1);
	UT_ASSERT_EQ(ut_installed_status, expected_status);
	UT_ASSERT_EQ(ut_installed_scn, verdict_scn);
	ut_assert_exact_key();
	UT_ASSERT_EQ(memcmp(&ut_installed_key, &ut_seen_key, sizeof(ut_installed_key)), 0);
	first_pair_resolve = ut_calls.pair_resolve;
	UT_ASSERT_EQ(first_pair_resolve, 1);

	memset(&out, 0xA5, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
	UT_ASSERT_EQ(out.status, expected_status);
	UT_ASSERT_EQ(out.commit_scn, verdict_scn);
	UT_ASSERT_EQ(ut_calls.pair_resolve, first_pair_resolve);
	UT_ASSERT_EQ(ut_calls.memo_install, 1);
	UT_ASSERT_EQ(ut_calls.memo_probe, 2);
}

UT_TEST(test_freshref_committed_exact_installs_then_hits_terminal_memo)
{
	ut_run_freshref_terminal_memo(CLUSTER_UNDO_VERDICT_COMMITTED_EXACT, CLUSTER_TT_STATUS_COMMITTED,
								  UT_COMMIT_SCN);
}

/*
 * A pair-eligible fresh ref must enter the frozen ordinary exact-slot -> C1b
 * resolver.  The older slotless overlay-miss pull can only return a
 * snapshot-relative bound and must not shadow that exact path.
 */
UT_TEST(test_pair_eligible_freshref_bypasses_slotless_bound)
{
	ClusterUndoTTSlotRef ref = ut_exact_peer_ref();
	ClusterVisResolve out;

	ref.has_cached_status = true;
	ref.cached_commit_scn = UT_COMMIT_SCN;
	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	ut_memo_hit = false;
	ut_slotless_bound_armed = true;
	ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_COMMITTED_EXACT;
	ut_pair_verdict.commit_scn = UT_COMMIT_SCN;
	cluster_crossnode_runtime_visibility = true;
	cluster_crossnode_write_write = true;
	memset(&out, 0xA5, sizeof(out));

	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ(out.commit_scn, UT_COMMIT_SCN);
	UT_ASSERT(!out.commit_scn_is_bound);
	UT_ASSERT_EQ(ut_calls.pair_resolve, 1);
	UT_ASSERT_EQ(ut_calls.memo_install, 1);
}

UT_TEST(test_freshref_aborted_installs_then_hits_terminal_memo)
{
	ut_run_freshref_terminal_memo(CLUSTER_UNDO_VERDICT_ABORTED, CLUSTER_TT_STATUS_ABORTED,
								  InvalidScn);
}

UT_TEST(test_freshref_nonexact_verdicts_never_enter_terminal_memo)
{
	static const struct {
		ClusterUndoVerdictKind kind;
		SCN scn;
		ClusterTTStatus status;
		bool bound;
	} cases[] = {
		{ CLUSTER_UNDO_VERDICT_COMMITTED_BOUND, UT_COMMIT_SCN, CLUSTER_TT_STATUS_COMMITTED, true },
		{ CLUSTER_UNDO_VERDICT_IN_PROGRESS, InvalidScn, CLUSTER_TT_STATUS_IN_PROGRESS, false },
		{ CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED, InvalidScn, CLUSTER_TT_STATUS_UNKNOWN, false }
	};
	uint32 i;

	for (i = 0; i < lengthof(cases); i++) {
		ClusterUndoTTSlotRef ref = ut_exact_peer_ref();
		ClusterVisResolve out;

		ref.has_cached_status = true;
		ref.cached_commit_scn = UT_COMMIT_SCN;
		ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
		ut_memo_hit = false;
		ut_pair_verdict.kind = cases[i].kind;
		ut_pair_verdict.commit_scn = cases[i].scn;
		cluster_crossnode_runtime_visibility = true;
		memset(&out, 0xA5, sizeof(out));

		cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
		UT_ASSERT_EQ(out.status, cases[i].status);
		UT_ASSERT_EQ(out.commit_scn_is_bound, cases[i].bound);
		UT_ASSERT_EQ(ut_calls.memo_install, 0);
		UT_ASSERT(!ut_memo_hit);
	}
}

static void
ut_bound_setup(void)
{
	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	ut_memo_hit = false;
	ut_bound_fixture = true;
	ut_bound_ref = ut_exact_peer_ref();
	ut_bound_ref.has_cached_status = true;
	ut_bound_ref.cached_commit_scn = UT_COMMIT_SCN;
	ut_bound_read_scn = UT_READ_SCN;
	memset(&ut_bound_proc, 0, sizeof(ut_bound_proc));
	ut_bound_proc.lxid = 42;
	MyProc = &ut_bound_proc;
	cluster_page_scn_shortcut = true;
	cluster_crossnode_runtime_visibility = true;
	ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_COMMITTED_BOUND;
	ut_pair_verdict.commit_scn = UT_COMMIT_SCN;
}

static ClusterVisResolve
ut_bound_classify(void)
{
	ClusterVisResolve out;

	memset(&out, 0xA5, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(ut_bound_ref.local_xid, &ut_bound_ref, UT_ANCHOR_LSN,
											ut_bound_read_scn, &out);
	return out;
}

UT_TEST(test_same_snapshot_bound_reuses_real_resolver_without_exact_memo)
{
	int i;

	ut_bound_setup();
	for (i = 0; i < 100; i++) {
		ClusterVisResolve out = ut_bound_classify();

		UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
		UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
		UT_ASSERT_EQ(out.commit_scn, UT_COMMIT_SCN);
		UT_ASSERT(out.commit_scn_is_bound);
	}
	UT_ASSERT_EQ(ut_calls.pair_resolve, 1);
	UT_ASSERT_EQ(ut_calls.memo_install, 0);
	UT_ASSERT_EQ(ut_calls.peer_stamp, 100);
}

UT_TEST(test_snapshot_bound_rejects_changed_context)
{
	int which;

	for (which = 0; which < 11; which++) {
		ut_bound_setup();
		(void)ut_bound_classify();
		switch (which) {
		case 0:
			ut_bound_read_scn++;
			break;
		case 1:
			ut_bound_read_scn--;
			break;
		case 2:
			ut_bound_proc.lxid++;
			break;
		case 3:
			ut_current_epoch++;
			ut_bound_ref.cluster_epoch++;
			break;
		case 4:
			ut_bound_ref.undo_segment_id++;
			break;
		case 5:
			ut_bound_ref.tt_slot_id++;
			break;
		case 6:
			ut_bound_ref.cached_commit_scn++;
			break;
		case 7:
			ut_bound_ref.local_xid++;
			break;
		case 8:
			cluster_page_scn_shortcut = false;
			break;
		case 9:
			cluster_vis_resolve_abort_reset();
			break;
		case 10:
			MyProc = NULL;
			break;
		}
		(void)ut_bound_classify();
		UT_ASSERT_EQ(ut_calls.pair_resolve, 2);
		UT_ASSERT_EQ(ut_calls.memo_install, 0);
	}
}

UT_TEST(test_snapshot_bound_never_installs_inadmissible_or_nonterminal_proof)
{
	int which;

	for (which = 0; which < 8; which++) {
		ut_bound_setup();
		switch (which) {
		case 0:
			ut_bound_read_scn = InvalidScn;
			break;
		case 1:
			ut_pair_verdict.commit_scn = InvalidScn;
			break;
		case 2:
			ut_pair_verdict.commit_scn = UT_READ_SCN + 1;
			break;
		case 3:
			ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_IN_PROGRESS;
			break;
		case 4:
			ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
			break;
		case 5:
			ut_bound_epoch_drift = true;
			break;
		case 6:
			ut_bound_proc.lxid = InvalidLocalTransactionId;
			break;
		case 7:
			cluster_page_scn_shortcut = false;
			break;
		}
		(void)ut_bound_classify();
		(void)ut_bound_classify();
		UT_ASSERT_EQ(ut_calls.pair_resolve, 2);
		UT_ASSERT_EQ(ut_calls.memo_install, 0);
	}
}

UT_TEST(test_provisional_overlay_cannot_hide_origin_terminal)
{
	static const ClusterTTStatus provisional[]
		= { CLUSTER_TT_STATUS_IN_PROGRESS, CLUSTER_TT_STATUS_SUBCOMMITTED };
	uint32 i;

	for (i = 0; i < lengthof(provisional); i++) {
		ClusterUndoTTSlotRef ref = ut_exact_peer_ref();
		ClusterVisResolve out;

		ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
		ut_memo_hit = false;
		ut_overlay_hit = true;
		ut_overlay_status = provisional[i];
		ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_COMMITTED_EXACT;
		ut_origin_verdict.commit_scn = UT_COMMIT_SCN;
		cluster_crossnode_runtime_visibility = true;
		cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
		UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
		UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
		UT_ASSERT_EQ(out.commit_scn, UT_COMMIT_SCN);
		UT_ASSERT_EQ(ut_origin_asks, 1);
		UT_ASSERT_EQ(ut_calls.clog, 0);
		UT_ASSERT_EQ(ut_installed_status, CLUSTER_TT_STATUS_COMMITTED);
		UT_ASSERT_EQ(ut_evidence_metrics[CLUSTER_VIS_METRIC_OVERLAY_LIVE], 1);
		UT_ASSERT_EQ(ut_evidence_metrics[CLUSTER_VIS_METRIC_ORIGIN_ASK], 1);
		UT_ASSERT_EQ(ut_evidence_metrics[CLUSTER_VIS_METRIC_ORIGIN_TERMINAL], 1);
	}
}

UT_TEST(test_hint_miss_uses_existing_origin_and_accepts_only_proven_live)
{
	static const ClusterUndoVerdictKind outcomes[]
		= { CLUSTER_UNDO_VERDICT_COMMITTED_EXACT, CLUSTER_UNDO_VERDICT_ABORTED,
			CLUSTER_UNDO_VERDICT_IN_PROGRESS, CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED };
	static const ClusterTTStatus statuses[]
		= { CLUSTER_TT_STATUS_COMMITTED, CLUSTER_TT_STATUS_ABORTED, CLUSTER_TT_STATUS_IN_PROGRESS,
			CLUSTER_TT_STATUS_UNKNOWN };
	uint32 i;

	for (i = 0; i < lengthof(outcomes); i++) {
		ClusterUndoTTSlotRef ref = ut_exact_peer_ref();
		ClusterVisResolve out;

		ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
		ut_memo_hit = false;
		ut_origin_verdict.kind = outcomes[i];
		ut_origin_verdict.commit_scn = i == 0 ? UT_COMMIT_SCN : InvalidScn;
		cluster_crossnode_runtime_visibility = true;
		cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
		UT_ASSERT_EQ(out.status, statuses[i]);
		UT_ASSERT_EQ(ut_origin_asks, 1);
		UT_ASSERT_EQ(ut_calls.clog, 0);
		UT_ASSERT_EQ(ut_calls.memo_install, i < 2 ? 1 : 0);
	}
}

UT_TEST(test_stale_live_hint_without_origin_proof_stays_unknown)
{
	ClusterUndoTTSlotRef ref = ut_exact_peer_ref();
	ClusterVisResolve out;

	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	ut_memo_hit = false;
	ut_overlay_hit = true;
	ut_overlay_status = CLUSTER_TT_STATUS_IN_PROGRESS;
	cluster_crossnode_runtime_visibility = true;
	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_UNKNOWN);
	UT_ASSERT_EQ(ut_origin_asks, 1);
	UT_ASSERT_EQ(ut_calls.memo_install, 0);
	UT_ASSERT_EQ(ut_calls.clog, 0);
}

UT_TEST(test_recycled_data_ref_uses_derived_origin_not_current_slot_owner)
{
	uint32 leg;

	/* Exact commit, retention bound, abort, and no durable proof.  These
	 * drive the same product resolver used by all three visibility exits. */
	for (leg = 0; leg < 8; leg++) {
		uint32 outcome = leg % 4;
		ClusterUndoTTSlotRef ref = ut_exact_peer_ref();
		ClusterVisResolve out;

		ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
		ref.local_xid++;
		ref.origin_node_id = leg < 4 ? UT_PEER_NODE + 1 : UT_SELF_NODE;
		ut_recycled_foreign = leg >= 4;
		ut_memo_hit = false;
		ut_recycled_proven = outcome < 3;
		ut_recycled_committed = outcome < 2;
		ut_recycled_bound = outcome == 1;
		cluster_crossnode_runtime_visibility = true;
		cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
		UT_ASSERT_EQ(ut_recycled_asks, 1);
		UT_ASSERT_EQ(ut_calls.clog, 0);
		UT_ASSERT_EQ(ut_calls.memo_install, 0);
		UT_ASSERT_EQ(out.evidence, outcome < 3 ? CLUSTER_VIS_EVIDENCE_REMOTE
											   : CLUSTER_VIS_EVIDENCE_STALE_OR_AMBIGUOUS);
		UT_ASSERT_EQ(out.status, outcome < 2	? CLUSTER_TT_STATUS_COMMITTED
								 : outcome == 2 ? CLUSTER_TT_STATUS_ABORTED
												: CLUSTER_TT_STATUS_UNKNOWN);
		UT_ASSERT_EQ(out.commit_scn_is_bound, outcome == 1);
		UT_ASSERT_EQ(ut_evidence_metrics[CLUSTER_VIS_METRIC_RECYCLED_TERMINAL],
					 outcome < 3 ? 1 : 0);
		UT_ASSERT_EQ(ut_evidence_metrics[CLUSTER_VIS_METRIC_RECYCLED_UNPROVABLE],
					 outcome == 3 ? 1 : 0);
	}
}

static void
ut_hint_reset(void)
{
	static ClusterTTStatusHintState counters;
	Size bytes = offsetof(ClusterTTStatusHintOutboundRing, slots)
				 + 2 * sizeof(ClusterTTStatusHintOutboundEntry);

	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	memset(&counters, 0, sizeof(counters));
	ClusterTTHintCounters = &counters;
	ClusterTTHintOutbound = calloc(1, bytes);
	ClusterTTHintOutbound->capacity = 2;
	ClusterMultiXactHintOutbound = NULL;
	ut_hint_installs = ut_hint_wakes = ut_hint_sends = 0;
	ut_hint_install_succeeds = false;
	ut_hint_admission = CLUSTER_SEMANTIC_ADMISSION_OK;
	memset(&ut_hint_install_key, 0, sizeof(ut_hint_install_key));
	ut_hint_install_status = CLUSTER_TT_STATUS_UNKNOWN;
	ut_hint_install_scn = InvalidScn;
}

UT_TEST(test_real_hint_full_and_fanout_keep_loss_observable_without_retry)
{
	ClusterTTStatusKey key;

	ut_hint_reset();
	memset(&key, 0, sizeof(key));
	key.origin_node_id = UT_SELF_NODE;
	key.cluster_epoch = UT_CLUSTER_EPOCH;
	key.local_xid = UT_RAW_XID;
	cluster_tt_status_hint_emit_raw(&key, CLUSTER_TT_STATUS_COMMITTED, UT_COMMIT_SCN);
	cluster_tt_status_hint_emit_raw(&key, CLUSTER_TT_STATUS_COMMITTED, UT_COMMIT_SCN);
	UT_ASSERT_EQ(cluster_tt_status_hint_get_emit_count(), 1);
	UT_ASSERT_EQ(cluster_tt_status_hint_get_drop_invalid_count(), 1);
	UT_ASSERT_EQ(ut_evidence_metrics[CLUSTER_VIS_METRIC_HINT_FULL], 1);
	cluster_tt_status_hint_drain_outbound_raw();
	UT_ASSERT_EQ(ut_hint_sends, 1);
	UT_ASSERT_EQ(ut_evidence_metrics[CLUSTER_VIS_METRIC_HINT_SEND_FAILED], 2);
	cluster_tt_status_hint_drain_outbound_raw();
	UT_ASSERT_EQ(ut_hint_sends, 1);
	free(ClusterTTHintOutbound);
	ClusterTTHintOutbound = NULL;
}

/* The TT install owner publishes and wakes. This resolver fixture replaces
 * that owner, so the real hint receiver must delegate without a second wake.
 * test_cluster_r4_d10_tt_source exercises terminal publication and waking. */
UT_TEST(test_real_hint_receiver_delegates_exact_install_without_duplicate_wake)
{
	ClusterTTStatusHintMsgV2 msg;
	ClusterICEnvelope env;

	ut_hint_reset();
	memset(&msg, 0, sizeof(msg));
	memset(&env, 0, sizeof(env));
	msg.msg_version = CLUSTER_TT_STATUS_HINT_V2;
	msg.status = CLUSTER_TT_STATUS_COMMITTED;
	msg.key.origin_node_id = UT_PEER_NODE;
	msg.key.undo_segment_id = 7;
	msg.key.tt_slot_id = 11;
	msg.key.cluster_epoch = UT_CLUSTER_EPOCH;
	msg.key.local_xid = UT_RAW_XID;
	msg.commit_scn = UT_COMMIT_SCN;
	env.source_node_id = UT_PEER_NODE;
	env.payload_length = sizeof(msg);
	cluster_tt_status_hint_handle_envelope_raw(&env, &msg);
	UT_ASSERT_EQ(ut_hint_installs, 1);
	UT_ASSERT_EQ(ut_hint_wakes, 0);
	UT_ASSERT_EQ(cluster_tt_status_hint_get_install_count(), 0);
	ut_hint_install_succeeds = true;
	cluster_tt_status_hint_handle_envelope_raw(&env, &msg);
	UT_ASSERT_EQ(ut_hint_installs, 2);
	UT_ASSERT_EQ(memcmp(&ut_hint_install_key, &msg.key, sizeof(msg.key)), 0);
	UT_ASSERT_EQ(ut_hint_install_status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ(ut_hint_install_scn, UT_COMMIT_SCN);
	UT_ASSERT_EQ(ut_hint_wakes, 0);
	UT_ASSERT_EQ(cluster_tt_status_hint_get_install_count(), 1);
	ut_hint_admission = CLUSTER_SEMANTIC_ADMISSION_CLOSED;
	cluster_tt_status_hint_handle_envelope_raw(&env, &msg);
	UT_ASSERT_EQ(ut_hint_installs, 3);
	UT_ASSERT_EQ(ut_hint_wakes, 0);
	UT_ASSERT_EQ(cluster_tt_status_hint_get_install_count(), 1);
	ut_hint_admission = CLUSTER_SEMANTIC_ADMISSION_OK;
	msg.key.cluster_epoch++;
	cluster_tt_status_hint_handle_envelope_raw(&env, &msg);
	UT_ASSERT_EQ(ut_hint_installs, 3);
	UT_ASSERT_EQ(ut_hint_wakes, 0);
	UT_ASSERT_EQ(cluster_tt_status_hint_get_install_count(), 1);
	UT_ASSERT_EQ(ut_evidence_metrics[CLUSTER_VIS_METRIC_HINT_STALE], 1);
	msg.key.cluster_epoch--;
	msg.key._reserved = 1;
	cluster_tt_status_hint_handle_envelope_raw(&env, &msg);
	UT_ASSERT_EQ(ut_hint_installs, 3);
	UT_ASSERT_EQ(ut_hint_wakes, 0);
	UT_ASSERT_EQ(cluster_tt_status_hint_get_install_count(), 1);
	UT_ASSERT_EQ(ut_evidence_metrics[CLUSTER_VIS_METRIC_HINT_INVALID], 1);
	msg.key._reserved = 0;
	msg.status = CLUSTER_TT_STATUS_ABORTED;
	msg.commit_scn = InvalidScn;
	cluster_tt_status_hint_handle_envelope_raw(&env, &msg);
	UT_ASSERT_EQ(ut_hint_installs, 4);
	UT_ASSERT_EQ(memcmp(&ut_hint_install_key, &msg.key, sizeof(msg.key)), 0);
	UT_ASSERT_EQ(ut_hint_install_status, CLUSTER_TT_STATUS_ABORTED);
	UT_ASSERT_EQ(ut_hint_install_scn, InvalidScn);
	UT_ASSERT_EQ(ut_hint_wakes, 0);
	UT_ASSERT_EQ(cluster_tt_status_hint_get_install_count(), 2);
	free(ClusterTTHintOutbound);
	ClusterTTHintOutbound = NULL;
}

/* Real FULL consumer and real legacy resolver, with only the exact origin
 * service substituted. A complete DATA locator must reach that service;
 * a reduced-key miss must not prevent it, for either origin or tuple side. */
static void
ut_full_scratch_case_with_role(bool deleting, bool local_origin, int scenario, int replacement_role)
{
	HeapTupleData tuple = { 0 };
	SnapshotData snapshot = { 0 };
	ClusterR4HotScratchTestContext context = { 0 };
	ClusterR4ScratchTrace trace = { 0 };
	HeapTupleHeader header;
	ClusterItlSlotData *slot;
	PageHeader page_header;
	PGAlignedBlock before;
	volatile bool caught = false;
	volatile bool visible = false;

	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	ut_exit_fixture = true;
	ut_full_scratch_fixture = true;
	ut_full_scratch_scenario = scenario;
	ut_exit_exact_proof = scenario != 4;
	ut_exit_ref = ut_exact_peer_ref();
	ut_exit_ref.origin_node_id = local_origin ? UT_SELF_NODE : UT_PEER_NODE;
	ut_exit_ref.cluster_epoch = 0;
	ut_memo_hit = false;
	cluster_crossnode_runtime_visibility = true;
	memset(ut_visibility_page.data, 0, BLCKSZ);
	page_header = (PageHeader)ut_visibility_page.data;
	page_header->pd_flags = PD_HAS_ITL;
	page_header->pd_lower = SizeOfPageHeaderData;
	page_header->pd_upper = 1024;
	page_header->pd_special = BLCKSZ - CLUSTER_ITL_SPECIAL_SIZE;
	page_header->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	PageSetLSN(ut_visibility_page.data, UT_ANCHOR_LSN);
	slot = ClusterPageGetItlSlots(ut_visibility_page.data);
	slot->flags = ITL_FLAG_ACTIVE;
	slot->xid = UT_RAW_XID;
	slot->wrap = 7;
	slot->undo_segment_head.raw[0] = UINT64_C(0x1234010203040506);
	slot->undo_segment_head.raw[1] = UINT64_C(0x0708090a0b0c0d0e);
	if (scenario >= 12) {
		slot->flags = ITL_FLAG_COMMITTED;
		slot->commit_scn = UT_COMMIT_SCN;
		ut_exit_ref.has_cached_status = true;
		ut_exit_ref.cached_commit_scn = UT_COMMIT_SCN;
		ut_exit_ref.cluster_epoch = UT_CLUSTER_EPOCH;
		ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_COMMITTED_EXACT;
		ut_pair_verdict.commit_scn = UT_COMMIT_SCN;
		if (scenario == 13 || scenario == 21 || scenario == 24)
			ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
		if (scenario == 14)
			ut_pair_verdict.commit_scn++;
		if (scenario == 15)
			ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_ABORTED;
		if (scenario == 16)
			ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_COMMITTED_BOUND;
		if (scenario == 17)
			ut_exit_ref.has_cached_status = false;
		if (scenario == 18)
			ut_exit_ref.cached_commit_scn = InvalidScn;
		if (scenario == 22) {
			slot->commit_scn = UT_READ_SCN + 1;
			ut_exit_ref.cached_commit_scn = UT_READ_SCN + 1;
			ut_pair_verdict.commit_scn = UT_READ_SCN + 1;
		}
		if (scenario == 23)
			ut_exit_ref.cluster_epoch = ut_current_epoch = 0;
		if (scenario == 24)
			slot->flags = ITL_FLAG_ACTIVE; /* precommit stamp is not terminal */
		if (scenario == 25 || scenario == 26) {
			ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_COMMITTED_BOUND;
			ut_pair_verdict.commit_scn = scenario == 25 ? UT_READ_SCN + 1 : UT_COMMIT_SCN;
		}
	}
	if (scenario == 9)
		slot->flags = ITL_FLAG_LOCK_ONLY_ACTIVE;
	if (scenario == 10)
		ut_exit_ref.local_xid++;
	if (scenario == 11)
		ut_exit_ref.tt_slot_id = 0;
	if (scenario >= 30) {
		ut_history_origin = local_origin ? UT_SELF_NODE : UT_PEER_NODE;
		ut_exit_ref.origin_node_id = local_origin ? UT_PEER_NODE : UT_SELF_NODE;
		ut_exit_ref.local_xid = UT_RAW_XID + 4;
		slot->xid = ut_exit_ref.local_xid;
		ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_COMMITTED_EXACT;
		ut_origin_verdict.commit_scn = UT_COMMIT_SCN;
		if (scenario == 31)
			ut_origin_verdict.commit_scn = UT_READ_SCN + 1;
		if (scenario == 32)
			ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_ABORTED;
		if (scenario == 33 || scenario == 34 || scenario == 47)
			ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_COMMITTED_BOUND;
		if (scenario == 34)
			ut_origin_verdict.commit_scn = UT_READ_SCN + 1;
		if (scenario == 35)
			ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
		if (scenario == 36)
			ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_IN_PROGRESS;
		if (scenario == 37 || scenario == 47)
			ut_origin_verdict.commit_scn = InvalidScn;
		if (scenario == 41)
			ut_exit_ref.cluster_epoch--;
		if (scenario == 43)
			ut_exit_ref.tt_slot_id = 0;
		if (scenario == 44)
			slot->flags = ITL_FLAG_LOCK_ONLY_COMMITTED;
		if (scenario == 45)
			slot->xid++;
		if (scenario == 46)
			ut_exit_ref.cluster_epoch = ut_current_epoch = 0;
		if (scenario == 48)
			ut_current_epoch = UINT64_C(1) << 32;
		if (replacement_role >= 0)
			slot->flags = (uint8)replacement_role;
	}
	header = (HeapTupleHeader)(ut_visibility_page.data + 1024);
	header->t_hoff = SizeofHeapTupleHeader;
	header->t_itl_slot_idx = 0;
	header->t_infomask = deleting ? HEAP_XMIN_FROZEN : HEAP_XMAX_INVALID;
	HeapTupleHeaderSetXmin(header, UT_RAW_XID);
	HeapTupleHeaderSetXmax(header, deleting ? UT_RAW_XID : InvalidTransactionId);
	ItemPointerSet(&tuple.t_self, 0, 1);
	header->t_ctid = tuple.t_self;
	tuple.t_data = header;
	tuple.t_len = SizeofHeapTupleHeader;
	tuple.t_tableOid = FirstNormalObjectId;
	snapshot.snapshot_type = SNAPSHOT_MVCC;
	snapshot.cluster_source = SNAPSHOT_SOURCE_CLUSTER;
	snapshot.read_epoch = UT_CLUSTER_EPOCH;
	snapshot.read_scn = UT_READ_SCN;
	context.scratch_page = ut_visibility_page.data;
	context.already_full = true;
	context.read_scn = snapshot.read_scn;
	context.logical_root = tuple.t_self;
	context.tag.blockNum = 0;
	context.visibility_trace = &trace;
	memcpy(before.data, ut_visibility_page.data, BLCKSZ);
	ut_error_armed = true;
	PG_TRY();
	{
		visible = HeapTupleSatisfiesMVCCScratch(&tuple, &snapshot, &context);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	ut_error_armed = false;
	if (scenario >= 30) {
		bool invalid_role
			= replacement_role == ITL_FLAG_FREE || replacement_role > ITL_FLAG_LOCK_ONLY_ABORTED;
		bool expected_error = invalid_role || (scenario >= 34 && scenario != 44 && scenario != 46);
		bool expected_call = !invalid_role
							 && (scenario < 39 || scenario == 40 || scenario == 44 || scenario == 46
								 || scenario == 47);

		UT_ASSERT_EQ(caught, expected_error);
		if (!caught)
			UT_ASSERT_EQ(visible, scenario == 31 || scenario == 32 ? deleting : !deleting);
		UT_ASSERT_EQ(ut_origin_asks, expected_call ? 1 : 0);
		UT_ASSERT_EQ(ut_calls.exact_resolve, 0);
		UT_ASSERT_EQ(ut_calls.pair_resolve, 0);
	} else if (scenario >= 12) {
		bool expected_error
			= (scenario >= 13 && scenario <= 20 && scenario != 16) || scenario == 25;
		bool expected_exact = scenario == 13 || scenario == 17 || scenario == 18 || scenario == 21
							  || scenario == 24;

		UT_ASSERT_EQ(caught, expected_error);
		if (!caught)
			UT_ASSERT_EQ(visible,
						 scenario == 12 || scenario == 16 || scenario == 23 || scenario == 26
							 ? !deleting
							 : deleting);
		UT_ASSERT_EQ(ut_calls.exact_resolve, expected_exact ? 1 : 0);
		UT_ASSERT_EQ(ut_calls.pair_resolve, scenario == 17 || scenario == 18 ? 0 : 1);
	} else {
		UT_ASSERT_EQ(caught, scenario >= 4);
		if (!caught)
			UT_ASSERT_EQ(visible, scenario == 0 ? !deleting : deleting);
		UT_ASSERT_EQ(ut_calls.exact_resolve, scenario < 8 ? 1 : 0);
	}
	UT_ASSERT(!cluster_vis_resolve_in_flight());
	UT_ASSERT(PG_exception_stack == NULL);
	UT_ASSERT_EQ(ut_calls.clog, 0);
	UT_ASSERT_EQ(ut_native_calls, 0);
	UT_ASSERT_EQ(ut_hint_mutations, 0);
	UT_ASSERT_EQ(memcmp(before.data, ut_visibility_page.data, BLCKSZ), 0);
	if (!caught) {
		const ClusterR4ScratchObservation *entry = &trace.items[0];
		const ClusterR4ScratchVerdict *verdict = deleting ? &entry->deleter : &entry->creator;

		UT_ASSERT_EQ(trace.total, 1);
		UT_ASSERT(entry->complete);
		UT_ASSERT_EQ(entry->visible, visible);
		UT_ASSERT_EQ(entry->offset, 1);
		UT_ASSERT_EQ(entry->xmin, UT_RAW_XID);
		UT_ASSERT_EQ(entry->xmax, deleting ? UT_RAW_XID : InvalidTransactionId);
		UT_ASSERT(verdict->sampled);
		UT_ASSERT_EQ(verdict->evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
		UT_ASSERT_EQ(deleting ? entry->creator.sampled : entry->deleter.sampled, false);
		if (scenario == 0 || scenario == 12 || scenario == 30) {
			UT_ASSERT_EQ(verdict->status, CLUSTER_TT_STATUS_COMMITTED);
			UT_ASSERT_EQ(verdict->commit_scn, UT_COMMIT_SCN);
			UT_ASSERT(!verdict->is_bound);
		} else if (scenario == 3 || scenario == 22 || scenario == 31) {
			UT_ASSERT_EQ(verdict->status, CLUSTER_TT_STATUS_COMMITTED);
			UT_ASSERT_EQ(verdict->commit_scn, UT_READ_SCN + 1);
		} else if (scenario == 1 || scenario == 32) {
			UT_ASSERT_EQ(verdict->status, CLUSTER_TT_STATUS_ABORTED);
		} else if (scenario == 16 || scenario == 26 || scenario == 33) {
			UT_ASSERT(verdict->is_bound);
			UT_ASSERT_EQ(verdict->commit_scn, UT_COMMIT_SCN);
		}
	}
}

static void
ut_full_scratch_exact_case(bool deleting, bool local_origin, int scenario)
{
	ut_full_scratch_case_with_role(deleting, local_origin, scenario, -1);
}

UT_TEST(test_full_scratch_remote_xmax_retains_exact_data_locator)
{
	ut_full_scratch_exact_case(true, false, 0);
}
UT_TEST(test_full_scratch_remote_xmin_retains_exact_data_locator)
{
	ut_full_scratch_exact_case(false, false, 0);
}
UT_TEST(test_full_scratch_local_xmax_uses_exact_origin_not_native_clog)
{
	ut_full_scratch_exact_case(true, true, 0);
}
UT_TEST(test_full_scratch_local_xmin_uses_exact_origin_not_native_clog)
{
	ut_full_scratch_exact_case(false, true, 0);
}

UT_TEST(test_full_scratch_exact_status_and_scn_polarity_both_origins)
{
	int scenario;
	int origin;
	int deleting;

	for (scenario = 1; scenario <= 3; scenario++)
		for (origin = 0; origin < 2; origin++)
			for (deleting = 0; deleting < 2; deleting++)
				ut_full_scratch_exact_case(deleting, origin, scenario);
}

UT_TEST(test_full_scratch_unknown_prepared_bad_scn_and_locator_stay_protective)
{
	int scenario;
	int origin;
	int deleting;

	for (scenario = 4; scenario <= 11; scenario++) {
		if (scenario == 7)
			continue; /* the owned-error cleanup leg is tested separately */
		for (origin = 0; origin < 2; origin++)
			for (deleting = 0; deleting < 2; deleting++)
				ut_full_scratch_exact_case(deleting, origin, scenario);
	}
}

UT_TEST(test_full_scratch_local_exact_error_releases_resolution_scope)
{
	ut_full_scratch_exact_case(false, true, 7);
	ut_full_scratch_exact_case(true, true, 0);
}

UT_TEST(test_full_scratch_local_reused_tt_retained_xmin)
{
	ut_full_scratch_exact_case(false, true, 12);
}

UT_TEST(test_full_scratch_local_reused_tt_retained_xmax)
{
	ut_full_scratch_exact_case(true, true, 12);
}

UT_TEST(test_full_scratch_retained_scn_both_origins_and_tuple_sides)
{
	for (int origin = 0; origin < 2; origin++)
		for (int deleting = 0; deleting < 2; deleting++) {
			ut_full_scratch_exact_case(deleting, origin, 12);
			ut_full_scratch_exact_case(deleting, origin, 22);
			ut_full_scratch_exact_case(deleting, origin, 23);
		}
}

UT_TEST(test_full_scratch_retained_unknown_malformed_missing_and_epoch_change)
{
	for (int scenario = 13; scenario <= 19; scenario++)
		for (int deleting = 0; deleting < 2; deleting++)
			ut_full_scratch_exact_case(deleting, true, scenario);
}

UT_TEST(test_full_scratch_retained_pair_error_unwinds_then_exact_live_works)
{
	ut_full_scratch_exact_case(false, true, 20);
	for (int deleting = 0; deleting < 2; deleting++) {
		ut_full_scratch_exact_case(deleting, true, 21);
		ut_full_scratch_exact_case(deleting, true, 24);
	}
}

UT_TEST(test_full_scratch_recycled_creator_uses_original_origin_terminal_proof)
{
	ut_full_scratch_exact_case(false, false, 30);
	ut_full_scratch_exact_case(false, true, 30);
}

UT_TEST(test_full_scratch_recycled_deleter_uses_original_origin_terminal_proof)
{
	ut_full_scratch_exact_case(true, false, 30);
	ut_full_scratch_exact_case(true, true, 30);
}

UT_TEST(test_full_scratch_history_terminal_polarity_and_bound_both_origins)
{
	const int scenarios[] = { 31, 32, 33, 44, 46 };

	for (int deleting = 0; deleting <= 1; deleting++)
		for (int origin = 0; origin <= 1; origin++)
			for (int i = 0; i < lengthof(scenarios); i++)
				ut_full_scratch_exact_case(deleting, origin, scenarios[i]);
}

UT_TEST(test_full_scratch_history_cannot_rescue_unknown_malformed_or_epoch_drift)
{
	const int scenarios[] = { 34, 35, 36, 37, 38, 39, 41, 42, 43, 45, 47, 48 };

	for (int deleting = 0; deleting <= 1; deleting++)
		for (int origin = 0; origin <= 1; origin++)
			for (int i = 0; i < lengthof(scenarios); i++)
				ut_full_scratch_exact_case(deleting, origin, scenarios[i]);
}

UT_TEST(test_full_scratch_history_error_releases_scope_before_next_exact_proof)
{
	for (int origin = 0; origin <= 1; origin++) {
		ut_full_scratch_exact_case(false, origin, 40);
		ut_full_scratch_exact_case(true, origin, 0);
	}
}

UT_TEST(test_full_scratch_consumer_does_not_turn_an_upper_bound_into_after_read_commit)
{
	for (int deleting = 0; deleting <= 1; deleting++) {
		ut_full_scratch_exact_case(deleting, false, 25);
		ut_full_scratch_exact_case(deleting, false, 26);
		ut_full_scratch_exact_case(deleting, true, 25);
		ut_full_scratch_exact_case(deleting, true, 26);
	}
}

UT_TEST(test_full_scratch_recycled_lock_roles_use_only_original_terminal_proof)
{
	const int scenarios[]
		= { 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 45, 46, 47, 48 };

	for (int role = ITL_FLAG_LOCK_ONLY_ACTIVE; role <= ITL_FLAG_LOCK_ONLY_ABORTED; role++)
		for (int deleting = 0; deleting <= 1; deleting++)
			for (int origin = 0; origin <= 1; origin++)
				for (int i = 0; i < lengthof(scenarios); i++)
					ut_full_scratch_case_with_role(deleting, origin, scenarios[i], role);
}

UT_TEST(test_full_scratch_history_never_uses_free_or_multixact_role)
{
	const int roles[] = { ITL_FLAG_FREE, ITL_FLAG_LOCK_ONLY_XMAX_IS_MULTI, 255 };

	for (int deleting = 0; deleting <= 1; deleting++)
		for (int origin = 0; origin <= 1; origin++)
			for (int i = 0; i < lengthof(roles); i++)
				ut_full_scratch_case_with_role(deleting, origin, 30, roles[i]);
}

UT_TEST(test_full_scratch_trace_wrap_keeps_last_decisions_without_io)
{
	struct {
		uint64 before;
		ClusterR4ScratchTrace trace;
		uint64 after;
	} guarded = { .before = 1234567, .after = 7654321 };
	HeapTupleData tuple = { 0 };
	SnapshotData snapshot = { 0 };
	ClusterR4HotScratchTestContext context = { 0 };
	HeapTupleHeader header;
	int calls;
	uint32 i;
	char rendered[4096];
	char marker[40];

	ut_full_scratch_exact_case(false, true, 0);
	header = (HeapTupleHeader)(ut_visibility_page.data + 1024);
	header->t_infomask = HEAP_XMIN_FROZEN | HEAP_XMAX_INVALID;
	tuple.t_data = header;
	tuple.t_len = SizeofHeapTupleHeader;
	ItemPointerSet(&tuple.t_self, 0, 1);
	snapshot.snapshot_type = SNAPSHOT_MVCC;
	snapshot.cluster_source = SNAPSHOT_SOURCE_CLUSTER;
	snapshot.read_scn = UT_READ_SCN;
	context.scratch_page = ut_visibility_page.data;
	context.logical_root = tuple.t_self;
	context.already_full = true;
	context.read_scn = UT_READ_SCN;
	context.visibility_trace = &guarded.trace;
	calls = ut_calls.exact_resolve + ut_calls.pair_resolve + ut_origin_asks;
	for (i = 0; i < 11; i++) {
		HeapTupleHeaderSetXmin(header, UT_RAW_XID + i);
		UT_ASSERT(HeapTupleSatisfiesMVCCScratch(&tuple, &snapshot, &context));
	}
	UT_ASSERT_EQ(guarded.trace.total, 11);
	UT_ASSERT_EQ(guarded.before, 1234567);
	UT_ASSERT_EQ(guarded.after, 7654321);
	for (i = 3; i < 11; i++) {
		const ClusterR4ScratchObservation *entry = &guarded.trace.items[i % 8];

		UT_ASSERT_EQ(entry->xmin, UT_RAW_XID + i);
		UT_ASSERT(entry->visible && entry->complete);
		UT_ASSERT(!entry->creator.sampled && !entry->deleter.sampled);
	}
	UT_ASSERT_EQ(ut_calls.exact_resolve + ut_calls.pair_resolve + ut_origin_asks, calls);
	UT_ASSERT(cluster_heap_r4_trace_format(&guarded.trace, rendered, sizeof(rendered)));
	UT_ASSERT(strncmp(rendered, "total=11 kept=8;", 16) == 0);
	snprintf(marker, sizeof(marker), "xid=%u/", UT_RAW_XID + 3);
	UT_ASSERT(strstr(rendered, marker) != NULL);
	snprintf(marker, sizeof(marker), "xid=%u/", UT_RAW_XID + 2);
	UT_ASSERT(strstr(rendered, marker) == NULL);
	context.visibility_trace = NULL;
	UT_ASSERT(HeapTupleSatisfiesMVCCScratch(&tuple, &snapshot, &context));
	UT_ASSERT_EQ(guarded.trace.total, 11);
}

UT_TEST(test_full_scratch_trace_formatter_reports_truncation_without_overrun)
{
	ClusterR4ScratchTrace trace = { 0 };
	char output[32];

	memset(output, 'X', sizeof(output));
	UT_ASSERT(!cluster_heap_r4_trace_format(&trace, output, 0));
	UT_ASSERT_EQ(output[0], 'X');
	UT_ASSERT(!cluster_heap_r4_trace_format(&trace, output, 5));
	UT_ASSERT_EQ(output[4], '\0');
	UT_ASSERT_EQ(output[5], 'X');
	UT_ASSERT(cluster_heap_r4_trace_format(NULL, output, sizeof(output)));
	UT_ASSERT(strcmp(output, "total=0 kept=0") == 0);
	trace.total = 1;
	UT_ASSERT(!cluster_heap_r4_trace_format(&trace, output, 20));
	UT_ASSERT_EQ(output[19], '\0');
	UT_ASSERT(!cluster_heap_r4_trace_format(&trace, NULL, 10));
}

static void
ut_native_scratch_setup(bool local_origin, bool recycled)
{
	PageHeader header;
	ClusterItlSlotData *slot;
	HeapTupleHeader tuple;

	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	ut_exit_fixture = ut_native_scratch = ut_native_prehistory_armed = true;
	ut_memo_hit = false;
	cluster_crossnode_runtime_visibility = true;
	ut_exit_ref = ut_exact_peer_ref();
	ut_exit_ref.origin_node_id = local_origin ? UT_SELF_NODE : UT_PEER_NODE;
	ut_exit_ref.local_xid = recycled ? UT_RAW_XID : UT_NATIVE_XID;
	memset(ut_visibility_page.data, 0, BLCKSZ);
	header = (PageHeader)ut_visibility_page.data;
	header->pd_flags = PD_HAS_ITL;
	header->pd_lower = SizeOfPageHeaderData;
	header->pd_upper = 1024;
	header->pd_special = BLCKSZ - CLUSTER_ITL_SPECIAL_SIZE;
	header->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	PageSetLSN(ut_visibility_page.data, UT_ANCHOR_LSN);
	slot = ClusterPageGetItlSlots(ut_visibility_page.data);
	slot->flags = ITL_FLAG_ACTIVE;
	slot->xid = ut_exit_ref.local_xid;
	slot->wrap = 7;
	slot->undo_segment_head.raw[0] = UINT64_C(0x1234010203040506);
	slot->undo_segment_head.raw[1] = UINT64_C(0x0708090a0b0c0d0e);
	tuple = (HeapTupleHeader)(ut_visibility_page.data + 1024);
	tuple->t_hoff = SizeofHeapTupleHeader;
	tuple->t_itl_slot_idx = 0;
	tuple->t_infomask = HEAP_XMAX_INVALID;
	HeapTupleHeaderSetXmin(tuple, UT_NATIVE_XID);
	HeapTupleHeaderSetXmax(tuple, InvalidTransactionId);
	ItemPointerSet(&tuple->t_ctid, 0, 1);
}

static void
ut_native_scratch_check(bool expected_error, bool expected_visible)
{
	HeapTupleData tuple = { 0 };
	SnapshotData snapshot = { 0 };
	ClusterR4HotScratchTestContext context = { 0 };
	ClusterR4ScratchTrace trace = { 0 };
	PGAlignedBlock before;
	volatile bool caught = false;
	volatile bool visible = false;

	tuple.t_data = (HeapTupleHeader)(ut_visibility_page.data + 1024);
	tuple.t_len = SizeofHeapTupleHeader;
	tuple.t_tableOid = FirstNormalObjectId;
	ItemPointerSet(&tuple.t_self, 0, 1);
	snapshot.snapshot_type = SNAPSHOT_MVCC;
	snapshot.cluster_source = SNAPSHOT_SOURCE_CLUSTER;
	snapshot.read_epoch = UT_CLUSTER_EPOCH;
	snapshot.read_scn = UT_READ_SCN;
	context.scratch_page = ut_visibility_page.data;
	context.already_full = true;
	context.read_scn = UT_READ_SCN;
	context.logical_root = tuple.t_self;
	context.visibility_trace = &trace;
	memcpy(before.data, ut_visibility_page.data, BLCKSZ);
	ut_error_armed = true;
	PG_TRY();
	{
		visible = HeapTupleSatisfiesMVCCScratch(&tuple, &snapshot, &context);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	ut_error_armed = false;
	UT_ASSERT_EQ(caught, expected_error);
	if (!caught) {
		const ClusterR4ScratchVerdict *creator = &trace.items[0].creator;

		UT_ASSERT_EQ(visible, expected_visible);
		UT_ASSERT(trace.items[0].complete && creator->sampled);
		UT_ASSERT_EQ(creator->evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
		UT_ASSERT_EQ(creator->status, ut_native_status == TRANSACTION_STATUS_COMMITTED
										  ? CLUSTER_TT_STATUS_COMMITTED
										  : CLUSTER_TT_STATUS_ABORTED);
		UT_ASSERT_EQ(creator->is_bound, ut_native_status == TRANSACTION_STATUS_COMMITTED);
		UT_ASSERT_EQ(creator->commit_scn,
					 ut_native_status == TRANSACTION_STATUS_COMMITTED ? (SCN)1 : InvalidScn);
	} else
		UT_ASSERT_EQ(ut_error_code, ERRCODE_CLUSTER_TT_STATUS_UNKNOWN);
	UT_ASSERT_EQ(ut_calls.prehistory_lock, ut_calls.prehistory_unlock);
	UT_ASSERT_EQ(ut_calls.truncation_lock, ut_calls.truncation_unlock);
	UT_ASSERT_EQ(ut_calls.memo_install, 0);
	UT_ASSERT_EQ(ut_native_calls, 0);
	UT_ASSERT_EQ(ut_hint_mutations, 0);
	UT_ASSERT_EQ(memcmp(before.data, ut_visibility_page.data, BLCKSZ), 0);
	UT_ASSERT(!cluster_vis_resolve_in_flight());
	UT_ASSERT(PG_exception_stack == NULL);
}

UT_TEST(test_native_scratch_proof_covers_both_origins_and_slot_reuse)
{
	for (int local = 0; local < 2; local++)
		for (int recycled = 0; recycled < 2; recycled++) {
			ut_native_scratch_setup(local, recycled);
			ut_native_scratch_check(false, true);
			UT_ASSERT_EQ(ut_calls.prehistory_status, 1);
			UT_ASSERT_EQ(ut_calls.exact_resolve + ut_origin_asks + ut_calls.overlay, 0);
		}
}

UT_TEST(test_native_scratch_sealed_status_alphabet)
{
	const XidStatus statuses[] = { TRANSACTION_STATUS_ABORTED, TRANSACTION_STATUS_IN_PROGRESS,
								   TRANSACTION_STATUS_SUB_COMMITTED, 255 };

	for (int i = 0; i < lengthof(statuses); i++) {
		ut_native_scratch_setup(true, true);
		ut_native_status = statuses[i];
		ut_native_scratch_check(i >= 2, false);
		UT_ASSERT_EQ(ut_calls.prehistory_status, 1);
	}
}

UT_TEST(test_native_scratch_coverage_widening_and_truncation_refuse)
{
	for (int scenario = 0; scenario < 8; scenario++) {
		ut_native_scratch_setup(true, true);
		switch (scenario) {
		case 0:
			ut_native_prehistory_armed = false;
			break;
		case 1:
			ut_native_disable_at_lock = true;
			break;
		case 2:
			ut_native_next = (UINT64_C(1) << 32) + UT_NEXT_FULL_XID;
			break;
		case 3:
			ut_native_next = UINT32_MAX;
			break;
		case 4:
			ut_native_hw = UT_NATIVE_XID;
			break;
		case 5:
			ut_native_hw = UT_NATIVE_XID - 1;
			break;
		case 6:
			ut_variable_cache.oldestClogXid = UT_NATIVE_XID + 1;
			break;
		case 7:
			ut_native_next = 0;
			break;
		}
		ut_native_scratch_check(true, false);
		UT_ASSERT_EQ(ut_calls.prehistory_status, 0);
	}
}

UT_TEST(test_native_scratch_proof_does_not_rescue_malformed_input)
{
	for (int scenario = 0; scenario < 6; scenario++) {
		ClusterItlSlotData *slot;
		HeapTupleHeader tuple;

		ut_native_scratch_setup(true, true);
		slot = ClusterPageGetItlSlots(ut_visibility_page.data);
		tuple = (HeapTupleHeader)(ut_visibility_page.data + 1024);
		switch (scenario) {
		case 0:
			memset(&slot->undo_segment_head, 0, sizeof(UBA));
			break;
		case 1:
			ut_exit_ref.tt_slot_id = 0;
			break;
		case 2:
			ut_exit_ref.local_xid++;
			break;
		case 3:
			slot->flags = ITL_FLAG_FREE;
			break;
		case 4:
			HeapTupleHeaderSetXmin(tuple, InvalidTransactionId);
			break;
		case 5:
			HeapTupleHeaderSetXmin(tuple, FrozenTransactionId);
			break;
		}
		ut_native_scratch_check(true, false);
		UT_ASSERT_EQ(ut_calls.prehistory_status, 0);
	}
}

UT_TEST(test_native_scratch_proof_keeps_epoch_check)
{
	for (int local = 0; local < 2; local++)
		for (int recycled = 0; recycled < 2; recycled++)
			for (int scenario = 0; scenario < 3; scenario++) {
				ut_native_scratch_setup(local, recycled);
				if (scenario == 0)
					ut_exit_ref.cluster_epoch--;
				else if (scenario == 1)
					ut_native_epoch_drift = true;
				else
					ut_current_epoch = UINT64_C(1) << 32;
				ut_native_scratch_check(true, false);
			}
}

UT_TEST(test_native_scratch_creator_keeps_independent_deleter)
{
	const ClusterTxOutcome outcomes[]
		= { CLUSTER_TX_COMMITTED, CLUSTER_TX_ABORTED, CLUSTER_TX_IN_PROGRESS, CLUSTER_TX_UNKNOWN,
			CLUSTER_TX_PREPARED };

	for (int local = 0; local < 2; local++)
		for (int i = 0; i < lengthof(outcomes); i++) {
			HeapTupleHeader tuple;

			ut_native_scratch_setup(local, true);
			ut_native_deleter = outcomes[i];
			tuple = (HeapTupleHeader)(ut_visibility_page.data + 1024);
			tuple->t_infomask &= ~HEAP_XMAX_INVALID;
			HeapTupleHeaderSetXmax(tuple, UT_RAW_XID);
			ut_native_scratch_check(i >= 3, i == 1 || i == 2);
			UT_ASSERT_EQ(ut_calls.prehistory_status, 1);
			UT_ASSERT_EQ(ut_calls.exact_resolve, 1);
		}
}

static void
ut_scratch_memo_setup(int scenario)
{
	ut_full_scratch_exact_case(false, true, scenario);
	memset(&ut_calls, 0, sizeof(ut_calls));
	cluster_shared_config = cluster_page_scn_shortcut = true;
	CurrentResourceOwner = (ResourceOwner)&ut_bound_proc;
	ut_bound_proc.lxid = 42;
	MyProc = &ut_bound_proc;
	ut_exit_ref.cluster_epoch = ut_current_epoch = UT_CLUSTER_EPOCH;
	ut_scratch_snapshot.snapshot_type = SNAPSHOT_MVCC;
	ut_scratch_snapshot.cluster_source = SNAPSHOT_SOURCE_CLUSTER;
	ut_scratch_snapshot.read_scn = UT_READ_SCN;
	ut_scratch_snapshot.read_epoch = UT_CLUSTER_EPOCH;
	ut_scratch_snapshot.cluster_cr_identity = 100;
	ut_scratch_retained = ut_scratch_identity_valid = true;
}

static ClusterVisResolve
ut_scratch_memo_resolve(void)
{
	ClusterVisResolve out;

	cluster_visibility_resolve_scratch_scn(ut_visibility_page.data, 0, UT_RAW_XID,
										   ut_scratch_snapshot.read_scn, &out);
	return out;
}

UT_TEST(test_local_scratch_exact_proof_reused_with_full_identity)
{
	ut_scratch_memo_setup(12);
	for (int i = 0; i < 100; i++) {
		ClusterVisResolve out = ut_scratch_memo_resolve();
		UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
		UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
		UT_ASSERT_EQ(out.commit_scn, UT_COMMIT_SCN);
		UT_ASSERT(!out.commit_scn_is_bound);
	}
	UT_ASSERT_EQ(ut_calls.pair_resolve, 1);
	UT_ASSERT_EQ(ut_calls.memo_install, 0);
}

UT_TEST(test_local_scratch_bound_proof_is_never_upgraded_to_exact)
{
	ut_scratch_memo_setup(16);
	for (int i = 0; i < 100; i++) {
		ClusterVisResolve out = ut_scratch_memo_resolve();
		UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
		UT_ASSERT_EQ(out.commit_scn, UT_COMMIT_SCN);
		UT_ASSERT(out.commit_scn_is_bound);
	}
	UT_ASSERT_EQ(ut_calls.pair_resolve, 1);
	UT_ASSERT_EQ(ut_calls.memo_install, 0);
}

UT_TEST(test_local_scratch_aborted_proof_reuses_exact_origin_resolution)
{
	ut_scratch_memo_setup(1);
	for (int i = 0; i < 100; i++) {
		ClusterVisResolve out = ut_scratch_memo_resolve();
		UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_ABORTED);
		UT_ASSERT(!out.commit_scn_is_bound);
	}
	UT_ASSERT_EQ(ut_calls.exact_resolve, 1);
}

UT_TEST(test_local_scratch_unknown_active_prepared_and_bad_bounds_not_cached)
{
	const int scenarios[] = { 2, 4, 5, 6, 13, 14, 15, 21, 25 };
	for (int i = 0; i < lengthof(scenarios); i++) {
		ut_scratch_memo_setup(scenarios[i]);
		(void)ut_scratch_memo_resolve();
		(void)ut_scratch_memo_resolve();
		UT_ASSERT(ut_calls.exact_resolve + ut_calls.pair_resolve >= 2);
	}
}

UT_TEST(test_local_scratch_key_or_retention_change_cannot_rescue_unknown)
{
	for (int which = 0; which < 19; which++) {
		ClusterItlSlotData *slot;
		ClusterVisResolve out;

		ut_scratch_memo_setup(12);
		(void)ut_scratch_memo_resolve();
		slot = ClusterPageGetItlSlots(ut_visibility_page.data);
		switch (which) {
		case 0:
			ut_scratch_snapshot.cluster_cr_identity++;
			break;
		case 1:
			ut_scratch_snapshot.read_scn++;
			break;
		case 2:
			ut_current_epoch++;
			ut_exit_ref.cluster_epoch++;
			break;
		case 3:
			ut_scratch_retained = false;
			break;
		case 4:
			ut_scratch_identity_valid = false;
			break;
		case 5:
			CurrentResourceOwner = (ResourceOwner)&ut_scratch_snapshot;
			break;
		case 6:
			ut_bound_proc.lxid++;
			break;
		case 7:
			slot->undo_segment_head.raw[0]++;
			break;
		case 8:
			slot->undo_segment_head.raw[1]++;
			break;
		case 9:
			slot->wrap++;
			break;
		case 10:
			slot->flags = ITL_FLAG_ACTIVE;
			break;
		case 11:
			ut_exit_ref.tt_slot_id++;
			break;
		case 12:
			ut_exit_ref.undo_segment_id++;
			break;
		case 13:
			ut_exit_ref.cached_commit_scn++;
			break;
		case 14:
			ut_exit_ref.has_cached_status = false;
			break;
		case 15:
			cluster_vis_resolve_abort_reset();
			break;
		case 16:
			cluster_shared_config = false;
			break;
		case 17:
			cluster_page_scn_shortcut = false;
			break;
		case 18:
			MyProc = NULL;
			break;
		}
		ut_bound_fixture = true;
		ut_bound_ref = ut_exit_ref;
		ut_bound_read_scn = ut_scratch_snapshot.read_scn;
		ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
		out = ut_scratch_memo_resolve();
		UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_UNKNOWN);
		UT_ASSERT(ut_calls.pair_resolve + ut_calls.exact_resolve > 1);
	}
}

UT_TEST(test_local_scratch_late_proof_cannot_install_under_new_snapshot)
{
	ut_scratch_memo_setup(12);
	ut_scratch_drift_after_proof = true;
	(void)ut_scratch_memo_resolve();
	ut_scratch_drift_after_proof = false;
	ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
	UT_ASSERT_EQ(ut_scratch_memo_resolve().status, CLUSTER_TT_STATUS_UNKNOWN);
	UT_ASSERT_EQ(ut_calls.pair_resolve, 2);
}

UT_TEST(test_local_scratch_error_retires_previous_proof)
{
	ClusterItlSlotData *slot;
	volatile bool caught = false;

	ut_scratch_memo_setup(12);
	(void)ut_scratch_memo_resolve();
	slot = ClusterPageGetItlSlots(ut_visibility_page.data);
	slot->wrap++;
	ut_full_scratch_scenario = 20;
	ut_error_armed = true;
	if (sigsetjmp(ut_error_jump, 0) == 0)
		(void)ut_scratch_memo_resolve();
	else
		caught = true;
	ut_error_armed = false;
	UT_ASSERT(caught);
	UT_ASSERT(!cluster_vis_resolve_in_flight());
	slot->wrap--;
	ut_full_scratch_scenario = 12;
	ut_pair_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
	UT_ASSERT_EQ(ut_scratch_memo_resolve().status, CLUSTER_TT_STATUS_UNKNOWN);
	UT_ASSERT_EQ(ut_calls.pair_resolve, 3);
}


/* Keep the producer's terminal decision scripted; the real scratch resolver
 * owns identity, retention, terminal eligibility and reuse. */
static void
ut_history_memo_setup(bool local_origin, int scenario)
{
	ut_full_scratch_exact_case(false, local_origin, scenario);
	memset(&ut_calls, 0, sizeof(ut_calls));
	ut_origin_asks = 0;
	ut_history_memo_fixture = true;
	cluster_shared_config = cluster_page_scn_shortcut = true;
	cluster_crossnode_runtime_visibility = true;
	CurrentResourceOwner = (ResourceOwner)&ut_bound_proc;
	ut_bound_proc.lxid = 42;
	MyProc = &ut_bound_proc;
	ut_scratch_snapshot.snapshot_type = SNAPSHOT_MVCC;
	ut_scratch_snapshot.cluster_source = SNAPSHOT_SOURCE_CLUSTER;
	ut_scratch_snapshot.read_scn = UT_READ_SCN;
	ut_scratch_snapshot.read_epoch = ut_current_epoch;
	ut_scratch_snapshot.cluster_cr_identity = 100;
	ut_scratch_retained = ut_scratch_identity_valid = true;
}

static ClusterVisResolve
ut_history_memo_resolve(void)
{
	ClusterVisResolve out;

	cluster_visibility_resolve_scratch_scn(ut_visibility_page.data, 0, ut_history_memo_xid,
										   ut_scratch_snapshot.read_scn, &out);
	return out;
}

UT_TEST(test_history_terminal_reuses_same_retained_identity_for_both_origins)
{
	const int scenarios[] = { 30, 32, 33 };

	for (int local = 0; local < 2; local++)
		for (int n = 0; n < lengthof(scenarios); n++) {
			ut_history_memo_setup(local, scenarios[n]);
			for (int i = 0; i < 100; i++) {
				ClusterVisResolve out = ut_history_memo_resolve();

				UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
				UT_ASSERT_EQ(out.status, scenarios[n] == 32 ? CLUSTER_TT_STATUS_ABORTED
															: CLUSTER_TT_STATUS_COMMITTED);
				UT_ASSERT_EQ(out.commit_scn_is_bound, scenarios[n] == 33);
			}
			UT_ASSERT_EQ(ut_origin_asks, 1);
			UT_ASSERT_EQ(ut_calls.memo_install, 0);
		}
}

UT_TEST(test_history_alternating_tuple_sides_preserve_distinct_proofs)
{
	ut_history_memo_setup(false, 30);
	for (int i = 0; i < 100; i++) {
		ut_history_memo_xid = UT_RAW_XID + (i % 2);
		UT_ASSERT_EQ(ut_history_memo_resolve().status, CLUSTER_TT_STATUS_COMMITTED);
	}
	UT_ASSERT_EQ(ut_origin_asks, 2);
}

UT_TEST(test_history_changed_key_or_retention_never_rescues_unknown)
{
	for (int which = 0; which < 22; which++) {
		ClusterItlSlotData *slot;

		ut_history_memo_setup(false, 30);
		(void)ut_history_memo_resolve();
		slot = ClusterPageGetItlSlots(ut_visibility_page.data);
		switch (which) {
		case 0:
			ut_history_memo_xid++;
			break;
		case 1:
			ut_history_origin++;
			break;
		case 2:
			ut_scratch_snapshot.cluster_cr_identity++;
			break;
		case 3:
			ut_scratch_snapshot.read_scn++;
			break;
		case 4:
			CurrentResourceOwner = (ResourceOwner)&ut_scratch_snapshot;
			break;
		case 5:
			ut_bound_proc.lxid++;
			break;
		case 6:
			ut_scratch_retained = false;
			break;
		case 7:
			ut_scratch_identity_valid = false;
			break;
		case 8:
			slot->undo_segment_head.raw[0]++;
			break;
		case 9:
			slot->undo_segment_head.raw[1]++;
			break;
		case 10:
			slot->wrap++;
			break;
		case 11:
			slot->flags = ITL_FLAG_ACTIVE;
			break;
		case 12:
			ut_exit_ref.tt_slot_id++;
			break;
		case 13:
			ut_exit_ref.undo_segment_id++;
			break;
		case 14:
			ut_exit_ref.cached_commit_scn++;
			break;
		case 15:
			ut_exit_ref.has_cached_status = !ut_exit_ref.has_cached_status;
			break;
		case 16:
			ut_current_epoch++;
			break;
		case 17:
			cluster_shared_config = false;
			break;
		case 18:
			cluster_page_scn_shortcut = false;
			break;
		case 19:
			cluster_crossnode_runtime_visibility = false;
			break;
		case 20:
			MyProc = NULL;
			break;
		case 21:
			cluster_vis_resolve_abort_reset();
			break;
		}
		ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
		UT_ASSERT_EQ(ut_history_memo_resolve().status, CLUSTER_TT_STATUS_UNKNOWN);
	}
}

UT_TEST(test_history_nonterminal_unknown_and_bad_bound_not_cached)
{
	const int scenarios[] = { 34, 35, 36, 37, 47 };

	for (int n = 0; n < lengthof(scenarios); n++) {
		ut_history_memo_setup(false, scenarios[n]);
		(void)ut_history_memo_resolve();
		(void)ut_history_memo_resolve();
		UT_ASSERT_EQ(ut_origin_asks, 2);
	}
}

UT_TEST(test_history_late_terminal_proof_is_not_installed)
{
	ut_history_memo_setup(false, 30);
	ut_scratch_drift_after_proof = true;
	(void)ut_history_memo_resolve();
	ut_scratch_drift_after_proof = false;
	ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
	UT_ASSERT_EQ(ut_history_memo_resolve().status, CLUSTER_TT_STATUS_UNKNOWN);
	UT_ASSERT_EQ(ut_origin_asks, 2);
}

UT_TEST(test_history_error_retires_all_previous_proofs)
{
	volatile bool caught = false;

	ut_history_memo_setup(false, 30);
	(void)ut_history_memo_resolve();
	ut_history_memo_xid++;
	ut_full_scratch_scenario = 40;
	ut_error_armed = true;
	if (sigsetjmp(ut_error_jump, 0) == 0)
		(void)ut_history_memo_resolve();
	else
		caught = true;
	ut_error_armed = false;
	UT_ASSERT(caught);
	UT_ASSERT(!cluster_vis_resolve_in_flight());
	ut_history_memo_xid--;
	ut_full_scratch_scenario = 30;
	ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
	UT_ASSERT_EQ(ut_history_memo_resolve().status, CLUSTER_TT_STATUS_UNKNOWN);
	UT_ASSERT_EQ(ut_origin_asks, 3);
}

UT_TEST(test_history_foreign_hit_keeps_read_admission)
{
	ut_history_memo_setup(false, 30);
	(void)ut_history_memo_resolve();
	ut_history_read_admitted = false;
	ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
	UT_ASSERT_EQ(ut_history_memo_resolve().status, CLUSTER_TT_STATUS_UNKNOWN);
	UT_ASSERT(ut_history_read_admission_calls > 0);
	ut_history_read_admitted = true;
	UT_ASSERT_EQ(ut_history_memo_resolve().status, CLUSTER_TT_STATUS_UNKNOWN);
}

UT_TEST(test_history_bounded_capacity_evicts_to_original_proof)
{
	ut_history_memo_setup(false, 30);
	for (int i = 0; i <= CLUSTER_ITL_INITRANS_DEFAULT; i++) {
		ut_history_memo_xid = UT_RAW_XID + (i + 8);
		(void)ut_history_memo_resolve();
	}
	ut_history_memo_xid = UT_RAW_XID + 8;
	ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_UNKNOWN_FAIL_CLOSED;
	UT_ASSERT_EQ(ut_history_memo_resolve().status, CLUSTER_TT_STATUS_UNKNOWN);
	UT_ASSERT_EQ(ut_origin_asks, CLUSTER_ITL_INITRANS_DEFAULT + 2);
}

UT_TEST(test_recycled_terminal_memo_reuses_exact_and_bound)
{
	ClusterUndoTTSlotRef ref = ut_exact_peer_ref();
	ClusterVisResolve out;

	/* 1. Exact COMMITTED on recycled ref installs into by-xid memo and hits on second call. */
	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	ut_history_memo_fixture = true;
	ut_scratch_snapshot.read_scn = UT_READ_SCN;
	ref.local_xid++;
	ut_memo_hit = false;
	ut_recycled_proven = true;
	ut_recycled_committed = true;
	ut_recycled_bound = false;
	cluster_crossnode_runtime_visibility = true;

	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT_EQ(ut_recycled_asks, 1);
	UT_ASSERT_EQ(ut_xid_memo_installs, 1);
	UT_ASSERT_EQ(ut_xid_memo_hits, 0);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ(out.commit_scn, UT_COMMIT_SCN);
	UT_ASSERT(!out.commit_scn_is_bound);

	/* Second lookup on same recycled remote xid hits memo without a second remote RPC,
	 * while still enforcing read admission. */
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT_EQ(ut_recycled_asks, 1);
	UT_ASSERT_EQ(ut_xid_memo_hits, 1);
	UT_ASSERT_EQ(ut_history_read_admission_calls, 1);
	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ(out.commit_scn, UT_COMMIT_SCN);
	UT_ASSERT(!out.commit_scn_is_bound);

	/* 2. Epoch drift invalidates the memo hit and re-asks origin. */
	ut_current_epoch = UT_CLUSTER_EPOCH + 1;
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT_EQ(ut_recycled_asks, 2);
	UT_ASSERT_EQ(ut_xid_memo_hits, 1);

	/* 3. Admissible COMMITTED_BELOW_HORIZON enters by-xid memo, hits when
	 * bound <= read_scn (preserving commit_scn_is_bound and enforcing read
	 * admission), and misses/re-asks when bound > read_scn. */
	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	ut_history_memo_fixture = true;
	ut_scratch_snapshot.read_scn = UT_READ_SCN;
	ref = ut_exact_peer_ref();
	ref.local_xid++;
	ut_memo_hit = false;
	ut_recycled_proven = true;
	ut_recycled_committed = true;
	ut_recycled_bound = true;
	cluster_crossnode_runtime_visibility = true;

	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT_EQ(ut_recycled_asks, 1);
	UT_ASSERT_EQ(ut_xid_memo_installs, 1);
	UT_ASSERT(out.commit_scn_is_bound);
	UT_ASSERT_EQ(out.commit_scn, UT_COMMIT_SCN);

	/* Hit when bound <= read_scn (zero new RPC, read admission enforced, is_bound preserved). */
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT_EQ(ut_recycled_asks, 1);
	UT_ASSERT_EQ(ut_xid_memo_hits, 1);
	UT_ASSERT_EQ(ut_history_read_admission_calls, 1);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ(out.commit_scn, UT_COMMIT_SCN);
	UT_ASSERT(out.commit_scn_is_bound);

	/* Miss and re-ask when read_scn < bound (UT_COMMIT_SCN - 1). */
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &ref, UT_ANCHOR_LSN, UT_COMMIT_SCN - 1,
											&out);
	UT_ASSERT_EQ(ut_recycled_asks, 2);
	UT_ASSERT_EQ(ut_xid_memo_hits, 1);
}

UT_TEST(test_freshref_cross_branch_reuses_by_xid_memo_and_skips_in_progress)
{
	ClusterUndoTTSlotRef recycled = ut_exact_peer_ref();
	ClusterUndoTTSlotRef fresh = ut_exact_peer_ref();
	ClusterVisResolve out;

	/* Seed by-xid memo via recycled branch (ABORTED), then verify freshref hits it. */
	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	ut_history_memo_fixture = true;
	ut_scratch_snapshot.read_scn = UT_READ_SCN;
	recycled.local_xid++;
	ut_memo_hit = false;
	ut_recycled_proven = true;
	ut_recycled_committed = false;
	ut_recycled_bound = false;
	cluster_crossnode_runtime_visibility = true;

	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &recycled, UT_ANCHOR_LSN, UT_READ_SCN,
											&out);
	UT_ASSERT_EQ(ut_recycled_asks, 1);
	UT_ASSERT_EQ(ut_xid_memo_installs, 1);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_ABORTED);
	UT_ASSERT_EQ(out.commit_scn, InvalidScn);

	/* Fresh ref for same xid misses exact memo + overlay, then hits by-xid memo without RPC,
	 * while still enforcing read admission. */
	memset(&out, 0, sizeof(out));
	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &fresh, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT_EQ(ut_origin_asks, 0);
	UT_ASSERT_EQ(ut_xid_memo_hits, 1);
	UT_ASSERT_EQ(ut_history_read_admission_calls, 1);
	UT_ASSERT_EQ(out.evidence, CLUSTER_VIS_EVIDENCE_REMOTE);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_ABORTED);
	UT_ASSERT_EQ(out.commit_scn, InvalidScn);

	/* Negative: IN_PROGRESS on freshref must NEVER install into by-xid memo. */
	ut_reset(CLUSTER_TT_STATUS_UNKNOWN, InvalidScn);
	ut_memo_hit = false;
	cluster_crossnode_runtime_visibility = true;
	ut_origin_verdict.kind = CLUSTER_UNDO_VERDICT_IN_PROGRESS;
	ut_origin_verdict.commit_scn = InvalidScn;

	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &fresh, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT_EQ(ut_origin_asks, 1);
	UT_ASSERT_EQ(ut_xid_memo_installs, 0);
	UT_ASSERT_EQ(out.status, CLUSTER_TT_STATUS_IN_PROGRESS);

	cluster_visibility_resolve_from_ref_scn(UT_RAW_XID, &fresh, UT_ANCHOR_LSN, UT_READ_SCN, &out);
	UT_ASSERT_EQ(ut_origin_asks, 2);
	UT_ASSERT_EQ(ut_xid_memo_hits, 0);
}

int
main(void)
{
	UT_PLAN(70);
	UT_RUN(test_history_terminal_reuses_same_retained_identity_for_both_origins);
	UT_RUN(test_history_alternating_tuple_sides_preserve_distinct_proofs);
	UT_RUN(test_history_changed_key_or_retention_never_rescues_unknown);
	UT_RUN(test_history_nonterminal_unknown_and_bad_bound_not_cached);
	UT_RUN(test_history_late_terminal_proof_is_not_installed);
	UT_RUN(test_history_error_retires_all_previous_proofs);
	UT_RUN(test_history_foreign_hit_keeps_read_admission);
	UT_RUN(test_history_bounded_capacity_evicts_to_original_proof);
	UT_RUN(test_local_scratch_error_retires_previous_proof);
	UT_RUN(test_local_scratch_exact_proof_reused_with_full_identity);
	UT_RUN(test_local_scratch_bound_proof_is_never_upgraded_to_exact);
	UT_RUN(test_local_scratch_aborted_proof_reuses_exact_origin_resolution);
	UT_RUN(test_local_scratch_unknown_active_prepared_and_bad_bounds_not_cached);
	UT_RUN(test_local_scratch_key_or_retention_change_cannot_rescue_unknown);
	UT_RUN(test_local_scratch_late_proof_cannot_install_under_new_snapshot);
	UT_RUN(test_native_scratch_proof_covers_both_origins_and_slot_reuse);
	UT_RUN(test_native_scratch_sealed_status_alphabet);
	UT_RUN(test_native_scratch_coverage_widening_and_truncation_refuse);
	UT_RUN(test_native_scratch_proof_does_not_rescue_malformed_input);
	UT_RUN(test_native_scratch_proof_keeps_epoch_check);
	UT_RUN(test_native_scratch_creator_keeps_independent_deleter);
	UT_RUN(test_full_scratch_trace_wrap_keeps_last_decisions_without_io);
	UT_RUN(test_full_scratch_trace_formatter_reports_truncation_without_overrun);
	UT_RUN(test_full_scratch_recycled_lock_roles_use_only_original_terminal_proof);
	UT_RUN(test_full_scratch_history_never_uses_free_or_multixact_role);
	UT_RUN(test_full_scratch_consumer_does_not_turn_an_upper_bound_into_after_read_commit);
	UT_RUN(test_full_scratch_history_terminal_polarity_and_bound_both_origins);
	UT_RUN(test_full_scratch_history_cannot_rescue_unknown_malformed_or_epoch_drift);
	UT_RUN(test_full_scratch_history_error_releases_scope_before_next_exact_proof);
	UT_RUN(test_full_scratch_recycled_creator_uses_original_origin_terminal_proof);
	UT_RUN(test_full_scratch_recycled_deleter_uses_original_origin_terminal_proof);
	UT_RUN(test_peer_exact_memo_hit_propagates_committed);
	UT_RUN(test_peer_exact_memo_hit_propagates_aborted);
	UT_RUN(test_peer_exact_synthetic_unknown_hit_stays_failclosed_without_wire);
	UT_RUN(test_peer_fresh_native_ref_uses_covered_prehistory_before_overlay);
	UT_RUN(test_freshref_committed_exact_installs_then_hits_terminal_memo);
	UT_RUN(test_pair_eligible_freshref_bypasses_slotless_bound);
	UT_RUN(test_freshref_aborted_installs_then_hits_terminal_memo);
	UT_RUN(test_freshref_nonexact_verdicts_never_enter_terminal_memo);
	UT_RUN(test_same_snapshot_bound_reuses_real_resolver_without_exact_memo);
	UT_RUN(test_snapshot_bound_rejects_changed_context);
	UT_RUN(test_snapshot_bound_never_installs_inadmissible_or_nonterminal_proof);
	UT_RUN(test_provisional_overlay_cannot_hide_origin_terminal);
	UT_RUN(test_hint_miss_uses_existing_origin_and_accepts_only_proven_live);
	UT_RUN(test_stale_live_hint_without_origin_proof_stays_unknown);
	UT_RUN(test_recycled_data_ref_uses_derived_origin_not_current_slot_owner);
	UT_RUN(test_real_hint_full_and_fanout_keep_loss_observable_without_retry);
	UT_RUN(test_real_hint_receiver_delegates_exact_install_without_duplicate_wake);
	UT_RUN(test_three_real_visibility_exits_route_recycle_and_unproven);
	UT_RUN(test_complete_frozen_live_proof_precedes_legacy_cr);
	UT_RUN(test_complete_frozen_live_proof_keeps_full_epoch_check);
	UT_RUN(test_incomplete_live_proof_keeps_cr_and_authority_refusal);
	UT_RUN(test_live_bootstrap_creator_needs_no_old_slot);
	UT_RUN(test_live_bootstrap_creator_keeps_exact_deleter_verdict);
	UT_RUN(test_live_bootstrap_creator_keeps_epoch_fence);
	UT_RUN(test_live_bootstrap_does_not_admit_invalid_or_unknown_creator);
	UT_RUN(test_full_scratch_remote_xmax_retains_exact_data_locator);
	UT_RUN(test_full_scratch_remote_xmin_retains_exact_data_locator);
	UT_RUN(test_full_scratch_local_xmax_uses_exact_origin_not_native_clog);
	UT_RUN(test_full_scratch_local_xmin_uses_exact_origin_not_native_clog);
	UT_RUN(test_full_scratch_exact_status_and_scn_polarity_both_origins);
	UT_RUN(test_full_scratch_unknown_prepared_bad_scn_and_locator_stay_protective);
	UT_RUN(test_full_scratch_local_exact_error_releases_resolution_scope);
	UT_RUN(test_full_scratch_local_reused_tt_retained_xmin);
	UT_RUN(test_full_scratch_local_reused_tt_retained_xmax);
	UT_RUN(test_full_scratch_retained_scn_both_origins_and_tuple_sides);
	UT_RUN(test_full_scratch_retained_unknown_malformed_missing_and_epoch_change);
	UT_RUN(test_full_scratch_retained_pair_error_unwinds_then_exact_live_works);
	UT_RUN(test_recycled_terminal_memo_reuses_exact_and_bound);
	UT_RUN(test_freshref_cross_branch_reuses_by_xid_memo_and_skips_in_progress);
	UT_ASSERT(ut_snapshot_scope == NULL);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

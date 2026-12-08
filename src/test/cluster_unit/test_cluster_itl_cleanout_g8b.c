/*-------------------------------------------------------------------------
 *
 * test_cluster_itl_cleanout_g8b.c
 *	  Unit tests for in-page delayed block cleanout and page-level upper-bound
 *	  commit SCN (P1-P7, R1-R4, N1-N11, S1-S6).
 *
 *	  Links the real bufpage, cluster_itl, cluster_itl_cleanout,
 *	  heapam_visibility, cluster_visibility_verdict, cluster_block_apply_heap,
 *	  cluster_uba, and native heap redo bodies against real 8 KB page images.
 *	  Only the remote origin transaction table, buffer lock / WAL boundaries,
 *	  and snapshot epoch are harness boundaries.
 *
 * Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_itl_cleanout_g8b.c
 *
 *-------------------------------------------------------------------------
 */
#define USE_PGRAC_CLUSTER 1
#define USE_CLUSTER_UNIT 1

#include "postgres.h"

#include <setjmp.h>
#include <stdarg.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>

#include "access/clog.h"
#include "access/detoast.h"
#include "access/heapam.h"
#include "access/heapam_xlog.h"
#include "access/heaptoast.h"
#include "access/htup_details.h"
#include "access/multixact.h"
#include "access/transam.h"
#include "access/visibilitymap.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "access/xloginsert.h"
#include "access/xlogutils.h"
#include "cluster/cluster_block_apply.h"
#include "cluster/cluster_catalog_stats.h"
#include "cluster/cluster_conf.h"
#include "cluster/cluster_cr.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_itl.h"
#include "cluster/cluster_itl_cleanout.h"
#include "cluster/cluster_itl_slot.h"
#include "cluster/cluster_mode.h"
#include "cluster/cluster_multixact.h"
#include "cluster/cluster_multixact_current.h"
#include "cluster/cluster_mxid_stripe.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_recovery_merge.h"
#include "cluster/cluster_scn.h"
#include "cluster/cluster_sf_dep.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_space_storage.h"
#include "cluster/cluster_terminal_ref_census.h"
#include "cluster/cluster_tt_slot.h"
#include "cluster/cluster_tt_status.h"
#include "cluster/cluster_tx_resolve.h"
#include "cluster/cluster_uba.h"
#include "cluster/cluster_visibility_inject.h"
#include "cluster/cluster_visibility_resolve.h"
#include "cluster/cluster_xid_stripe.h"
#include "cluster/cluster_xnode_profile.h"
#include "cluster/storage/cluster_undo_alloc.h"
#include "commands/vacuum.h"
#include "miscadmin.h"
#include "storage/buf_internals.h"
#include "storage/bufmgr.h"
#include "storage/bufpage.h"
#include "storage/checksum.h"
#include "storage/freespace.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/standby.h"
#include "utils/combocid.h"
#include "utils/errcodes.h"
#include "utils/snapmgr.h"
#include "utils/wait_event.h"
#include "../../backend/access/heap/heapam_r4_private.h"

#undef printf
#undef fprintf
#undef snprintf
#undef sprintf
#undef vsnprintf
#undef vfprintf
#undef vprintf
#undef vsprintf

#include "unit_test.h"
#include "cluster_snapshot_test_stubs.h"

UT_DEFINE_GLOBALS();

/* ===== Real 8 KB buffer pool & backend globals ===== */

#define UT_MAX_BUFFERS 4
#define UT_SELF_NODE 0
#define UT_PEER_NODE_1 1
#define UT_PEER_NODE_2 2
#define UT_PEER_NODE_3 3
#define UT_EPOCH_BASE UINT64_C(7)
#define UT_TEST_BLOCK ((BlockNumber)42)

static PGAlignedBlock ut_buffers[UT_MAX_BUFFERS];
static BufferDescPadded ut_buf_descs[UT_MAX_BUFFERS];
static ClusterConf ut_conf = { .node_count = 4 };
static uint32 ut_wait_event = 0;

int NBuffers = UT_MAX_BUFFERS;
int NLocBuffer = 0;
char *BufferBlocks = ut_buffers[0].data;
Block *LocalBufferBlockPointers = NULL;
BufferDescPadded *BufferDescriptors = ut_buf_descs;
ClusterConf *ClusterConfShmem = &ut_conf;

bool cluster_enabled = true;
bool cluster_shared_config = false;
bool cluster_shared_catalog = false;
bool cluster_multi_xmax_remote_resolve = true;
#ifdef ENABLE_INJECTION
bool cluster_test_force_visibility_cluster_path = false;
#endif
bool cluster_crossnode_runtime_visibility = true;
bool cluster_crossnode_write_write = true;
bool cluster_cf_terminal_authority = false;
bool cluster_page_scn_shortcut = false;
bool cluster_enable_adg = false;
bool cluster_recmerge_window_active = false;
bool cluster_recmerge_apply_foreign = false;
bool cluster_xnode_profile_enabled = false;
bool wal_log_hints = false;
int cluster_node_id = UT_SELF_NODE;
int cluster_dg_role = CLUSTER_DG_ROLE_PRIMARY;
int cluster_subtrans_max_chain_depth = 32;
uint64 cluster_recmerge_window_scn = 0;
uint64 cluster_recmerge_window_own_lsn = 0;
ClusterXnodeProfileShared *ClusterXnodeProfileCtl = NULL;
uint32 *my_wait_event_info = &ut_wait_event;
volatile uint32 CritSectionCount = 0;
HotStandbyState standbyState = STANDBY_DISABLED;
ProcessingMode Mode = NormalProcessing;
ResourceOwner CurrentResourceOwner = NULL;
PGPROC *MyProc = NULL;

/* ===== Error trap (sigsetjmp / siglongjmp) ===== */

sigjmp_buf *PG_exception_stack = NULL;
ErrorContextCallback *error_context_stack = NULL;
static sigjmp_buf ut_error_jmp;
static bool ut_error_armed = false;
static int ut_error_level = 0;
static int ut_error_code = 0;
static char ut_error_message[256];

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	printf("# assertion failed: %s (%s:%d)\n", condition, file, line);
	abort();
}

void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	if (ut_error_armed)
		siglongjmp(ut_error_jmp, 1);
	abort();
}

bool
errstart(int elevel, const char *domain pg_attribute_unused())
{
	ut_error_level = elevel;
	return elevel >= ERROR;
}

bool
errstart_cold(int elevel, const char *domain)
{
	return errstart(elevel, domain);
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
errmsg_internal(const char *fmt, ...)
{
	va_list args;

	va_start(args, fmt);
	vsnprintf(ut_error_message, sizeof(ut_error_message), fmt, args);
	va_end(args);
	return 0;
}

int
errdetail(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

int
errhint(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

void
errfinish(const char *filename pg_attribute_unused(), int lineno pg_attribute_unused(),
		  const char *funcname pg_attribute_unused())
{
	if (ut_error_level >= ERROR) {
		if (PG_exception_stack != NULL)
			pg_re_throw();
		if (ut_error_armed)
			siglongjmp(ut_error_jmp, 1);
		printf("# uncaught ERROR (%d): %s\n", ut_error_code, ut_error_message);
		abort();
	}
}

/* ===== Harness state & counters ===== */

#define UT_MAX_ORIGIN_TX 512

typedef struct UtOriginTxEntry {
	bool in_use;
	TransactionId xid;
	int origin_node;
	ClusterTTStatus status;
	SCN commit_scn;
	bool is_bound;
	bool stale_ambiguous;
} UtOriginTxEntry;

static UtOriginTxEntry ut_origin_tx[UT_MAX_ORIGIN_TX];
static uint64 ut_current_epoch = UT_EPOCH_BASE;
static bool ut_in_recovery = false;
static bool ut_buffer_is_permanent = true;
static bool ut_cond_lock_succeeds = true;
static ClusterSpaceHintResult ut_space_hint_result = CLUSTER_SPACE_HINT_VERSIONED;
static XLogRecPtr ut_next_newpage_lsn = (XLogRecPtr)0x10000;
static bool ut_mutate_lsn_on_cond_lock = false;
static bool ut_mutate_block_scn_on_cond_lock = false;
static Buffer ut_redo_target_buf = 1;
static Buffer ut_redo_target_buf_by_id[2] = { 0, 0 };
static bool ut_redo_buf_locked[UT_MAX_BUFFERS];
static TransactionId ut_current_xid = InvalidTransactionId;
static TransactionId ut_committed_local_xid = InvalidTransactionId;
static TransactionId ut_inprogress_local_xid = InvalidTransactionId;
static bool ut_xlog_needs_flush = false;
static TransactionId ut_freeze_mx_result = InvalidTransactionId;
static uint16 ut_freeze_mx_flags = 0;
static uint16 ut_freeze_mx_hint_mask = 0;
static uint16 ut_freeze_mx_hint_mask2 = 0;

static int ut_remote_resolve_calls = 0;
static int ut_remote_xmin_calls = 0;
static int ut_remote_xmax_calls = 0;
static int ut_scratch_resolve_calls = 0;
static int ut_cond_lock_calls = 0;
static int ut_unlock_calls = 0;
static int ut_space_hint_begins = 0;
static int ut_space_hint_finishes = 0;
static int ut_log_newpage_calls = 0;
static int ut_log_newpage_in_crit = 0;
static int ut_mark_dirty_calls = 0;
static int ut_mark_dirty_hint_calls = 0;
static int ut_cr_gate_calls = 0;
static int ut_native_clog_calls = 0;
static int ut_vm_clear_redo_calls = 0;

static void
ut_reset_counters(void)
{
	ut_remote_resolve_calls = 0;
	ut_remote_xmin_calls = 0;
	ut_remote_xmax_calls = 0;
	ut_scratch_resolve_calls = 0;
	ut_cond_lock_calls = 0;
	ut_unlock_calls = 0;
	ut_space_hint_begins = 0;
	ut_space_hint_finishes = 0;
	ut_log_newpage_calls = 0;
	ut_log_newpage_in_crit = 0;
	ut_mark_dirty_calls = 0;
	ut_mark_dirty_hint_calls = 0;
	ut_cr_gate_calls = 0;
	ut_native_clog_calls = 0;
	ut_vm_clear_redo_calls = 0;
}

static void
ut_reset_all(void)
{
	int i;

	memset(ut_buffers, 0, sizeof(ut_buffers));
	memset(ut_buf_descs, 0, sizeof(ut_buf_descs));
	for (i = 0; i < UT_MAX_BUFFERS; i++) {
		GetBufferDescriptor(i)->buffer_type = BUF_TYPE_CURRENT;
		ut_redo_buf_locked[i] = false;
	}
	memset(ut_origin_tx, 0, sizeof(ut_origin_tx));
	ut_conf.node_count = 4;
	cluster_enabled = true;
	cluster_shared_config = false;
	cluster_node_id = UT_SELF_NODE;
#ifdef ENABLE_INJECTION
	cluster_test_force_visibility_cluster_path = false;
#endif
	cluster_crossnode_runtime_visibility = true;
	cluster_multi_xmax_remote_resolve = true;
	ut_current_epoch = UT_EPOCH_BASE;
	ut_in_recovery = false;
	ut_buffer_is_permanent = true;
	ut_cond_lock_succeeds = true;
	ut_space_hint_result = CLUSTER_SPACE_HINT_VERSIONED;
	ut_mutate_lsn_on_cond_lock = false;
	ut_mutate_block_scn_on_cond_lock = false;
	ut_redo_target_buf = 1;
	ut_redo_target_buf_by_id[0] = 0;
	ut_redo_target_buf_by_id[1] = 0;
	ut_current_xid = InvalidTransactionId;
	ut_committed_local_xid = InvalidTransactionId;
	ut_inprogress_local_xid = InvalidTransactionId;
	ut_xlog_needs_flush = false;
	ut_freeze_mx_result = InvalidTransactionId;
	ut_freeze_mx_flags = 0;
	ut_freeze_mx_hint_mask = 0;
	ut_freeze_mx_hint_mask2 = 0;
	ut_error_armed = false;
	ut_error_level = 0;
	ut_error_code = 0;
	ut_error_message[0] = '\0';
	CritSectionCount = 0;
	cluster_itl_cleanout_batch_reset();
	ut_reset_counters();
}

static void
ut_register_origin_tx(TransactionId xid, int origin_node, ClusterTTStatus status, SCN commit_scn,
					  bool is_bound, bool stale_ambiguous)
{
	int i;

	for (i = 0; i < UT_MAX_ORIGIN_TX; i++) {
		if (!ut_origin_tx[i].in_use || ut_origin_tx[i].xid == xid) {
			ut_origin_tx[i].in_use = true;
			ut_origin_tx[i].xid = xid;
			ut_origin_tx[i].origin_node = origin_node;
			ut_origin_tx[i].status = status;
			ut_origin_tx[i].commit_scn = commit_scn;
			ut_origin_tx[i].is_bound = is_bound;
			ut_origin_tx[i].stale_ambiguous = stale_ambiguous;
			return;
		}
	}
	abort();
}

static const UtOriginTxEntry *
ut_find_origin_tx(TransactionId xid)
{
	int i;

	for (i = 0; i < UT_MAX_ORIGIN_TX; i++) {
		if (ut_origin_tx[i].in_use && ut_origin_tx[i].xid == xid)
			return &ut_origin_tx[i];
	}
	return NULL;
}

/* ===== Authoritative boundary hooks ===== */

int
cluster_conf_node_count(void)
{
	return ut_conf.node_count;
}

uint64
cluster_epoch_get_current(void)
{
	return ut_current_epoch;
}

bool
RecoveryInProgress(void)
{
	return ut_in_recovery;
}

int
cluster_xid_origin_slot(TransactionId xid)
{
	const UtOriginTxEntry *e = ut_find_origin_tx(xid);

	if (e == NULL)
		return -1;
	return e->origin_node;
}

bool
cluster_xid_provably_foreign(TransactionId xid)
{
	const UtOriginTxEntry *e = ut_find_origin_tx(xid);

	return e != NULL && e->origin_node >= 0 && e->origin_node != cluster_node_id;
}

bool
cluster_xid_foreign_class_cheap(TransactionId xid)
{
	return cluster_xid_provably_foreign(xid);
}

bool
cluster_xid_is_mine(TransactionId xid)
{
	const UtOriginTxEntry *e = ut_find_origin_tx(xid);

	return e != NULL && e->origin_node == cluster_node_id;
}

static void
ut_fill_resolve_from_origin(TransactionId raw_xid, ClusterVisXidKind which, SCN read_scn,
							ClusterVisResolve *out)
{
	const UtOriginTxEntry *e = ut_find_origin_tx(raw_xid);

	memset(out, 0, sizeof(*out));
	ut_remote_resolve_calls++;
	if (which == CLUSTER_VIS_XMIN)
		ut_remote_xmin_calls++;
	else
		ut_remote_xmax_calls++;

	if (e == NULL || e->stale_ambiguous) {
		out->evidence = CLUSTER_VIS_EVIDENCE_STALE_OR_AMBIGUOUS;
		out->status = CLUSTER_TT_STATUS_UNKNOWN;
		out->commit_scn = InvalidScn;
		out->diagnostic_reason = "UT_UNPROVABLE_OR_STALE";
		return;
	}

	out->evidence = CLUSTER_VIS_EVIDENCE_REMOTE;
	out->status = e->status;
	out->commit_scn = e->commit_scn;
	out->commit_scn_is_bound = e->is_bound;
	out->ref.origin_node_id = (uint16)(e->origin_node >= 0 ? e->origin_node : UT_PEER_NODE_1);
	out->ref.undo_segment_id
		= (uint16)((uint32)out->ref.origin_node_id * CLUSTER_UNDO_SEGS_PER_INSTANCE + 1);
	out->ref.tt_slot_id = 1;
	out->ref.cluster_epoch = (uint32)ut_current_epoch;
	out->ref.local_xid = raw_xid;
	if (e->status == CLUSTER_TT_STATUS_COMMITTED && !e->is_bound && SCN_VALID(e->commit_scn)) {
		out->ref.cached_commit_scn = e->commit_scn;
		out->ref.has_cached_status = true;
	}
	(void)read_scn;
}

void
cluster_visibility_resolve_tuple(Buffer buffer pg_attribute_unused(),
								 HeapTupleHeader htup pg_attribute_unused(), TransactionId raw_xid,
								 ClusterVisXidKind which, ClusterVisResolve *out)
{
	ut_fill_resolve_from_origin(raw_xid, which, InvalidScn, out);
}

void
cluster_visibility_resolve_tuple_scn(Buffer buffer pg_attribute_unused(),
									 HeapTupleHeader htup pg_attribute_unused(),
									 TransactionId raw_xid, ClusterVisXidKind which, SCN read_scn,
									 ClusterVisResolve *out)
{
	ut_fill_resolve_from_origin(raw_xid, which, read_scn, out);
}

void
cluster_visibility_resolve_from_ref(TransactionId raw_xid,
									const ClusterUndoTTSlotRef *ref pg_attribute_unused(),
									XLogRecPtr anchor_lsn pg_attribute_unused(),
									ClusterVisResolve *out)
{
	ut_fill_resolve_from_origin(raw_xid, CLUSTER_VIS_XMIN, InvalidScn, out);
}

void
cluster_visibility_resolve_from_ref_scn(TransactionId raw_xid,
										const ClusterUndoTTSlotRef *ref pg_attribute_unused(),
										XLogRecPtr anchor_lsn pg_attribute_unused(), SCN read_scn,
										ClusterVisResolve *out)
{
	ut_fill_resolve_from_origin(raw_xid, CLUSTER_VIS_XMIN, read_scn, out);
}

void
cluster_visibility_resolve_scratch_scn(Page page pg_attribute_unused(),
									   uint8 slot_index pg_attribute_unused(),
									   TransactionId raw_xid, SCN read_scn, ClusterVisResolve *out)
{
	ut_scratch_resolve_calls++;
	ut_fill_resolve_from_origin(raw_xid, CLUSTER_VIS_XMIN, read_scn, out);
}

bool
cluster_tuple_has_remote_evidence(Buffer buffer pg_attribute_unused(), HeapTupleHeader tuple)
{
	TransactionId raw_xmin;
	TransactionId raw_xmax;

	if (tuple == NULL)
		return false;
	raw_xmin = HeapTupleHeaderGetRawXmin(tuple);
	if (TransactionIdIsNormal(raw_xmin) && cluster_xid_provably_foreign(raw_xmin))
		return true;
	if ((tuple->t_infomask & (HEAP_XMAX_INVALID | HEAP_XMAX_IS_MULTI)) == 0) {
		raw_xmax = HeapTupleHeaderGetRawXmax(tuple);
		if (TransactionIdIsNormal(raw_xmax) && cluster_xid_provably_foreign(raw_xmax))
			return true;
	}
	return false;
}

bool
cluster_runtime_visibility_try_resolve_remote(int origin_node pg_attribute_unused(),
											  uint32 undo_segment_id pg_attribute_unused(),
											  TransactionId raw_xid,
											  SCN read_scn pg_attribute_unused(),
											  bool authoritative pg_attribute_unused(),
											  bool *out_committed, SCN *out_commit_scn,
											  bool *out_commit_scn_is_bound)
{
	const UtOriginTxEntry *e = ut_find_origin_tx(raw_xid);

	ut_remote_resolve_calls++;
	if (e == NULL || e->stale_ambiguous)
		return false;
	if (e->status == CLUSTER_TT_STATUS_COMMITTED || e->status == CLUSTER_TT_STATUS_CLEANED_OUT) {
		*out_committed = true;
		*out_commit_scn = e->commit_scn;
		*out_commit_scn_is_bound = e->is_bound;
		return true;
	}
	if (e->status == CLUSTER_TT_STATUS_ABORTED || e->status == CLUSTER_TT_STATUS_IN_PROGRESS) {
		*out_committed = false;
		*out_commit_scn = InvalidScn;
		*out_commit_scn_is_bound = false;
		return true;
	}
	return false;
}

/* ===== Buffer, locking, hint WAL, and redo boundary hooks ===== */

bool
ConditionalLockBuffer(Buffer buffer)
{
	ut_cond_lock_calls++;
	if (!ut_cond_lock_succeeds)
		return false;
	if (BufferIsValid(buffer)) {
		Page page = BufferGetPage(buffer);

		if (ut_mutate_lsn_on_cond_lock)
			PageSetLSN(page, PageGetLSN(page) + 0x10);
		if (ut_mutate_block_scn_on_cond_lock)
			((PageHeader)page)->pd_block_scn += 1;
	}
	return true;
}

void
LockBuffer(Buffer buffer pg_attribute_unused(), int mode)
{
	if (mode == BUFFER_LOCK_UNLOCK)
		ut_unlock_calls++;
}

ClusterSpaceHintResult
cluster_space_hint_begin(Buffer buffer pg_attribute_unused(), RfPageProducerBatchV1 *batch)
{
	ut_space_hint_begins++;
	if (batch != NULL)
		memset(batch, 0, sizeof(*batch));
	return ut_space_hint_result;
}

void
cluster_space_hint_finish(Buffer buffer pg_attribute_unused(), bool standard pg_attribute_unused(),
						  const RfPageProducerBatchV1 *batch pg_attribute_unused())
{
	ut_space_hint_finishes++;
}

XLogRecPtr
log_newpage_buffer(Buffer buffer, bool page_std pg_attribute_unused())
{
	XLogRecPtr lsn = ut_next_newpage_lsn;

	ut_next_newpage_lsn += 0x100;
	ut_log_newpage_calls++;
	if (CritSectionCount > 0)
		ut_log_newpage_in_crit++;
	if (BufferIsValid(buffer))
		PageSetLSN(BufferGetPage(buffer), lsn);
	return lsn;
}

void
MarkBufferDirty(Buffer buffer pg_attribute_unused())
{
	ut_mark_dirty_calls++;
}

void
MarkBufferDirtyHint(Buffer buffer pg_attribute_unused(), bool buffer_std pg_attribute_unused())
{
	ut_mark_dirty_hint_calls++;
}

bool
BufferIsPermanent(Buffer buffer pg_attribute_unused())
{
	return ut_buffer_is_permanent;
}

XLogRecPtr
BufferGetLSNAtomic(Buffer buffer)
{
	return PageGetLSN(BufferGetPage(buffer));
}

BlockNumber
BufferGetBlockNumber(Buffer buffer pg_attribute_unused())
{
	return UT_TEST_BLOCK;
}

void
BufferGetTag(Buffer buffer pg_attribute_unused(), RelFileLocator *rlocator, ForkNumber *fork,
			 BlockNumber *block)
{
	rlocator->spcOid = 1663;
	rlocator->dbOid = 5;
	rlocator->relNumber = 16389;
	*fork = MAIN_FORKNUM;
	*block = UT_TEST_BLOCK;
}

bool
cluster_bufmgr_block_write_permitted(Buffer buf pg_attribute_unused())
{
	return true;
}

void
ReleaseBuffer(Buffer buffer pg_attribute_unused())
{}

void
UnlockReleaseBuffer(Buffer buffer)
{
	if (buffer >= 1 && buffer <= UT_MAX_BUFFERS)
		ut_redo_buf_locked[buffer - 1] = false;
	ut_unlock_calls++;
}

XLogRedoAction
XLogReadBufferForRedo(XLogReaderState *record pg_attribute_unused(), uint8 block_id, Buffer *buffer)
{
	Buffer target = ut_redo_target_buf;

	if (block_id < 2 && ut_redo_target_buf_by_id[block_id] != 0)
		target = ut_redo_target_buf_by_id[block_id];
	*buffer = target;
	ut_redo_buf_locked[target - 1] = true;
	return BLK_NEEDS_REDO;
}

Buffer
XLogInitBufferForRedo(XLogReaderState *record, uint8 block_id)
{
	Buffer buf;

	(void)XLogReadBufferForRedo(record, block_id, &buf);
	return buf;
}

XLogRedoAction
XLogReadBufferForRedoExtended(XLogReaderState *record, uint8 block_id,
							  ReadBufferMode mode pg_attribute_unused(),
							  bool get_cleanup_lock pg_attribute_unused(), Buffer *buffer)
{
	return XLogReadBufferForRedo(record, block_id, buffer);
}

void
visibilitymap_clear_redo(XLogReaderState *record pg_attribute_unused(),
						 RelFileLocator locator pg_attribute_unused(),
						 BlockNumber blkno pg_attribute_unused(), uint8 flags pg_attribute_unused())
{
	ut_vm_clear_redo_calls++;
}

bool
visibilitymap_set_versioned_redo(XLogReaderState *record pg_attribute_unused(),
								 RelFileLocator locator pg_attribute_unused(),
								 BlockNumber blkno pg_attribute_unused(),
								 uint8 flags pg_attribute_unused())
{
	return true;
}

void
visibilitymap_pin(Relation rel pg_attribute_unused(), BlockNumber blkno pg_attribute_unused(),
				  Buffer *vmbuf pg_attribute_unused())
{
	abort();
}

void
visibilitymap_set(Relation rel pg_attribute_unused(), BlockNumber blkno pg_attribute_unused(),
				  Buffer heapbuf pg_attribute_unused(), XLogRecPtr recptr pg_attribute_unused(),
				  Buffer vmbuf pg_attribute_unused(), TransactionId cutoff pg_attribute_unused(),
				  uint8 flags pg_attribute_unused(),
				  const struct ClusterSpaceIdentity *identity pg_attribute_unused())
{
	abort();
}

Relation
CreateFakeRelcacheEntry(RelFileLocator rlocator pg_attribute_unused())
{
	abort();
}

void
FreeFakeRelcacheEntry(Relation fakerel pg_attribute_unused())
{
	abort();
}

void
XLogRecordPageWithFreeSpace(RelFileLocator rlocator pg_attribute_unused(),
							BlockNumber block pg_attribute_unused(),
							Size space pg_attribute_unused())
{}

void
ResolveRecoveryConflictWithSnapshot(TransactionId xid pg_attribute_unused(),
									bool isCatalog pg_attribute_unused(),
									RelFileLocator locator pg_attribute_unused())
{}

bool
DataChecksumsEnabled(void)
{
	return false;
}

/* ===== Native transaction / CR / diagnostic stubs ===== */

bool
TransactionIdIsCurrentTransactionId(TransactionId xid)
{
	return TransactionIdIsValid(ut_current_xid) && TransactionIdEquals(xid, ut_current_xid);
}

TransactionId
GetTopTransactionIdIfAny(void)
{
	return ut_current_xid;
}

bool
TransactionIdDidCommit(TransactionId xid)
{
	ut_native_clog_calls++;
	return TransactionIdIsValid(ut_committed_local_xid)
		   && TransactionIdEquals(xid, ut_committed_local_xid);
}

bool
TransactionIdIsInProgress(TransactionId xid)
{
	ut_native_clog_calls++;
	return TransactionIdIsValid(ut_inprogress_local_xid)
		   && TransactionIdEquals(xid, ut_inprogress_local_xid);
}

bool
TransactionIdPrecedes(TransactionId id1, TransactionId id2)
{
	int32 diff;

	if (!TransactionIdIsNormal(id1) || !TransactionIdIsNormal(id2))
		return id1 < id2;
	diff = (int32)(id1 - id2);
	return diff < 0;
}

bool
TransactionIdPrecedesOrEquals(TransactionId id1, TransactionId id2)
{
	int32 diff;

	if (!TransactionIdIsNormal(id1) || !TransactionIdIsNormal(id2))
		return id1 <= id2;
	diff = (int32)(id1 - id2);
	return diff <= 0;
}

bool
MultiXactIdPrecedes(MultiXactId multi1, MultiXactId multi2)
{
	int32 diff = (int32)(multi1 - multi2);

	return diff < 0;
}

bool
XidInMVCCSnapshot(TransactionId xid pg_attribute_unused(), Snapshot snapshot pg_attribute_unused())
{
	ut_native_clog_calls++;
	return false;
}

bool
MultiXactIdIsRunning(MultiXactId multi pg_attribute_unused(), bool isLockOnly pg_attribute_unused())
{
	ut_native_clog_calls++;
	return false;
}

TransactionId
HeapTupleGetUpdateXid(HeapTupleHeader tuple pg_attribute_unused())
{
	ut_native_clog_calls++;
	return InvalidTransactionId;
}

CommandId
HeapTupleHeaderGetCmin(HeapTupleHeader tup pg_attribute_unused())
{
	return FirstCommandId;
}

CommandId
HeapTupleHeaderGetCmax(HeapTupleHeader tup pg_attribute_unused())
{
	return FirstCommandId;
}

XLogRecPtr
TransactionIdGetCommitLSN(TransactionId xid pg_attribute_unused())
{
	return ut_xlog_needs_flush ? (XLogRecPtr)0x5000 : InvalidXLogRecPtr;
}

bool
XLogNeedsFlush(XLogRecPtr record pg_attribute_unused())
{
	return ut_xlog_needs_flush;
}

bool
ItemPointerEquals(ItemPointer pointer1, ItemPointer pointer2)
{
	return ItemPointerGetBlockNumber(pointer1) == ItemPointerGetBlockNumber(pointer2)
		   && ItemPointerGetOffsetNumber(pointer1) == ItemPointerGetOffsetNumber(pointer2);
}

bool
cluster_cr_no_peer_fastpath_eligible(Snapshot snapshot pg_attribute_unused())
{
	return false;
}

ClusterCrVerdict
cluster_cr_satisfies_mvcc(HeapTuple htup pg_attribute_unused(),
						  Snapshot snapshot pg_attribute_unused(),
						  Buffer buffer pg_attribute_unused(), bool *visible pg_attribute_unused())
{
	ut_cr_gate_calls++;
	return CLUSTER_CR_NOT_APPLICABLE;
}

bool
cluster_merged_any_remote_materialized(void)
{
	return false;
}

bool
cluster_merged_instance_is_materialized(int origin_node pg_attribute_unused())
{
	return false;
}

int
cluster_mxid_origin_slot(MultiXactId mxid pg_attribute_unused())
{
	return -1;
}

ClusterSemanticAdmissionResult
cluster_multixact_source_dispatch(ClusterMultiXactSourceOp op pg_attribute_unused(),
								  const ClusterMultiXactSourceRequest *req pg_attribute_unused(),
								  ClusterMultiXactSourceResult *res pg_attribute_unused())
{
	return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
}

ClusterSemanticAdmissionResult
cluster_multixact_remote_xmax_visibility_dispatch(
	const ClusterMultiXactSourceRequest *req pg_attribute_unused(),
	ClusterMultiXactSourceResult *res pg_attribute_unused())
{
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

void
cluster_catalog_stats_vis_resolve_inc(void)
{}

void
cluster_catalog_stats_vis_unknown_inc(void)
{}

int
GetCurrentTransactionNestLevel(void)
{
	return 1;
}

void *
ShmemInitStruct(const char *name pg_attribute_unused(), Size size pg_attribute_unused(),
				bool *foundPtr)
{
	if (foundPtr != NULL)
		*foundPtr = false;
	return NULL;
}

void
cluster_shmem_register_region(const ClusterShmemRegion *region pg_attribute_unused())
{}

void
pfree(void *pointer)
{
	free(pointer);
}

struct varlena *
detoast_external_attr(struct varlena *attr)
{
	return attr;
}

void
heap_deform_tuple(HeapTuple tuple pg_attribute_unused(), TupleDesc tupleDesc, Datum *values,
				  bool *isnull)
{
	int i;

	for (i = 0; i < tupleDesc->natts; i++) {
		values[i] = (Datum)0;
		isnull[i] = false;
	}
}

HeapTuple
heap_form_tuple(TupleDesc tupleDescriptor, Datum *values pg_attribute_unused(),
				bool *isnull pg_attribute_unused())
{
	Size data_len = MAXALIGN(SizeofHeapTupleHeader) + 8;
	HeapTuple htup = (HeapTuple)calloc(1, sizeof(HeapTupleData) + data_len);

	UT_ASSERT_NOT_NULL(htup);
	htup->t_len = (uint32)data_len;
	htup->t_data = (HeapTupleHeader)((char *)htup + sizeof(HeapTupleData));
	htup->t_data->t_hoff = MAXALIGN(SizeofHeapTupleHeader);
	HeapTupleHeaderSetNatts(htup->t_data, tupleDescriptor->natts);
	ClusterHeapTupleHeaderInitItlSlot(htup->t_data);
	return htup;
}

static TransactionId
FreezeMultiXactId(MultiXactId multi pg_attribute_unused(), uint16 t_infomask pg_attribute_unused(),
				  const struct VacuumCutoffs *cutoffs pg_attribute_unused(), uint16 *flags,
				  HeapPageFreeze *pagefrz)
{
	*flags = ut_freeze_mx_flags;
	if ((ut_freeze_mx_flags & 0x0001) == 0)
		pagefrz->freeze_required = true;
	return ut_freeze_mx_result;
}

static void
GetMultiXactIdHintBits(MultiXactId multi pg_attribute_unused(), uint16 *new_infomask,
					   uint16 *new_infomask2)
{
	*new_infomask = ut_freeze_mx_hint_mask;
	*new_infomask2 = ut_freeze_mx_hint_mask2;
}

bool
heap_tuple_should_freeze(HeapTupleHeader tuple pg_attribute_unused(),
						 const struct VacuumCutoffs *cutoffs pg_attribute_unused(),
						 TransactionId *NoFreezePageRelfrozenXid pg_attribute_unused(),
						 MultiXactId *NoFreezePageRelminMxid pg_attribute_unused())
{
	return false;
}

/* Real production bodies extracted from cluster and heap sources. */
#include "test_cluster_heap_small_scn.inc"
#include "test_cluster_heap_small_native.inc"
#include "test_cluster_g8b_cmx_plan.inc"
#include "test_cluster_g8b_ctrc_plan.inc"
#include "test_cluster_g8b_toast_flatten.inc"
#include "test_cluster_g8b_freeze.inc"
#include "test_cluster_g8b_hot_needs_full.inc"

/* ===== Real page / tuple / ITL / WAL construction helpers ===== */

static UBA
ut_make_uba(uint16 origin_node, uint16 tt_slot_offset)
{
	uint32 seg = (uint32)origin_node * CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;

	return uba_encode(seg, 1, (uint16)(tt_slot_offset % TT_SLOTS_PER_SEGMENT), 0);
}

static void
ut_init_v2_page(Page page)
{
	PageInitHeapPage(page, BLCKSZ, 0);
	PageSetLSN(page, (XLogRecPtr)0x1000);
	((PageHeader)page)->pd_block_scn = scn_encode(UT_SELF_NODE, 10);
}

static void
ut_init_v1_392b_page(Page page)
{
	PageHeader hdr = (PageHeader)page;

	PageInit(page, BLCKSZ, CLUSTER_ITL_SPECIAL_SIZE_V1);
	hdr->pd_flags |= PD_HAS_ITL;
	memset(PageGetSpecialPointer(page), 0, CLUSTER_ITL_SPECIAL_SIZE_V1);
	PageSetLSN(page, (XLogRecPtr)0x1000);
	hdr->pd_block_scn = scn_encode(UT_SELF_NODE, 10);
}

static OffsetNumber
ut_add_tuple(Page page, TransactionId xmin, TransactionId xmax, uint16 infomask, uint16 infomask2,
			 uint8 itl_slot_idx, BlockNumber blkno, OffsetNumber ctid_off, Size payload_len)
{
	PGAlignedBlock buf;
	HeapTupleHeader hdr = (HeapTupleHeader)buf.data;
	Size total_len = MAXALIGN(SizeofHeapTupleHeader) + payload_len;
	OffsetNumber off;

	UT_ASSERT(total_len <= BLCKSZ);
	memset(&buf, 0, sizeof(buf));
	hdr->t_hoff = MAXALIGN(SizeofHeapTupleHeader);
	hdr->t_infomask = infomask;
	hdr->t_infomask2 = infomask2 | 1;
	ClusterHeapTupleHeaderInitItlSlot(hdr);
	hdr->t_itl_slot_idx = itl_slot_idx;
	HeapTupleHeaderSetXmin(hdr, xmin);
	HeapTupleHeaderSetCmin(hdr, FirstCommandId);
	HeapTupleHeaderSetXmax(hdr, xmax);
	if (payload_len > 0)
		memset(buf.data + hdr->t_hoff, 0x5A, payload_len);
	off = PageAddItem(page, (Item)buf.data, total_len, InvalidOffsetNumber, false, true);
	UT_ASSERT(off != InvalidOffsetNumber);
	if (off != InvalidOffsetNumber) {
		HeapTupleHeader installed = (HeapTupleHeader)PageGetItem(page, PageGetItemId(page, off));

		ItemPointerSet(&installed->t_ctid, blkno, ctid_off == InvalidOffsetNumber ? off : ctid_off);
	}
	return off;
}

static HeapTupleHeader
ut_get_tuple(Page page, OffsetNumber off)
{
	ItemId item = PageGetItemId(page, off);

	UT_ASSERT(ItemIdIsNormal(item));
	return (HeapTupleHeader)PageGetItem(page, item);
}

static void
ut_load_heaptuple(Page page, OffsetNumber off, BlockNumber blkno, HeapTupleData *out)
{
	ItemId item = PageGetItemId(page, off);

	memset(out, 0, sizeof(*out));
	out->t_len = ItemIdGetLength(item);
	out->t_data = (HeapTupleHeader)PageGetItem(page, item);
	ItemPointerSet(&out->t_self, blkno, off);
	out->t_tableOid = 16389;
}

static void
ut_setup_itl_slot(Page page, uint8 slot_idx, TransactionId xid, ClusterItlFlags flags, uint16 wrap,
				  SCN write_scn, SCN commit_scn, uint16 origin_node, uint16 tt_slot_offset)
{
	ClusterItlSlotData *slot = &ClusterPageGetItlSlots(page)[slot_idx];

	memset(slot, 0, sizeof(*slot));
	slot->xid = xid;
	slot->wrap = wrap;
	slot->flags = flags;
	slot->lock_count = 0;
	slot->undo_segment_head = ut_make_uba(origin_node, tt_slot_offset);
	slot->write_scn = write_scn;
	slot->commit_scn = commit_scn;
	slot->first_change_lsn = InvalidXLogRecPtr;
}

static void
ut_make_snapshot(SnapshotData *snap, SCN read_scn, uint64 read_epoch)
{
	memset(snap, 0, sizeof(*snap));
	snap->snapshot_type = SNAPSHOT_MVCC;
	snap->cluster_source = (uint8)SNAPSHOT_SOURCE_CLUSTER;
	snap->read_scn = read_scn;
	snap->read_epoch = read_epoch;
	snap->xmin = FirstNormalTransactionId;
	snap->xmax = 100000;
	snap->curcid = FirstCommandId;
}

static bool
ut_eval_mvcc(Buffer buf, OffsetNumber off, Snapshot snap, bool *caught_error, int *errcode_out)
{
	HeapTupleData htup;
	volatile bool visible = false;

	ut_load_heaptuple(BufferGetPage(buf), off, UT_TEST_BLOCK, &htup);
	ut_error_code = 0;
	ut_error_level = 0;
	ut_error_armed = true;
	if (sigsetjmp(ut_error_jmp, 1) == 0) {
		visible = cluster_heap_test_satisfies_mvcc(&htup, snap, buf);
		ut_error_armed = false;
		if (caught_error != NULL)
			*caught_error = false;
	} else {
		ut_error_armed = false;
		if (caught_error != NULL)
			*caught_error = true;
		if (errcode_out != NULL)
			*errcode_out = ut_error_code;
		return false;
	}
	if (errcode_out != NULL)
		*errcode_out = 0;
	return visible;
}

typedef struct UtWalFixture {
	XLogReaderState reader;
	DecodedXLogRecord *decoded;
	PGAlignedBlock main_data;
	PGAlignedBlock blk_data;
} UtWalFixture;

static void
ut_wal_fixture_init(UtWalFixture *f, uint8 rmid, uint8 opcode, TransactionId xid, XLogRecPtr lsn)
{
	DecodedBkpBlock *blk;

	memset(f, 0, sizeof(*f));
	f->decoded = (DecodedXLogRecord *)calloc(1, offsetof(DecodedXLogRecord, blocks)
													+ 2 * sizeof(DecodedBkpBlock));
	UT_ASSERT_NOT_NULL(f->decoded);
	f->reader.record = f->decoded;
	f->reader.EndRecPtr = lsn;
	f->decoded->header.xl_rmid = rmid;
	f->decoded->header.xl_info = opcode;
	f->decoded->header.xl_xid = xid;
	f->decoded->max_block_id = 0;
	f->decoded->main_data = f->main_data.data;
	blk = &f->decoded->blocks[0];
	blk->in_use = true;
	blk->rlocator.spcOid = 1663;
	blk->rlocator.dbOid = 5;
	blk->rlocator.relNumber = 16389;
	blk->forknum = MAIN_FORKNUM;
	blk->blkno = UT_TEST_BLOCK;
}

static void
ut_wal_fixture_free(UtWalFixture *f)
{
	free(f->decoded);
	f->decoded = NULL;
}

static Size
ut_append_itl_delta_v4(char *dst, uint8 slot_idx, uint16 flags_after, TransactionId xid,
					   SCN write_scn, UBA uba)
{
	xl_heap_itl_delta_block hdr;
	xl_heap_itl_delta_v3 delta;
	Size off = offsetof(xl_heap_itl_delta_block, deltas);

	memset(&hdr, 0, sizeof(hdr));
	memset(&delta, 0, sizeof(delta));
	hdr.ndeltas = 1;
	hdr.format_version = CLUSTER_ITL_DELTA_FORMAT_V4;
	delta.slot_idx = slot_idx;
	delta.flags_after = flags_after;
	delta.xid = xid;
	delta.write_scn = write_scn;
	delta.undo_segment_head = uba;
	memcpy(dst, &hdr, off);
	memcpy(dst + off, &delta, sizeof(delta));
	return off + sizeof(delta);
}

static Size
ut_append_itl_delta_v3(char *dst, uint8 slot_idx, uint16 flags_after, TransactionId xid,
					   SCN write_scn, UBA uba)
{
	xl_heap_itl_delta_block hdr;
	xl_heap_itl_delta_v3 delta;
	Size off = offsetof(xl_heap_itl_delta_block, deltas);

	memset(&hdr, 0, sizeof(hdr));
	memset(&delta, 0, sizeof(delta));
	hdr.ndeltas = 1;
	hdr.format_version = CLUSTER_ITL_DELTA_FORMAT_V3;
	delta.slot_idx = slot_idx;
	delta.flags_after = flags_after;
	delta.xid = xid;
	delta.write_scn = write_scn;
	delta.undo_segment_head = uba;
	memcpy(dst, &hdr, off);
	memcpy(dst + off, &delta, sizeof(delta));
	return off + sizeof(delta);
}

/* =========================================================================
 * P1: A1 terminal census marks xmin/xmax CLEANED, advances upper_scn, sets
 *     ITL_SLOT_META_TUPLES_CLEANED; after slot reuse, read_scn >= upper_scn
 *     decides new row visible and updated/deleted old row invisible with 0 RPC.
 * ========================================================================= */
UT_TEST(test_cleanout_p1_a1_terminal_census_marks_xmin_xmax_and_zero_rpc)
{
	Page page;
	ClusterItlSlotData *slots;
	OffsetNumber off_live[4];
	OffsetNumber off_old_updated;
	OffsetNumber off_new_updated;
	OffsetNumber off_deleted;
	SnapshotData snap;
	bool caught = false;
	int i;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	UT_ASSERT(PageHasItlCleanoutHeader(page));
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), InvalidScn);

	/* Fill all 8 ITL slots as committed remote DATA transactions. */
	for (i = 0; i < CLUSTER_ITL_INITRANS_DEFAULT; i++) {
		TransactionId xid = 1000 + (TransactionId)i;
		SCN wscn = scn_encode(UT_PEER_NODE_1, 100 + (uint64)i * 10);
		SCN cscn = scn_encode(UT_PEER_NODE_1, 200 + (uint64)i * 20);

		ut_setup_itl_slot(page, (uint8)i, xid, ITL_FLAG_COMMITTED, 1, wscn, cscn, UT_PEER_NODE_1,
						  (uint16)i);
		ut_register_origin_tx(xid, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED, cscn, false, false);
	}

	/* 4 live inserted rows (slots 0..3). */
	for (i = 0; i < 4; i++)
		off_live[i]
			= ut_add_tuple(page, 1000 + (TransactionId)i, InvalidTransactionId, HEAP_XMAX_INVALID,
						   0, (uint8)i, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	/* Updated chain: old tuple xmin=1004, xmax=1005, t_itl_slot_idx overwritten to 5. */
	off_old_updated = ut_add_tuple(page, 1004, 1005, 0, HEAP_HOT_UPDATED, 5, UT_TEST_BLOCK,
								   InvalidOffsetNumber, 8);
	off_new_updated = ut_add_tuple(page, 1005, InvalidTransactionId, HEAP_XMAX_INVALID,
								   HEAP_ONLY_TUPLE, 5, UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	ItemPointerSet(&ut_get_tuple(page, off_old_updated)->t_ctid, UT_TEST_BLOCK, off_new_updated);

	/* Deleted row: xmin=1006, xmax=1007, t_itl_slot_idx overwritten to 7. */
	off_deleted = ut_add_tuple(page, 1006, 1007, 0, 0, 7, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	/* Run A1 cleanout across all 8 committed DATA slots (cross_slot_allowed=true). */
	slots = ClusterPageGetItlSlots(page);
	for (i = 0; i < CLUSTER_ITL_INITRANS_DEFAULT; i++)
		(void)cluster_itl_cleanout_committed_slot_tuples(page, (uint8)i, &slots[i], true);

	/* Upper SCN must reach max(commit_scn) = slot 7 (local=340). */
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), scn_encode(UT_PEER_NODE_1, 340));

	/* All 8 slots carry ITL_SLOT_META_TUPLES_CLEANED. */
	for (i = 0; i < CLUSTER_ITL_INITRANS_DEFAULT; i++)
		UT_ASSERT((slots[i].lock_count & ITL_SLOT_META_TUPLES_CLEANED) != 0);

	/* Live rows carry XMIN_CLEANED and NOT XMAX_CLEANED. */
	for (i = 0; i < 4; i++) {
		uint16 m2 = ut_get_tuple(page, off_live[i])->t_infomask2;

		UT_ASSERT((m2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
		UT_ASSERT((m2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
	}

	/* Updated old row & deleted row carry BOTH XMIN_CLEANED (cross-slot) and XMAX_CLEANED. */
	UT_ASSERT((ut_get_tuple(page, off_old_updated)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK)
			  == HEAP2_CLUSTER_CLEANED_MASK);
	UT_ASSERT((ut_get_tuple(page, off_new_updated)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT((ut_get_tuple(page, off_deleted)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK)
			  == HEAP2_CLUSTER_CLEANED_MASK);

	/* Overwrite/reuse all 8 ITL slots with newer unrelated transactions. */
	for (i = 0; i < CLUSTER_ITL_INITRANS_DEFAULT; i++) {
		TransactionId newer = 2000 + (TransactionId)i;

		cluster_itl_stamp_active(1, (uint8)i, newer, scn_encode(UT_PEER_NODE_2, 500 + (uint64)i),
								 ut_make_uba(UT_PEER_NODE_2, (uint16)i));
		UT_ASSERT_EQ(slots[i].lock_count & ITL_SLOT_META_TUPLES_CLEANED, 0);
	}

	/* Reader with read_scn >= upper_scn must resolve every tuple with ZERO remote RPCs. */
	ut_reset_counters();
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 400), UT_EPOCH_BASE);

	for (i = 0; i < 4; i++) {
		UT_ASSERT(ut_eval_mvcc(1, off_live[i], &snap, &caught, NULL));
		UT_ASSERT(!caught);
	}
	UT_ASSERT(!ut_eval_mvcc(1, off_old_updated, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(ut_eval_mvcc(1, off_new_updated, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(!ut_eval_mvcc(1, off_deleted, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 0);
}

/* =========================================================================
 * P2: A2 reuse fallback cleans an uncleaned COMMITTED slot before overwrite,
 *     and skips idempotently when ITL_SLOT_META_TUPLES_CLEANED is already set.
 * ========================================================================= */
UT_TEST(test_cleanout_p2_a2_reuse_fallback_and_a1_skip_idempotent)
{
	Page page;
	ClusterItlSlotData *slots;
	OffsetNumber off_a2;
	OffsetNumber off_a1;
	SCN scn_a2 = scn_encode(UT_PEER_NODE_1, 310);
	SCN scn_a1 = scn_encode(UT_PEER_NODE_2, 260);
	uint16 first_changes;
	uint16 second_changes;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	/* Slot 0: COMMITTED without A1 cleanout (TUPLES_CLEANED == 0). */
	ut_setup_itl_slot(page, 0, 1100, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 300), scn_a2,
					  UT_PEER_NODE_1, 0);
	off_a2 = ut_add_tuple(page, 1100, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0, UT_TEST_BLOCK,
						  InvalidOffsetNumber, 8);

	/* Slot 1: COMMITTED and cleaned by A1 first. */
	ut_setup_itl_slot(page, 1, 1101, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_2, 250), scn_a1,
					  UT_PEER_NODE_2, 1);
	off_a1 = ut_add_tuple(page, 1101, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 1, UT_TEST_BLOCK,
						  InvalidOffsetNumber, 8);

	slots = ClusterPageGetItlSlots(page);
	first_changes = cluster_itl_cleanout_committed_slot_tuples(page, 1, &slots[1], true);
	UT_ASSERT_EQ(first_changes, 1);
	UT_ASSERT((slots[1].lock_count & ITL_SLOT_META_TUPLES_CLEANED) != 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), scn_a1);

	/* Second call on A1-cleaned slot must be an O(1) idempotent no-op. */
	second_changes = cluster_itl_cleanout_committed_slot_tuples(page, 1, &slots[1], true);
	UT_ASSERT_EQ(second_changes, 0);

	/* Reusing slot 0 via cluster_itl_stamp_active must trigger A2 cleanout before overwrite. */
	UT_ASSERT((ut_get_tuple(page, off_a2)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) == 0);
	cluster_itl_stamp_active(1, 0, 1200, scn_encode(UT_PEER_NODE_3, 400),
							 ut_make_uba(UT_PEER_NODE_3, 2));
	UT_ASSERT((ut_get_tuple(page, off_a2)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), scn_a2);
	UT_ASSERT_EQ(slots[0].xid, 1200);
	UT_ASSERT_EQ(slots[0].flags, ITL_FLAG_ACTIVE);
	UT_ASSERT_EQ(slots[0].lock_count & ITL_SLOT_META_TUPLES_CLEANED, 0);

	/* Reusing A1-cleaned slot 1 clears TUPLES_CLEANED for the new ACTIVE occupant. */
	cluster_itl_stamp_active(1, 1, 1201, scn_encode(UT_PEER_NODE_3, 410),
							 ut_make_uba(UT_PEER_NODE_3, 3));
	UT_ASSERT((ut_get_tuple(page, off_a1)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT_EQ(slots[1].lock_count & ITL_SLOT_META_TUPLES_CLEANED, 0);
	/* Upper SCN remains monotonically at max(scn_a1, scn_a2) = scn_a2. */
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), scn_a2);
}

/* =========================================================================
 * P3: 20 rounds of out-of-order commit SCN reuse; upper_scn reaches 500
 *     monotonically; read_scn=500 gets 0 RPC; read_scn=250 falls back and
 *     accurately distinguishes commit_scn <= 250 from > 250.
 * ========================================================================= */
UT_TEST(test_cleanout_p3_multi_round_monotone_upper_and_older_snapshot_fallback)
{
	static const uint64 commit_locals[20] = { 100, 300, 200, 500, 150, 420, 180, 250, 310, 120,
											  490, 240, 260, 110, 480, 230, 350, 190, 251, 249 };
	Page page;
	ClusterItlSlotData *slots;
	OffsetNumber offs[20];
	SnapshotData snap_hi;
	SnapshotData snap_mid;
	bool caught = false;
	int i;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	slots = ClusterPageGetItlSlots(page);

	for (i = 0; i < 20; i++) {
		uint8 slot_idx = (uint8)(i % CLUSTER_ITL_INITRANS_DEFAULT);
		TransactionId xid = 3000 + (TransactionId)i;
		uint16 origin = (uint16)(1 + (i % 3));
		SCN wscn = scn_encode(origin, 50 + (uint64)i);
		SCN cscn = scn_encode(origin, commit_locals[i]);

		ut_register_origin_tx(xid, origin, CLUSTER_TT_STATUS_COMMITTED, cscn, false, false);
		if (slots[slot_idx].flags == ITL_FLAG_COMMITTED)
			(void)cluster_itl_cleanout_committed_slot_tuples(page, slot_idx, &slots[slot_idx],
															 true);
		cluster_itl_stamp_active(1, slot_idx, xid, wscn, ut_make_uba(origin, (uint16)i));
		offs[i] = ut_add_tuple(page, xid, InvalidTransactionId, HEAP_XMAX_INVALID, 0, slot_idx,
							   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
		/* Commit this slot so the next round cleans it out. */
		slots[slot_idx].flags = ITL_FLAG_COMMITTED;
		slots[slot_idx].commit_scn = cscn;
	}

	/* Clean out the final 8 resident committed slots too. */
	for (i = 0; i < CLUSTER_ITL_INITRANS_DEFAULT; i++)
		(void)cluster_itl_cleanout_committed_slot_tuples(page, (uint8)i, &slots[i], true);

	UT_ASSERT_EQ(scn_local(ClusterPageGetItlCleanoutUpperScn(page)), 500);

	/* read_scn = 500: all 20 tuples visible with ZERO remote RPCs. */
	ut_reset_counters();
	ut_make_snapshot(&snap_hi, scn_encode(UT_SELF_NODE, 500), UT_EPOCH_BASE);
	for (i = 0; i < 20; i++) {
		UT_ASSERT(ut_eval_mvcc(1, offs[i], &snap_hi, &caught, NULL));
		UT_ASSERT(!caught);
	}
	UT_ASSERT_EQ(ut_remote_resolve_calls, 0);

	/* read_scn = 250 (< 500): fastpath must NOT fire; fallback resolves exact visibility. */
	ut_reset_counters();
	ut_make_snapshot(&snap_mid, scn_encode(UT_SELF_NODE, 250), UT_EPOCH_BASE);
	for (i = 0; i < 20; i++) {
		bool expected = (commit_locals[i] <= 250);
		bool actual = ut_eval_mvcc(1, offs[i], &snap_mid, &caught, NULL);

		UT_ASSERT(!caught);
		UT_ASSERT_EQ(actual, expected);
	}
	UT_ASSERT_EQ(ut_remote_resolve_calls, 20);
}

/* =========================================================================
 * P4 (+ R6): B1 reader resident-X batch cleanout promotes exact slots, handles
 *            COMMITTED_BOUND without stamping non-exact SCN into slot, writes
 *            one single XLOG_FPI_FOR_HINT, and drops subsequent scan to 0 RPC;
 *            also verifies R6 S-mode non-blocking skip emits zero PCM/hint work.
 * ========================================================================= */
UT_TEST(test_cleanout_p4_b1_reader_resident_x_batch_fpi)
{
	Page page;
	ClusterItlSlotData *slots;
	ClusterPageCleanoutBatch batch;
	OffsetNumber off_exact;
	OffsetNumber off_bound;
	SnapshotData snap;
	SCN exact_scn = scn_encode(UT_PEER_NODE_1, 600);
	SCN bound_scn = scn_encode(UT_PEER_NODE_2, 650);
	bool caught = false;

	ut_reset_all();
	UT_ASSERT_EQ(CLUSTER_PAGE_CLEANOUT_BATCH_MAX, 256);

	cluster_shared_config = true;
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	slots = ClusterPageGetItlSlots(page);

	/* Slot 0: ACTIVE remote tx whose exact commit_scn was resolved via RPC. */
	ut_setup_itl_slot(page, 0, 4100, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 590),
					  InvalidScn, UT_PEER_NODE_1, 0);
	off_exact = ut_add_tuple(page, 4100, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
							 UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	ut_register_origin_tx(4100, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED, exact_scn, false,
						  false);

	/* Slot 1: ACTIVE remote tx whose origin returned COMMITTED_BOUND (must NOT stamp slot). */
	ut_setup_itl_slot(page, 1, 4101, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_2, 610),
					  InvalidScn, UT_PEER_NODE_2, 1);
	off_bound = ut_add_tuple(page, 4101, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 1,
							 UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	ut_register_origin_tx(4101, UT_PEER_NODE_2, CLUSTER_TT_STATUS_COMMITTED, bound_scn, true,
						  false);

	/* R6 check first: reader holds only S -> ConditionalLockBuffer returns false, 0 mutations. */
	ut_cond_lock_succeeds = false;
	cluster_itl_cleanout_batch_begin(1, PageGetLSN(page), ((PageHeader)page)->pd_block_scn,
									 scn_encode(UT_SELF_NODE, 700));
	UT_ASSERT(cluster_itl_cleanout_batch_active_for(1, scn_encode(UT_SELF_NODE, 700)));
	cluster_itl_cleanout_batch_note(1, 4100, exact_scn, 0, true, true);
	cluster_itl_cleanout_batch_note(1, 4101, bound_scn, CLUSTER_ITL_SLOT_UNALLOCATED, true, false);
	UT_ASSERT(cluster_itl_cleanout_batch_end(&batch));
	UT_ASSERT_EQ(batch.count, 2);

	UT_ASSERT(!cluster_itl_cleanout_reader_batch_try(1, &batch));
	UT_ASSERT_EQ(ut_cond_lock_calls, 1);
	UT_ASSERT_EQ(ut_space_hint_begins, 0);
	UT_ASSERT_EQ(ut_space_hint_finishes, 0);
	UT_ASSERT_EQ(ut_unlock_calls, 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), InvalidScn);
	UT_ASSERT((ut_get_tuple(page, off_exact)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) == 0);

	/* Now reader holds resident X -> ConditionalLockBuffer succeeds, 1 single hint FPI. */
	ut_reset_counters();
	ut_cond_lock_succeeds = true;
	UT_ASSERT(cluster_itl_cleanout_reader_batch_try(1, &batch));
	UT_ASSERT_EQ(ut_cond_lock_calls, 1);
	UT_ASSERT_EQ(ut_space_hint_begins, 1);
	UT_ASSERT_EQ(ut_space_hint_finishes, 1);
	UT_ASSERT_EQ(ut_unlock_calls, 1);

	/* Slot 0 promoted to ITL_FLAG_COMMITTED + exact_scn; slot 1 NOT stamped with bound_scn. */
	UT_ASSERT_EQ(slots[0].flags, ITL_FLAG_COMMITTED);
	UT_ASSERT_EQ(slots[0].commit_scn, exact_scn);
	UT_ASSERT((slots[0].lock_count & ITL_SLOT_META_TUPLES_CLEANED) != 0);
	UT_ASSERT_EQ(slots[1].flags, ITL_FLAG_ACTIVE);
	UT_ASSERT_EQ(slots[1].commit_scn, InvalidScn);

	/* Both tuples marked XMIN_CLEANED and page upper_scn == max(exact_scn, bound_scn) = 650. */
	UT_ASSERT((ut_get_tuple(page, off_exact)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT((ut_get_tuple(page, off_bound)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), bound_scn);

	/* Next snapshot scan at read_scn >= 650 resolves both tuples with ZERO RPCs. */
	ut_reset_counters();
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 700), UT_EPOCH_BASE);
	UT_ASSERT(ut_eval_mvcc(1, off_exact, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(ut_eval_mvcc(1, off_bound, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 0);
}

/* =========================================================================
 * P5 (+ R7): HeapTupleSatisfiesUpdate (including READ COMMITTED EPQ ctid
 *            chain traversal) and HeapTupleSatisfiesMVCCScratch parity.
 * ========================================================================= */
UT_TEST(test_cleanout_p5_htsu_epq_and_scratch_parity)
{
	Page page_clean;
	Page page_ref;
	OffsetNumber off_v1_clean, off_v2_clean, off_del_clean;
	OffsetNumber off_v1_ref, off_v2_ref, off_del_ref;
	HeapTupleData htup;
	ClusterItlSlotData *slots;
	SCN scn_ins = scn_encode(UT_PEER_NODE_1, 100);
	SCN scn_upd = scn_encode(UT_PEER_NODE_2, 200);
	SCN scn_del = scn_encode(UT_PEER_NODE_3, 250);
	TM_Result res_clean, res_ref;

	ut_reset_all();
	page_clean = BufferGetPage(1);
	page_ref = BufferGetPage(2);
	ut_init_v2_page(page_clean);
	ut_init_v2_page(page_ref);

	ut_register_origin_tx(5001, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED, scn_ins, false, false);
	ut_register_origin_tx(5002, UT_PEER_NODE_2, CLUSTER_TT_STATUS_COMMITTED, scn_upd, false, false);
	ut_register_origin_tx(5003, UT_PEER_NODE_3, CLUSTER_TT_STATUS_COMMITTED, scn_del, false, false);

	/* Build identical update chain (v1 -> v2) and deleted tuple on both pages. */
	ut_setup_itl_slot(page_clean, 0, 5001, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 90),
					  scn_ins, UT_PEER_NODE_1, 0);
	ut_setup_itl_slot(page_clean, 1, 5002, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_2, 190),
					  scn_upd, UT_PEER_NODE_2, 1);
	ut_setup_itl_slot(page_clean, 2, 5003, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_3, 240),
					  scn_del, UT_PEER_NODE_3, 2);

	off_v1_clean = ut_add_tuple(page_clean, 5001, 5002, 0, HEAP_HOT_UPDATED, 1, UT_TEST_BLOCK,
								InvalidOffsetNumber, 8);
	off_v2_clean = ut_add_tuple(page_clean, 5002, InvalidTransactionId, HEAP_XMAX_INVALID,
								HEAP_ONLY_TUPLE, 1, UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	ItemPointerSet(&ut_get_tuple(page_clean, off_v1_clean)->t_ctid, UT_TEST_BLOCK, off_v2_clean);
	off_del_clean
		= ut_add_tuple(page_clean, 5001, 5003, 0, 0, 2, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	/* Copy identical uncleaned page to buffer 2 before running cleanout on buffer 1. */
	memcpy(page_ref, page_clean, BLCKSZ);
	off_v1_ref = off_v1_clean;
	off_v2_ref = off_v2_clean;
	off_del_ref = off_del_clean;

	/* Clean out all 3 committed slots on buffer 1, then recycle slots. */
	slots = ClusterPageGetItlSlots(page_clean);
	(void)cluster_itl_cleanout_committed_slot_tuples(page_clean, 0, &slots[0], true);
	(void)cluster_itl_cleanout_committed_slot_tuples(page_clean, 1, &slots[1], true);
	(void)cluster_itl_cleanout_committed_slot_tuples(page_clean, 2, &slots[2], true);

	/* HTSU on cleaned v1: TM_Updated, 0 RPC, preserves t_ctid -> off_v2 for EPQ chain walk. */
	ut_reset_counters();
	ut_load_heaptuple(page_clean, off_v1_clean, UT_TEST_BLOCK, &htup);
	res_clean = HeapTupleSatisfiesUpdate(&htup, FirstCommandId, 1);
	UT_ASSERT_EQ(res_clean, TM_Updated);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 0);
	UT_ASSERT_EQ(ItemPointerGetBlockNumber(&htup.t_data->t_ctid), UT_TEST_BLOCK);
	UT_ASSERT_EQ(ItemPointerGetOffsetNumber(&htup.t_data->t_ctid), off_v2_clean);

	/* Follow ctid (EPQ chain step) to v2: TM_Ok, 0 RPC. */
	ut_load_heaptuple(page_clean, ItemPointerGetOffsetNumber(&htup.t_data->t_ctid), UT_TEST_BLOCK,
					  &htup);
	res_clean = HeapTupleSatisfiesUpdate(&htup, FirstCommandId, 1);
	UT_ASSERT_EQ(res_clean, TM_Ok);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 0);

	/* HTSU on cleaned deleted tuple: TM_Deleted, 0 RPC. */
	ut_load_heaptuple(page_clean, off_del_clean, UT_TEST_BLOCK, &htup);
	res_clean = HeapTupleSatisfiesUpdate(&htup, FirstCommandId, 1);
	UT_ASSERT_EQ(res_clean, TM_Deleted);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 0);

	/* Exact parity against uncleaned reference page (buffer 2). */
	ut_load_heaptuple(page_ref, off_v1_ref, UT_TEST_BLOCK, &htup);
	res_ref = HeapTupleSatisfiesUpdate(&htup, FirstCommandId, 2);
	UT_ASSERT_EQ(res_ref, TM_Updated);

	ut_load_heaptuple(page_ref, off_v2_ref, UT_TEST_BLOCK, &htup);
	res_ref = HeapTupleSatisfiesUpdate(&htup, FirstCommandId, 2);
	UT_ASSERT_EQ(res_ref, TM_Ok);

	ut_load_heaptuple(page_ref, off_del_ref, UT_TEST_BLOCK, &htup);
	res_ref = HeapTupleSatisfiesUpdate(&htup, FirstCommandId, 2);
	UT_ASSERT_EQ(res_ref, TM_Deleted);
	UT_ASSERT(ut_remote_resolve_calls > 0);
}

/* =========================================================================
 * P6: FPI recovery and Cache Fusion 8 KB ship preserve CLEANED bits and
 *     itl_cleanout_upper_scn on a receiving node; read_scn >= upper_scn -> 0 RPC.
 * ========================================================================= */
UT_TEST(test_cleanout_p6_fpi_crash_recovery_and_cf_ship)
{
	Page src_page;
	Page dst_page;
	ClusterItlSlotData *slots;
	OffsetNumber off_live, off_dead;
	SnapshotData snap;
	SCN c1 = scn_encode(UT_PEER_NODE_1, 300);
	SCN c2 = scn_encode(UT_PEER_NODE_1, 350);
	bool caught = false;

	ut_reset_all();
	src_page = BufferGetPage(1);
	dst_page = BufferGetPage(2);
	ut_init_v2_page(src_page);

	ut_setup_itl_slot(src_page, 0, 6001, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 290), c1,
					  UT_PEER_NODE_1, 0);
	ut_setup_itl_slot(src_page, 1, 6002, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 340), c2,
					  UT_PEER_NODE_1, 1);
	off_live = ut_add_tuple(src_page, 6001, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
							UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_dead = ut_add_tuple(src_page, 6001, 6002, 0, 0, 1, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	slots = ClusterPageGetItlSlots(src_page);
	(void)cluster_itl_cleanout_committed_slot_tuples(src_page, 0, &slots[0], true);
	(void)cluster_itl_cleanout_committed_slot_tuples(src_page, 1, &slots[1], true);

	/* Simulate full 8 KB FPI replay / Cache Fusion ship to peer node 2. */
	memcpy(dst_page, src_page, BLCKSZ);
	UT_ASSERT_EQ(memcmp(src_page, dst_page, BLCKSZ), 0);

	/* Switch to receiving node with empty local tx table (no RPC fallback allowed). */
	cluster_node_id = UT_PEER_NODE_2;
	memset(ut_origin_tx, 0, sizeof(ut_origin_tx));
	ut_reset_counters();

	UT_ASSERT(PageHasItlCleanoutHeader(dst_page));
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(dst_page), c2);

	ut_make_snapshot(&snap, scn_encode(UT_PEER_NODE_2, 400), UT_EPOCH_BASE);
	UT_ASSERT(ut_eval_mvcc(2, off_live, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(!ut_eval_mvcc(2, off_dead, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 0);
}

/* =========================================================================
 * P7: Legacy 392-byte special-area page compatibility: no OOB read/write,
 *     cleanout skipped, recycle watermark still works, reader falls back cleanly.
 * ========================================================================= */
UT_TEST(test_cleanout_p7_legacy_392b_page_compat)
{
	Page page;
	ClusterItlSlotData *slots;
	ClusterPageCleanoutBatch batch;
	OffsetNumber off;
	SnapshotData snap;
	SCN c1 = scn_encode(UT_PEER_NODE_1, 150);
	SCN w1 = scn_encode(UT_PEER_NODE_1, 140);
	bool caught = false;

	ut_reset_all();
	UT_ASSERT(ClusterPageItlSpecialSizeValid(CLUSTER_ITL_SPECIAL_SIZE_V1));
	UT_ASSERT(ClusterPageItlSpecialSizeValid(CLUSTER_ITL_SPECIAL_SIZE));
	UT_ASSERT(!ClusterPageItlSpecialSizeValid(CLUSTER_ITL_ARRAY_SIZE));
	UT_ASSERT(!ClusterPageItlSpecialSizeValid(0));

	page = BufferGetPage(1);
	ut_init_v1_392b_page(page);
	UT_ASSERT(PageHasItl(page));
	UT_ASSERT_EQ(PageGetSpecialSize(page), CLUSTER_ITL_SPECIAL_SIZE_V1);
	UT_ASSERT(!PageHasItlCleanoutHeader(page));
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), InvalidScn);

	ut_setup_itl_slot(page, 0, 7001, ITL_FLAG_COMMITTED, 1, w1, c1, UT_PEER_NODE_1, 0);
	ut_register_origin_tx(7001, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED, c1, false, false);
	off = ut_add_tuple(page, 7001, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0, UT_TEST_BLOCK,
					   InvalidOffsetNumber, 8);

	/* A1 primitive and upper_scn_advance must be safe no-ops on 392B legacy pages. */
	slots = ClusterPageGetItlSlots(page);
	cluster_itl_cleanout_upper_scn_advance(page, c1);
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 0, &slots[0], true), 0);
	UT_ASSERT((ut_get_tuple(page, off)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), InvalidScn);

	/* B1 reader batch must safely skip 392B legacy pages without modifying bytes. */
	cluster_itl_cleanout_batch_begin(1, PageGetLSN(page), ((PageHeader)page)->pd_block_scn,
									 scn_encode(UT_SELF_NODE, 200));
	cluster_itl_cleanout_batch_note(1, 7001, c1, 0, true, false);
	if (cluster_itl_cleanout_batch_end(&batch))
		UT_ASSERT(!cluster_itl_cleanout_reader_batch_try(1, &batch));
	UT_ASSERT((ut_get_tuple(page, off)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);

	/* A2 slot reuse on 392B legacy page still advances V1 recycle watermark safely. */
	cluster_itl_stamp_active(1, 0, 7002, scn_encode(UT_PEER_NODE_2, 210),
							 ut_make_uba(UT_PEER_NODE_2, 1));
	UT_ASSERT_EQ(ClusterPageGetItlHeader(page)->itl_recycle_watermark_scn, w1);
	UT_ASSERT((ut_get_tuple(page, off)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);

	/* Reader falls back cleanly to original remote visibility path. */
	ut_reset_counters();
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 200), UT_EPOCH_BASE);
	UT_ASSERT(ut_eval_mvcc(1, off, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 1);
}

/* =========================================================================
 * R1a: Legacy 392B page filled to MaxHeapTuplesPerPage (277) line pointers
 *      survives PageRepairFragmentation, MVCC scan, and block-apply checks.
 * ========================================================================= */
UT_TEST(test_cleanout_r1a_legacy_392b_full_line_pointers)
{
	Page page;
	SnapshotData snap;
	SCN c1 = scn_encode(UT_PEER_NODE_1, 100);
	bool caught = false;
	int i;

	ut_reset_all();
	UT_ASSERT_EQ(MaxHeapTuplesPerPage,
				 (int)((BLCKSZ - CLUSTER_ITL_SPECIAL_SIZE_V1 - SizeOfPageHeaderData)
					   / (MAXALIGN(SizeofHeapTupleHeader) + sizeof(ItemIdData))));
	UT_ASSERT_EQ(MaxHeapTuplesPerPage, 277);

	page = BufferGetPage(1);
	ut_init_v1_392b_page(page);
	ut_setup_itl_slot(page, 0, 7100, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 90), c1,
					  UT_PEER_NODE_1, 0);
	ut_register_origin_tx(7100, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED, c1, false, false);

	for (i = 0; i < MaxHeapTuplesPerPage; i++) {
		OffsetNumber off = ut_add_tuple(page, 7100, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
										UT_TEST_BLOCK, InvalidOffsetNumber, 0);

		UT_ASSERT_EQ(off, (OffsetNumber)(i + 1));
	}
	UT_ASSERT_EQ(PageGetMaxOffsetNumber(page), MaxHeapTuplesPerPage);

	/* PageRepairFragmentation uses itemidbase[MaxHeapTuplesPerPage] on stack. */
	PageRepairFragmentation(page);
	UT_ASSERT_EQ(PageGetMaxOffsetNumber(page), MaxHeapTuplesPerPage);

	/* MVCC scan over first and last (277th) tuple succeeds with no assertion. */
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 200), UT_EPOCH_BASE);
	UT_ASSERT(ut_eval_mvcc(1, FirstOffsetNumber, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(ut_eval_mvcc(1, (OffsetNumber)MaxHeapTuplesPerPage, &snap, &caught, NULL));
	UT_ASSERT(!caught);
}

/* =========================================================================
 * R1b: Legacy 392B page carrying a MaxHeapTupleSizeV1 (7760B) tuple (> new
 *      MaxHeapTupleSize 7752B) is readable and replayable without overflow.
 * ========================================================================= */
UT_TEST(test_cleanout_r1b_legacy_392b_max_tuple_size)
{
	Page page_direct;
	Page page_native_redo;
	PGAlignedBlock detached_page;
	UtWalFixture wal;
	xl_heap_insert xlrec;
	xl_heap_header xlhdr;
	Size payload_len;
	OffsetNumber off;
	SnapshotData snap;
	SCN c1 = scn_encode(UT_PEER_NODE_1, 100);
	bool caught = false;

	ut_reset_all();
	UT_ASSERT_EQ(CLUSTER_ITL_SPECIAL_SIZE_V1, 392);
	UT_ASSERT_EQ(CLUSTER_ITL_SPECIAL_SIZE, 400);
	UT_ASSERT_EQ(MaxHeapTupleSizeV1, 7760);
	UT_ASSERT_EQ(MaxHeapTupleSize, 7752);
	UT_ASSERT_EQ(TOAST_MAX_CHUNK_SIZE, 1900);

	payload_len = MaxHeapTupleSizeV1 - MAXALIGN(SizeofHeapTupleHeader);
	UT_ASSERT_EQ(MAXALIGN(SizeofHeapTupleHeader) + payload_len, MaxHeapTupleSizeV1);

	/* 1. Direct install & MVCC read of a 7760B tuple on a 392B legacy page. */
	page_direct = BufferGetPage(1);
	ut_init_v1_392b_page(page_direct);
	ut_setup_itl_slot(page_direct, 0, 7200, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 90),
					  c1, UT_PEER_NODE_1, 0);
	ut_register_origin_tx(7200, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED, c1, false, false);
	off = ut_add_tuple(page_direct, 7200, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
					   UT_TEST_BLOCK, InvalidOffsetNumber, payload_len);
	UT_ASSERT_EQ(off, FirstOffsetNumber);
	UT_ASSERT_EQ(ItemIdGetLength(PageGetItemId(page_direct, off)), MaxHeapTupleSizeV1);

	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 200), UT_EPOCH_BASE);
	UT_ASSERT(ut_eval_mvcc(1, off, &snap, &caught, NULL));
	UT_ASSERT(!caught);

	/* 2. Native heap_xlog_insert & cluster_block_apply_heap replay of a 7760B tuple. */
	page_native_redo = BufferGetPage(2);
	ut_init_v1_392b_page(page_native_redo);
	memcpy(detached_page.data, page_native_redo, BLCKSZ);

	ut_wal_fixture_init(&wal, RM_HEAP_ID, XLOG_HEAP_INSERT, 7201, (XLogRecPtr)0x2000);
	memset(&xlrec, 0, sizeof(xlrec));
	xlrec.offnum = FirstOffsetNumber;
	xlrec.flags = 0;
	memcpy(wal.main_data.data, &xlrec, SizeOfHeapInsert);
	wal.decoded->main_data_len = SizeOfHeapInsert;

	memset(&xlhdr, 0, sizeof(xlhdr));
	xlhdr.t_infomask2 = 1;
	xlhdr.t_infomask = HEAP_XMAX_INVALID;
	xlhdr.t_hoff = MAXALIGN(SizeofHeapTupleHeader);
	memcpy(wal.blk_data.data, &xlhdr, SizeOfHeapHeader);
	memset(wal.blk_data.data + SizeOfHeapHeader, 0x3C, payload_len);
	wal.decoded->blocks[0].has_data = true;
	wal.decoded->blocks[0].data = wal.blk_data.data;
	wal.decoded->blocks[0].data_len = SizeOfHeapHeader + payload_len;

	ut_redo_target_buf = 2;
	heap_xlog_insert(&wal.reader);
	UT_ASSERT_EQ(cluster_block_apply_heap(&wal.reader, 0, detached_page.data), CLUSTER_BLKAPPLY_OK);
	UT_ASSERT_EQ(ItemIdGetLength(PageGetItemId(page_native_redo, FirstOffsetNumber)),
				 MaxHeapTupleSizeV1);
	UT_ASSERT_EQ(memcmp(page_native_redo, detached_page.data, BLCKSZ), 0);
	ut_wal_fixture_free(&wal);
}

/* =========================================================================
 * R2: Exact boundary commit_scn == read_scn == itl_cleanout_upper_scn,
 *     including cross-node high-bit SCNs (comparing via scn_time_cmp /
 *     cluster_visibility_decide_by_scn rather than raw integer <=).
 * ========================================================================= */
UT_TEST(test_cleanout_r2_exact_boundary_commit_eq_read_eq_upper)
{
	Page page;
	ClusterItlSlotData *slots;
	OffsetNumber off_live;
	OffsetNumber off_dead;
	SnapshotData snap_eq;
	SnapshotData snap_lt;
	/* Node 3 high bits > Node 0 high bits, same local logical time = 500. */
	SCN commit_scn = scn_encode(UT_PEER_NODE_3, 500);
	SCN read_eq_lower_node = scn_encode(UT_SELF_NODE, 500);
	SCN read_lt_higher_node = scn_encode(UT_PEER_NODE_3, 499);
	bool caught = false;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	ut_setup_itl_slot(page, 0, 7301, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_3, 490),
					  commit_scn, UT_PEER_NODE_3, 0);
	ut_setup_itl_slot(page, 1, 7302, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_3, 495),
					  commit_scn, UT_PEER_NODE_3, 1);
	ut_register_origin_tx(7301, UT_PEER_NODE_3, CLUSTER_TT_STATUS_COMMITTED, commit_scn, false,
						  false);
	ut_register_origin_tx(7302, UT_PEER_NODE_3, CLUSTER_TT_STATUS_COMMITTED, commit_scn, false,
						  false);

	off_live = ut_add_tuple(page, 7301, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
							UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_dead = ut_add_tuple(page, 7301, 7302, 0, 0, 1, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	slots = ClusterPageGetItlSlots(page);
	(void)cluster_itl_cleanout_committed_slot_tuples(page, 0, &slots[0], true);
	(void)cluster_itl_cleanout_committed_slot_tuples(page, 1, &slots[1], true);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), commit_scn);

	/* Verify decide_by_scn baseline agreement on cross-node equal logical time. */
	UT_ASSERT_EQ(cluster_visibility_decide_by_scn(commit_scn, read_eq_lower_node),
				 CLUSTER_VISIBILITY_VISIBLE);
	UT_ASSERT_EQ(cluster_visibility_decide_by_scn(commit_scn, read_lt_higher_node),
				 CLUSTER_VISIBILITY_INVISIBLE);

	/* read_scn == upper (different node high bits, equal logical time): 0 RPC fastpath hit. */
	ut_reset_counters();
	ut_make_snapshot(&snap_eq, read_eq_lower_node, UT_EPOCH_BASE);
	UT_ASSERT(ut_eval_mvcc(1, off_live, &snap_eq, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(!ut_eval_mvcc(1, off_dead, &snap_eq, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 0);

	/* read_scn == upper - 1: fastpath must NOT fire; fallback decides invisible. */
	ut_reset_counters();
	ut_make_snapshot(&snap_lt, read_lt_higher_node, UT_EPOCH_BASE);
	UT_ASSERT(!ut_eval_mvcc(1, off_live, &snap_lt, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 1);
}

/* =========================================================================
 * R3: CR images (both BUF_TYPE_CR buffer and HeapTupleSatisfiesMVCCScratch)
 *     must disable the cleanout fastpath so a rolled-back/restored CR image
 *     can never trust CLEANED bits against a mismatched upper_scn.
 * ========================================================================= */
UT_TEST(test_cleanout_r3_cr_image_disables_cleanout_fastpath)
{
	Page page;
	OffsetNumber off_xmin;
	OffsetNumber off_xmax;
	SnapshotData snap;
	HeapTupleData htup;
	ClusterR4HotScratchTestContext ctx;
	bool caught = false;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	/* Page has upper_scn = 100 and tuples carrying CLEANED bits, while origin
	 * authority proves xid 7401 actually committed at 300 (> read_scn=200) and
	 * xid 7402 is still IN_PROGRESS (adversarial CR mismatch test). */
	cluster_itl_cleanout_upper_scn_advance(page, scn_encode(UT_PEER_NODE_1, 100));
	ut_setup_itl_slot(page, 0, 7401, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 290),
					  InvalidScn, UT_PEER_NODE_1, 0);
	ut_setup_itl_slot(page, 1, 7402, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 295),
					  InvalidScn, UT_PEER_NODE_1, 1);
	ut_register_origin_tx(7401, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED,
						  scn_encode(UT_PEER_NODE_1, 300), false, false);
	ut_register_origin_tx(7402, UT_PEER_NODE_1, CLUSTER_TT_STATUS_IN_PROGRESS, InvalidScn, false,
						  false);

	off_xmin = ut_add_tuple(page, 7401, InvalidTransactionId, HEAP_XMAX_INVALID,
							HEAP_CLUSTER_XMIN_CLEANED, 0, UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_xmax
		= ut_add_tuple(page, 7401, 7402, 0, HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED,
					   1, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	/* Mark buffer 1 as BUF_TYPE_CR -> cleanout fastpath must be disabled. */
	GetBufferDescriptor(0)->buffer_type = BUF_TYPE_CR;
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 200), UT_EPOCH_BASE);

	ut_reset_counters();
	UT_ASSERT(!ut_eval_mvcc(1, off_xmin, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(ut_remote_resolve_calls >= 1);

	ut_reset_counters();
	UT_ASSERT(!ut_eval_mvcc(1, off_xmax, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(ut_remote_resolve_calls >= 1);

	/* Also verify HeapTupleSatisfiesMVCCScratch ignores CLEANED bits on CR scratch. */
	ut_reset_counters();
	ut_load_heaptuple(page, off_xmin, UT_TEST_BLOCK, &htup);
	memset(&ctx, 0, sizeof(ctx));
	ctx.scratch_page = page;
	ctx.tag.spcOid = 1663;
	ctx.tag.dbOid = 5;
	ctx.tag.relNumber = 16389;
	ctx.tag.forkNum = MAIN_FORKNUM;
	ctx.tag.blockNum = UT_TEST_BLOCK;
	ItemPointerSet(&ctx.logical_root, UT_TEST_BLOCK, off_xmin);
	ctx.read_scn = snap.read_scn;
	ctx.already_full = true;
	ctx.allow_hint = false;
	ctx.allow_cleanout = false;

	UT_ASSERT(!HeapTupleSatisfiesMVCCScratch(&htup, &snap, &ctx));
	UT_ASSERT(ut_scratch_resolve_calls >= 1);
}

/* =========================================================================
 * R4: Incremental WAL redo (native heap_xlog_* AND cluster_block_apply_heap)
 *     produces byte-for-byte identical pages (memcmp == 0) to primary execution:
 *       (a) A2 slot reuse on INSERT;
 *       (b) A1-cleaned slot (lock_count == TUPLES_CLEANED) reused as ACTIVE;
 *       (c) DELETE / UPDATE / LOCK clearing XMAX_CLEANED while keeping XMIN_CLEANED;
 *       (d) XLH_DELETE_IS_SUPER clearing both XMIN_CLEANED and XMAX_CLEANED;
 *       (e) UPDATE where oldtup->t_itl_slot_idx != reused_slot (order parity).
 * ========================================================================= */
UT_TEST(test_cleanout_r4_incremental_redo_byte_for_byte_parity)
{
	Page primary_page;
	Page redo_page;
	PGAlignedBlock detached;
	UtWalFixture wal;
	SCN s_old = scn_encode(UT_PEER_NODE_1, 120);
	SCN w_new = scn_encode(UT_PEER_NODE_2, 220);
	UBA uba_new = ut_make_uba(UT_PEER_NODE_2, 3);
	XLogRecPtr rec_lsn = (XLogRecPtr)0x5000;

	/* --- (a) A2 slot reuse on INSERT --- */
	ut_reset_all();
	cluster_shared_config = true;
	primary_page = BufferGetPage(1);
	redo_page = BufferGetPage(2);
	ut_init_v2_page(primary_page);
	ut_setup_itl_slot(primary_page, 0, 8001, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 110),
					  s_old, UT_PEER_NODE_1, 0);
	(void)ut_add_tuple(primary_page, 8001, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	memcpy(redo_page, primary_page, BLCKSZ);
	memcpy(detached.data, primary_page, BLCKSZ);

	/* Primary: add tuple 2 pointing to slot 0, then A2 stamp_active_with_history. */
	(void)ut_add_tuple(primary_page, 8002, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	cluster_itl_stamp_active_with_history(1, 0, 8002, w_new, uba_new);
	PageSetLSN(primary_page, rec_lsn);
	UT_ASSERT((ut_get_tuple(primary_page, 1)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT((ut_get_tuple(primary_page, 2)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(primary_page), s_old);

	/* Redo: XLOG_HEAP_INSERT + V4 ITL delta. */
	{
		xl_heap_insert xlrec;
		xl_heap_header xlhdr;
		Size mlen;

		ut_wal_fixture_init(&wal, RM_HEAP_ID, XLOG_HEAP_INSERT, 8002, rec_lsn);
		memset(&xlrec, 0, sizeof(xlrec));
		xlrec.offnum = 2;
		xlrec.flags = XLH_INSERT_ITL_DELTA;
		memcpy(wal.main_data.data, &xlrec, SizeOfHeapInsert);
		mlen = SizeOfHeapInsert
			   + ut_append_itl_delta_v4(wal.main_data.data + SizeOfHeapInsert, 0, ITL_FLAG_ACTIVE,
										8002, w_new, uba_new);
		wal.decoded->main_data_len = mlen;

		memset(&xlhdr, 0, sizeof(xlhdr));
		xlhdr.t_infomask2 = 1;
		xlhdr.t_infomask = HEAP_XMAX_INVALID;
		xlhdr.t_hoff = MAXALIGN(SizeofHeapTupleHeader);
		memcpy(wal.blk_data.data, &xlhdr, SizeOfHeapHeader);
		memset(wal.blk_data.data + SizeOfHeapHeader, 0x5A, 8);
		wal.decoded->blocks[0].has_data = true;
		wal.decoded->blocks[0].data = wal.blk_data.data;
		wal.decoded->blocks[0].data_len = SizeOfHeapHeader + 8;

		ut_redo_target_buf = 2;
		heap_xlog_insert(&wal.reader);
		UT_ASSERT_EQ(cluster_block_apply_heap(&wal.reader, 0, detached.data), CLUSTER_BLKAPPLY_OK);
		UT_ASSERT_EQ(memcmp(primary_page, redo_page, BLCKSZ), 0);
		UT_ASSERT_EQ(memcmp(primary_page, detached.data, BLCKSZ), 0);
		ut_wal_fixture_free(&wal);
	}

	/* --- (b) A1-cleaned slot (lock_count = TUPLES_CLEANED) reused as ACTIVE --- */
	ut_reset_all();
	cluster_shared_config = true;
	primary_page = BufferGetPage(1);
	redo_page = BufferGetPage(2);
	ut_init_v2_page(primary_page);
	ut_setup_itl_slot(primary_page, 0, 8101, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 110),
					  s_old, UT_PEER_NODE_1, 0);
	(void)ut_add_tuple(primary_page, 8101, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	(void)cluster_itl_cleanout_committed_slot_tuples(
		primary_page, 0, &ClusterPageGetItlSlots(primary_page)[0], true);
	UT_ASSERT_EQ(ClusterPageGetItlSlots(primary_page)[0].lock_count, ITL_SLOT_META_TUPLES_CLEANED);
	memcpy(redo_page, primary_page, BLCKSZ);
	memcpy(detached.data, primary_page, BLCKSZ);

	(void)ut_add_tuple(primary_page, 8102, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	cluster_itl_stamp_active_with_history(1, 0, 8102, w_new, uba_new);
	PageSetLSN(primary_page, rec_lsn);
	UT_ASSERT_EQ(ClusterPageGetItlSlots(primary_page)[0].lock_count, 0);

	{
		xl_heap_insert xlrec;
		xl_heap_header xlhdr;
		Size mlen;

		ut_wal_fixture_init(&wal, RM_HEAP_ID, XLOG_HEAP_INSERT, 8102, rec_lsn);
		memset(&xlrec, 0, sizeof(xlrec));
		xlrec.offnum = 2;
		xlrec.flags = XLH_INSERT_ITL_DELTA;
		memcpy(wal.main_data.data, &xlrec, SizeOfHeapInsert);
		mlen = SizeOfHeapInsert
			   + ut_append_itl_delta_v4(wal.main_data.data + SizeOfHeapInsert, 0, ITL_FLAG_ACTIVE,
										8102, w_new, uba_new);
		wal.decoded->main_data_len = mlen;

		memset(&xlhdr, 0, sizeof(xlhdr));
		xlhdr.t_infomask2 = 1;
		xlhdr.t_infomask = HEAP_XMAX_INVALID;
		xlhdr.t_hoff = MAXALIGN(SizeofHeapTupleHeader);
		memcpy(wal.blk_data.data, &xlhdr, SizeOfHeapHeader);
		memset(wal.blk_data.data + SizeOfHeapHeader, 0x5A, 8);
		wal.decoded->blocks[0].has_data = true;
		wal.decoded->blocks[0].data = wal.blk_data.data;
		wal.decoded->blocks[0].data_len = SizeOfHeapHeader + 8;

		ut_redo_target_buf = 2;
		heap_xlog_insert(&wal.reader);
		UT_ASSERT_EQ(cluster_block_apply_heap(&wal.reader, 0, detached.data), CLUSTER_BLKAPPLY_OK);
		UT_ASSERT_EQ(ClusterPageGetItlSlots(redo_page)[0].lock_count, 0);
		UT_ASSERT_EQ(ClusterPageGetItlSlots(detached.data)[0].lock_count, 0);
		UT_ASSERT_EQ(memcmp(primary_page, redo_page, BLCKSZ), 0);
		UT_ASSERT_EQ(memcmp(primary_page, detached.data, BLCKSZ), 0);
		ut_wal_fixture_free(&wal);
	}

	/* --- (c) DELETE & LOCK clear XMAX_CLEANED while preserving XMIN_CLEANED --- */
	ut_reset_all();
	cluster_shared_config = true;
	primary_page = BufferGetPage(1);
	redo_page = BufferGetPage(2);
	ut_init_v2_page(primary_page);
	ut_setup_itl_slot(primary_page, 1, 8201, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 110),
					  s_old, UT_PEER_NODE_1, 0);
	/* Tuple 1 carries XMIN_CLEANED and stale XMAX_CLEANED; tuple 2 belongs to slot 1. */
	(void)ut_add_tuple(primary_page, 8200, 8201, 0,
					   HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED | HEAP_KEYS_UPDATED, 0,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	(void)ut_add_tuple(primary_page, 8201, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 1,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	memcpy(redo_page, primary_page, BLCKSZ);
	memcpy(detached.data, primary_page, BLCKSZ);

	/* Primary DELETE on tuple 1 reusing slot 1 (tuple modified before stamp_active). */
	{
		HeapTupleHeader t1 = ut_get_tuple(primary_page, 1);

		t1->t_infomask &= ~(HEAP_XMAX_BITS | HEAP_MOVED);
		t1->t_infomask2 &= ~(HEAP_KEYS_UPDATED | HEAP_CLUSTER_XMAX_CLEANED);
		HeapTupleHeaderClearHotUpdated(t1);
		t1->t_infomask2 |= HEAP_KEYS_UPDATED;
		HeapTupleHeaderSetXmax(t1, 8202);
		HeapTupleHeaderSetCmax(t1, FirstCommandId, false);
		PageSetPrunable(primary_page, 8202);
		ItemPointerSet(&t1->t_ctid, UT_TEST_BLOCK, 1);
		cluster_itl_stamp_active_with_history(1, 1, 8202, w_new, uba_new);
		t1->t_itl_slot_idx = 1;
		PageSetLSN(primary_page, rec_lsn);
	}
	{
		xl_heap_delete xlrec;
		Size mlen;

		ut_wal_fixture_init(&wal, RM_HEAP_ID, XLOG_HEAP_DELETE, 8202, rec_lsn);
		memset(&xlrec, 0, sizeof(xlrec));
		xlrec.xmax = 8202;
		xlrec.offnum = 1;
		xlrec.infobits_set = XLHL_KEYS_UPDATED;
		xlrec.flags = XLH_DELETE_ITL_DELTA;
		memcpy(wal.main_data.data, &xlrec, SizeOfHeapDelete);
		mlen = SizeOfHeapDelete
			   + ut_append_itl_delta_v4(wal.main_data.data + SizeOfHeapDelete, 1, ITL_FLAG_ACTIVE,
										8202, w_new, uba_new);
		wal.decoded->main_data_len = mlen;

		ut_redo_target_buf = 2;
		heap_xlog_delete(&wal.reader);
		UT_ASSERT_EQ(cluster_block_apply_heap(&wal.reader, 0, detached.data), CLUSTER_BLKAPPLY_OK);
		UT_ASSERT((ut_get_tuple(redo_page, 1)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
		UT_ASSERT((ut_get_tuple(redo_page, 1)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
		UT_ASSERT((ut_get_tuple(redo_page, 2)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
		UT_ASSERT_EQ(memcmp(primary_page, redo_page, BLCKSZ), 0);
		UT_ASSERT_EQ(memcmp(primary_page, detached.data, BLCKSZ), 0);
		ut_wal_fixture_free(&wal);
	}

	/* --- (c2) LOCK clears XMAX_CLEANED while preserving XMIN_CLEANED --- */
	ut_reset_all();
	cluster_shared_config = true;
	primary_page = BufferGetPage(1);
	redo_page = BufferGetPage(2);
	ut_init_v2_page(primary_page);
	ut_setup_itl_slot(primary_page, 2, 8301, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 110),
					  s_old, UT_PEER_NODE_1, 0);
	(void)ut_add_tuple(primary_page, 8300, 8301, 0,
					   HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED, 0, UT_TEST_BLOCK,
					   InvalidOffsetNumber, 8);
	(void)ut_add_tuple(primary_page, 8301, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 2,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	memcpy(redo_page, primary_page, BLCKSZ);
	memcpy(detached.data, primary_page, BLCKSZ);

	{
		HeapTupleHeader t1 = ut_get_tuple(primary_page, 1);

		t1->t_infomask &= ~(HEAP_XMAX_BITS | HEAP_MOVED);
		t1->t_infomask2 &= ~(HEAP_KEYS_UPDATED | HEAP_CLUSTER_XMAX_CLEANED);
		t1->t_infomask |= HEAP_XMAX_KEYSHR_LOCK | HEAP_XMAX_LOCK_ONLY;
		HeapTupleHeaderClearHotUpdated(t1);
		ItemPointerSet(&t1->t_ctid, UT_TEST_BLOCK, 1);
		HeapTupleHeaderSetXmax(t1, 8302);
		HeapTupleHeaderSetCmax(t1, FirstCommandId, false);
		cluster_itl_stamp_lock_active_with_history(1, 2, 8302, w_new, uba_new);
		PageSetLSN(primary_page, rec_lsn);
	}
	{
		xl_heap_lock xlrec;
		Size mlen;

		ut_wal_fixture_init(&wal, RM_HEAP_ID, XLOG_HEAP_LOCK, 8302, rec_lsn);
		memset(&xlrec, 0, sizeof(xlrec));
		xlrec.xmax = 8302;
		xlrec.offnum = 1;
		xlrec.infobits_set = XLHL_XMAX_KEYSHR_LOCK | XLHL_XMAX_LOCK_ONLY;
		xlrec.flags = XLH_LOCK_ITL_DELTA;
		memcpy(wal.main_data.data, &xlrec, SizeOfHeapLock);
		mlen = SizeOfHeapLock
			   + ut_append_itl_delta_v4(wal.main_data.data + SizeOfHeapLock, 2,
										ITL_FLAG_LOCK_ONLY_ACTIVE, 8302, w_new, uba_new);
		wal.decoded->main_data_len = mlen;

		ut_redo_target_buf = 2;
		heap_xlog_lock(&wal.reader);
		UT_ASSERT_EQ(cluster_block_apply_heap(&wal.reader, 0, detached.data), CLUSTER_BLKAPPLY_OK);
		UT_ASSERT((ut_get_tuple(redo_page, 1)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
		UT_ASSERT((ut_get_tuple(redo_page, 1)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
		UT_ASSERT_EQ(memcmp(primary_page, redo_page, BLCKSZ), 0);
		UT_ASSERT_EQ(memcmp(primary_page, detached.data, BLCKSZ), 0);
		ut_wal_fixture_free(&wal);
	}

	/* --- (d) XLH_DELETE_IS_SUPER clears both XMIN_CLEANED and XMAX_CLEANED --- */
	ut_reset_all();
	cluster_shared_config = true;
	redo_page = BufferGetPage(2);
	ut_init_v2_page(redo_page);
	(void)ut_add_tuple(redo_page, 8400, 8401, 0,
					   HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED, 0, UT_TEST_BLOCK,
					   InvalidOffsetNumber, 8);
	memcpy(detached.data, redo_page, BLCKSZ);
	{
		xl_heap_delete xlrec;

		ut_wal_fixture_init(&wal, RM_HEAP_ID, XLOG_HEAP_DELETE, 8400, rec_lsn);
		memset(&xlrec, 0, sizeof(xlrec));
		xlrec.xmax = InvalidTransactionId;
		xlrec.offnum = 1;
		xlrec.flags = XLH_DELETE_IS_SUPER;
		memcpy(wal.main_data.data, &xlrec, SizeOfHeapDelete);
		wal.decoded->main_data_len = SizeOfHeapDelete;

		ut_redo_target_buf = 2;
		heap_xlog_delete(&wal.reader);
		UT_ASSERT_EQ(cluster_block_apply_heap(&wal.reader, 0, detached.data), CLUSTER_BLKAPPLY_OK);
		UT_ASSERT_EQ(HeapTupleHeaderGetRawXmin(ut_get_tuple(redo_page, 1)), InvalidTransactionId);
		UT_ASSERT((ut_get_tuple(redo_page, 1)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
		UT_ASSERT_EQ(memcmp(redo_page, detached.data, BLCKSZ), 0);
		ut_wal_fixture_free(&wal);
	}

	/* --- (e) Same-page UPDATE: oldtup->t_itl_slot_idx != reused_slot order parity --- */
	ut_reset_all();
	cluster_shared_config = true;
	primary_page = BufferGetPage(1);
	redo_page = BufferGetPage(2);
	ut_init_v2_page(primary_page);
	ut_setup_itl_slot(primary_page, 0, 8501, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 110),
					  s_old, UT_PEER_NODE_1, 0);
	/* Old tuple has xmin == 8501 (same as reused slot 0), but t_itl_slot_idx == 3 (!= 0)
	 * and stale XMAX_CLEANED. */
	(void)ut_add_tuple(primary_page, 8501, 8500, 0, HEAP_CLUSTER_XMAX_CLEANED, 3, UT_TEST_BLOCK,
					   InvalidOffsetNumber, 8);
	memcpy(redo_page, primary_page, BLCKSZ);
	memcpy(detached.data, primary_page, BLCKSZ);

	{
		HeapTupleHeader oldt = ut_get_tuple(primary_page, 1);

		oldt->t_infomask &= ~(HEAP_XMAX_BITS | HEAP_MOVED);
		oldt->t_infomask2 &= ~(HEAP_KEYS_UPDATED | HEAP_CLUSTER_XMAX_CLEANED);
		HeapTupleHeaderSetHotUpdated(oldt);
		HeapTupleHeaderSetXmax(oldt, 8502);
		HeapTupleHeaderSetCmax(oldt, FirstCommandId, false);
		ItemPointerSet(&oldt->t_ctid, UT_TEST_BLOCK, 2);
		PageSetPrunable(primary_page, 8502);
		(void)ut_add_tuple(primary_page, 8502, InvalidTransactionId,
						   HEAP_UPDATED | HEAP_XMAX_INVALID, HEAP_ONLY_TUPLE, 0, UT_TEST_BLOCK, 2,
						   8);
		/* stamp_active runs BEFORE updating oldt->t_itl_slot_idx = 0 (matches redo). */
		cluster_itl_stamp_active_with_history(1, 0, 8502, w_new, uba_new);
		oldt->t_itl_slot_idx = 0;
		PageSetLSN(primary_page, rec_lsn);
	}
	{
		xl_heap_update xlrec;
		xl_heap_header xlhdr;
		Size mlen;

		ut_wal_fixture_init(&wal, RM_HEAP_ID, XLOG_HEAP_HOT_UPDATE, 8502, rec_lsn);
		memset(&xlrec, 0, sizeof(xlrec));
		xlrec.old_xmax = 8502;
		xlrec.old_offnum = 1;
		xlrec.old_infobits_set = 0;
		xlrec.flags = XLH_UPDATE_ITL_DELTA;
		xlrec.new_xmax = InvalidTransactionId;
		xlrec.new_offnum = 2;
		memcpy(wal.main_data.data, &xlrec, SizeOfHeapUpdate);
		mlen = SizeOfHeapUpdate
			   + ut_append_itl_delta_v4(wal.main_data.data + SizeOfHeapUpdate, 0, ITL_FLAG_ACTIVE,
										8502, w_new, uba_new);
		wal.decoded->main_data_len = mlen;

		memset(&xlhdr, 0, sizeof(xlhdr));
		xlhdr.t_infomask2 = HEAP_ONLY_TUPLE | 1;
		xlhdr.t_infomask = HEAP_UPDATED | HEAP_XMAX_INVALID;
		xlhdr.t_hoff = MAXALIGN(SizeofHeapTupleHeader);
		memcpy(wal.blk_data.data, &xlhdr, SizeOfHeapHeader);
		memset(wal.blk_data.data + SizeOfHeapHeader, 0x5A, 8);
		wal.decoded->blocks[0].has_data = true;
		wal.decoded->blocks[0].data = wal.blk_data.data;
		wal.decoded->blocks[0].data_len = SizeOfHeapHeader + 8;

		ut_redo_target_buf = 2;
		heap_xlog_update(&wal.reader, true);
		UT_ASSERT_EQ(cluster_block_apply_heap(&wal.reader, 0, detached.data), CLUSTER_BLKAPPLY_OK);
		UT_ASSERT((ut_get_tuple(redo_page, 1)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
		UT_ASSERT((ut_get_tuple(redo_page, 2)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
		UT_ASSERT_EQ(memcmp(primary_page, redo_page, BLCKSZ), 0);
		UT_ASSERT_EQ(memcmp(primary_page, detached.data, BLCKSZ), 0);
		ut_wal_fixture_free(&wal);
	}
}

/* =========================================================================
 * N1: Page upper_scn must never fall below any cleaned tuple's true commit_scn:
 *     (a) Uncleaned T2 (commit=200, even with native HEAP_XMIN_COMMITTED) on a
 *         page with upper=100 must NOT hit fastpath and is invisible at 150.
 *     (b) After T2 pushes upper to 200, cleaning earlier T0 (commit=50) must
 *         keep upper == 200 (never lower it); read_scn=150 falls back.
 * ========================================================================= */
UT_TEST(test_cleanout_n1_upper_never_below_true_commit_scn)
{
	Page page;
	ClusterItlSlotData *slots;
	OffsetNumber off_t0, off_t1, off_t2;
	SnapshotData snap;
	SCN scn_50 = scn_encode(UT_PEER_NODE_1, 50);
	SCN scn_100 = scn_encode(UT_PEER_NODE_1, 100);
	SCN scn_200 = scn_encode(UT_PEER_NODE_2, 200);
	bool caught = false;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	ut_setup_itl_slot(page, 0, 9000, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 40), scn_50,
					  UT_PEER_NODE_1, 0);
	ut_setup_itl_slot(page, 1, 9001, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 90), scn_100,
					  UT_PEER_NODE_1, 1);
	ut_setup_itl_slot(page, 2, 9002, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_2, 190),
					  scn_200, UT_PEER_NODE_2, 2);

	ut_register_origin_tx(9000, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED, scn_50, false, false);
	ut_register_origin_tx(9001, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED, scn_100, false, false);
	ut_register_origin_tx(9002, UT_PEER_NODE_2, CLUSTER_TT_STATUS_COMMITTED, scn_200, false, false);

	off_t0 = ut_add_tuple(page, 9000, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0, UT_TEST_BLOCK,
						  InvalidOffsetNumber, 8);
	off_t1 = ut_add_tuple(page, 9001, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 1, UT_TEST_BLOCK,
						  InvalidOffsetNumber, 8);
	/* T2 carries native PG HEAP_XMIN_COMMITTED hint, but NOT HEAP_CLUSTER_XMIN_CLEANED. */
	off_t2 = ut_add_tuple(page, 9002, InvalidTransactionId, HEAP_XMIN_COMMITTED | HEAP_XMAX_INVALID,
						  0, 2, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	slots = ClusterPageGetItlSlots(page);
	/* Clean only T1 (commit=100) -> upper = 100. */
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 1, &slots[1], true), 1);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), scn_100);

	/* (a) At read_scn=150 (>= upper=100): T1 hits fastpath (0 RPC, visible);
	 *     T2 is NOT marked XMIN_CLEANED so MUST fall back (RPC > 0, invisible). */
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 150), UT_EPOCH_BASE);
	ut_reset_counters();
	UT_ASSERT(ut_eval_mvcc(1, off_t1, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 0);

	UT_ASSERT(!ut_eval_mvcc(1, off_t2, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 1);

	/* (b) Clean T2 (commit=200) -> upper = 200; then clean older T0 (commit=50) ->
	 *     upper MUST stay 200 (monotone non-decreasing). */
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 2, &slots[2], true), 1);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), scn_200);
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 0, &slots[0], true), 1);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), scn_200);

	/* At read_scn=150 (< upper=200), NONE of T0/T1/T2 may short-circuit. */
	ut_reset_counters();
	UT_ASSERT(ut_eval_mvcc(1, off_t0, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(ut_eval_mvcc(1, off_t1, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(!ut_eval_mvcc(1, off_t2, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 3);
}

/* =========================================================================
 * N2: ACTIVE and pre-commit NEEDS_CLEANOUT slots (even carrying commit_scn
 *     before CLOG publish) must NEVER be marked CLEANED or advance upper_scn.
 * ========================================================================= */
UT_TEST(test_cleanout_n2_never_marks_in_progress_or_needs_cleanout)
{
	Page page;
	ClusterItlSlotData *slots;
	OffsetNumber off_active;
	OffsetNumber off_precommit;
	SnapshotData snap;
	bool caught = false;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	ut_setup_itl_slot(page, 0, 9101, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 90), InvalidScn,
					  UT_PEER_NODE_1, 0);
	/* Pre-commit NEEDS_CLEANOUT carries a candidate commit_scn before CLOG publish. */
	ut_setup_itl_slot(page, 1, 9102, ITL_FLAG_NEEDS_CLEANOUT, 1, scn_encode(UT_PEER_NODE_1, 95),
					  scn_encode(UT_PEER_NODE_1, 100), UT_PEER_NODE_1, 1);

	ut_register_origin_tx(9101, UT_PEER_NODE_1, CLUSTER_TT_STATUS_IN_PROGRESS, InvalidScn, false,
						  false);
	ut_register_origin_tx(9102, UT_PEER_NODE_1, CLUSTER_TT_STATUS_IN_PROGRESS, InvalidScn, false,
						  false);

	off_active = ut_add_tuple(page, 9101, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
							  UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_precommit = ut_add_tuple(page, 9102, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 1,
								 UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	slots = ClusterPageGetItlSlots(page);
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 0, &slots[0], true), 0);
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 1, &slots[1], true), 0);
	UT_ASSERT((slots[0].lock_count & ITL_SLOT_META_TUPLES_CLEANED) == 0);
	UT_ASSERT((slots[1].lock_count & ITL_SLOT_META_TUPLES_CLEANED) == 0);
	UT_ASSERT((ut_get_tuple(page, off_active)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
	UT_ASSERT((ut_get_tuple(page, off_precommit)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), InvalidScn);

	/* Even if slot 1 (NEEDS_CLEANOUT) is overwritten by A2 stamp_active, it must NOT
	 * clean pre-commit tuples or advance itl_cleanout_upper_scn. */
	cluster_itl_stamp_active(1, 1, 9199, scn_encode(UT_PEER_NODE_2, 300),
							 ut_make_uba(UT_PEER_NODE_2, 5));
	UT_ASSERT((ut_get_tuple(page, off_precommit)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), InvalidScn);

	/* Reader must consult origin and judge both uncommitted rows invisible. */
	ut_reset_counters();
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 500), UT_EPOCH_BASE);
	UT_ASSERT(!ut_eval_mvcc(1, off_active, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(!ut_eval_mvcc(1, off_precommit, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 2);
}

/* =========================================================================
 * N3: ABORTED slots (both aborted insert and aborted delete) must NEVER be
 *     marked CLEANED or advance upper_scn; aborted insert stays invisible
 *     and aborted delete keeps the row visible.
 * ========================================================================= */
UT_TEST(test_cleanout_n3_never_marks_aborted_xmin_or_xmax)
{
	Page page;
	ClusterItlSlotData *slots;
	OffsetNumber off_aborted_ins;
	OffsetNumber off_aborted_del;
	SnapshotData snap;
	SCN c_base = scn_encode(UT_PEER_NODE_1, 100);
	bool caught = false;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	ut_setup_itl_slot(page, 0, 9200, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 90), c_base,
					  UT_PEER_NODE_1, 0);
	ut_setup_itl_slot(page, 1, 9201, ITL_FLAG_ABORTED, 1, scn_encode(UT_PEER_NODE_1, 110),
					  InvalidScn, UT_PEER_NODE_1, 1);
	ut_setup_itl_slot(page, 2, 9202, ITL_FLAG_ABORTED, 1, scn_encode(UT_PEER_NODE_1, 120),
					  scn_encode(UT_PEER_NODE_1, 130) /* stray non-zero SCN */, UT_PEER_NODE_1, 2);

	ut_register_origin_tx(9200, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED, c_base, false, false);
	ut_register_origin_tx(9201, UT_PEER_NODE_1, CLUSTER_TT_STATUS_ABORTED, InvalidScn, false,
						  false);
	ut_register_origin_tx(9202, UT_PEER_NODE_1, CLUSTER_TT_STATUS_ABORTED, InvalidScn, false,
						  false);

	off_aborted_ins = ut_add_tuple(page, 9201, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 1,
								   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_aborted_del
		= ut_add_tuple(page, 9200, 9202, 0, 0, 2, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	slots = ClusterPageGetItlSlots(page);
	/* Clean committed creator 9200 first -> upper = 100, off_aborted_del gets XMIN_CLEANED. */
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 0, &slots[0], true), 1);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), c_base);

	/* Attempting to clean aborted slots 1 and 2 must be rejected. */
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 1, &slots[1], true), 0);
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 2, &slots[2], true), 0);
	/* Contradiction guard on slotless path: aborted slot for 9201 on page must block cleanout. */
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_tuples(page, 9201, scn_encode(UT_PEER_NODE_1, 200),
													   CLUSTER_ITL_SLOT_UNALLOCATED, true),
				 0);
	UT_ASSERT((ut_get_tuple(page, off_aborted_ins)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
	UT_ASSERT((ut_get_tuple(page, off_aborted_del)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), c_base);

	/* Reusing aborted slots via A2 stamp_active must NOT mark tuples or bump upper_scn. */
	cluster_itl_stamp_active(1, 1, 9298, scn_encode(UT_PEER_NODE_2, 210),
							 ut_make_uba(UT_PEER_NODE_2, 3));
	cluster_itl_stamp_active(1, 2, 9299, scn_encode(UT_PEER_NODE_2, 220),
							 ut_make_uba(UT_PEER_NODE_2, 4));
	UT_ASSERT((ut_get_tuple(page, off_aborted_ins)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
	UT_ASSERT((ut_get_tuple(page, off_aborted_del)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), c_base);

	/* Reader at read_scn = 500: aborted insert invisible, aborted delete still visible. */
	ut_reset_counters();
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 500), UT_EPOCH_BASE);
	UT_ASSERT(!ut_eval_mvcc(1, off_aborted_ins, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(ut_eval_mvcc(1, off_aborted_del, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(ut_remote_resolve_calls >= 2);
}

/* =========================================================================
 * N4: Rolled-back subtransaction sharing parent's ITL slot index must NOT
 *     be marked CLEANED when parent top_xid is cleaned out (exact XID match).
 * ========================================================================= */
UT_TEST(test_cleanout_n4_rolled_back_subxid_not_marked_with_parent)
{
	Page page;
	ClusterItlSlotData *slots;
	OffsetNumber off_parent;
	OffsetNumber off_sub_ins;
	OffsetNumber off_sub_del;
	SnapshotData snap;
	SCN c_parent = scn_encode(UT_PEER_NODE_1, 150);
	bool caught = false;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	ut_setup_itl_slot(page, 0, 9300, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 140),
					  c_parent, UT_PEER_NODE_1, 0);
	ut_register_origin_tx(9300, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED, c_parent, false,
						  false);
	ut_register_origin_tx(9301, UT_PEER_NODE_1, CLUSTER_TT_STATUS_ABORTED, InvalidScn, false,
						  false);
	ut_register_origin_tx(9302, UT_PEER_NODE_1, CLUSTER_TT_STATUS_ABORTED, InvalidScn, false,
						  false);

	/* Parent tuple (xmin=9300), aborted subxact insert (xmin=9301), and parent row with
	 * aborted subxact delete (xmax=9302) ALL point to t_itl_slot_idx = 0. */
	off_parent = ut_add_tuple(page, 9300, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
							  UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_sub_ins = ut_add_tuple(page, 9301, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
							   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_sub_del = ut_add_tuple(page, 9300, 9302, 0, 0, 0, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	slots = ClusterPageGetItlSlots(page);
	(void)cluster_itl_cleanout_committed_slot_tuples(page, 0, &slots[0], true);

	/* Exact XID match: parent xmin marked, rolled-back subxids untouched. */
	UT_ASSERT((ut_get_tuple(page, off_parent)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT((ut_get_tuple(page, off_sub_ins)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
	UT_ASSERT((ut_get_tuple(page, off_sub_del)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT((ut_get_tuple(page, off_sub_del)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);

	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 200), UT_EPOCH_BASE);
	ut_reset_counters();
	UT_ASSERT(ut_eval_mvcc(1, off_parent, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 0);

	UT_ASSERT(!ut_eval_mvcc(1, off_sub_ins, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 1);

	UT_ASSERT(ut_eval_mvcc(1, off_sub_del, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 2);
}

/* =========================================================================
 * N5: LOCK_ONLY slots, LOCK_ONLY tuples, and HEAP_XMAX_IS_MULTI tuples must
 *     NEVER receive HEAP_CLUSTER_XMAX_CLEANED; lock cleanup stays separate;
 *     reader ignores any stray XMAX_CLEANED on a LOCK_ONLY tuple.
 * ========================================================================= */
UT_TEST(test_cleanout_n5_lock_only_and_multixact_never_marked_xmax_cleaned)
{
	Page page;
	ClusterItlSlotData *slots;
	OffsetNumber off_lock_c, off_lock_a, off_multi, off_lock_collide;
	SnapshotData snap;
	SCN c_data = scn_encode(UT_PEER_NODE_1, 130);
	bool caught = false;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	ut_setup_itl_slot(page, 0, 9401, ITL_FLAG_LOCK_ONLY_COMMITTED, 1,
					  scn_encode(UT_PEER_NODE_1, 100), scn_encode(UT_PEER_NODE_1, 110),
					  UT_PEER_NODE_1, 0);
	ut_setup_itl_slot(page, 1, 9402, ITL_FLAG_LOCK_ONLY_ABORTED, 1, scn_encode(UT_PEER_NODE_1, 115),
					  InvalidScn, UT_PEER_NODE_1, 1);
	ut_setup_itl_slot(page, 2, 9403, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 120), c_data,
					  UT_PEER_NODE_1, 2);

	off_lock_c = ut_add_tuple(page, 9400, 9401, HEAP_XMAX_KEYSHR_LOCK | HEAP_XMAX_LOCK_ONLY,
							  HEAP_CLUSTER_XMIN_CLEANED, 0, UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_lock_a = ut_add_tuple(page, 9400, 9402, HEAP_XMAX_EXCL_LOCK | HEAP_XMAX_LOCK_ONLY,
							  HEAP_CLUSTER_XMIN_CLEANED, 1, UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_multi = ut_add_tuple(page, 9400, 9403, HEAP_XMAX_IS_MULTI, HEAP_CLUSTER_XMIN_CLEANED, 2,
							 UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_lock_collide
		= ut_add_tuple(page, 9400, 9403, HEAP_XMAX_KEYSHR_LOCK | HEAP_XMAX_LOCK_ONLY,
					   HEAP_CLUSTER_XMIN_CLEANED, 2, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	slots = ClusterPageGetItlSlots(page);
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 0, &slots[0], true), 0);
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 1, &slots[1], true), 0);
	/* Even when committed DATA slot 2 shares numeric xid 9403 with multi & lock-only tuples,
	 * neither multi nor lock-only may be marked HEAP_CLUSTER_XMAX_CLEANED. */
	(void)cluster_itl_cleanout_committed_slot_tuples(page, 2, &slots[2], true);

	UT_ASSERT((ut_get_tuple(page, off_lock_c)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
	UT_ASSERT((ut_get_tuple(page, off_lock_a)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
	UT_ASSERT((ut_get_tuple(page, off_multi)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
	UT_ASSERT((ut_get_tuple(page, off_lock_collide)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);

	/* Terminal lock-only cleanup path still clears lock refs via HEAP_XMAX_INVALID. */
	UT_ASSERT_EQ(cluster_itl_clear_terminal_lock_refs(page, &slots[0]), 1);
	UT_ASSERT((ut_get_tuple(page, off_lock_c)->t_infomask & HEAP_XMAX_INVALID) != 0);

	/* Defense-in-depth: even if a LOCK_ONLY tuple somehow carried XMAX_CLEANED, reader
	 * must NEVER short-circuit it as deleted. */
	cluster_itl_cleanout_upper_scn_advance(page, c_data);
	ut_get_tuple(page, off_lock_collide)->t_infomask2 |= HEAP_CLUSTER_XMAX_CLEANED;
	ut_reset_counters();
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 200), UT_EPOCH_BASE);
	UT_ASSERT(ut_eval_mvcc(1, off_lock_collide, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 0);
}

/* =========================================================================
 * N6: Below-floor / striping-off collision guard (cross_slot_allowed=false)
 *     and same-page duplicate-XID slot ambiguity guard.
 * ========================================================================= */
UT_TEST(test_cleanout_n6_below_floor_raw_xid_collision_guard)
{
	Page page;
	ClusterItlSlotData *slots;
	OffsetNumber off_slot0, off_slot1;
	SCN c1 = scn_encode(UT_PEER_NODE_1, 140);

	/* (a) cross_slot_allowed = false: clean slot 0 only; never touch slot 1's tuple. */
	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	ut_setup_itl_slot(page, 0, 9500, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 130), c1,
					  UT_PEER_NODE_1, 0);
	off_slot0 = ut_add_tuple(page, 9500, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
							 UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_slot1 = ut_add_tuple(page, 9500, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 1,
							 UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	slots = ClusterPageGetItlSlots(page);
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 0, &slots[0], false), 1);
	UT_ASSERT((ut_get_tuple(page, off_slot0)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT((ut_get_tuple(page, off_slot1)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) == 0);

	/* (b) Duplicate non-FREE slot with same XID on page: conservatively skip BOTH tuples. */
	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	ut_setup_itl_slot(page, 0, 9501, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 130), c1,
					  UT_PEER_NODE_1, 0);
	ut_setup_itl_slot(page, 1, 9501, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_2, 135),
					  InvalidScn, UT_PEER_NODE_2, 1);
	off_slot0 = ut_add_tuple(page, 9501, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
							 UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_slot1 = ut_add_tuple(page, 9501, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 1,
							 UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	slots = ClusterPageGetItlSlots(page);
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(page, 0, &slots[0], true), 0);
	UT_ASSERT((ut_get_tuple(page, off_slot0)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) == 0);
	UT_ASSERT((ut_get_tuple(page, off_slot1)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) == 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), InvalidScn);
}

/* =========================================================================
 * N7: read_scn < upper_scn is NEVER treated as invisible; it falls back to
 *     the original path, sees earlier committed rows as visible, and still
 *     raises 53R97 fail-closed when origin authority is unprovable.
 * ========================================================================= */
UT_TEST(test_cleanout_n7_read_scn_below_upper_never_false_invisible_and_keeps_failclosed)
{
	Page page;
	ClusterItlSlotData *slots;
	OffsetNumber off_t1, off_t2;
	SnapshotData snap;
	SCN c1 = scn_encode(UT_PEER_NODE_1, 100);
	SCN c2 = scn_encode(UT_PEER_NODE_2, 300);
	bool caught = false;
	int err = 0;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	ut_setup_itl_slot(page, 0, 9601, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 90), c1,
					  UT_PEER_NODE_1, 0);
	ut_setup_itl_slot(page, 1, 9602, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_2, 290), c2,
					  UT_PEER_NODE_2, 1);
	ut_register_origin_tx(9601, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED, c1, false, false);
	ut_register_origin_tx(9602, UT_PEER_NODE_2, CLUSTER_TT_STATUS_COMMITTED, c2, false, false);

	off_t1 = ut_add_tuple(page, 9601, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0, UT_TEST_BLOCK,
						  InvalidOffsetNumber, 8);
	off_t2 = ut_add_tuple(page, 9602, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 1, UT_TEST_BLOCK,
						  InvalidOffsetNumber, 8);

	slots = ClusterPageGetItlSlots(page);
	(void)cluster_itl_cleanout_committed_slot_tuples(page, 0, &slots[0], true);
	(void)cluster_itl_cleanout_committed_slot_tuples(page, 1, &slots[1], true);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), c2);

	/* (a) read_scn = 200 (< 300): T1 is visible (NOT false-invisible), T2 is invisible. */
	ut_reset_counters();
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 200), UT_EPOCH_BASE);
	UT_ASSERT(ut_eval_mvcc(1, off_t1, &snap, &caught, &err));
	UT_ASSERT(!caught);
	UT_ASSERT(!ut_eval_mvcc(1, off_t2, &snap, &caught, &err));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 2);

	/* (b) Make T1 unprovable at origin: read_scn=200 must still fail-closed with 53R97. */
	ut_register_origin_tx(9601, UT_PEER_NODE_1, CLUSTER_TT_STATUS_UNKNOWN, InvalidScn, false, true);
	ut_reset_counters();
	(void)ut_eval_mvcc(1, off_t1, &snap, &caught, &err);
	UT_ASSERT(caught);
	UT_ASSERT_EQ(err, ERRCODE_CLUSTER_TT_STATUS_UNKNOWN);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 1);
}

/* =========================================================================
 * N8: Stale snapshot epoch fence cannot be bypassed even when tuples carry
 *     CLEANED bits and read_scn >= upper_scn.
 * ========================================================================= */
UT_TEST(test_cleanout_n8_epoch_fence_cannot_be_bypassed)
{
	Page page;
	ClusterItlSlotData *slots;
	OffsetNumber off_live, off_dead;
	SnapshotData snap;
	SCN c1 = scn_encode(UT_PEER_NODE_1, 100);
	SCN c2 = scn_encode(UT_PEER_NODE_1, 120);
	bool caught = false;
	int err = 0;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);

	ut_setup_itl_slot(page, 0, 9701, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 90), c1,
					  UT_PEER_NODE_1, 0);
	ut_setup_itl_slot(page, 1, 9702, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 110), c2,
					  UT_PEER_NODE_1, 1);
	off_live = ut_add_tuple(page, 9701, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
							UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_dead = ut_add_tuple(page, 9701, 9702, 0, 0, 1, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	slots = ClusterPageGetItlSlots(page);
	(void)cluster_itl_cleanout_committed_slot_tuples(page, 0, &slots[0], true);
	(void)cluster_itl_cleanout_committed_slot_tuples(page, 1, &slots[1], true);

	/* Advance cluster epoch past snapshot's read_epoch. */
	ut_current_epoch = UT_EPOCH_BASE + 1;
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 500), UT_EPOCH_BASE);

	ut_reset_counters();
	(void)ut_eval_mvcc(1, off_live, &snap, &caught, &err);
	UT_ASSERT(caught);
	UT_ASSERT_EQ(err, ERRCODE_CLUSTER_TT_STATUS_UNKNOWN);

	caught = false;
	err = 0;
	(void)ut_eval_mvcc(1, off_dead, &snap, &caught, &err);
	UT_ASSERT(caught);
	UT_ASSERT_EQ(err, ERRCODE_CLUSTER_TT_STATUS_UNKNOWN);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 0);
}

/* =========================================================================
 * N9: CLEANED bits cleared on new tuple formation (HEAP2_XACT_MASK) and on
 *     every xmax overwrite path (DELETE / UPDATE / LOCK / LOCK_UPDATED).
 * ========================================================================= */
UT_TEST(test_cleanout_n9_bits_cleared_on_new_tuple_and_xmax_overwrite)
{
	Page page;
	PGAlignedBlock detached;
	UtWalFixture wal;
	uint16 copied_m2;

	ut_reset_all();

	/* HEAP2_XACT_MASK must include both CLEANED bits so new-tuple paths clear them. */
	UT_ASSERT_EQ(HEAP2_XACT_MASK & HEAP2_CLUSTER_CLEANED_MASK, HEAP2_CLUSTER_CLEANED_MASK);
	copied_m2 = (uint16)(1 | HEAP_HOT_UPDATED | HEAP_KEYS_UPDATED | HEAP2_CLUSTER_CLEANED_MASK);
	copied_m2 &= ~HEAP2_XACT_MASK;
	UT_ASSERT_EQ(copied_m2 & HEAP2_CLUSTER_CLEANED_MASK, 0);
	UT_ASSERT_EQ(copied_m2 & HEAP_NATTS_MASK, 1);

	/* Verify XLOG_HEAP2_LOCK_UPDATED clears HEAP_CLUSTER_XMAX_CLEANED in both
	 * native heap_xlog_lock_updated and cluster_block_apply_heap. */
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	(void)ut_add_tuple(page, 9800, 9801, 0,
					   HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED | HEAP_KEYS_UPDATED, 0,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	memcpy(detached.data, page, BLCKSZ);

	{
		xl_heap_lock_updated xlrec;

		ut_wal_fixture_init(&wal, RM_HEAP2_ID, XLOG_HEAP2_LOCK_UPDATED, 9802, (XLogRecPtr)0x6000);
		memset(&xlrec, 0, sizeof(xlrec));
		xlrec.xmax = 9802;
		xlrec.offnum = 1;
		xlrec.infobits_set = XLHL_XMAX_KEYSHR_LOCK | XLHL_XMAX_LOCK_ONLY;
		xlrec.flags = 0;
		memcpy(wal.main_data.data, &xlrec, SizeOfHeapLockUpdated);
		wal.decoded->main_data_len = SizeOfHeapLockUpdated;

		ut_redo_target_buf = 1;
		heap_xlog_lock_updated(&wal.reader);
		UT_ASSERT_EQ(cluster_block_apply_heap(&wal.reader, 0, detached.data), CLUSTER_BLKAPPLY_OK);
		UT_ASSERT((ut_get_tuple(page, 1)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
		UT_ASSERT((ut_get_tuple(page, 1)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
		UT_ASSERT_EQ(memcmp(page, detached.data, BLCKSZ), 0);
		ut_wal_fixture_free(&wal);
	}
}

/* =========================================================================
 * N10: Reader batch cleanout skips silently without modifying page bytes or
 *      raising any error when: (a) ConditionalLockBuffer fails (S mode),
 *      (b) PageLSN drifts, (c) pd_block_scn drifts, (d) RecoveryInProgress,
 *      (e) shared cluster_space_hint_begin returns SKIPPED.
 * ========================================================================= */
UT_TEST(test_cleanout_n10_reader_no_x_or_page_changed_skips_without_error)
{
	Page page;
	PGAlignedBlock snapshot_before;
	ClusterPageCleanoutBatch batch;
	SCN c1 = scn_encode(UT_PEER_NODE_1, 180);
	int mode;

	/* R6 product gate proof: ConditionalLockBuffer's PCM admission predicate
	 * must reject S, N, REVOKING, GRANT_PENDING, retained images, and closed
	 * activation fences without initiating any PCM message or X acquisition,
	 * while permitting a clean resident X holder. */
	UT_ASSERT(!cluster_pcm_x_conditional_lock_allowed(true, true, false, PCM_STATE_S, 0, 0, 0));
	UT_ASSERT(!cluster_pcm_x_conditional_lock_allowed(true, true, false, PCM_STATE_N, 0, 0, 0));
	UT_ASSERT(!cluster_pcm_x_conditional_lock_allowed(true, true, false, PCM_STATE_X,
													  PCM_OWN_FLAG_REVOKING, 0, 0));
	UT_ASSERT(!cluster_pcm_x_conditional_lock_allowed(true, true, false, PCM_STATE_X,
													  PCM_OWN_FLAG_GRANT_PENDING, 0, 0));
	UT_ASSERT(!cluster_pcm_x_conditional_lock_allowed(true, true, true, PCM_STATE_X, 0, 0, 0));
	UT_ASSERT(!cluster_pcm_x_conditional_lock_allowed(true, true, false, PCM_STATE_X, 0, 1, 0));
	UT_ASSERT(!cluster_pcm_x_conditional_lock_allowed(true, true, false, PCM_STATE_X, 0, 0, 1));
	UT_ASSERT(cluster_pcm_x_conditional_lock_allowed(true, true, false, PCM_STATE_X, 0, 0, 0));

	/* Helper setup repeated cleanly per sub-case. */
	for (mode = 0; mode < 5; mode++) {
		ut_reset_all();
		cluster_shared_config = (mode == 4);
		page = BufferGetPage(1);
		ut_init_v2_page(page);
		ut_setup_itl_slot(page, 0, 9901, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 170),
						  InvalidScn, UT_PEER_NODE_1, 0);
		(void)ut_add_tuple(page, 9901, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0, UT_TEST_BLOCK,
						   InvalidOffsetNumber, 8);

		cluster_itl_cleanout_batch_begin(1, PageGetLSN(page), ((PageHeader)page)->pd_block_scn,
										 scn_encode(UT_SELF_NODE, 200));
		cluster_itl_cleanout_batch_note(1, 9901, c1, 0, true, true);
		UT_ASSERT(cluster_itl_cleanout_batch_end(&batch));

		memcpy(snapshot_before.data, page, BLCKSZ);
		ut_reset_counters();

		if (mode == 0)
			ut_cond_lock_succeeds = false;
		else if (mode == 1)
			ut_mutate_lsn_on_cond_lock = true;
		else if (mode == 2)
			ut_mutate_block_scn_on_cond_lock = true;
		else if (mode == 3)
			ut_in_recovery = true;
		else
			ut_space_hint_result = CLUSTER_SPACE_HINT_SKIPPED;

		UT_ASSERT(!cluster_itl_cleanout_reader_batch_try(1, &batch));
		UT_ASSERT_EQ(ut_space_hint_finishes, 0);
		UT_ASSERT_EQ(ut_log_newpage_calls, 0);
		UT_ASSERT_EQ(ut_mark_dirty_hint_calls, 0);
		UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), InvalidScn);
		UT_ASSERT((ut_get_tuple(page, 1)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
		UT_ASSERT_EQ(ClusterPageGetItlSlots(page)[0].flags, ITL_FLAG_ACTIVE);
		/* For modes 0, 3, 4 (where harness didn't simulate external LSN/block_scn drift),
		 * the entire 8 KB page must remain byte-for-byte untouched. */
		if (mode == 0 || mode == 3 || mode == 4)
			UT_ASSERT_EQ(memcmp(snapshot_before.data, page, BLCKSZ), 0);
	}
}

/* =========================================================================
 * N11: Corrupted CLEANED bit when itl_cleanout_upper_scn == InvalidScn (or
 *      on a 392B legacy page) must be ignored; reader falls back to origin.
 * ========================================================================= */
UT_TEST(test_cleanout_n11_corrupted_cleaned_bit_with_invalid_upper_ignored)
{
	Page page;
	OffsetNumber off_t1, off_t2;
	SnapshotData snap;
	bool caught = false;
	int err = 0;

	/* (a) 400B page with itl_cleanout_upper_scn == InvalidScn. */
	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), InvalidScn);

	ut_setup_itl_slot(page, 0, 9951, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 50), InvalidScn,
					  UT_PEER_NODE_1, 0);
	ut_setup_itl_slot(page, 1, 9952, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 55),
					  scn_encode(UT_PEER_NODE_1, 60), UT_PEER_NODE_1, 1);
	ut_setup_itl_slot(page, 2, 9953, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 70), InvalidScn,
					  UT_PEER_NODE_1, 2);

	ut_register_origin_tx(9951, UT_PEER_NODE_1, CLUSTER_TT_STATUS_IN_PROGRESS, InvalidScn, false,
						  false);
	ut_register_origin_tx(9952, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED,
						  scn_encode(UT_PEER_NODE_1, 60), false, false);
	ut_register_origin_tx(9953, UT_PEER_NODE_1, CLUSTER_TT_STATUS_IN_PROGRESS, InvalidScn, false,
						  false);

	/* Artificially inject corrupted CLEANED bits with upper_scn == InvalidScn. */
	off_t1 = ut_add_tuple(page, 9951, InvalidTransactionId, HEAP_XMAX_INVALID,
						  HEAP_CLUSTER_XMIN_CLEANED, 0, UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_t2
		= ut_add_tuple(page, 9952, 9953, 0, HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED,
					   2, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 500), UT_EPOCH_BASE);
	ut_reset_counters();
	/* Tuple 1: corrupted XMIN_CLEANED ignored -> falls back -> invisible. */
	UT_ASSERT(!ut_eval_mvcc(1, off_t1, &snap, &caught, &err));
	UT_ASSERT(!caught);
	/* Tuple 2: corrupted XMAX_CLEANED ignored -> falls back -> xmin committed, xmax live -> visible. */
	UT_ASSERT(ut_eval_mvcc(1, off_t2, &snap, &caught, &err));
	UT_ASSERT(!caught);
	UT_ASSERT(ut_remote_resolve_calls >= 3);

	/* Unprovable origin still fails closed with 53R97. */
	ut_register_origin_tx(9951, UT_PEER_NODE_1, CLUSTER_TT_STATUS_UNKNOWN, InvalidScn, false, true);
	(void)ut_eval_mvcc(1, off_t1, &snap, &caught, &err);
	UT_ASSERT(caught);
	UT_ASSERT_EQ(err, ERRCODE_CLUSTER_TT_STATUS_UNKNOWN);

	/* (b) 392B legacy page with artificially injected HEAP_CLUSTER_XMIN_CLEANED. */
	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v1_392b_page(page);
	ut_setup_itl_slot(page, 0, 9961, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 50), InvalidScn,
					  UT_PEER_NODE_1, 0);
	ut_register_origin_tx(9961, UT_PEER_NODE_1, CLUSTER_TT_STATUS_IN_PROGRESS, InvalidScn, false,
						  false);
	off_t1 = ut_add_tuple(page, 9961, InvalidTransactionId, HEAP_XMAX_INVALID,
						  HEAP_CLUSTER_XMIN_CLEANED, 0, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 500), UT_EPOCH_BASE);
	ut_reset_counters();
	UT_ASSERT(!ut_eval_mvcc(1, off_t1, &snap, &caught, &err));
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ut_remote_resolve_calls, 1);
}

/* =========================================================================
 * S1: Current-MX publication header planner (all 5 publish kinds) and CTRC
 *     cleaner Current-MX header rewriter (all 3 rewrite kinds) clear
 *     HEAP_CLUSTER_XMAX_CLEANED on every xmax overwrite while preserving
 *     HEAP_CLUSTER_XMIN_CLEANED, and UPDATE_NEW clears both CLEANED bits.
 * ========================================================================= */
UT_TEST(test_cleanout_s1_current_mx_and_ctrc_plan_clear_xmax_cleaned)
{
	HeapTupleHeaderData base_hdr;
	HeapTupleHeaderData planned_hdr;
	ClusterCurrentMxHeapHeaderPlan cmx_plan;
	CtrcCleanerCurrentMxCapture capture;
	ClusterCtrcCurrentMxRewritePlan ctrc_plan;
	uint8 ctrc_out[SizeofHeapTupleHeader];
	HeapTupleHeader out_hdr;
	int kind;

	ut_reset_all();
	memset(&base_hdr, 0, sizeof(base_hdr));
	base_hdr.t_hoff = MAXALIGN(SizeofHeapTupleHeader);
	base_hdr.t_infomask = HEAP_XMAX_EXCL_LOCK;
	base_hdr.t_infomask2
		= 1 | HEAP_KEYS_UPDATED | HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED;
	ClusterHeapTupleHeaderInitItlSlot(&base_hdr);
	HeapTupleHeaderSetXmin(&base_hdr, 8600);
	HeapTupleHeaderSetXmax(&base_hdr, 8601);
	ItemPointerSet(&base_hdr.t_ctid, UT_TEST_BLOCK, 1);

	/* All 5 Current-MX heap publish kinds. */
	for (kind = CMX_HEAP_PUBLISH_DELETE; kind <= CMX_HEAP_PUBLISH_TUPLE_LOCK; kind++) {
		memset(&cmx_plan, 0, sizeof(cmx_plan));
		cmx_plan.kind = (ClusterCurrentMxHeapPublishKind)kind;
		cmx_plan.multixact_id = 42;
		cmx_plan.xmin = 8602;
		cmx_plan.command_id = FirstCommandId;
		cmx_plan.infomask = HEAP_XMAX_IS_MULTI | HEAP_XMAX_EXCL_LOCK;
		cmx_plan.infomask2 = 0;
		cmx_plan.itl_slot_index = 2;
		ItemPointerSet(&cmx_plan.self_tid, UT_TEST_BLOCK, 1);
		ItemPointerSet(&cmx_plan.successor_tid, UT_TEST_BLOCK, 2);

		memset(&planned_hdr, 0, sizeof(planned_hdr));
		UT_ASSERT(cluster_multixact_current_plan_heap_header(&base_hdr, SizeofHeapTupleHeader,
															 &cmx_plan, &planned_hdr));
		UT_ASSERT((planned_hdr.t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
		if (kind == CMX_HEAP_PUBLISH_UPDATE_NEW)
			UT_ASSERT((planned_hdr.t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) == 0);
		else
			UT_ASSERT((planned_hdr.t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	}

	/* All 3 CTRC cleaner Current-MX rewrite branches. */
	memset(&capture, 0, sizeof(capture));
	memcpy(capture.tuple_header, &base_hdr, SizeofHeapTupleHeader);

	/* (a) CTRC_CURRENT_MX_REWRITE_INVALIDATE */
	memset(&ctrc_plan, 0, sizeof(ctrc_plan));
	ctrc_plan.kind = CTRC_CURRENT_MX_REWRITE_INVALIDATE;
	ctrc_cleaner_current_mx_plan_header(&capture, &ctrc_plan, InvalidMultiXactId, ctrc_out);
	out_hdr = (HeapTupleHeader)ctrc_out;
	UT_ASSERT((out_hdr->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
	UT_ASSERT((out_hdr->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT((out_hdr->t_infomask & HEAP_XMAX_INVALID) != 0);

	/* (b) CTRC_CURRENT_MX_REWRITE_COMMITTED_UPDATER */
	memset(&ctrc_plan, 0, sizeof(ctrc_plan));
	ctrc_plan.kind = CTRC_CURRENT_MX_REWRITE_COMMITTED_UPDATER;
	ctrc_plan.committed_updater_xid = 8605;
	ctrc_cleaner_current_mx_plan_header(&capture, &ctrc_plan, InvalidMultiXactId, ctrc_out);
	out_hdr = (HeapTupleHeader)ctrc_out;
	UT_ASSERT((out_hdr->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
	UT_ASSERT((out_hdr->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT_EQ(HeapTupleHeaderGetRawXmax(out_hdr), 8605);

	/* (c) CTRC_CURRENT_MX_REWRITE_SUCCESSOR */
	memset(&ctrc_plan, 0, sizeof(ctrc_plan));
	ctrc_plan.kind = CTRC_CURRENT_MX_REWRITE_SUCCESSOR;
	ctrc_plan.survivor_count = 1;
	ctrc_plan.survivors[0].xid = 8606;
	ctrc_plan.survivors[0].status = MultiXactStatusForKeyShare;
	ctrc_cleaner_current_mx_plan_header(&capture, &ctrc_plan, 99, ctrc_out);
	out_hdr = (HeapTupleHeader)ctrc_out;
	UT_ASSERT((out_hdr->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
	UT_ASSERT((out_hdr->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT_EQ(HeapTupleHeaderGetRawXmax(out_hdr), 99);
}

/* =========================================================================
 * S2: heap_prepare_freeze_tuple clears HEAP_CLUSTER_XMAX_CLEANED across all
 *     3 xmax freeze/replace branches (freeze_xmax, FRM_RETURN_IS_XID,
 *     FRM_RETURN_IS_MULTI), and XLOG_HEAP2_FREEZE_PAGE matches primary and
 *     cluster_block_apply_heap byte-for-byte.
 * ========================================================================= */
UT_TEST(test_cleanout_s2_freeze_tuple_and_redo_clear_cleaned_bits)
{
	Page primary_page;
	Page redo_page;
	PGAlignedBlock detached;
	struct VacuumCutoffs cutoffs;
	HeapPageFreeze pagefrz;
	HeapTupleFreeze frz[3];
	bool totally_frozen;
	UtWalFixture wal;
	xl_heap_freeze_page xlrec;
	xl_heap_freeze_plan plans[3];
	OffsetNumber offsets[3];
	XLogRecPtr rec_lsn = (XLogRecPtr)0x7000;
	int i;

	ut_reset_all();
	primary_page = BufferGetPage(1);
	redo_page = BufferGetPage(2);
	ut_init_v2_page(primary_page);

	/* Tuple 1: normal old xmax -> freeze_xmax branch (clears XMAX_CLEANED). */
	(void)ut_add_tuple(primary_page, 8700, 8701, HEAP_XMAX_LOCK_ONLY | HEAP_XMAX_KEYSHR_LOCK,
					   HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED | HEAP_KEYS_UPDATED, 0,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	/* Tuple 2: MultiXact xmax -> FRM_RETURN_IS_XID branch (clears XMAX_CLEANED). */
	(void)ut_add_tuple(primary_page, 8700, 50, HEAP_XMAX_IS_MULTI | HEAP_XMAX_EXCL_LOCK,
					   HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED | HEAP_KEYS_UPDATED, 1,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	/* Tuple 3: MultiXact xmax -> FRM_RETURN_IS_MULTI branch (clears XMAX_CLEANED). */
	(void)ut_add_tuple(primary_page, 8700, 51, HEAP_XMAX_IS_MULTI | HEAP_XMAX_EXCL_LOCK,
					   HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED | HEAP_KEYS_UPDATED, 2,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	memcpy(redo_page, primary_page, BLCKSZ);
	memcpy(detached.data, primary_page, BLCKSZ);

	memset(&cutoffs, 0, sizeof(cutoffs));
	cutoffs.relfrozenxid = 8600;
	cutoffs.relminmxid = 10;
	cutoffs.OldestXmin = 8750;
	cutoffs.OldestMxact = 40;
	cutoffs.FreezeLimit = 8750;
	cutoffs.MultiXactCutoff = 60;

	memset(&pagefrz, 0, sizeof(pagefrz));
	pagefrz.freeze_required = true;

	/* Prepare tuple 1: freeze_xmin + freeze_xmax. */
	UT_ASSERT(heap_prepare_freeze_tuple(ut_get_tuple(primary_page, 1), &cutoffs, &pagefrz, &frz[0],
										&totally_frozen));
	UT_ASSERT((frz[0].t_infomask & HEAP_XMIN_FROZEN) != 0);
	UT_ASSERT((frz[0].t_infomask & HEAP_XMAX_INVALID) != 0);
	UT_ASSERT((frz[0].t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);

	/* Prepare tuple 2: replace_xmax via FRM_RETURN_IS_XID. */
	ut_freeze_mx_flags = FRM_RETURN_IS_XID | FRM_MARK_COMMITTED;
	ut_freeze_mx_result = 8760;
	UT_ASSERT(heap_prepare_freeze_tuple(ut_get_tuple(primary_page, 2), &cutoffs, &pagefrz, &frz[1],
										&totally_frozen));
	UT_ASSERT_EQ(frz[1].xmax, 8760);
	UT_ASSERT((frz[1].t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);

	/* Prepare tuple 3: replace_xmax via FRM_RETURN_IS_MULTI. */
	ut_freeze_mx_flags = FRM_RETURN_IS_MULTI;
	ut_freeze_mx_result = 55;
	ut_freeze_mx_hint_mask = HEAP_XMAX_IS_MULTI | HEAP_XMAX_KEYSHR_LOCK | HEAP_XMAX_LOCK_ONLY;
	ut_freeze_mx_hint_mask2 = 0;
	UT_ASSERT(heap_prepare_freeze_tuple(ut_get_tuple(primary_page, 3), &cutoffs, &pagefrz, &frz[2],
										&totally_frozen));
	UT_ASSERT_EQ(frz[2].xmax, 55);
	UT_ASSERT((frz[2].t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);

	/* Execute freeze plans on primary and build matching XLOG_HEAP2_FREEZE_PAGE. */
	for (i = 0; i < 3; i++) {
		heap_execute_freeze_tuple(ut_get_tuple(primary_page, (OffsetNumber)(i + 1)), &frz[i]);
		memset(&plans[i], 0, sizeof(plans[i]));
		plans[i].xmax = frz[i].xmax;
		plans[i].t_infomask2 = frz[i].t_infomask2;
		plans[i].t_infomask = frz[i].t_infomask;
		plans[i].frzflags = frz[i].frzflags;
		plans[i].ntuples = 1;
		offsets[i] = (OffsetNumber)(i + 1);
	}
	PageSetLSN(primary_page, rec_lsn);

	ut_wal_fixture_init(&wal, RM_HEAP2_ID, XLOG_HEAP2_FREEZE_PAGE, InvalidTransactionId, rec_lsn);
	memset(&xlrec, 0, sizeof(xlrec));
	xlrec.snapshotConflictHorizon = InvalidTransactionId;
	xlrec.nplans = 3;
	xlrec.isCatalogRel = false;
	memcpy(wal.main_data.data, &xlrec, SizeOfHeapFreezePage);
	wal.decoded->main_data_len = SizeOfHeapFreezePage;

	memcpy(wal.blk_data.data, plans, sizeof(plans));
	memcpy(wal.blk_data.data + sizeof(plans), offsets, sizeof(offsets));
	wal.decoded->blocks[0].has_data = true;
	wal.decoded->blocks[0].data = wal.blk_data.data;
	wal.decoded->blocks[0].data_len = sizeof(plans) + sizeof(offsets);

	ut_redo_target_buf = 2;
	heap_xlog_freeze_page(&wal.reader);
	UT_ASSERT_EQ(cluster_block_apply_heap(&wal.reader, 0, detached.data), CLUSTER_BLKAPPLY_OK);
	UT_ASSERT_EQ(memcmp(primary_page, redo_page, BLCKSZ), 0);
	UT_ASSERT_EQ(memcmp(primary_page, detached.data, BLCKSZ), 0);
	for (i = 1; i <= 3; i++)
		UT_ASSERT(
			(ut_get_tuple(redo_page, (OffsetNumber)i)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED)
			== 0);
	ut_wal_fixture_free(&wal);
}

/* =========================================================================
 * S3: (a) Cross-page XLOG_HEAP_UPDATE clears XMAX_CLEANED on old page and
 *         CLEANED mask on new page with byte-for-byte parity across primary,
 *         heap_xlog_update, and cluster_block_apply_heap;
 *     (b) Non-V4 (FORMAT_V3) incremental ITL redo reusing an A1-cleaned slot
 *         clears slot->lock_count (ITL_SLOT_META_TUPLES_CLEANED) so a
 *         subsequent post-recovery A2 reuse still cleans committed tuples.
 * ========================================================================= */
UT_TEST(test_cleanout_s3_cross_page_update_and_v3_itl_redo_lock_count)
{
	Page old_primary, new_primary, old_redo, new_redo;
	PGAlignedBlock old_detached, new_detached;
	ClusterItlSlotData *slots;
	UtWalFixture wal;
	SCN s_old = scn_encode(UT_PEER_NODE_1, 140);
	SCN w_new = scn_encode(UT_PEER_NODE_2, 240);
	SCN c_after = scn_encode(UT_PEER_NODE_2, 260);
	UBA uba_new = ut_make_uba(UT_PEER_NODE_2, 4);
	XLogRecPtr rec_lsn = (XLogRecPtr)0x7500;

	/* --- (a) Cross-page UPDATE (oldblk != newblk, hot_update = false) --- */
	ut_reset_all();
	cluster_shared_config = true;
	old_primary = BufferGetPage(1);
	old_redo = BufferGetPage(2);
	new_primary = BufferGetPage(3);
	new_redo = BufferGetPage(4);
	ut_init_v2_page(old_primary);
	ut_init_v2_page(new_primary);

	ut_setup_itl_slot(old_primary, 0, 8801, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 130),
					  s_old, UT_PEER_NODE_1, 0);
	(void)ut_add_tuple(old_primary, 8801, 8800, 0,
					   HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED | HEAP_KEYS_UPDATED, 0,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	/* Mark slot 0 already A1-cleaned so lock_count clearing is exercised on old page too. */
	ClusterPageGetItlSlots(old_primary)[0].lock_count = ITL_SLOT_META_TUPLES_CLEANED;
	cluster_itl_cleanout_upper_scn_advance(old_primary, s_old);

	memcpy(old_redo, old_primary, BLCKSZ);
	memcpy(old_detached.data, old_primary, BLCKSZ);
	memcpy(new_redo, new_primary, BLCKSZ);
	memcpy(new_detached.data, new_primary, BLCKSZ);

	/* Primary execution on old_primary (blk UT_TEST_BLOCK) and new_primary (UT_TEST_BLOCK + 1). */
	{
		HeapTupleHeader oldt = ut_get_tuple(old_primary, 1);

		oldt->t_infomask &= ~(HEAP_XMAX_BITS | HEAP_MOVED);
		oldt->t_infomask2 &= ~(HEAP_KEYS_UPDATED | HEAP_CLUSTER_XMAX_CLEANED);
		HeapTupleHeaderClearHotUpdated(oldt);
		HeapTupleHeaderSetXmax(oldt, 8802);
		HeapTupleHeaderSetCmax(oldt, FirstCommandId, false);
		ItemPointerSet(&oldt->t_ctid, UT_TEST_BLOCK + 1, 1);
		PageSetPrunable(old_primary, 8802);
		PageSetFull(old_primary);
		cluster_itl_stamp_active_with_history(1, 0, 8802, w_new, uba_new);
		oldt->t_itl_slot_idx = 0;
		PageSetLSN(old_primary, rec_lsn);

		(void)ut_add_tuple(new_primary, 8802, InvalidTransactionId,
						   HEAP_UPDATED | HEAP_XMAX_INVALID, 0, 0, UT_TEST_BLOCK + 1, 1, 8);
		cluster_itl_stamp_active_with_history(3, 0, 8802, w_new, uba_new);
		PageSetLSN(new_primary, rec_lsn);
	}

	{
		xl_heap_update xlrec;
		xl_heap_header xlhdr;
		Size mlen;

		ut_wal_fixture_init(&wal, RM_HEAP_ID, XLOG_HEAP_UPDATE, 8802, rec_lsn);
		wal.decoded->max_block_id = 1;
		wal.decoded->blocks[0].blkno = UT_TEST_BLOCK + 1; /* block 0 = new page */
		wal.decoded->blocks[1] = wal.decoded->blocks[0];
		wal.decoded->blocks[1].blkno = UT_TEST_BLOCK; /* block 1 = old page */
		wal.decoded->blocks[1].has_data = false;

		memset(&xlrec, 0, sizeof(xlrec));
		xlrec.old_xmax = 8802;
		xlrec.old_offnum = 1;
		xlrec.old_infobits_set = 0;
		xlrec.flags = XLH_UPDATE_ITL_DELTA;
		xlrec.new_xmax = InvalidTransactionId;
		xlrec.new_offnum = 1;
		memcpy(wal.main_data.data, &xlrec, SizeOfHeapUpdate);
		mlen = SizeOfHeapUpdate;
		/* First ITL delta array: block 0 (new page); second: block 1 (old page). */
		mlen += ut_append_itl_delta_v4(wal.main_data.data + mlen, 0, ITL_FLAG_ACTIVE, 8802, w_new,
									   uba_new);
		mlen += ut_append_itl_delta_v4(wal.main_data.data + mlen, 0, ITL_FLAG_ACTIVE, 8802, w_new,
									   uba_new);
		wal.decoded->main_data_len = mlen;

		memset(&xlhdr, 0, sizeof(xlhdr));
		xlhdr.t_infomask2 = 1;
		xlhdr.t_infomask = HEAP_UPDATED | HEAP_XMAX_INVALID;
		xlhdr.t_hoff = MAXALIGN(SizeofHeapTupleHeader);
		memcpy(wal.blk_data.data, &xlhdr, SizeOfHeapHeader);
		memset(wal.blk_data.data + SizeOfHeapHeader, 0x5A, 8);
		wal.decoded->blocks[0].has_data = true;
		wal.decoded->blocks[0].data = wal.blk_data.data;
		wal.decoded->blocks[0].data_len = SizeOfHeapHeader + 8;

		ut_redo_target_buf_by_id[0] = 4; /* new_redo */
		ut_redo_target_buf_by_id[1] = 2; /* old_redo */
		heap_xlog_update(&wal.reader, false);

		UT_ASSERT_EQ(cluster_block_apply_heap(&wal.reader, 1, old_detached.data),
					 CLUSTER_BLKAPPLY_OK);
		UT_ASSERT_EQ(cluster_block_apply_heap(&wal.reader, 0, new_detached.data),
					 CLUSTER_BLKAPPLY_OK);
		UT_ASSERT((ut_get_tuple(old_redo, 1)->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
		UT_ASSERT((ut_get_tuple(old_redo, 1)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
		UT_ASSERT_EQ(ClusterPageGetItlSlots(old_redo)[0].lock_count, 0);
		UT_ASSERT((ut_get_tuple(new_redo, 1)->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
		UT_ASSERT_EQ(memcmp(old_primary, old_redo, BLCKSZ), 0);
		UT_ASSERT_EQ(memcmp(old_primary, old_detached.data, BLCKSZ), 0);
		UT_ASSERT_EQ(memcmp(new_primary, new_redo, BLCKSZ), 0);
		UT_ASSERT_EQ(memcmp(new_primary, new_detached.data, BLCKSZ), 0);
		ut_wal_fixture_free(&wal);
	}

	/* --- (b) FORMAT_V3 ITL redo clears lock_count so post-recovery A2 runs --- */
	ut_reset_all();
	cluster_shared_config = true;
	old_primary = BufferGetPage(1);
	old_redo = BufferGetPage(2);
	ut_init_v2_page(old_primary);
	ut_setup_itl_slot(old_primary, 0, 8810, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 130),
					  s_old, UT_PEER_NODE_1, 0);
	(void)ut_add_tuple(old_primary, 8810, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	slots = ClusterPageGetItlSlots(old_primary);
	UT_ASSERT_EQ(cluster_itl_cleanout_committed_slot_tuples(old_primary, 0, &slots[0], true), 1);
	UT_ASSERT((slots[0].lock_count & ITL_SLOT_META_TUPLES_CLEANED) != 0);

	memcpy(old_redo, old_primary, BLCKSZ);
	memcpy(old_detached.data, old_primary, BLCKSZ);

	/* Primary: reuse slot 0 with xid 8811 (non-history stamp_active -> V3 delta). */
	(void)ut_add_tuple(old_primary, 8811, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
					   UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	cluster_itl_stamp_active(1, 0, 8811, w_new, uba_new);
	PageSetLSN(old_primary, rec_lsn);
	UT_ASSERT_EQ(ClusterPageGetItlSlots(old_primary)[0].lock_count, 0);

	{
		xl_heap_insert xlrec;
		xl_heap_header xlhdr;
		Size mlen;

		ut_wal_fixture_init(&wal, RM_HEAP_ID, XLOG_HEAP_INSERT, 8811, rec_lsn);
		memset(&xlrec, 0, sizeof(xlrec));
		xlrec.offnum = 2;
		xlrec.flags = XLH_INSERT_ITL_DELTA;
		memcpy(wal.main_data.data, &xlrec, SizeOfHeapInsert);
		mlen = SizeOfHeapInsert
			   + ut_append_itl_delta_v3(wal.main_data.data + SizeOfHeapInsert, 0, ITL_FLAG_ACTIVE,
										8811, w_new, uba_new);
		wal.decoded->main_data_len = mlen;

		memset(&xlhdr, 0, sizeof(xlhdr));
		xlhdr.t_infomask2 = 1;
		xlhdr.t_infomask = HEAP_XMAX_INVALID;
		xlhdr.t_hoff = MAXALIGN(SizeofHeapTupleHeader);
		memcpy(wal.blk_data.data, &xlhdr, SizeOfHeapHeader);
		memset(wal.blk_data.data + SizeOfHeapHeader, 0x5A, 8);
		wal.decoded->blocks[0].has_data = true;
		wal.decoded->blocks[0].data = wal.blk_data.data;
		wal.decoded->blocks[0].data_len = SizeOfHeapHeader + 8;

		ut_redo_target_buf = 2;
		heap_xlog_insert(&wal.reader);
		UT_ASSERT_EQ(cluster_block_apply_heap(&wal.reader, 0, old_detached.data),
					 CLUSTER_BLKAPPLY_OK);
		/* V3 delta MUST clear lock_count on ACTIVE reuse (no leaked TUPLES_CLEANED bit). */
		UT_ASSERT_EQ(ClusterPageGetItlSlots(old_redo)[0].lock_count, 0);
		UT_ASSERT_EQ(ClusterPageGetItlSlots(old_detached.data)[0].lock_count, 0);
		UT_ASSERT_EQ(memcmp(old_redo, old_detached.data, BLCKSZ), 0);
		/* Legacy FORMAT_V3 redo does not advance slot->wrap (only V4 does);
		 * every other byte on the 8 KB page must match primary verbatim. */
		UT_ASSERT_EQ(ClusterPageGetItlSlots(old_primary)[0].wrap, 2);
		UT_ASSERT_EQ(ClusterPageGetItlSlots(old_redo)[0].wrap, 1);
		ClusterPageGetItlSlots(old_primary)[0].wrap = 1;
		UT_ASSERT_EQ(memcmp(old_primary, old_redo, BLCKSZ), 0);
		UT_ASSERT_EQ(memcmp(old_primary, old_detached.data, BLCKSZ), 0);
		ut_wal_fixture_free(&wal);
	}

	/* Post-recovery proof: once 8811 commits on recovered old_redo, reusing slot 0
	 * via A2 MUST clean tuple 2 and advance upper_scn to c_after (not skip cleanout). */
	slots = ClusterPageGetItlSlots(old_redo);
	slots[0].flags = ITL_FLAG_COMMITTED;
	slots[0].commit_scn = c_after;
	cluster_itl_stamp_active(2, 0, 8812, scn_encode(UT_PEER_NODE_1, 280),
							 ut_make_uba(UT_PEER_NODE_1, 5));
	UT_ASSERT((ut_get_tuple(old_redo, 2)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(old_redo), c_after);
}

/* =========================================================================
 * S4: HEAP2_XACT_MASK == 0xF800 strips CLEANED bits on insert/rewrite paths,
 *     and real toast_flatten_tuple() explicitly masks off CLEANED bits on
 *     detached tuples while preserving non-cleaned xact flags.
 * ========================================================================= */
UT_TEST(test_cleanout_s4_heap2_xact_mask_rewrite_and_toast_flatten)
{
	uint8 td_buf[offsetof(TupleDescData, attrs) + sizeof(FormData_pg_attribute)];
	TupleDesc td = (TupleDesc)td_buf;
	HeapTupleData src_tup;
	HeapTupleHeaderData src_hdr;
	HeapTuple flat;
	uint16 rewrite_mask2;

	ut_reset_all();
	UT_ASSERT_EQ(HEAP2_XACT_MASK, 0xF800);
	UT_ASSERT_EQ(HEAP2_XACT_MASK & HEAP2_CLUSTER_CLEANED_MASK, HEAP2_CLUSTER_CLEANED_MASK);

	/* rewrite_heap_tuple / heap_prepare_insert mask (~HEAP2_XACT_MASK). */
	rewrite_mask2 = (uint16)(3 | HEAP_HOT_UPDATED | HEAP_KEYS_UPDATED | HEAP_ONLY_TUPLE
							 | HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED);
	rewrite_mask2 &= ~HEAP2_XACT_MASK;
	UT_ASSERT_EQ(rewrite_mask2, 3);

	/* Real toast_flatten_tuple() must strip HEAP2_CLUSTER_CLEANED_MASK from
	 * detached tuples while preserving non-cleaned HEAP2_XACT_MASK flags. */
	memset(td_buf, 0, sizeof(td_buf));
	td->natts = 1;
	td->attrs[0].attlen = 4; /* fixed-width INT4: avoids external detoast */

	memset(&src_hdr, 0, sizeof(src_hdr));
	src_hdr.t_hoff = MAXALIGN(SizeofHeapTupleHeader);
	src_hdr.t_infomask = HEAP_XMIN_COMMITTED | HEAP_XMAX_INVALID;
	src_hdr.t_infomask2 = 1 | HEAP_HOT_UPDATED | HEAP_KEYS_UPDATED | HEAP_ONLY_TUPLE
						  | HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED;
	HeapTupleHeaderSetXmin(&src_hdr, 8900);
	HeapTupleHeaderSetXmax(&src_hdr, InvalidTransactionId);
	ItemPointerSet(&src_hdr.t_ctid, UT_TEST_BLOCK, 1);

	memset(&src_tup, 0, sizeof(src_tup));
	src_tup.t_len = MAXALIGN(SizeofHeapTupleHeader);
	src_tup.t_self = src_hdr.t_ctid;
	src_tup.t_tableOid = 16389;
	src_tup.t_data = &src_hdr;

	flat = toast_flatten_tuple(&src_tup, td);
	UT_ASSERT_NOT_NULL(flat);
	UT_ASSERT((flat->t_data->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
	UT_ASSERT((flat->t_data->t_infomask2 & HEAP_HOT_UPDATED) != 0);
	UT_ASSERT((flat->t_data->t_infomask2 & HEAP_KEYS_UPDATED) != 0);
	UT_ASSERT((flat->t_data->t_infomask2 & HEAP_ONLY_TUPLE) != 0);
	UT_ASSERT_EQ(HeapTupleHeaderGetNatts(flat->t_data), 1);
	free(flat);
}

/* =========================================================================
 * S5: cluster_itl_stamp_committed() runtime guard (independent of Assert)
 *     rejects any pre-commit / uncommitted caller and leaves the ITL slot
 *     and buffer untouched.
 * ========================================================================= */
UT_TEST(test_cleanout_s5_stamp_committed_runtime_guard)
{
	Page page;
	ClusterItlSlotData *slots;
	volatile bool caught;

	/* (a) Pre-commit caller: current running xid, not committed in CLOG, unflushed WAL. */
	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	ut_setup_itl_slot(page, 0, 9980, ITL_FLAG_ACTIVE, 1, scn_encode(UT_SELF_NODE, 100), InvalidScn,
					  UT_SELF_NODE, 0);
	ut_current_xid = 9980;
	ut_inprogress_local_xid = 9980;
	ut_committed_local_xid = InvalidTransactionId;
	ut_xlog_needs_flush = true;
	ut_reset_counters();

	caught = false;
	ut_error_level = 0;
	ut_error_armed = true;
	if (sigsetjmp(ut_error_jmp, 1) == 0) {
		cluster_itl_stamp_committed(1, 0, scn_encode(UT_SELF_NODE, 120));
		ut_error_armed = false;
	} else {
		ut_error_armed = false;
		caught = true;
	}
	slots = ClusterPageGetItlSlots(page);
	UT_ASSERT(caught);
	UT_ASSERT(ut_error_level >= ERROR);
	UT_ASSERT_EQ(slots[0].flags, ITL_FLAG_ACTIVE);
	UT_ASSERT_EQ(slots[0].commit_scn, InvalidScn);
	UT_ASSERT_EQ(ut_mark_dirty_calls, 0);

	/* (b) Uncommitted non-current local transaction must also be rejected at runtime. */
	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	ut_setup_itl_slot(page, 1, 9981, ITL_FLAG_ACTIVE, 1, scn_encode(UT_SELF_NODE, 110), InvalidScn,
					  UT_SELF_NODE, 1);
	ut_current_xid = InvalidTransactionId;
	ut_inprogress_local_xid = 9981;
	ut_committed_local_xid = InvalidTransactionId;
	ut_xlog_needs_flush = true;
	ut_reset_counters();

	caught = false;
	ut_error_level = 0;
	ut_error_armed = true;
	if (sigsetjmp(ut_error_jmp, 1) == 0) {
		cluster_itl_stamp_committed(1, 1, scn_encode(UT_SELF_NODE, 125));
		ut_error_armed = false;
	} else {
		ut_error_armed = false;
		caught = true;
	}
	slots = ClusterPageGetItlSlots(page);
	UT_ASSERT(caught);
	UT_ASSERT(ut_error_level >= ERROR);
	UT_ASSERT_EQ(slots[1].flags, ITL_FLAG_ACTIVE);
	UT_ASSERT_EQ(slots[1].commit_scn, InvalidScn);
	UT_ASSERT_EQ(ut_mark_dirty_calls, 0);

	/* (c) Invalid commit_scn rejected at runtime even for a committed local xid. */
	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	ut_setup_itl_slot(page, 2, 9982, ITL_FLAG_ACTIVE, 1, scn_encode(UT_SELF_NODE, 115), InvalidScn,
					  UT_SELF_NODE, 2);
	ut_committed_local_xid = 9982;
	ut_reset_counters();

	caught = false;
	ut_error_level = 0;
	ut_error_armed = true;
	if (sigsetjmp(ut_error_jmp, 1) == 0) {
		cluster_itl_stamp_committed(1, 2, InvalidScn);
		ut_error_armed = false;
	} else {
		ut_error_armed = false;
		caught = true;
	}
	slots = ClusterPageGetItlSlots(page);
	UT_ASSERT(caught);
	UT_ASSERT(ut_error_level >= ERROR);
	UT_ASSERT_EQ(slots[2].flags, ITL_FLAG_ACTIVE);
	UT_ASSERT_EQ(slots[2].commit_scn, InvalidScn);
	UT_ASSERT_EQ(ut_mark_dirty_calls, 0);
}

/* =========================================================================
 * S6: Defense-in-depth CR fastpath disablement: both BUF_TYPE_CR in
 *     HeapTupleSatisfiesMVCC and HeapTupleSatisfiesMVCCScratch ignore both
 *     XMIN_CLEANED and XMAX_CLEANED even when read_scn >= upper_scn, so an
 *     in-progress xmax with a stale XMAX_CLEANED bit is NEVER falsely hidden.
 * ========================================================================= */
UT_TEST(test_cleanout_s6_cr_image_disables_fastpath_live_and_dead)
{
	Page page;
	OffsetNumber off_live_clean;
	OffsetNumber off_future_clean;
	OffsetNumber off_live_xmax_stale_cleaned;
	SnapshotData snap;
	HeapTupleData htup;
	ClusterR4HotScratchTestContext ctx;
	bool caught = false;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	cluster_itl_cleanout_upper_scn_advance(page, scn_encode(UT_PEER_NODE_1, 100));

	ut_setup_itl_slot(page, 0, 7501, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 40),
					  scn_encode(UT_PEER_NODE_1, 50), UT_PEER_NODE_1, 0);
	ut_setup_itl_slot(page, 1, 7502, ITL_FLAG_COMMITTED, 1, scn_encode(UT_PEER_NODE_1, 290),
					  scn_encode(UT_PEER_NODE_1, 300), UT_PEER_NODE_1, 1);
	ut_setup_itl_slot(page, 2, 7503, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_2, 180),
					  InvalidScn, UT_PEER_NODE_2, 2);

	ut_register_origin_tx(7501, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED,
						  scn_encode(UT_PEER_NODE_1, 50), false, false);
	ut_register_origin_tx(7502, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED,
						  scn_encode(UT_PEER_NODE_1, 300), false, false);
	ut_register_origin_tx(7503, UT_PEER_NODE_2, CLUSTER_TT_STATUS_IN_PROGRESS, InvalidScn, false,
						  false);

	off_live_clean
		= ut_add_tuple(page, 7501, InvalidTransactionId, HEAP_XMAX_INVALID,
					   HEAP_CLUSTER_XMIN_CLEANED, 0, UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_future_clean
		= ut_add_tuple(page, 7502, InvalidTransactionId, HEAP_XMAX_INVALID,
					   HEAP_CLUSTER_XMIN_CLEANED, 1, UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	/* Committed xmin (50 <= 200) + IN_PROGRESS xmax (7503) carrying XMAX_CLEANED:
	 * if CR fastpath were active, XMAX_CLEANED would falsely return invisible! */
	off_live_xmax_stale_cleaned
		= ut_add_tuple(page, 7501, 7503, 0, HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED,
					   2, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	/* 1. HeapTupleSatisfiesMVCC on BUF_TYPE_CR (read_scn=200 >= upper=100). */
	GetBufferDescriptor(0)->buffer_type = BUF_TYPE_CR;
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 200), UT_EPOCH_BASE);

	ut_reset_counters();
	UT_ASSERT(ut_eval_mvcc(1, off_live_clean, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(ut_remote_resolve_calls >= 1);

	ut_reset_counters();
	UT_ASSERT(!ut_eval_mvcc(1, off_future_clean, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(ut_remote_resolve_calls >= 1);

	ut_reset_counters();
	UT_ASSERT(ut_eval_mvcc(1, off_live_xmax_stale_cleaned, &snap, &caught, NULL));
	UT_ASSERT(!caught);
	UT_ASSERT(ut_remote_resolve_calls >= 2);

	/* 2. HeapTupleSatisfiesMVCCScratch on CR scratch page (read_scn=200 >= upper=100). */
	memset(&ctx, 0, sizeof(ctx));
	ctx.scratch_page = page;
	ctx.tag.spcOid = 1663;
	ctx.tag.dbOid = 5;
	ctx.tag.relNumber = 16389;
	ctx.tag.forkNum = MAIN_FORKNUM;
	ctx.tag.blockNum = UT_TEST_BLOCK;
	ctx.read_scn = snap.read_scn;
	ctx.already_full = true;
	ctx.allow_hint = false;
	ctx.allow_cleanout = false;

	ut_reset_counters();
	ut_load_heaptuple(page, off_live_clean, UT_TEST_BLOCK, &htup);
	ItemPointerSet(&ctx.logical_root, UT_TEST_BLOCK, off_live_clean);
	UT_ASSERT(HeapTupleSatisfiesMVCCScratch(&htup, &snap, &ctx));
	UT_ASSERT(ut_scratch_resolve_calls >= 1);

	ut_reset_counters();
	ut_load_heaptuple(page, off_future_clean, UT_TEST_BLOCK, &htup);
	ItemPointerSet(&ctx.logical_root, UT_TEST_BLOCK, off_future_clean);
	UT_ASSERT(!HeapTupleSatisfiesMVCCScratch(&htup, &snap, &ctx));
	UT_ASSERT(ut_scratch_resolve_calls >= 1);

	ut_reset_counters();
	ut_load_heaptuple(page, off_live_xmax_stale_cleaned, UT_TEST_BLOCK, &htup);
	ItemPointerSet(&ctx.logical_root, UT_TEST_BLOCK, off_live_xmax_stale_cleaned);
	UT_ASSERT(HeapTupleSatisfiesMVCCScratch(&htup, &snap, &ctx));
	UT_ASSERT(ut_scratch_resolve_calls >= 2);
}

/* =========================================================================
 * R5 extra guard: critical-section rejection, NEEDS_CLEANOUT rejection, and
 *                 positive post-commit CLOG-committed success.
 * ========================================================================= */
static bool
ut_call_stamp_committed_caught(Buffer buf, uint8 slot_idx, SCN commit_scn)
{
	ut_error_code = 0;
	ut_error_level = 0;
	ut_error_armed = true;
	if (sigsetjmp(ut_error_jmp, 1) == 0) {
		cluster_itl_stamp_committed(buf, slot_idx, commit_scn);
		ut_error_armed = false;
		return false;
	}
	ut_error_armed = false;
	return true;
}

UT_TEST(test_cleanout_r5_stamp_committed_crit_and_post_commit)
{
	Page page;
	ClusterItlSlotData *slots;
	SCN commit_scn = scn_encode(UT_SELF_NODE, 888);

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	slots = ClusterPageGetItlSlots(page);

	ut_setup_itl_slot(page, 0, 8801, ITL_FLAG_ACTIVE, 1, scn_encode(UT_SELF_NODE, 800), InvalidScn,
					  UT_SELF_NODE, 0);
	ut_committed_local_xid = 8801;

	/* Critical section rejected even if CLOG says committed. */
	CritSectionCount = 1;
	UT_ASSERT(ut_call_stamp_committed_caught(1, 0, commit_scn));
	CritSectionCount = 0;
	UT_ASSERT_EQ(slots[0].flags, ITL_FLAG_ACTIVE);
	UT_ASSERT_EQ(slots[0].commit_scn, InvalidScn);
	UT_ASSERT_EQ(ut_mark_dirty_calls, 0);

	/* Non-ACTIVE (NEEDS_CLEANOUT) rejected at runtime. */
	ut_setup_itl_slot(page, 1, 8801, ITL_FLAG_NEEDS_CLEANOUT, 1, scn_encode(UT_SELF_NODE, 810),
					  commit_scn, UT_SELF_NODE, 1);
	UT_ASSERT(ut_call_stamp_committed_caught(1, 1, commit_scn));
	UT_ASSERT_EQ(slots[1].flags, ITL_FLAG_NEEDS_CLEANOUT);

	/* Post-commit (CLOG committed, outside critical section, ACTIVE slot) succeeds. */
	UT_ASSERT(!ut_call_stamp_committed_caught(1, 0, commit_scn));
	UT_ASSERT_EQ(slots[0].flags, ITL_FLAG_COMMITTED);
	UT_ASSERT_EQ(slots[0].commit_scn, commit_scn);
	UT_ASSERT_EQ(ut_mark_dirty_calls, 1);
}

/* =========================================================================
 * P8: Host microbenchmark comparing Baseline (no cleanout), A1+A2, and
 *     A1+A2+B1 under multi-round ITL recycling with 95.8% COMMITTED_BOUND.
 * ========================================================================= */
static int
ut_count_uncleaned_xids_on_page(Page page)
{
	OffsetNumber maxoff = PageGetMaxOffsetNumber(page);
	OffsetNumber off;
	int uncleaned = 0;

	for (off = FirstOffsetNumber; off <= maxoff; off++) {
		ItemId lp = PageGetItemId(page, off);
		HeapTupleHeader tup;

		if (!ItemIdIsNormal(lp))
			continue;
		tup = (HeapTupleHeader)PageGetItem(page, lp);
		if ((tup->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) == 0)
			uncleaned++;
	}
	return uncleaned;
}

static void
ut_populate_bench_page(Page page, Buffer buf, bool v2_layout, int page_idx, int tuples_per_page,
					   int *exact_count_out, int *bound_count_out)
{
	int t;
	int exact_cnt = 0;
	int bound_cnt = 0;

	if (v2_layout)
		ut_init_v2_page(page);
	else
		ut_init_v1_392b_page(page);

	for (t = 0; t < tuples_per_page; t++) {
		uint8 slot_idx = (uint8)(t % CLUSTER_ITL_INITRANS_DEFAULT);
		int origin_node = 1 + ((page_idx + t) % 3);
		TransactionId xid = (TransactionId)(20000 + t);
		SCN write_scn = scn_encode(origin_node, 100 + (uint64)t * 10);
		SCN commit_scn = scn_encode(origin_node, 105 + (uint64)t * 10);
		bool is_bound = (t < tuples_per_page - 2);
		ClusterItlSlotData *slots = ClusterPageGetItlSlots(page);

		if (is_bound)
			bound_cnt++;
		else
			exact_cnt++;

		if (t >= CLUSTER_ITL_INITRANS_DEFAULT) {
			slots[slot_idx].flags = ITL_FLAG_COMMITTED;
			slots[slot_idx].commit_scn
				= scn_encode(1 + ((page_idx + t - CLUSTER_ITL_INITRANS_DEFAULT) % 3),
							 105 + (uint64)(t - CLUSTER_ITL_INITRANS_DEFAULT) * 10);
			slots[slot_idx].lock_count = 0;
		}
		if (v2_layout) {
			cluster_itl_stamp_active_with_history(buf, slot_idx, xid, write_scn,
												  ut_make_uba((uint16)origin_node, (uint16)t));
		} else {
			ut_setup_itl_slot(page, slot_idx, xid, ITL_FLAG_ACTIVE,
							  (uint16)(1 + t / CLUSTER_ITL_INITRANS_DEFAULT), write_scn, InvalidScn,
							  (uint16)origin_node, (uint16)t);
		}
		(void)ut_add_tuple(page, xid, InvalidTransactionId, HEAP_XMAX_INVALID, 0, slot_idx,
						   (BlockNumber)(100 + page_idx), InvalidOffsetNumber, 8);
		ut_register_origin_tx(xid, origin_node, CLUSTER_TT_STATUS_COMMITTED,
							  is_bound ? scn_encode(origin_node, 108 + (uint64)t * 10) : commit_scn,
							  is_bound, false);
	}
	if (exact_count_out != NULL)
		*exact_count_out = exact_cnt;
	if (bound_count_out != NULL)
		*bound_count_out = bound_cnt;
}

UT_TEST(test_cleanout_p8_host_microbench_uncleaned_xids_and_rpc)
{
	const int npages = 64;
	const int tuples_per_page = 48;
	SnapshotData snap;
	int p;
	int base_uncleaned_total = 0;
	int base_rpcs_total = 0;
	int a12_uncleaned_total = 0;
	int a12_scan1_rpcs_total = 0;
	int b1_uncleaned_total = 0;
	int b1_scan2_rpcs_total = 0;
	int b1_hint_fpis_total = 0;
	int exact_cnt = 0;
	int bound_cnt = 0;

	ut_reset_all();
	cluster_shared_config = true;
	ut_make_snapshot(&snap, scn_encode(UT_SELF_NODE, 5000), UT_EPOCH_BASE);

	for (p = 0; p < npages; p++) {
		Page base_page = BufferGetPage(1);
		Page v2_page = BufferGetPage(2);
		OffsetNumber off;
		bool caught = false;
		ClusterPageCleanoutBatch batch;

		/* 1) Baseline: legacy 392B page (no in-page cleanout). */
		ut_populate_bench_page(base_page, 1, false, p, tuples_per_page, NULL, NULL);
		base_uncleaned_total += ut_count_uncleaned_xids_on_page(base_page);
		ut_reset_counters();
		for (off = FirstOffsetNumber; off <= tuples_per_page; off++) {
			UT_ASSERT(ut_eval_mvcc(1, off, &snap, &caught, NULL));
			UT_ASSERT(!caught);
		}
		base_rpcs_total += ut_remote_resolve_calls;

		/* 2) A1+A2 write-path cleanout + scan 1 with B1 collection (95.8% COMMITTED_BOUND). */
		ut_populate_bench_page(v2_page, 2, true, p, tuples_per_page, &exact_cnt, &bound_cnt);
		a12_uncleaned_total += ut_count_uncleaned_xids_on_page(v2_page);
		ut_reset_counters();
		cluster_itl_cleanout_batch_begin(2, PageGetLSN(v2_page),
										 ((PageHeader)v2_page)->pd_block_scn, snap.read_scn);
		for (off = FirstOffsetNumber; off <= tuples_per_page; off++) {
			UT_ASSERT(ut_eval_mvcc(2, off, &snap, &caught, NULL));
			UT_ASSERT(!caught);
		}
		a12_scan1_rpcs_total += ut_remote_resolve_calls;
		if (cluster_itl_cleanout_batch_end(&batch)) {
			if (cluster_itl_cleanout_reader_batch_try(2, &batch))
				b1_hint_fpis_total++;
		}

		/* 3) After B1 resident-X cleanout: scan 2. */
		b1_uncleaned_total += ut_count_uncleaned_xids_on_page(v2_page);
		ut_reset_counters();
		for (off = FirstOffsetNumber; off <= tuples_per_page; off++) {
			UT_ASSERT(ut_eval_mvcc(2, off, &snap, &caught, NULL));
			UT_ASSERT(!caught);
		}
		b1_scan2_rpcs_total += ut_remote_resolve_calls;
	}

	printf("# microbench(pages=%d, xids_per_page=%d, bound_ratio=%.1f%%):\n", npages,
		   tuples_per_page, (100.0 * (double)bound_cnt) / (double)(exact_cnt + bound_cnt));
	printf("#   baseline_392b:   uncleaned_xids/page=%.2f total_rpcs=%d (%.2f/page)\n",
		   (double)base_uncleaned_total / (double)npages, base_rpcs_total,
		   (double)base_rpcs_total / (double)npages);
	printf("#   cleanout_a1_a2:  uncleaned_xids/page=%.2f scan1_rpcs=%d (%.2f/page)\n",
		   (double)a12_uncleaned_total / (double)npages, a12_scan1_rpcs_total,
		   (double)a12_scan1_rpcs_total / (double)npages);
	printf("#   cleanout_a12_b1: uncleaned_xids/page=%.2f scan2_rpcs=%d (%.2f/page) hint_fpis=%d\n",
		   (double)b1_uncleaned_total / (double)npages, b1_scan2_rpcs_total,
		   (double)b1_scan2_rpcs_total / (double)npages, b1_hint_fpis_total);

	UT_ASSERT_EQ(base_uncleaned_total, npages * tuples_per_page);
	UT_ASSERT_EQ(base_rpcs_total, npages * tuples_per_page);
	UT_ASSERT_EQ(a12_uncleaned_total, npages * CLUSTER_ITL_INITRANS_DEFAULT);
	UT_ASSERT_EQ(a12_scan1_rpcs_total, npages * CLUSTER_ITL_INITRANS_DEFAULT);
	UT_ASSERT_EQ(b1_hint_fpis_total, npages);
	UT_ASSERT_EQ(b1_uncleaned_total, 0);
	UT_ASSERT_EQ(b1_scan2_rpcs_total, 0);
}

/* =========================================================================
 * P0 fix: NATIVE permanent cleanout emits unconditional full-page WAL inside
 *         a critical section (both reader_batch_try and cleanout_lazy);
 *         non-permanent buffers keep MarkBufferDirtyHint; recovery and
 *         active critical sections refuse mutation with zero WAL/dirty.
 * ========================================================================= */
UT_TEST(test_cleanout_p0_native_permanent_fpi_and_lazy_recovery_guard)
{
	Page page;
	PGAlignedBlock snapshot_before;
	ClusterPageCleanoutBatch batch;
	ClusterItlSlotData *slots;
	SCN c1 = scn_encode(UT_PEER_NODE_1, 410);
	SCN c2 = scn_encode(UT_PEER_NODE_2, 420);

	/* (a) NATIVE permanent buffer: reader_batch_try emits full-page WAL in CRIT. */
	ut_reset_all();
	cluster_shared_config = false;
	ut_buffer_is_permanent = true;
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	ut_setup_itl_slot(page, 0, 9601, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 400),
					  InvalidScn, UT_PEER_NODE_1, 0);
	(void)ut_add_tuple(page, 9601, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0, UT_TEST_BLOCK,
					   InvalidOffsetNumber, 8);
	cluster_itl_cleanout_batch_begin(1, PageGetLSN(page), ((PageHeader)page)->pd_block_scn,
									 scn_encode(UT_SELF_NODE, 500));
	cluster_itl_cleanout_batch_note(1, 9601, c1, 0, true, true);
	UT_ASSERT(cluster_itl_cleanout_batch_end(&batch));

	ut_reset_counters();
	UT_ASSERT(cluster_itl_cleanout_reader_batch_try(1, &batch));
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT_EQ(ut_log_newpage_calls, 1);
	UT_ASSERT_EQ(ut_log_newpage_in_crit, 1);
	UT_ASSERT_EQ(ut_mark_dirty_calls, 1);
	UT_ASSERT_EQ(ut_mark_dirty_hint_calls, 0);
	UT_ASSERT_EQ(ut_space_hint_finishes, 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), c1);
	UT_ASSERT((ut_get_tuple(page, 1)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);

	/* (b) NATIVE permanent buffer: cluster_itl_cleanout_lazy also emits FPI in CRIT. */
	ut_setup_itl_slot(page, 1, 9602, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_2, 415),
					  InvalidScn, UT_PEER_NODE_2, 1);
	(void)ut_add_tuple(page, 9602, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 1, UT_TEST_BLOCK,
					   InvalidOffsetNumber, 8);
	ut_reset_counters();
	UT_ASSERT(cluster_itl_cleanout_lazy(1, 1, 9602, c2));
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT_EQ(ut_log_newpage_calls, 1);
	UT_ASSERT_EQ(ut_log_newpage_in_crit, 1);
	UT_ASSERT_EQ(ut_mark_dirty_calls, 1);
	UT_ASSERT_EQ(ut_mark_dirty_hint_calls, 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), c2);
	UT_ASSERT((ut_get_tuple(page, 2)->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);

	/* (c) Non-permanent buffer keeps MarkBufferDirtyHint with 0 log_newpage_buffer. */
	ut_reset_all();
	cluster_shared_config = false;
	ut_buffer_is_permanent = false;
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	ut_setup_itl_slot(page, 0, 9603, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 400),
					  InvalidScn, UT_PEER_NODE_1, 0);
	(void)ut_add_tuple(page, 9603, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0, UT_TEST_BLOCK,
					   InvalidOffsetNumber, 8);
	ut_reset_counters();
	UT_ASSERT(cluster_itl_cleanout_lazy(1, 0, 9603, c1));
	UT_ASSERT_EQ(ut_mark_dirty_hint_calls, 1);
	UT_ASSERT_EQ(ut_log_newpage_calls, 0);
	UT_ASSERT_EQ(ut_mark_dirty_calls, 0);

	/* (d) RecoveryInProgress blocks cluster_itl_cleanout_lazy with zero page mutation. */
	ut_reset_all();
	cluster_shared_config = false;
	ut_buffer_is_permanent = true;
	ut_in_recovery = true;
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	ut_setup_itl_slot(page, 0, 9604, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 400),
					  InvalidScn, UT_PEER_NODE_1, 0);
	(void)ut_add_tuple(page, 9604, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0, UT_TEST_BLOCK,
					   InvalidOffsetNumber, 8);
	memcpy(snapshot_before.data, page, BLCKSZ);
	ut_reset_counters();
	UT_ASSERT(!cluster_itl_cleanout_lazy(1, 0, 9604, c1));
	UT_ASSERT_EQ(ut_cond_lock_calls, 0);
	UT_ASSERT_EQ(ut_log_newpage_calls, 0);
	UT_ASSERT_EQ(ut_mark_dirty_calls, 0);
	UT_ASSERT_EQ(ut_mark_dirty_hint_calls, 0);
	slots = ClusterPageGetItlSlots(page);
	UT_ASSERT_EQ(slots[0].flags, ITL_FLAG_ACTIVE);
	UT_ASSERT_EQ(memcmp(snapshot_before.data, page, BLCKSZ), 0);

	/* (e) Active critical section refuses both lazy and batch cleanout without mutation. */
	ut_in_recovery = false;
	CritSectionCount = 1;
	UT_ASSERT(!cluster_itl_cleanout_lazy(1, 0, 9604, c1));
	cluster_itl_cleanout_batch_begin(1, PageGetLSN(page), ((PageHeader)page)->pd_block_scn,
									 scn_encode(UT_SELF_NODE, 500));
	cluster_itl_cleanout_batch_note(1, 9604, c1, 0, true, true);
	UT_ASSERT(cluster_itl_cleanout_batch_end(&batch));
	UT_ASSERT(!cluster_itl_cleanout_reader_batch_try(1, &batch));
	CritSectionCount = 0;
	UT_ASSERT_EQ(ut_log_newpage_calls, 0);
	UT_ASSERT_EQ(memcmp(snapshot_before.data, page, BLCKSZ), 0);
}

/* =========================================================================
 * P1-1 fix: HTSU must not throw false 53R9H on a local-origin XMIN_CLEANED
 *           tuple overlaid with a local MultiXact, while still failing closed
 *           with 53R9H for a remote-origin XMIN_CLEANED tuple + local MultiXact.
 * ========================================================================= */
UT_TEST(test_cleanout_p1_htsu_local_cleaned_xmin_with_local_multixact)
{
	Page page;
	OffsetNumber off_local;
	OffsetNumber off_remote;
	HeapTupleData htup;
	SCN c1 = scn_encode(UT_SELF_NODE, 300);
	SCN c2 = scn_encode(UT_PEER_NODE_1, 310);
	volatile bool caught;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	cluster_itl_cleanout_upper_scn_advance(page, c2);

	/* Local committed xmin (origin == UT_SELF_NODE) + local committed MultiXact. */
	ut_register_origin_tx(9701, UT_SELF_NODE, CLUSTER_TT_STATUS_COMMITTED, c1, false, false);
	ut_committed_local_xid = 9701;
	off_local = ut_add_tuple(page, 9701, 55, HEAP_XMAX_IS_MULTI | HEAP_XMAX_COMMITTED,
							 HEAP_CLUSTER_XMIN_CLEANED, CLUSTER_ITL_SLOT_UNALLOCATED, UT_TEST_BLOCK,
							 InvalidOffsetNumber, 8);

	/* Remote committed xmin (origin == UT_PEER_NODE_1) + local committed MultiXact. */
	ut_register_origin_tx(9702, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED, c2, false, false);
	off_remote = ut_add_tuple(page, 9702, 56, HEAP_XMAX_IS_MULTI | HEAP_XMAX_COMMITTED,
							  HEAP_CLUSTER_XMIN_CLEANED, CLUSTER_ITL_SLOT_UNALLOCATED,
							  UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	/* Local xmin + local MultiXact: must NOT raise 53R9H (delegates to PG-native). */
	ut_load_heaptuple(page, off_local, UT_TEST_BLOCK, &htup);
	caught = false;
	ut_error_code = 0;
	ut_error_armed = true;
	if (sigsetjmp(ut_error_jmp, 1) == 0) {
		(void)HeapTupleSatisfiesUpdate(&htup, FirstCommandId, 1);
		ut_error_armed = false;
	} else {
		ut_error_armed = false;
		caught = true;
	}
	UT_ASSERT(!caught);

	/* Remote xmin + local MultiXact: must still fail closed with 53R9H. */
	ut_load_heaptuple(page, off_remote, UT_TEST_BLOCK, &htup);
	caught = false;
	ut_error_code = 0;
	ut_error_armed = true;
	if (sigsetjmp(ut_error_jmp, 1) == 0) {
		(void)HeapTupleSatisfiesUpdate(&htup, FirstCommandId, 1);
		ut_error_armed = false;
	} else {
		ut_error_armed = false;
		caught = true;
	}
	UT_ASSERT(caught);
	UT_ASSERT_EQ(ut_error_code, ERRCODE_CLUSTER_CROSS_NODE_WRITE_CONFLICT);
}

/* =========================================================================
 * P1-2 fix: Exception escaping page visibility scan resets active cleanout
 *           batch via PG_FINALLY / abort reset so subsequent scans on the
 *           same buffer and read_scn are never stuck with a stale batch.
 * ========================================================================= */
UT_TEST(test_cleanout_p1_batch_reset_on_error_clears_active_state)
{
	Page page;
	OffsetNumber off_good;
	OffsetNumber off_bad;
	SnapshotData snap;
	ClusterPageCleanoutBatch batch;
	SCN read_scn = scn_encode(UT_SELF_NODE, 600);
	volatile bool collect_cleanout = true;
	volatile bool caught = false;

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	ut_setup_itl_slot(page, 0, 9751, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 500),
					  InvalidScn, UT_PEER_NODE_1, 0);
	ut_setup_itl_slot(page, 1, 9752, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_2, 510),
					  InvalidScn, UT_PEER_NODE_2, 1);
	off_good = ut_add_tuple(page, 9751, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 0,
							UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_bad = ut_add_tuple(page, 9752, InvalidTransactionId, HEAP_XMAX_INVALID, 0, 1, UT_TEST_BLOCK,
						   InvalidOffsetNumber, 8);
	ut_register_origin_tx(9751, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED,
						  scn_encode(UT_PEER_NODE_1, 520), false, false);
	ut_register_origin_tx(9752, UT_PEER_NODE_2, CLUSTER_TT_STATUS_UNKNOWN, InvalidScn, false, true);

	ut_make_snapshot(&snap, read_scn, UT_EPOCH_BASE);
	cluster_itl_cleanout_batch_begin(1, PageGetLSN(page), ((PageHeader)page)->pd_block_scn,
									 read_scn);
	UT_ASSERT(cluster_itl_cleanout_batch_active_for(1, read_scn));

	/* Mirror heapgetpage PG_TRY / PG_FINALLY unwind on 53R97 error. */
	PG_TRY();
	{
		HeapTupleData htup;

		ut_load_heaptuple(page, off_good, UT_TEST_BLOCK, &htup);
		UT_ASSERT(cluster_heap_test_satisfies_mvcc(&htup, &snap, 1));
		ut_load_heaptuple(page, off_bad, UT_TEST_BLOCK, &htup);
		(void)cluster_heap_test_satisfies_mvcc(&htup, &snap, 1);
		(void)cluster_itl_cleanout_batch_end(&batch);
		collect_cleanout = false;
	}
	PG_CATCH();
	{
		caught = true;
		if (collect_cleanout)
			cluster_itl_cleanout_batch_reset();
	}
	PG_END_TRY();

	UT_ASSERT(caught);
	UT_ASSERT(!cluster_itl_cleanout_batch_active_for(1, read_scn));
	UT_ASSERT(!cluster_itl_cleanout_batch_end(&batch));
}

/* =========================================================================
 * P2-1 fix: cluster_itl_stamp_committed rejects foreign-origin ITL slots
 *           with ERRCODE_INTERNAL_ERROR and raises PANIC inside CRIT.
 * ========================================================================= */
UT_TEST(test_cleanout_p2_stamp_committed_rejects_foreign_and_panic_crit)
{
	Page page;
	ClusterItlSlotData *slots;
	SCN commit_scn = scn_encode(UT_SELF_NODE, 910);

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	slots = ClusterPageGetItlSlots(page);

	/* Foreign-origin slot rejected even if local CLOG has same numeric xid. */
	ut_setup_itl_slot(page, 0, 9801, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_1, 900),
					  InvalidScn, UT_PEER_NODE_1, 0);
	ut_committed_local_xid = 9801;
	ut_reset_counters();
	UT_ASSERT(ut_call_stamp_committed_caught(1, 0, commit_scn));
	UT_ASSERT_EQ(ut_error_level, ERROR);
	UT_ASSERT_EQ(ut_error_code, ERRCODE_INTERNAL_ERROR);
	UT_ASSERT_EQ(slots[0].flags, ITL_FLAG_ACTIVE);
	UT_ASSERT_EQ(slots[0].commit_scn, InvalidScn);
	UT_ASSERT_EQ(ut_mark_dirty_calls, 0);

	/* Critical section raises explicit PANIC with ERRCODE_INTERNAL_ERROR. */
	ut_setup_itl_slot(page, 1, 9801, ITL_FLAG_ACTIVE, 1, scn_encode(UT_SELF_NODE, 900), InvalidScn,
					  UT_SELF_NODE, 1);
	CritSectionCount = 1;
	UT_ASSERT(ut_call_stamp_committed_caught(1, 1, commit_scn));
	CritSectionCount = 0;
	UT_ASSERT_EQ(ut_error_level, PANIC);
	UT_ASSERT_EQ(ut_error_code, ERRCODE_INTERNAL_ERROR);
	UT_ASSERT_EQ(slots[1].flags, ITL_FLAG_ACTIVE);
}

/* =========================================================================
 * P1-3 fix: heap_hot_r4_updated_xmin_needs_full gates cleanout fast-path
 *           exemption symmetrically with MVCC: blocks under recovery,
 *           force-visibility GUC, or provably-foreign raw_xmax with
 *           HEAP_XMAX_INVALID, while allowing clean non-foreign/multi/lock.
 * ========================================================================= */
UT_TEST(test_cleanout_p1_hot_updated_xmin_needs_full_gates)
{
	Page page;
	OffsetNumber off_live;
	OffsetNumber off_foreign_xmax;
	OffsetNumber off_multi_xmax;
	OffsetNumber off_dead;
	HeapTupleData htup;
	SnapshotData snap;
	SCN upper = scn_encode(UT_PEER_NODE_1, 300);
	SCN read_scn = scn_encode(UT_SELF_NODE, 500);

	ut_reset_all();
	page = BufferGetPage(1);
	ut_init_v2_page(page);
	cluster_itl_cleanout_upper_scn_advance(page, upper);

	/* Slot 0 is recycled to another active transaction (local_xid 9855 != raw_xmin 9851),
	 * so without cleanout exemption heap_hot_r4_updated_xmin_needs_full() returns true. */
	ut_setup_itl_slot(page, 0, 9855, ITL_FLAG_ACTIVE, 1, scn_encode(UT_PEER_NODE_2, 400),
					  InvalidScn, UT_PEER_NODE_2, 0);
	ut_register_origin_tx(9860, UT_PEER_NODE_1, CLUSTER_TT_STATUS_COMMITTED,
						  scn_encode(UT_PEER_NODE_1, 250), false, false);

	off_live = ut_add_tuple(page, 9851, InvalidTransactionId, HEAP_XMAX_INVALID,
							HEAP_CLUSTER_XMIN_CLEANED, 0, UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_foreign_xmax = ut_add_tuple(page, 9851, 9860, HEAP_XMAX_INVALID, HEAP_CLUSTER_XMIN_CLEANED,
									0, UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_multi_xmax
		= ut_add_tuple(page, 9851, 9860, HEAP_XMAX_INVALID | HEAP_XMAX_IS_MULTI,
					   HEAP_CLUSTER_XMIN_CLEANED, 0, UT_TEST_BLOCK, InvalidOffsetNumber, 8);
	off_dead
		= ut_add_tuple(page, 9851, 9860, 0, HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED,
					   0, UT_TEST_BLOCK, InvalidOffsetNumber, 8);

	ut_make_snapshot(&snap, read_scn, UT_EPOCH_BASE);

	/* (a) Normal XMIN_CLEANED + HEAP_XMAX_INVALID (non-foreign xmax): exempted (false). */
	ut_load_heaptuple(page, off_live, UT_TEST_BLOCK, &htup);
	UT_ASSERT(!heap_hot_r4_updated_xmin_needs_full(page, &htup, &snap));

	/* (b) RecoveryInProgress disables exemption -> requires FULL (true). */
	ut_in_recovery = true;
	UT_ASSERT(heap_hot_r4_updated_xmin_needs_full(page, &htup, &snap));
	ut_in_recovery = false;

#ifdef ENABLE_INJECTION
	/* (c) cluster_test_force_visibility_cluster_path disables exemption -> requires FULL. */
	cluster_test_force_visibility_cluster_path = true;
	UT_ASSERT(heap_hot_r4_updated_xmin_needs_full(page, &htup, &snap));
	cluster_test_force_visibility_cluster_path = false;
#endif

	/* (d) XMIN_CLEANED + HEAP_XMAX_INVALID with provably foreign raw_xmax -> requires FULL. */
	ut_load_heaptuple(page, off_foreign_xmax, UT_TEST_BLOCK, &htup);
	UT_ASSERT(heap_hot_r4_updated_xmin_needs_full(page, &htup, &snap));

	/* (e) XMIN_CLEANED + HEAP_XMAX_INVALID | HEAP_XMAX_IS_MULTI -> still exempted (false). */
	ut_load_heaptuple(page, off_multi_xmax, UT_TEST_BLOCK, &htup);
	UT_ASSERT(!heap_hot_r4_updated_xmin_needs_full(page, &htup, &snap));

	/* (f) XMAX_CLEANED dead row: exempted normally, requires FULL during recovery. */
	ut_load_heaptuple(page, off_dead, UT_TEST_BLOCK, &htup);
	UT_ASSERT(!heap_hot_r4_updated_xmin_needs_full(page, &htup, &snap));
	ut_in_recovery = true;
	UT_ASSERT(heap_hot_r4_updated_xmin_needs_full(page, &htup, &snap));
	ut_in_recovery = false;
}

int
main(void)
{
	/* Reference extracted static redo helpers unused directly by this suite. */
	(void)heap_xlog_visible;
	(void)heap_xlog_multi_insert;
	(void)heap_xlog_confirm;
	(void)heap_xlog_inplace;

	UT_PLAN(36);
	UT_RUN(test_cleanout_p1_a1_terminal_census_marks_xmin_xmax_and_zero_rpc);
	UT_RUN(test_cleanout_p2_a2_reuse_fallback_and_a1_skip_idempotent);
	UT_RUN(test_cleanout_p3_multi_round_monotone_upper_and_older_snapshot_fallback);
	UT_RUN(test_cleanout_p4_b1_reader_resident_x_batch_fpi);
	UT_RUN(test_cleanout_p5_htsu_epq_and_scratch_parity);
	UT_RUN(test_cleanout_p6_fpi_crash_recovery_and_cf_ship);
	UT_RUN(test_cleanout_p7_legacy_392b_page_compat);
	UT_RUN(test_cleanout_r1a_legacy_392b_full_line_pointers);
	UT_RUN(test_cleanout_r1b_legacy_392b_max_tuple_size);
	UT_RUN(test_cleanout_r2_exact_boundary_commit_eq_read_eq_upper);
	UT_RUN(test_cleanout_r3_cr_image_disables_cleanout_fastpath);
	UT_RUN(test_cleanout_r4_incremental_redo_byte_for_byte_parity);
	UT_RUN(test_cleanout_n1_upper_never_below_true_commit_scn);
	UT_RUN(test_cleanout_n2_never_marks_in_progress_or_needs_cleanout);
	UT_RUN(test_cleanout_n3_never_marks_aborted_xmin_or_xmax);
	UT_RUN(test_cleanout_n4_rolled_back_subxid_not_marked_with_parent);
	UT_RUN(test_cleanout_n5_lock_only_and_multixact_never_marked_xmax_cleaned);
	UT_RUN(test_cleanout_n6_below_floor_raw_xid_collision_guard);
	UT_RUN(test_cleanout_n7_read_scn_below_upper_never_false_invisible_and_keeps_failclosed);
	UT_RUN(test_cleanout_n8_epoch_fence_cannot_be_bypassed);
	UT_RUN(test_cleanout_n9_bits_cleared_on_new_tuple_and_xmax_overwrite);
	UT_RUN(test_cleanout_n10_reader_no_x_or_page_changed_skips_without_error);
	UT_RUN(test_cleanout_n11_corrupted_cleaned_bit_with_invalid_upper_ignored);
	UT_RUN(test_cleanout_s1_current_mx_and_ctrc_plan_clear_xmax_cleaned);
	UT_RUN(test_cleanout_s2_freeze_tuple_and_redo_clear_cleaned_bits);
	UT_RUN(test_cleanout_s3_cross_page_update_and_v3_itl_redo_lock_count);
	UT_RUN(test_cleanout_s4_heap2_xact_mask_rewrite_and_toast_flatten);
	UT_RUN(test_cleanout_s5_stamp_committed_runtime_guard);
	UT_RUN(test_cleanout_s6_cr_image_disables_fastpath_live_and_dead);
	UT_RUN(test_cleanout_r5_stamp_committed_crit_and_post_commit);
	UT_RUN(test_cleanout_p8_host_microbench_uncleaned_xids_and_rpc);
	UT_RUN(test_cleanout_p0_native_permanent_fpi_and_lazy_recovery_guard);
	UT_RUN(test_cleanout_p1_htsu_local_cleaned_xmin_with_local_multixact);
	UT_RUN(test_cleanout_p1_batch_reset_on_error_clears_active_state);
	UT_RUN(test_cleanout_p2_stamp_committed_rejects_foreign_and_panic_crit);
	UT_RUN(test_cleanout_p1_hot_updated_xmin_needs_full_gates);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

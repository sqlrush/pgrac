/*-------------------------------------------------------------------------
 * test_cluster_heap_update_temp_lock.c
 *    Ordinary UPDATE predecessor-lock ownership tests.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_heap_update_temp_lock.c
 *
 * Actual extracted heap adapter and consumers; row-lock I/O and receipt
 * services are explicit runtime seams, not a full backend substitute.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "access/heapam.h"
#include "access/htup_details.h"
#include "cluster/cluster_tt_slot.h"
#include "cluster/cluster_page_producer.h"
#include "access/xloginsert.h"
#include "miscadmin.h"
#include "cluster/cluster_tt_local.h"
#include "cluster/cluster_undo_record.h"
#include "cluster/cluster_undo_record_api.h"
#include "storage/bufmgr.h"
#include "utils/elog.h"

#undef printf
#include "unit_test.h"
UT_DEFINE_GLOBALS();

sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;
static int pins, releases, cancels, lock_calls, prepares, fault;
static TM_Result lock_result;
static ClusterUndoRecordPrepareReceipt *outer;
static bool content_locked, route_enabled;
static uint64 test_now_us;
static int preparation_phases;
static PGAlignedBlock current_page, hint_new_page;
volatile uint32 CritSectionCount;
static bool hint_identity_refused;
static unsigned hint_wal_calls;
static bool hint_cross_page;
char *BufferBlocks = current_page.data;
Block *LocalBufferBlockPointers;
int cluster_undo_record_inline_max_bytes = 128;
int NBuffers = 1;
int NLocBuffer = 0;
int cluster_node_id = 0;

bool
errstart(int level, const char *domain)
{
	return level >= ERROR;
}
bool
errstart_cold(int level, const char *domain)
{
	return errstart(level, domain);
}
int
errcode(int code)
{
	return 0;
}
int
errmsg(const char *fmt, ...)
{
	return 0;
}
int
errmsg_internal(const char *fmt, ...)
{
	return 0;
}
int
errdetail(const char *fmt, ...)
{
	return 0;
}
void
errfinish(const char *file, int line, const char *func)
{
	siglongjmp(*PG_exception_stack, 1);
}
void
pg_re_throw(void)
{
	siglongjmp(*PG_exception_stack, 1);
}
void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	abort();
}

void
cluster_undo_record_cancel_prepared(ClusterUndoRecordPrepareReceipt *receipt)
{
	cancels++;
	if (fault != 3)
		memset(receipt, 0, sizeof(*receipt));
}

void
ReleaseBuffer(Buffer buffer)
{
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT_EQ(pins, 2);
	pins--;
	releases++;
}

static bool
cluster_heap_prepare_undo_record_exact(uint8 record_type, uint16 capacity, uint16 segment,
									   uint16 offset, UBA previous, uint64 deadline,
									   ClusterUndoRecordPrepareReceipt *receipt)
{
	prepares++;
	UT_ASSERT_EQ(pins, 1);
	UT_ASSERT_EQ(record_type, UNDO_RECORD_UPDATE);
	UT_ASSERT_EQ(capacity, 128);
	UT_ASSERT_EQ(segment, 1);
	UT_ASSERT_EQ(offset, 2);
	UT_ASSERT_EQ(deadline, preparation_phases ? test_now_us + 900 : 900);
	UT_ASSERT(UBA_is_invalid(previous));
	UT_ASSERT_EQ(receipt->magic, 0);
	if (fault == 4 || deadline <= test_now_us)
		return false;
	receipt->magic = 2;
	return true;
}

uint64
cluster_undo_record_prepare_deadline_us(void)
{
	preparation_phases++;
	UT_ASSERT(!content_locked);
	UT_ASSERT_EQ(pins, 1);
	return test_now_us + 900;
}

static int
cluster_heap_undo_receipt_errdetail(bool ctrc)
{
	return 0;
}

TM_Result
heap_lock_tuple(Relation relation, HeapTuple tuple, CommandId cid, LockTupleMode mode,
				LockWaitPolicy policy, bool follow_updates, Buffer *buffer, TM_FailureData *failure,
				const ClusterHeapSuccessorProof *expected, ClusterHeapSuccessorProof *next)
{
	lock_calls++;
	UT_ASSERT(!content_locked);
	UT_ASSERT_EQ(outer->magic, 0);
	UT_ASSERT_EQ(pins, 1);
	UT_ASSERT_EQ(ItemPointerGetBlockNumber(&tuple->t_self), 17);
	UT_ASSERT_EQ(ItemPointerGetOffsetNumber(&tuple->t_self), 3);
	UT_ASSERT_EQ(cid, 7);
	UT_ASSERT_EQ(mode, LockTupleNoKeyExclusive);
	UT_ASSERT_EQ(policy, LockWaitBlock);
	UT_ASSERT(!follow_updates && expected == NULL && next == NULL);
	if (fault == 5)
		siglongjmp(*PG_exception_stack, 1);
	*buffer = 1;
	pins++;
	if (fault == 1)
		siglongjmp(*PG_exception_stack, 1);
	if (fault == 6)
		test_now_us = 1000; /* The nested producer outlives the cancelled phase. */
	return lock_result;
}

#include "test_cluster_heap_update_temp_lock.inc"

static bool
cluster_itl_write_path_enabled(Relation relation)
{
	return route_enabled;
}
void
LockBuffer(Buffer buffer, int mode)
{
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT_EQ(mode, BUFFER_LOCK_UNLOCK);
	UT_ASSERT(content_locked);
	content_locked = false;
}
void
cluster_heap_lock_with_vm_repin(Relation relation, BlockNumber block, Buffer buffer, Buffer *vm)
{
	UT_ASSERT(!content_locked);
	UT_ASSERT_EQ(pins, 1);
	content_locked = true;
}

UT_TEST(real_update_consumer_requalifies_and_preserves_excluded_routes)
{
	int leg;

	for (leg = 0; leg < 6; leg++) {
		ClusterUndoRecordPrepareReceipt undo_receipt = { 0 };
		ClusterCanonicalTxnBinding canonical_binding = { 0 };
		Relation relation = (Relation)1;
		Page page = (Page)current_page.data;
		PageHeader header = (PageHeader)page;
		HeapTupleData oldtup = { 0 };
		ItemId lp;
		LockTupleMode lock_mode = LockTupleNoKeyExclusive;
		LockTupleMode *lockmode = &lock_mode;
		Buffer buffer = 1, vmbuffer = InvalidBuffer;
		BlockNumber block = 17;
		CommandId pgrac_entry_cid = 7, cid = 999;
		uint64 undo_prepare_deadline_us = 900;
		Size newtupsize = leg == 5 ? 32 : 256, pagefree = 64;
		bool need_toast = false, wait = true, iscombo = true;
		bool old_tuple_temp_locked = leg == 2;
		bool cluster_current_mx_recomposed = leg == 3;
		bool requalified = false;

		memset(page, 0, BLCKSZ);
		header->pd_flags = PD_HAS_ITL;
		header->pd_special = BLCKSZ - CLUSTER_ITL_SPECIAL_SIZE;
		header->pd_lower = SizeOfPageHeaderData + 3 * sizeof(ItemIdData);
		header->pd_upper = header->pd_special - MAXALIGN(SizeofHeapTupleHeader);
		lp = PageGetItemId(page, 3);
		ItemIdSetNormal(lp, header->pd_upper, SizeofHeapTupleHeader);
		oldtup.t_data = (HeapTupleHeader)PageGetItem(page, lp);
		oldtup.t_len = SizeofHeapTupleHeader;
		ItemPointerSet(&oldtup.t_self, 17, 3);
		undo_receipt.magic = 1;
		outer = &undo_receipt;
		canonical_binding.segment_id = 1;
		canonical_binding.slot_offset = 2;
		fault = 0;
		test_now_us = 0;
		preparation_phases = 0;
		pins = 1;
		cancels = releases = prepares = lock_calls = 0;
		content_locked = true;
		route_enabled = leg != 4;
		lock_result = leg == 1 ? TM_Updated : TM_Ok;
#include "test_cluster_heap_update_temp_consumer.inc"
		goto finished;
	l2:
		requalified = true;
	finished:
		UT_ASSERT_EQ(requalified, leg < 2);
		UT_ASSERT_EQ(old_tuple_temp_locked, leg == 0 || leg == 2);
		UT_ASSERT_EQ(lock_calls, leg < 2 ? 1 : 0);
		UT_ASSERT_EQ(pins, 1);
		UT_ASSERT(content_locked);
		if (requalified) {
			UT_ASSERT_EQ(cid, 7);
			UT_ASSERT(!iscombo);
		}
	}
	content_locked = false;
}

static void
run_adapter(TM_Result expected_result, int failure, bool applied)
{
	ClusterUndoRecordPrepareReceipt receipt = { 0 };
	ClusterCanonicalTxnBinding binding = { 0 };
	ItemPointerData tid;
	volatile bool caught = false;
	volatile TM_Result result = TM_Invisible;
	uint64 deadline = 900;

	pins = 1;
	content_locked = false;
	releases = cancels = lock_calls = prepares = 0;
	fault = failure;
	test_now_us = 0;
	preparation_phases = 0;
	lock_result = expected_result;
	receipt.magic = 1;
	receipt.ctrc_applied_mask = applied ? 1 : 0;
	outer = &receipt;
	binding.segment_id = 1;
	binding.slot_offset = 2;
	ItemPointerSet(&tid, 17, 3);
	PG_TRY();
	{
		result = cluster_heap_lock_update_predecessor((Relation)1, &tid, 7, LockTupleNoKeyExclusive,
													  LockWaitBlock, &binding,
#ifdef PREPARE_RESUME_HAS_PHASE
													  &deadline,
#else
													  deadline,
#endif
													  &receipt);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT_EQ(caught, applied || (failure != 0 && failure != 6));
	UT_ASSERT_EQ(pins, 1);
	UT_ASSERT_EQ(lock_calls, applied || failure == 3 ? 0 : 1);
	UT_ASSERT_EQ(releases, applied || failure == 3 || failure == 5 ? 0 : 1);
	UT_ASSERT_EQ(cancels, applied ? 0 : 1);
	UT_ASSERT_EQ(prepares, applied || failure == 1 || failure == 3 || failure == 5 ? 0 : 1);
	if (!caught) {
		UT_ASSERT_EQ(result, expected_result);
		UT_ASSERT_EQ(receipt.magic, 2);
		UT_ASSERT_EQ(deadline, test_now_us + 900);
	}
}

UT_TEST(resume_never_replaces_a_live_receipt_or_renews_without_a_handoff)
{
	ClusterUndoRecordPrepareReceipt receipt = { 0 };
	ClusterCanonicalTxnBinding binding = { 0 };
	uint64 deadline = 900;

	prepares = preparation_phases = 0;
	receipt.magic = 1;
	UT_ASSERT(!cluster_heap_resume_update_undo_record_exact(&binding, &deadline, &receipt));
	UT_ASSERT(!cluster_heap_resume_update_undo_record_exact(NULL, &deadline, &receipt));
	UT_ASSERT(!cluster_heap_resume_update_undo_record_exact(&binding, NULL, &receipt));
	UT_ASSERT(!cluster_heap_resume_update_undo_record_exact(&binding, &deadline, NULL));
	UT_ASSERT_EQ(receipt.magic, 1);
	receipt.magic = 0;
	receipt.ctrc_applied_mask = 1;
	UT_ASSERT(!cluster_heap_resume_update_undo_record_exact(&binding, &deadline, &receipt));
	UT_ASSERT_EQ(receipt.ctrc_applied_mask, 1);
	UT_ASSERT_EQ(deadline, 900);
	UT_ASSERT_EQ(prepares, 0);
	UT_ASSERT_EQ(preparation_phases, 0);
}

UT_TEST(completed_nested_producer_starts_its_own_preparation_phase)
{
	run_adapter(TM_Ok, 6, false);
	UT_ASSERT_EQ(preparation_phases, 1);
}

UT_TEST(real_toast_return_uses_the_completed_handoff_boundary)
{
	for (int leg = 0; leg < 2; leg++) {
		ClusterUndoRecordPrepareReceipt undo_receipt = { 0 };
		ClusterCanonicalTxnBinding canonical_binding = { 0 };
		uint64 undo_prepare_deadline_us = 900;
		bool resume_update_receipt = leg == 0;
		volatile bool caught = false;

		canonical_binding.segment_id = 1;
		canonical_binding.slot_offset = 2;
		pins = 1;
		content_locked = false;
		test_now_us = 1000;
		preparation_phases = prepares = fault = 0;
		PG_TRY();
		{
#include "test_cluster_heap_update_toast_resume.inc"
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(!caught);
		UT_ASSERT_EQ(prepares, resume_update_receipt ? 1 : 0);
		UT_ASSERT_EQ(preparation_phases, prepares);
		UT_ASSERT_EQ(undo_prepare_deadline_us, resume_update_receipt ? 1900 : 900);
	}
}

UT_TEST(success_preserves_outer_pin_and_fixes_new_phase_budget)
{
	run_adapter(TM_Ok, 0, false);
}
UT_TEST(updated_is_not_success)
{
	run_adapter(TM_Updated, 0, false);
}
UT_TEST(would_block_is_not_success)
{
	run_adapter(TM_WouldBlock, 0, false);
}
UT_TEST(error_after_pin_releases_only_nested_pin)
{
	run_adapter(TM_Ok, 1, false);
}
UT_TEST(published_outer_is_never_cancelled)
{
	run_adapter(TM_Ok, 0, true);
}
UT_TEST(cancel_mismatch_cannot_enter_nested_producer)
{
	run_adapter(TM_Ok, 3, false);
}
UT_TEST(reprepare_failure_releases_nested_pin_first)
{
	run_adapter(TM_Ok, 4, false);
}
UT_TEST(error_before_pin_does_not_release_outer_pin)
{
	run_adapter(TM_Ok, 5, false);
}

UT_TEST(real_row_lock_return_cancels_only_unpublished_receipt)
{
	int leg;

	for (leg = 0; leg < 3; leg++) {
		ClusterUndoRecordPrepareReceipt undo_receipt = { 0 };

		fault = 0;
		cancels = 0;
		undo_receipt.magic = leg == 0 ? 0 : 2;
		undo_receipt.ctrc_applied_mask = leg == 2 ? 1 : 0;
#include "test_cluster_heap_lock_return_receipt.inc"
		UT_ASSERT_EQ(cancels, leg == 1 ? 1 : 0);
		UT_ASSERT_EQ(undo_receipt.magic, leg == 2 ? 2 : 0);
		UT_ASSERT_EQ(undo_receipt.ctrc_applied_mask, leg == 2 ? 1 : 0);
	}
}

static int successor_mx_calls;

/* The real planner's existing multi-locker branch is preserved; membership
 * lookup is the explicit fixture seam, not a replacement header planner. */
static void
GetMultiXactIdHintBits(TransactionId xmax, uint16 *infomask, uint16 *infomask2)
{
	successor_mx_calls++;
	*infomask = HEAP_XMAX_IS_MULTI | HEAP_XMAX_KEYSHR_LOCK | HEAP_XMAX_LOCK_ONLY;
	*infomask2 = 0;
}

static void
check_successor_header(int leg)
{
	PGAlignedBlock old_bytes, new_bytes, old_before;
	HeapTupleData oldtup = { 0 }, new_tuple = { 0 };
	HeapTuple newtup = &new_tuple;
	TransactionId xid = 12345, xmax_new_tuple = InvalidTransactionId;
	CommandId cid = 7;
	uint16 infomask_new_tuple = 0, infomask2_new_tuple = 0;
	bool old_tuple_temp_locked = leg != 1;
	bool cluster_current_mx_recomposed = leg == 4;
	bool checked_lockers = leg == 6, locker_remains = false;
	bool expected_invalid = leg == 0 || leg == 4 || leg == 5 || leg == 6;

	memset(&old_bytes, 0, sizeof(old_bytes));
	memset(&new_bytes, 0, sizeof(new_bytes));
	oldtup.t_data = (HeapTupleHeader)old_bytes.data;
	newtup->t_data = (HeapTupleHeader)new_bytes.data;
	oldtup.t_data->t_infomask = HEAP_XMAX_LOCK_ONLY | HEAP_XMAX_EXCL_LOCK;
	HeapTupleHeaderSetXmax(oldtup.t_data, leg == 2 ? xid + 4 : xid);
	if (leg == 3)
		oldtup.t_data->t_infomask |= HEAP_XMAX_IS_MULTI;
	if (leg == 5)
		oldtup.t_data->t_infomask |= HEAP_XMAX_INVALID;
	if (leg == 7)
		oldtup.t_data->t_infomask = 0; /* A real deleting xmax, not legacy EXCL-only. */
	newtup->t_data->t_infomask = HEAP_XMIN_COMMITTED | HEAP_XMAX_COMMITTED | HEAP_HASNULL;
	newtup->t_data->t_infomask2 = HEAP_KEYS_UPDATED;
	memcpy(old_before.data, old_bytes.data, BLCKSZ);
	successor_mx_calls = 0;
#include "test_cluster_heap_update_successor_header.inc"
	UT_ASSERT_EQ(HeapTupleHeaderGetRawXmax(newtup->t_data), expected_invalid ? InvalidTransactionId
															: leg == 2		 ? xid + 4
																			 : xid);
	UT_ASSERT_EQ((newtup->t_data->t_infomask & HEAP_XMAX_INVALID) != 0, expected_invalid);
	UT_ASSERT_EQ((newtup->t_data->t_infomask & HEAP_XMAX_LOCK_ONLY) != 0, !expected_invalid);
	UT_ASSERT_EQ((newtup->t_data->t_infomask & HEAP_XMAX_IS_MULTI) != 0, leg == 3);
	UT_ASSERT_EQ(successor_mx_calls, leg == 3 ? 1 : 0);
	UT_ASSERT_EQ(HeapTupleHeaderGetRawXmin(newtup->t_data), xid);
	UT_ASSERT_EQ(HeapTupleHeaderGetRawCommandId(newtup->t_data), cid);
	UT_ASSERT((newtup->t_data->t_infomask & (HEAP_UPDATED | HEAP_HASNULL))
			  == (HEAP_UPDATED | HEAP_HASNULL));
	UT_ASSERT_EQ(newtup->t_data->t_infomask2 & HEAP2_XACT_MASK, 0);
	UT_ASSERT_EQ(memcmp(old_before.data, old_bytes.data, BLCKSZ), 0);
}

UT_TEST(real_successor_does_not_inherit_own_temporary_lock)
{
	check_successor_header(0);
}
UT_TEST(real_successor_preserves_all_other_planner_branches)
{
	int leg;

	for (leg = 1; leg < 8; leg++)
		check_successor_header(leg);
}

static ClusterUndoTargetResetResult child_reset_result;
static int child_reset_calls;

ClusterUndoTargetResetResult
cluster_undo_record_reset_update_targets(ClusterUndoRecordPrepareReceipt *receipt,
										 const ClusterCtrcTargetV1 *targets, uint8 required_mask)
{
	UT_ASSERT(!content_locked);
	UT_ASSERT_EQ(required_mask, 3);
	child_reset_calls++;
	return child_reset_result;
}

UT_TEST(real_update_child_rebind_refusal_cannot_fall_back)
{
	for (int leg = 0; leg < 6; leg++) {
		ClusterUndoRecordPrepareReceipt undo_receipt = { 0 };
		ClusterCanonicalTxnBinding canonical_binding = { 0 };
		ClusterCtrcTargetV1 ctrc_pending_targets[2] = { 0 };
		uint8 ctrc_required_mask = 3;
		uint8 ctrc_failure_bits = leg == 4 ? 1 : 0;
		volatile bool ctrc_target_mismatch = leg != 3;
		volatile bool ctrc_prepare_only = false;
		volatile bool caught = false;

		content_locked = false;
		child_reset_calls = 0;
		child_reset_result = leg == 1	? CLUSTER_UNDO_TARGET_RESET_REFUSED
							 : leg == 2 ? CLUSTER_UNDO_TARGET_RESET_NOT_APPLICABLE
										: CLUSTER_UNDO_TARGET_RESET_READY;
		undo_receipt.tt_slot_segment_id = canonical_binding.segment_id = 17;
		undo_receipt.tt_slot_offset = canonical_binding.slot_offset = 4;
		if (leg == 5)
			canonical_binding.slot_offset++;
		PG_TRY();
		{
#include "test_cluster_heap_update_child_retry.inc"
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT_EQ(caught, leg == 1);
		UT_ASSERT_EQ(child_reset_calls, leg < 3 ? 1 : 0);
		UT_ASSERT_EQ(ctrc_prepare_only, leg == 0);
		UT_ASSERT_EQ(ctrc_target_mismatch, leg != 0 && leg != 3);
	}
}

/* Only replica-identity work is injected here. The hint selection and
 * final stamp below are extracted unchanged from the real heap_update. */
static HeapTuple
hint_extract_identity(Relation relation, HeapTuple tuple, bool key, bool *copied)
{
	if (hint_identity_refused)
		elog(ERROR, "fixture replica identity authority refusal");
	return NULL;
}
static void
hint_select(bool versioned, bool cross_page)
{
	Page page = current_page.data;
	Buffer buffer = 1, newbuf = cross_page ? 2 : 1;
	bool cluster_page_versioned = versioned;
	bool use_hot_update, summarized_update, old_key_copied = false;
	bool id_has_external = false;
	Relation relation = NULL;
	HeapTupleData oldtup = { 0 };
	HeapTuple old_key_tuple;
	Bitmapset *modified_attrs = NULL, *hot_attrs = NULL, *sum_attrs = NULL, *id_attrs = NULL;
#define bms_overlap(a, b) ((void)(a), (void)(b), false)
#define ExtractReplicaIdentity hint_extract_identity
#include "test_cluster_heap_update_hint_select.inc"
#undef ExtractReplicaIdentity
#undef bms_overlap
	(void)use_hot_update;
	(void)summarized_update;
	(void)old_key_tuple;
	(void)cluster_page_versioned;
}
static void
hint_stamp(RfPageProducerBatchV1 *batch)
{
	RfPageProducerBatchV1 cluster_page_versions = *batch;
	bool cluster_page_versioned = true, vm_locked = false, vm_locked_new = false;
	Buffer buffer = 1, newbuf = hint_cross_page ? 2 : 1;
	Buffer vmbuffer = InvalidBuffer, vmbuffer_new = InvalidBuffer;
	Page page = current_page.data;
	START_CRIT_SECTION();
#include "test_cluster_heap_update_hint_stamp.inc"
	UT_ASSERT(rf_page_producer_register_wal_v1(&cluster_page_versions));
	END_CRIT_SECTION();
	(void)page;
	(void)buffer;
	(void)newbuf;
}
static SCN hint_clock;
#define TEST_PAGE_CLOCK hint_clock
#include "test_page_producer_clock.h"

SCN
cluster_scn_advance(void)
{
	UT_ASSERT_EQ(CritSectionCount, 0);
	return ++hint_clock;
}
void
MarkBufferDirty(Buffer buffer)
{
	abort(); /* these two cases do not own a VM page */
}
void
XLogRegisterPageVersionEdge(uint64 token, const RfPageVersionEdgeEntryV1 *entries, uint8 count)
{
	UT_ASSERT_EQ(CritSectionCount, 1);
	UT_ASSERT_EQ(token, 40);
	UT_ASSERT_EQ(count, hint_cross_page ? 2 : 1);
	UT_ASSERT_EQ(entries[hint_cross_page ? 1 : 0].before.mutation_token, 20);
	UT_ASSERT_EQ(((PageHeader)current_page.data)->pd_block_scn, 40);
	UT_ASSERT_EQ(PageIsFull(current_page.data), hint_cross_page);
	hint_wal_calls++;
}
static void
hint_reset(void)
{
	PageHeader old, next;

	hint_clock = 39;
	memset(&current_page, 0, sizeof(current_page));
	memset(&hint_new_page, 0, sizeof(hint_new_page));
	old = (PageHeader)current_page.data;
	next = (PageHeader)hint_new_page.data;
	old->pd_pagesize_version = next->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	old->pd_lower = next->pd_lower = SizeOfPageHeaderData;
	old->pd_upper = old->pd_special = next->pd_upper = next->pd_special = BLCKSZ;
	old->pd_block_scn = 20;
	next->pd_block_scn = 30;
	hint_identity_refused = false;
	hint_wal_calls = 0;
	CritSectionCount = 0;
}
UT_TEST(shared_update_hint_waits_across_refusal_and_abandoned_pass)
{
	for (int refusal = 0; refusal < 2; refusal++) {
		PGAlignedBlock before;
		volatile bool caught = false;
		hint_reset();
		before = current_page;
		hint_identity_refused = refusal != 0;
		PG_TRY();
		{
			hint_select(true, true);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT_EQ(caught, refusal != 0);
		/* Returning for another pass, or ERROR, cannot publish this hint. */
		UT_ASSERT(memcmp(&before, &current_page, BLCKSZ) == 0);
		UT_ASSERT_EQ(hint_wal_calls, 0);
		UT_ASSERT_EQ(CritSectionCount, 0);
	}
	/* Original nonshared PG keeps its early advisory hint behavior. */
	hint_reset();
	hint_select(false, true);
	UT_ASSERT(PageIsFull(current_page.data));
	UT_ASSERT_EQ(((PageHeader)current_page.data)->pd_block_scn, 20);
}
UT_TEST(shared_update_hint_and_version_publish_in_one_final_batch)
{
	for (unsigned cross = 0; cross < 2; cross++) {
		RfPageProducerComponentV1 components[2] = { { 0 } };
		RfPageProducerBatchV1 batch;
		hint_reset();
		hint_cross_page = cross;
		hint_select(true, cross);
		UT_ASSERT(!PageIsFull(current_page.data));
		for (unsigned i = 0; i < (cross ? 2 : 1); i++) {
			components[i].block_id = components[i].component_ordinal = i;
			components[i].page_class = RF_PAGE_CLASS_ORDINARY;
			components[i].before_kind = RF_PAGE_STATE_PRESENT;
			components[i].segment_incarnation[0] = 4;
			components[i].page = cross && i == 0 ? hint_new_page.data : current_page.data;
		}
		UT_ASSERT(rf_page_producer_prepare_v1(components, cross ? 2 : 1, &batch));
		hint_stamp(&batch);
		UT_ASSERT_EQ(hint_wal_calls, 1);
		UT_ASSERT_EQ(PageIsFull(current_page.data), cross != 0);
		UT_ASSERT_EQ(CritSectionCount, 0);
	}
}

int
main(void)
{
	UT_PLAN(18);
	UT_RUN(shared_update_hint_waits_across_refusal_and_abandoned_pass);
	UT_RUN(shared_update_hint_and_version_publish_in_one_final_batch);
	UT_RUN(resume_never_replaces_a_live_receipt_or_renews_without_a_handoff);
	UT_RUN(real_update_child_rebind_refusal_cannot_fall_back);
	UT_RUN(real_toast_return_uses_the_completed_handoff_boundary);
	UT_RUN(completed_nested_producer_starts_its_own_preparation_phase);
	UT_RUN(real_successor_does_not_inherit_own_temporary_lock);
	UT_RUN(real_successor_preserves_all_other_planner_branches);
	UT_RUN(real_row_lock_return_cancels_only_unpublished_receipt);
	UT_RUN(real_update_consumer_requalifies_and_preserves_excluded_routes);
	UT_RUN(success_preserves_outer_pin_and_fixes_new_phase_budget);
	UT_RUN(updated_is_not_success);
	UT_RUN(would_block_is_not_success);
	UT_RUN(error_after_pin_releases_only_nested_pin);
	UT_RUN(published_outer_is_never_cancelled);
	UT_RUN(cancel_mismatch_cannot_enter_nested_producer);
	UT_RUN(reprepare_failure_releases_nested_pin_first);
	UT_RUN(error_before_pin_does_not_release_outer_pin);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

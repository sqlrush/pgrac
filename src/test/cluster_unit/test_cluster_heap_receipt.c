/*-------------------------------------------------------------------------
 *
 * test_cluster_heap_receipt.c
 *    Real heap target and undo lifetime tests across terminal cleanout.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_heap_receipt.c
 *
 * NOTES
 *    This is a pgrac-original file. Reuse the undo test's runtime fixtures;
 *    real heap code is linked without USE_CLUSTER_UNIT. Shared PREPARE is
 *    the existing undo fixture, not a live shared-table or WAL replay test.
 *    The actual CTRC finalization engine is tested in its own unit target.
 *-------------------------------------------------------------------------
 */
#define cluster_ctrc_receipt_prepare_shared heap_receipt_fixture_prepare_shared
#define cluster_ctrc_receipt_apply_shared heap_receipt_fixture_apply_shared
#define cluster_ctrc_receipt_retarget_itl_shared heap_receipt_fixture_retarget_shared
#define cluster_ctrc_receipt_cancel_shared heap_receipt_fixture_cancel_shared
int original_undo_fixture_main(int argc, char **argv);
#define main original_undo_fixture_main
#include "test_cluster_undo_record.c"
#undef main
#undef cluster_ctrc_receipt_prepare_shared
#undef cluster_ctrc_receipt_apply_shared
#undef cluster_ctrc_receipt_retarget_itl_shared
#undef cluster_ctrc_receipt_cancel_shared

#include "access/heapam.h"
#include "access/htup_details.h"
#include "cluster/cluster_itl.h"
#include "cluster/cluster_multixact_current_stats.h"
#include "cluster/cluster_mxid_stripe.h"
#include "cluster/cluster_tx_enqueue.h"
#include "cluster/cluster_tx_resolve.h"
#include "cluster/cluster_xid_stripe.h"

extern ClusterCtrcPrepareResult cluster_ctrc_receipt_prepare_shared(
	const ClusterCtrcTxnKeyV1 *key, const ClusterCtrcParticipantIdentity *participant, uint32 grant,
	const ClusterCtrcPublicationIdV1 *publication, const ClusterCtrcTargetV1 *target,
	ClusterCtrcReceiptHandle *handle);
extern bool cluster_ctrc_receipt_cancel_shared(const ClusterCtrcReceiptHandle *handle);

extern bool heap_receipt_test_capture(Page page, bool first, uint8 operation,
									  ClusterCtrcTargetV1 *target);
extern uint32 heap_receipt_test_authority_mismatch(void);
extern bool heap_receipt_test_final(ClusterUndoRecordPrepareReceipt *receipt,
									ClusterCtrcTargetV1 *target);
extern bool heap_receipt_test_plan_capture(ClusterUndoRecordPrepareReceipt *receipt);
extern bool heap_receipt_test_plan_recheck(ClusterUndoRecordPrepareReceipt *receipt);
extern int heap_receipt_test_error_detail(const ClusterUndoRecordPrepareReceipt *receipt,
										  const ClusterCtrcTargetV1 *observed);
extern void heap_receipt_test_current_handoff(void);
extern void heap_receipt_test_current_mode(uint8 state);
extern OffsetNumber heap_receipt_test_insert_offset(Page page, HeapTuple tuple);
extern bool heap_receipt_test_tuple_address(Page page, int leg);

typedef struct HeapCmxRetryObservation {
	bool decided_1;
	bool decided_2;
	bool active_after_decide_1;
	bool finished_after_decide_1;
	bool finished_after_finish;
	uint64 op_id_1;
	uint64 op_id_after_restart;
	uint64 op_id_2;
	uint64 deadline_1;
	uint64 deadline_after_restart;
	uint64 deadline_2;
	uint32 restarts_1;
	uint32 restarts_after_restart;
	uint32 attempt_1;
	uint32 attempt_2;
} HeapCmxRetryObservation;

extern bool heap_receipt_test_cmx_retry_chain(Page pages, bool use_authorize,
											  HeapCmxRetryObservation *obs);

typedef struct HeapCmxStampObservation {
	int prepare_result;
	uint32 failure_prepare_result;
	TransactionId failure_member_xid;
	uint16 failure_participant_node_id;
	bool caught_refused_error;
	bool operation_finished;
	uint32 operation_restarts;
	uint64 op_id_before_restart;
	uint64 op_id_after_restart;
	uint64 deadline_before_restart;
	uint64 deadline_after_restart;
} HeapCmxStampObservation;

extern bool heap_receipt_test_cmx_stamp_prepare(Page pages, bool update_pair, const char *site,
												bool raise_on_refused, bool do_restart_on_retry,
												HeapCmxStampObservation *obs);

static ClusterConf cmx_test_conf;
static int64 cmx_test_resolve_input_deadlines[4];
static unsigned cmx_test_resolve_calls = 0;
static ClusterCtrcPrepareResult cmx_test_prepare_result = CLUSTER_CTRC_PREPARE_READY;
static bool cmx_test_bump_pcm_on_prepare = false;
static unsigned cmx_test_prepare_calls = 0;
static unsigned cmx_test_cancel_calls = 0;

void
LockBuffer(Buffer buffer pg_attribute_unused(), int mode pg_attribute_unused())
{}

bool
ConditionalLockBuffer(Buffer buffer pg_attribute_unused())
{
	return true;
}

int
cluster_xid_origin_slot(TransactionId xid)
{
	return xid == 4195122 ? 2 : 3;
}

int
cluster_mxid_origin_slot(MultiXactId mxid pg_attribute_unused())
{
	return 2;
}

bool
cluster_mxid_is_mine(MultiXactId mxid pg_attribute_unused())
{
	return false;
}

bool
cluster_itl_find_lock_tt_ref_by_xmax(Page page pg_attribute_unused(), TransactionId raw_xmax,
									 ClusterUndoTTSlotRef *ref)
{
	if (raw_xmax != 4195122 || ref == NULL)
		return false;
	memset(ref, 0, sizeof(*ref));
	ref->origin_node_id = 2;
	ref->cluster_epoch = 19;
	ref->tt_slot_id = 1;
	ref->local_xid = 4195122;
	return true;
}

bool
cluster_itl_find_multixact_origin_by_xmax(Page page pg_attribute_unused(),
										  MultiXactId raw_mxid pg_attribute_unused(),
										  uint16 *origin_out)
{
	if (origin_out != NULL)
		*origin_out = 2;
	return true;
}

bool
cluster_multixact_current_status_conflicts(uint8 existing_status pg_attribute_unused(),
										   LockTupleMode mode pg_attribute_unused(), bool *valid)
{
	if (valid != NULL)
		*valid = true;
	return false;
}

MultiXactId
MultiXactIdCreateLocalCurrentMembers(int nmembers pg_attribute_unused(),
									 MultiXactMember *members pg_attribute_unused())
{
	return (MultiXactId)91001;
}

int
GetMultiXactIdMembers(MultiXactId multi pg_attribute_unused(), MultiXactMember **members,
					  bool from_pgupgrade pg_attribute_unused(),
					  bool isLockOnly pg_attribute_unused())
{
	MultiXactMember *arr = (MultiXactMember *)palloc(sizeof(MultiXactMember) * 2);

	arr[0].xid = 4195122;
	arr[0].status = MultiXactStatusForKeyShare;
	arr[1].xid = 700;
	arr[1].status = MultiXactStatusForShare;
	*members = arr;
	return 2;
}

TransactionId
GetTopTransactionId(void)
{
	return 700;
}

CommandId
GetCurrentCommandId(bool used pg_attribute_unused())
{
	return 1;
}

uint64
cluster_multixact_current_descriptor_hash(const ClusterCurrentMxKey *key pg_attribute_unused(),
										  const ClusterCurrentMxMemberDesc *members
											  pg_attribute_unused(),
										  uint16 nmembers pg_attribute_unused())
{
	return UINT64_C(0x1122334455667788);
}

ClusterMxDescribeResult
cluster_multixact_current_validate_descriptor(
	const ClusterCurrentMxKey *key pg_attribute_unused(),
	uint16 expected_origin pg_attribute_unused(), uint32 expected_epoch pg_attribute_unused(),
	const ClusterCurrentMxMemberDesc *members pg_attribute_unused(),
	uint16 nmembers pg_attribute_unused(), uint32 total_count pg_attribute_unused())
{
	return CMX_DESC_OK;
}

ClusterMxDescribeResult
cluster_multixact_current_describe(const ClusterCurrentMxKey *key pg_attribute_unused(),
								   ClusterCurrentMxMemberDesc *members, uint16 members_cap,
								   uint16 *nmembers_out, uint32 *total_out)
{
	if (members_cap < 1)
		return CMX_DESC_DENIED;
	memset(&members[0], 0, sizeof(members[0]));
	members[0].xid = 4195122;
	members[0].member_status = (uint8)MultiXactStatusForKeyShare;
	*nmembers_out = 1;
	*total_out = 1;
	return CMX_DESC_OK;
}

ClusterMxResolveResult
cluster_multixact_current_members_resolve_until(
	const ClusterCurrentMxKey *key pg_attribute_unused(), const ClusterCurrentMxMemberDesc *members,
	uint16 nmembers, uint64 descriptor_hash pg_attribute_unused(),
	const ClusterCurrentUpdaterChallenge *challenge pg_attribute_unused(),
	ClusterCurrentMemberProof *proofs_out, ClusterCurrentUpdaterProof *updater_proof_out,
	uint32 *capability_generations_out, TimestampTz *operation_deadline)
{
	uint16 i;

	if (cmx_test_resolve_calls < lengthof(cmx_test_resolve_input_deadlines))
		cmx_test_resolve_input_deadlines[cmx_test_resolve_calls]
			= operation_deadline != NULL ? (int64)(*operation_deadline) : 0;
	cmx_test_resolve_calls++;
	if (operation_deadline != NULL && *operation_deadline == 0)
		*operation_deadline = (TimestampTz)(INT64CONST(55550000) + cmx_test_resolve_calls);
	if (updater_proof_out != NULL)
		memset(updater_proof_out, 0, sizeof(*updater_proof_out));
	for (i = 0; i < nmembers; i++) {
		memset(&proofs_out[i], 0, sizeof(proofs_out[i]));
		proofs_out[i].member_xid = members[i].xid;
		proofs_out[i].state = CCM_ACTIVE;
		proofs_out[i].key.binding_version = CLUSTER_CURRENT_MEMBER_PROOF_BINDING_VERSION;
		proofs_out[i].key.origin_node_id = 2;
		proofs_out[i].key.undo_segment_id = 513;
		proofs_out[i].key.tt_slot_id = 1;
		proofs_out[i].key.cluster_epoch = 19;
		proofs_out[i].key.local_xid = members[i].xid;
		ClusterCurrentMemberProofSetCtrcGrant(&proofs_out[i], 2);
		capability_generations_out[i] = 2;
	}
	return CMX_RESOLVE_OK;
}

ClusterCurrentMxDecision
cluster_multixact_current_decide_observed(
	const ClusterCurrentMxMemberDesc *members pg_attribute_unused(),
	const ClusterCurrentMemberProof *proofs pg_attribute_unused(),
	uint16 nmembers pg_attribute_unused(),
	const ClusterCurrentMxRequestContext *ctx pg_attribute_unused(),
	const ClusterCurrentUpdaterChallenge *challenge pg_attribute_unused(),
	const ClusterCurrentUpdaterProof *updater_proof pg_attribute_unused(),
	ClusterTTStatusKey *wait_key_out, ClusterCurrentMxDecisionTrace *trace_out)
{
	if (wait_key_out != NULL)
		memset(wait_key_out, 0, sizeof(*wait_key_out));
	if (trace_out != NULL)
		memset(trace_out, 0, sizeof(*trace_out));
	return CMDL_CONTINUE;
}

ClusterMxRecomposeResult
cluster_multixact_current_recompose(const ClusterCurrentMxMemberDesc *members,
									const ClusterCurrentMemberProof *proofs pg_attribute_unused(),
									uint16 nmembers, TransactionId requester_xid,
									MultiXactStatus requester_status,
									MultiXactMember *normalized_out, uint16 normalized_cap,
									uint16 *normalized_count_out)
{
	uint16 i;

	if (nmembers + 1 > normalized_cap)
		return CMX_RECOMPOSE_DENIED;
	for (i = 0; i < nmembers; i++) {
		normalized_out[i].xid = members[i].xid;
		normalized_out[i].status = (MultiXactStatus)members[i].member_status;
	}
	normalized_out[nmembers].xid = requester_xid;
	normalized_out[nmembers].status = requester_status;
	*normalized_count_out = nmembers + 1;
	return CMX_RECOMPOSE_OK;
}

bool
cluster_multixact_current_heap_publish_transition(ClusterCurrentMxHeapPublishStage current,
												  ClusterCurrentMxHeapPublishEvent event,
												  ClusterCurrentMxHeapPublishStage *next_out)
{
	if (current == CMX_HEAP_STAGE_LOCAL_DESCRIPTOR && event == CMX_HEAP_EVENT_PREPARE) {
		*next_out = CMX_HEAP_STAGE_RECEIPT_PREPARED;
		return true;
	}
	return false;
}

void
cluster_multixact_current_stats_bump(ClusterCurrentMxStatId stat pg_attribute_unused())
{}

void
cluster_multixact_current_stats_record_restarts(uint32 restarts pg_attribute_unused())
{}

bool
cluster_runtime_visibility_active_proof_ctrc_identity_exact(
	const ClusterCurrentMemberProofKey *proof_key, uint32 ctrc_grant pg_attribute_unused(),
	uint32 requester_capability_generation, ClusterCtrcTxnKeyV1 *ctrc_key_out,
	ClusterCtrcParticipantIdentity *participant_out)
{
	memset(ctrc_key_out, 0, sizeof(*ctrc_key_out));
	ctrc_key_out->format_version = CLUSTER_CTRC_FORMAT_VERSION;
	ctrc_key_out->origin_node_id = proof_key->origin_node_id;
	ctrc_key_out->owner_instance = proof_key->origin_node_id + 1;
	ctrc_key_out->segment_id = proof_key->undo_segment_id;
	ctrc_key_out->slot_offset = proof_key->tt_slot_id > 0 ? proof_key->tt_slot_id - 1 : 0;
	ctrc_key_out->xid = proof_key->local_xid;
	memset(participant_out, 0, sizeof(*participant_out));
	participant_out->node_id = 3;
	participant_out->boot_incarnation = 1104;
	participant_out->capability_record_generation = requester_capability_generation;
	return true;
}

ClusterCtrcPrepareResult
cluster_ctrc_receipt_prepare_shared(
	const ClusterCtrcTxnKeyV1 *key pg_attribute_unused(),
	const ClusterCtrcParticipantIdentity *participant pg_attribute_unused(),
	uint32 grant pg_attribute_unused(),
	const ClusterCtrcPublicationIdV1 *publication pg_attribute_unused(),
	const ClusterCtrcTargetV1 *target pg_attribute_unused(), ClusterCtrcReceiptHandle *handle)
{
	cmx_test_prepare_calls++;
	memset(handle, 0, sizeof(*handle));
	if (cmx_test_bump_pcm_on_prepare) {
		cmx_test_bump_pcm_on_prepare = false;
		heap_receipt_test_current_handoff();
	}
	if (cmx_test_prepare_result == CLUSTER_CTRC_PREPARE_READY)
		handle->valid = true;
	return cmx_test_prepare_result;
}

bool
cluster_ctrc_receipt_cancel_shared(const ClusterCtrcReceiptHandle *handle pg_attribute_unused())
{
	cmx_test_cancel_calls++;
	return true;
}

int cluster_ges_request_timeout_ms = 5000;

bool
ItemPointerEquals(ItemPointer pointer1, ItemPointer pointer2)
{
	return ItemPointerGetBlockNumberNoCheck(pointer1) == ItemPointerGetBlockNumberNoCheck(pointer2)
		   && ItemPointerGetOffsetNumberNoCheck(pointer1)
				  == ItemPointerGetOffsetNumberNoCheck(pointer2);
}

CommandId
HeapTupleHeaderGetCmax(HeapTupleHeader tup pg_attribute_unused())
{
	return 1;
}

void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	abort();
}

void
cluster_heap_stamp_released_xmax_invalid(HeapTupleHeader tuple pg_attribute_unused(),
										 Buffer buffer pg_attribute_unused())
{}

bool
cluster_itl_find_data_slot_index_by_xid(Page page pg_attribute_unused(),
										TransactionId raw_xid pg_attribute_unused(),
										uint8 *slot_index_out pg_attribute_unused())
{
	return false;
}

bool
cluster_itl_get_tt_ref(Page page pg_attribute_unused(), uint8 itl_slot_idx pg_attribute_unused(),
					   ClusterUndoTTSlotRef *ref pg_attribute_unused())
{
	return false;
}

bool
cluster_tx_locator_from_itl(Page page pg_attribute_unused(), uint8 slot_index pg_attribute_unused(),
							ClusterTxLocator *out pg_attribute_unused(),
							ClusterTxResolveReason *reason_out pg_attribute_unused())
{
	return false;
}

bool
cluster_multixact_current_successor_provenance_well_formed(
	const ClusterCurrentMxSuccessorAlias *alias pg_attribute_unused(),
	const ClusterTxLocator *locator pg_attribute_unused(),
	TransactionId updater_xid pg_attribute_unused(),
	uint16 updater_origin_node pg_attribute_unused(), uint32 current_epoch pg_attribute_unused())
{
	return false;
}

ClusterTxwResult
cluster_tx_enqueue_wait_current_mx(const ClusterTTStatusKey *holder_key pg_attribute_unused(),
								   int effective_timeout_ms pg_attribute_unused(),
								   uint64 *absolute_deadline_mono_us pg_attribute_unused())
{
	return CLUSTER_TXW_UNPROVABLE;
}

static char heap_receipt_error_detail[4096];

void *
palloc(Size size)
{
	void *result = malloc(size);

	if (result == NULL)
		abort();
	return result;
}

void *
repalloc(void *pointer, Size size)
{
	void *result = realloc(pointer, size);

	if (result == NULL)
		abort();
	return result;
}

void
pfree(void *pointer)
{
	free(pointer);
}

int
errdetail_internal(const char *format, ...)
{
	va_list arguments;

	va_start(arguments, format);
	vsnprintf(heap_receipt_error_detail, sizeof(heap_receipt_error_detail), format, arguments);
	va_end(arguments);
	return 0;
}


static void
heap_receipt_fixture(Page page, ClusterUndoRecordPrepareReceipt *receipt,
					 ClusterCtrcTargetV1 *pending)
{
	HeapTupleHeaderData tuple = { 0 };

	receipt_fixture_ready(UNDO_RECORD_UPDATE, receipt);
	tuple.t_hoff = SizeofHeapTupleHeader;
	tuple.t_itl_slot_idx = CLUSTER_ITL_SLOT_UNALLOCATED;
	PageInitHeapPage(page, BLCKSZ, 0);
	UT_ASSERT_EQ(PageAddItem(page, (Item)&tuple, sizeof(tuple), FirstOffsetNumber, false, true),
				 FirstOffsetNumber);
	PageSetLSN(page, 100);
	((PageHeader)page)->pd_block_scn = 100;
	UT_ASSERT(heap_receipt_test_capture(page, true, receipt->record_type, pending));
	UT_ASSERT(cluster_undo_record_ctrc_stage_pending(receipt, 0, pending));
	UT_ASSERT(cluster_undo_record_ctrc_prepare_pending(receipt, 0));
}

static void
heap_receipt_cleanout(Page page, const ClusterCtrcTargetV1 *pending)
{
	ClusterCtrcTxnKeyV1 key = { 0 };
	ClusterCtrcTargetV1 terminal_target = *pending;
	ClusterItlSlotData *slot = &ClusterPageGetItlSlots(page)[1];
	ClusterItlSlotData expected;

	key.xid = 701;
	terminal_target.kind = CTRC_TARGET_EXACT_ITL_SLOT;
	terminal_target.itl_slot_index = 1;
	terminal_target.itl_slot_wrap = 3;
	terminal_target.itl_xid = key.xid;
	terminal_target.itl_class = 1;
	memset(terminal_target.uba, 0x5a, sizeof(terminal_target.uba));
	memset(terminal_target.planned_predecessor_sha256, 0x11, 32);
	memset(terminal_target.planned_successor_sha256, 0x22, 32);
	slot->xid = key.xid;
	slot->wrap = 3;
	slot->flags = ITL_FLAG_NEEDS_CLEANOUT;
	slot->commit_scn = 90;
	memcpy(&slot->undo_segment_head, terminal_target.uba, sizeof(slot->undo_segment_head));
	expected = *slot;
	expected.flags = ITL_FLAG_COMMITTED;
	UT_ASSERT_EQ(
		cluster_ctrc_itl_cleanout_slot(&key, &terminal_target, CTRC_TERMINAL_COMMITTED, 90, slot),
		CLUSTER_CTRC_ITL_CLEANOUT_REWRITTEN);
	UT_ASSERT_EQ(memcmp(slot, &expected, sizeof(expected)), 0);
	/* Model publication coordinates; this does not execute Generic WAL redo. */
	PageSetLSN(page, 200);
	((PageHeader)page)->pd_block_scn = 200;
}

UT_TEST(cleanout_preserves_exact_unpublished_resource_after_prepare_deadline)
{
	PGAlignedBlock image;
	ClusterUndoRecordPrepareReceipt receipt;
	ClusterUndoRecordPrepareReceipt saved;
	ClusterCtrcTargetV1 before, after;

	heap_receipt_fixture(image.data, &receipt, &before);
	saved = receipt;
	heap_receipt_cleanout(image.data, &before);
	UT_ASSERT_EQ(heap_receipt_test_authority_mismatch(), 0);
	UT_ASSERT(heap_receipt_test_capture(image.data, false, receipt.record_type, &after));
	UT_ASSERT(memcmp(&before, &after, sizeof(before)) != 0);
	receipt_clock_us = 101;
	UT_ASSERT(cluster_undo_record_prepared_recheck(&receipt, 64));
	UT_ASSERT(cluster_undo_record_ctrc_pending_matches(&receipt, 0, &after));
	UT_ASSERT_EQ(cluster_undo_record_requalify_for_retry(&receipt, 64, false),
				 CLUSTER_UNDO_RECORD_PREPARE_READY);
	UT_ASSERT(cluster_undo_record_reservation.active);
	UT_ASSERT_EQ(memcmp(&receipt, &saved, sizeof(saved)), 0);
	UT_ASSERT_EQ(receipt_prepare_calls, 1);
	UT_ASSERT_EQ(receipt_cancel_calls, 0);
	cluster_undo_record_cancel_prepared(&receipt);
}

UT_TEST(logical_tid_cannot_authorize_another_tuple_address)
{
	PGAlignedBlock image;
	ClusterUndoRecordPrepareReceipt receipt;
	ClusterCtrcTargetV1 pending;
	int leg;

	heap_receipt_fixture(image.data, &receipt, &pending);
	for (leg = 0; leg < 4; leg++)
		UT_ASSERT_EQ(heap_receipt_test_tuple_address(image.data, leg), leg == 0);
	cluster_undo_record_cancel_prepared(&receipt);
}

UT_TEST(final_itl_predecessor_is_captured_from_current_page)
{
	PGAlignedBlock image;
	ClusterUndoRecordPrepareReceipt receipt;
	ClusterCtrcTargetV1 before, final_target;

	heap_receipt_fixture(image.data, &receipt, &before);
	heap_receipt_cleanout(image.data, &before);
	UT_ASSERT(heap_receipt_test_final(&receipt, &final_target));
	UT_ASSERT_EQ(final_target.predecessor_page_lsn, PageGetLSN(image.data));
	UT_ASSERT_EQ(final_target.predecessor_page_scn, ((PageHeader)image.data)->pd_block_scn);
	UT_ASSERT_EQ(memcmp(&receipt.ctrc_pending_targets[0], &before, sizeof(before)), 0);
	cluster_undo_record_cancel_prepared(&receipt);
}

UT_TEST(final_plan_drift_is_rejected_even_when_intent_is_compatible)
{
	PGAlignedBlock image;
	ClusterUndoRecordPrepareReceipt receipt;
	ClusterCtrcTargetV1 before, after;
	HeapTupleHeader tuple;

	heap_receipt_fixture(image.data, &receipt, &before);
	UT_ASSERT(heap_receipt_test_plan_capture(&receipt));
	UT_ASSERT(heap_receipt_test_plan_recheck(&receipt));
	heap_receipt_cleanout(image.data, &before);
	UT_ASSERT_EQ(heap_receipt_test_authority_mismatch(), 0);
	UT_ASSERT(heap_receipt_test_capture(image.data, false, receipt.record_type, &after));
	UT_ASSERT(cluster_undo_record_ctrc_pending_matches(&receipt, 0, &after));
	UT_ASSERT(!heap_receipt_test_plan_recheck(&receipt));
	UT_ASSERT_EQ(receipt_apply_calls, 0);
	tuple = (HeapTupleHeader)PageGetItem(image.data, PageGetItemId(image.data, FirstOffsetNumber));
	tuple->t_infomask ^= HEAP_XMAX_INVALID;
	UT_ASSERT(heap_receipt_test_authority_mismatch() != 0);
	cluster_undo_record_cancel_prepared(&receipt);
}

UT_TEST(own_lock_handoff_gets_fresh_data_receipt_and_full_predecessor)
{
	PGAlignedBlock image, before;
	ClusterUndoRecordPrepareReceipt receipt;
	ClusterCtrcTargetV1 pending, final_target;
	ClusterItlSlotData prior;
	ClusterItlSlotData *slot;
	uint8 digest[32];

	heap_receipt_fixture(image.data, &receipt, &pending);
	slot = &ClusterPageGetItlSlots(image.data)[0];
	slot->xid = 700;
	slot->flags = ITL_FLAG_LOCK_ONLY_ACTIVE;
	slot->wrap = 12;
	slot->write_scn = 90;
	slot->undo_segment_head = uba_encode(1, 7, 0, 0);
	prior = *slot;
	memcpy(before.data, image.data, BLCKSZ);
	UT_ASSERT(heap_receipt_test_plan_capture(&receipt));
	UT_ASSERT(heap_receipt_test_plan_recheck(&receipt));
	UT_ASSERT(heap_receipt_test_final(&receipt, &final_target));
	UT_ASSERT_EQ(final_target.itl_class, 1);
	UT_ASSERT_EQ(final_target.itl_slot_wrap, 13);
	UT_ASSERT_EQ(receipt.ctrc_reuse_mask, 0);
	UT_ASSERT_EQ(receipt_prepare_calls, 1);
	UT_ASSERT_EQ(receipt_apply_calls, 0);
	UT_ASSERT_EQ(memcmp(&receipt.itl_history[0].prior, &prior, sizeof(prior)), 0);
	UT_ASSERT_EQ(receipt.itl_history[0].after_kind, ITL_FLAG_ACTIVE);
	UT_ASSERT(cluster_ctrc_sha256_exact(&prior, sizeof(prior), digest));
	UT_ASSERT_EQ(memcmp(digest, final_target.planned_predecessor_sha256, sizeof(digest)), 0);
	UT_ASSERT(memcmp(final_target.planned_predecessor_sha256, final_target.planned_successor_sha256,
					 sizeof(digest))
			  != 0);
	UT_ASSERT_EQ(memcmp(image.data, before.data, BLCKSZ), 0);
	slot->wrap++;
	UT_ASSERT(!heap_receipt_test_plan_recheck(&receipt));
	cluster_undo_record_cancel_prepared(&receipt);
}

UT_TEST(reuse_applied_and_identity_drift_are_not_page_version_refreshes)
{
	PGAlignedBlock image;
	ClusterUndoRecordPrepareReceipt receipt;
	ClusterCtrcTargetV1 before, after;

	heap_receipt_fixture(image.data, &receipt, &before);
	heap_receipt_cleanout(image.data, &before);
	UT_ASSERT(heap_receipt_test_capture(image.data, false, receipt.record_type, &after));
	after.publication_own_generation--;
	UT_ASSERT(!cluster_undo_record_ctrc_pending_matches(&receipt, 0, &after));
	after.publication_own_generation++;
	receipt.ctrc_reuse_mask = 1;
	UT_ASSERT(cluster_undo_record_receipt_sync(&receipt));
	UT_ASSERT(!cluster_undo_record_ctrc_pending_matches(&receipt, 0, &after));
	receipt.ctrc_reuse_mask = 0;
	receipt.ctrc_applied_mask = 1;
	UT_ASSERT(cluster_undo_record_receipt_sync(&receipt));
	UT_ASSERT(!cluster_undo_record_ctrc_pending_matches(&receipt, 0, &after));
	UT_ASSERT_EQ(cluster_undo_record_requalify_for_retry(&receipt, 64, true),
				 CLUSTER_UNDO_RECORD_PREPARE_REFUSED);
	UT_ASSERT_EQ(receipt_cancel_calls, 0);
	cluster_undo_record_cancel_prepared(&receipt);
}

UT_TEST(cancel_evidence_belongs_only_to_the_exact_retry)
{
	ClusterUndoRecordPrepareReceipt receipt;
	bool exact_ready = true;
	bool targets_invalidated = true;
	uint64 sequence;

	receipt_fixture_ready(UNDO_RECORD_UPDATE, &receipt);
	sequence = receipt.reservation_sequence;
	receipt_clock_us = 101;
	UT_ASSERT_EQ(cluster_undo_record_requalify_for_retry(&receipt, 64, true),
				 CLUSTER_UNDO_RECORD_PREPARE_REFUSED);
	UT_ASSERT(cluster_undo_record_retry_evidence(sequence, &exact_ready, &targets_invalidated));
	UT_ASSERT(exact_ready && targets_invalidated);
	UT_ASSERT(
		!cluster_undo_record_retry_evidence(sequence + 1, &exact_ready, &targets_invalidated));
	UT_ASSERT(!exact_ready && !targets_invalidated);
	UT_ASSERT(!cluster_undo_record_retry_evidence(sequence, NULL, &targets_invalidated));
	/* Even a new refusal before cancellation must hide the previous evidence. */
	UT_ASSERT_EQ(cluster_undo_record_requalify_for_retry(NULL, 64, true),
				 CLUSTER_UNDO_RECORD_PREPARE_REFUSED);
	UT_ASSERT(!cluster_undo_record_retry_evidence(sequence, &exact_ready, &targets_invalidated));
}

UT_TEST(final_error_keeps_the_exact_cancel_snapshot_and_both_page_observations)
{
	PGAlignedBlock image;
	ClusterUndoRecordPrepareReceipt receipt, saved;
	ClusterCtrcTargetV1 before, after;

	heap_receipt_fixture(image.data, &receipt, &before);
	saved = receipt;
	after = before;
	after.publication_own_generation++;
	receipt_clock_us = 101;
	UT_ASSERT_EQ(cluster_undo_record_requalify_for_retry(&receipt, 64, true),
				 CLUSTER_UNDO_RECORD_PREPARE_REFUSED);
	UT_ASSERT_EQ(heap_receipt_test_error_detail(&saved, &after), 0);
	UT_ASSERT(strstr(heap_receipt_error_detail,
					 "PGRAC_REASON=PREPARE_BUDGET_EXHAUSTED_AFTER_EXACT_INVALIDATION")
			  != NULL);
	UT_ASSERT(strstr(heap_receipt_error_detail,
					 "reservation=17 retry_evidence=1 exact_ready=1 targets_invalidated=1")
			  != NULL);
	UT_ASSERT(strstr(heap_receipt_error_detail,
					 "target0_old=1663/5/9001/0/44,origin0,lsn100,scn100,generation17,epoch19")
			  != NULL);
	UT_ASSERT(strstr(heap_receipt_error_detail,
					 "target0_new=1663/5/9001/0/44,origin0,lsn100,scn100,generation18,epoch19")
			  != NULL);
	UT_ASSERT(strstr(heap_receipt_error_detail, "changed=1") != NULL);
	UT_ASSERT_EQ(receipt_cancel_calls, 1);
	UT_ASSERT_EQ(receipt_apply_calls, 0);
}

UT_TEST(reacquired_current_keeps_unpublished_receipt_not_old_dml_plan)
{
	PGAlignedBlock image;
	ClusterUndoRecordPrepareReceipt receipt, saved;
	ClusterCtrcTargetV1 before, after, final_target;

	heap_receipt_fixture(image.data, &receipt, &before);
	UT_ASSERT(heap_receipt_test_plan_capture(&receipt));
	saved = receipt; /* the staged history is part of this exact reservation */
	heap_receipt_cleanout(image.data, &before);
	heap_receipt_test_current_handoff();
	UT_ASSERT(heap_receipt_test_authority_mismatch() != 0);
	UT_ASSERT(!heap_receipt_test_plan_recheck(&receipt));
	UT_ASSERT(heap_receipt_test_capture(image.data, false, receipt.record_type, &after));
	UT_ASSERT_EQ(after.publication_own_generation, before.publication_own_generation + 1);
	UT_ASSERT_EQ(after.publication_acquisition_epoch, before.publication_acquisition_epoch);
	receipt_clock_us = 101;
	UT_ASSERT(cluster_undo_record_prepared_recheck(&receipt, 64));
	UT_ASSERT(cluster_undo_record_ctrc_pending_matches(&receipt, 0, &after));
	UT_ASSERT_EQ(cluster_undo_record_requalify_for_retry(&receipt, 64, false),
				 CLUSTER_UNDO_RECORD_PREPARE_READY);
	UT_ASSERT_EQ(memcmp(&receipt, &saved, sizeof(saved)), 0);
	UT_ASSERT(heap_receipt_test_final(&receipt, &final_target));
	UT_ASSERT_EQ(final_target.publication_own_generation, after.publication_own_generation);
	heap_receipt_test_current_mode(PCM_STATE_S);
	UT_ASSERT(!heap_receipt_test_final(&receipt, &final_target));
	heap_receipt_test_current_mode(PCM_STATE_X);
	UT_ASSERT(heap_receipt_test_plan_capture(&receipt));
	UT_ASSERT(heap_receipt_test_plan_recheck(&receipt));
	UT_ASSERT_EQ(receipt_cancel_calls, 0);
	UT_ASSERT_EQ(receipt_apply_calls, 0);
	cluster_undo_record_cancel_prepared(&receipt);
}

UT_TEST(reacquisition_cannot_cross_membership_or_retained_identity)
{
	PGAlignedBlock image;
	ClusterUndoRecordPrepareReceipt receipt;
	ClusterCtrcTargetV1 before, after;

	heap_receipt_fixture(image.data, &receipt, &before);
	heap_receipt_test_current_handoff();
	UT_ASSERT(heap_receipt_test_capture(image.data, false, receipt.record_type, &after));
	UT_ASSERT(cluster_undo_record_ctrc_pending_matches(&receipt, 0, &after));
	after.publication_acquisition_epoch++;
	UT_ASSERT(!cluster_undo_record_ctrc_pending_matches(&receipt, 0, &after));
	after.publication_acquisition_epoch--;
	after.block_number++;
	UT_ASSERT(!cluster_undo_record_ctrc_pending_matches(&receipt, 0, &after));
	after.block_number--;
	after.publication_own_generation = 0;
	UT_ASSERT(!cluster_undo_record_ctrc_pending_matches(&receipt, 0, &after));
	after.publication_own_generation = before.publication_own_generation + 1;
	receipt.ctrc_reuse_mask = 1;
	UT_ASSERT(cluster_undo_record_receipt_sync(&receipt));
	UT_ASSERT(!cluster_undo_record_ctrc_pending_matches(&receipt, 0, &after));
	receipt.ctrc_reuse_mask = 0;
	receipt.ctrc_applied_mask = 1;
	UT_ASSERT(cluster_undo_record_receipt_sync(&receipt));
	UT_ASSERT(!cluster_undo_record_ctrc_pending_matches(&receipt, 0, &after));
	cluster_undo_record_cancel_prepared(&receipt);
}

UT_TEST(insert_undo_target_matches_real_empty_or_reused_line_pointer)
{
	int variant;

	for (variant = 0; variant < 4; variant++) {
		PGAlignedBlock image, before;
		HeapTupleHeaderData header = { 0 };
		HeapTupleData tuple = { 0 };
		OffsetNumber predicted, actual;

		header.t_hoff = SizeofHeapTupleHeader;
		HeapTupleHeaderSetXmin(&header, 700);
		tuple.t_len = sizeof(header);
		tuple.t_data = &header;
		PageInitHeapPage(image.data, BLCKSZ, 0);
		if (variant != 0) {
			UT_ASSERT_EQ(PageAddItem(image.data, (Item)&header, sizeof(header), InvalidOffsetNumber,
									 false, true),
						 1);
			UT_ASSERT_EQ(PageAddItem(image.data, (Item)&header, sizeof(header), InvalidOffsetNumber,
									 false, true),
						 2);
			if (variant >= 2)
				ItemIdSetUnused(PageGetItemId(image.data, 1));
			if (variant == 2)
				PageSetHasFreeLinePointers(image.data);
		}
		memcpy(before.data, image.data, BLCKSZ);
		predicted = heap_receipt_test_insert_offset(image.data, &tuple);
		UT_ASSERT_EQ(memcmp(before.data, image.data, BLCKSZ), 0);
		actual = PageAddItem(image.data, (Item)&header, sizeof(header), InvalidOffsetNumber, false,
							 true);
		UT_ASSERT_EQ(predicted, actual);
		UT_ASSERT_EQ(actual, variant == 0 || variant == 2 ? 1 : 3);
	}
}

static void
cmx_init_test_pages(PGAlignedBlock pages[2], TransactionId xmax, uint16 infomask)
{
	HeapTupleHeaderData tuple = { 0 };
	int i;

	for (i = 0; i < 2; i++) {
		PageInitHeapPage(pages[i].data, BLCKSZ, 0);
		PageSetLSN(pages[i].data, 100 + i * 10);
		((PageHeader)pages[i].data)->pd_block_scn = 100 + i * 10;
	}
	tuple.t_hoff = SizeofHeapTupleHeader;
	tuple.t_itl_slot_idx = CLUSTER_ITL_SLOT_UNALLOCATED;
	HeapTupleHeaderSetXmin(&tuple, 500);
	HeapTupleHeaderSetXmax(&tuple, xmax);
	tuple.t_infomask = HEAP_XMIN_COMMITTED | infomask;
	ItemPointerSet(&tuple.t_ctid, 44, FirstOffsetNumber);
	UT_ASSERT_EQ(
		PageAddItem(pages[0].data, (Item)&tuple, sizeof(tuple), FirstOffsetNumber, false, true),
		FirstOffsetNumber);
}

UT_TEST(test_current_mx_retry_chain_preserves_deadline_and_restarts)
{
	PGAlignedBlock pages[2];
	HeapCmxRetryObservation obs;
	ClusterConf *saved_conf = ClusterConfShmem;
	bool saved_enabled = cluster_enabled;
	int saved_node_id = cluster_node_id;
	int mode;

	memset(&cmx_test_conf, 0, sizeof(cmx_test_conf));
	cmx_test_conf.node_count = 4;
	ClusterConfShmem = &cmx_test_conf;
	cluster_enabled = true;
	cluster_node_id = 3;
	for (mode = 0; mode < 2; mode++) {
		bool use_authorize = (mode == 1);

		cmx_test_resolve_calls = 0;
		memset(cmx_test_resolve_input_deadlines, 0, sizeof(cmx_test_resolve_input_deadlines));
		cmx_init_test_pages(pages, use_authorize ? (TransactionId)91000 : (TransactionId)4195122,
							use_authorize
								? (HEAP_XMAX_IS_MULTI | HEAP_XMAX_KEYSHR_LOCK | HEAP_XMAX_LOCK_ONLY)
								: (HEAP_XMAX_KEYSHR_LOCK | HEAP_XMAX_LOCK_ONLY));
		UT_ASSERT(heap_receipt_test_cmx_retry_chain(pages[0].data, use_authorize, &obs));
		UT_ASSERT(obs.active_after_decide_1);
		UT_ASSERT(!obs.finished_after_decide_1);
		UT_ASSERT_NE(obs.op_id_1, 0);
		UT_ASSERT_NE(obs.deadline_1, 0);
		UT_ASSERT_EQ(obs.restarts_1, 0);
		UT_ASSERT_EQ(obs.attempt_1, 1);
		UT_ASSERT_EQ(obs.op_id_after_restart, obs.op_id_1);
		UT_ASSERT_EQ(obs.deadline_after_restart, obs.deadline_1);
		UT_ASSERT_EQ(obs.restarts_after_restart, 1);
		UT_ASSERT_EQ(obs.op_id_2, obs.op_id_1);
		UT_ASSERT_EQ(obs.deadline_2, obs.deadline_1);
		UT_ASSERT_EQ(cmx_test_resolve_input_deadlines[1], obs.deadline_1);
		UT_ASSERT_EQ(obs.attempt_2, 2);
		UT_ASSERT(obs.finished_after_finish);
	}
	ClusterConfShmem = saved_conf;
	cluster_enabled = saved_enabled;
	cluster_node_id = saved_node_id;
}

UT_TEST(test_current_mx_prepare_refused_errors_without_restart)
{
	PGAlignedBlock pages[2];
	HeapCmxStampObservation obs;
	ClusterConf *saved_conf = ClusterConfShmem;
	bool saved_enabled = cluster_enabled;
	int saved_node_id = cluster_node_id;
	int pair_mode;
	char *source;

	memset(&cmx_test_conf, 0, sizeof(cmx_test_conf));
	cmx_test_conf.node_count = 4;
	ClusterConfShmem = &cmx_test_conf;
	cluster_enabled = true;
	cluster_node_id = 3;

	for (pair_mode = 0; pair_mode < 2; pair_mode++) {
		bool update_pair = (pair_mode == 1);
		const char *site = update_pair ? "heap_update_primary" : "heap_lock_tuple";

		cmx_init_test_pages(pages, (TransactionId)4195122,
							HEAP_XMAX_KEYSHR_LOCK | HEAP_XMAX_LOCK_ONLY);
		cmx_test_prepare_result = CLUSTER_CTRC_PREPARE_REFUSED;
		cmx_test_bump_pcm_on_prepare = false;
		cmx_test_prepare_calls = 0;
		cmx_test_cancel_calls = 0;
		receipt_trap_error = true;
		receipt_error_level = 0;
		receipt_error_code = 0;
		receipt_error_detail[0] = '\0';
		if (sigsetjmp(receipt_error_jump, 1) == 0) {
			UT_ASSERT(heap_receipt_test_cmx_stamp_prepare(pages[0].data, update_pair, site, true,
														  false, &obs));
			/* PG_TRY inside helper catches errfinish only if PG_exception_stack
			 * is set; errfinish longjmps via receipt_error_jump when trapped. */
		}
		receipt_trap_error = false;
		UT_ASSERT_EQ(cmx_test_prepare_calls, 1);
		UT_ASSERT_EQ(receipt_error_level, ERROR);
		UT_ASSERT_EQ(receipt_error_code, ERRCODE_CLUSTER_CROSS_NODE_WRITE_CONFLICT);
		UT_ASSERT(strstr(receipt_error_detail, "PGRAC_FAMILY=CTRC_RECEIPT") != NULL);
		UT_ASSERT(strstr(receipt_error_detail, "PGRAC_REASON=PREPARE_REFUSED") != NULL);
		UT_ASSERT(strstr(receipt_error_detail, site) != NULL);
		UT_ASSERT(strstr(receipt_error_detail, "prepare_result=0") != NULL);
		UT_ASSERT(strstr(receipt_error_detail, "member_xid=4195122") != NULL);
		UT_ASSERT(strstr(receipt_error_detail, "participant=3") != NULL);

		/* Also verify direct CCMH_STAMP_PREPARE_REFUSED return (no restart) when
		 * raise_on_refused=false. */
		cmx_init_test_pages(pages, (TransactionId)4195122,
							HEAP_XMAX_KEYSHR_LOCK | HEAP_XMAX_LOCK_ONLY);
		UT_ASSERT(heap_receipt_test_cmx_stamp_prepare(pages[0].data, update_pair, site, false, true,
													  &obs));
		UT_ASSERT_EQ(obs.prepare_result, 2); /* CCMH_STAMP_PREPARE_REFUSED */
		UT_ASSERT_EQ(obs.failure_prepare_result, (uint32)CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT_EQ(obs.failure_member_xid, (TransactionId)4195122);
		UT_ASSERT_EQ(obs.failure_participant_node_id, 3);
		UT_ASSERT_EQ(obs.operation_restarts, 0);
	}

	/* Verify all 4 upper-layer call sites wire CCMH_STAMP_PREPARE_REFUSED to
	 * immediate error reporting rather than retry loops. */
	source = read_source_file(HEAPAM_SOURCE_PATH);
	UT_ASSERT(source != NULL);
	UT_ASSERT(strstr(source, "\"heap_delete\"") != NULL);
	UT_ASSERT(strstr(source, "\"heap_update_temp_lock\"") != NULL);
	UT_ASSERT(strstr(source, "\"heap_update_primary\"") != NULL);
	UT_ASSERT(strstr(source, "\"heap_lock_tuple\"") != NULL);
	free(source);

	cmx_test_prepare_result = CLUSTER_CTRC_PREPARE_READY;
	ClusterConfShmem = saved_conf;
	cluster_enabled = saved_enabled;
	cluster_node_id = saved_node_id;
}

UT_TEST(test_current_mx_aba_drift_and_capacity_still_restart)
{
	PGAlignedBlock pages[2];
	HeapCmxStampObservation obs;
	ClusterConf *saved_conf = ClusterConfShmem;
	bool saved_enabled = cluster_enabled;
	int saved_node_id = cluster_node_id;
	int pair_mode;

	memset(&cmx_test_conf, 0, sizeof(cmx_test_conf));
	cmx_test_conf.node_count = 4;
	ClusterConfShmem = &cmx_test_conf;
	cluster_enabled = true;
	cluster_node_id = 3;

	for (pair_mode = 0; pair_mode < 2; pair_mode++) {
		bool update_pair = (pair_mode == 1);

		/* Case A: ABA drift during unlock returns CCMH_STAMP_PREPARE_RETRY,
		 * cancels prepared receipts, and restart preserves deadline + op_id. */
		cmx_init_test_pages(pages, (TransactionId)4195122,
							HEAP_XMAX_KEYSHR_LOCK | HEAP_XMAX_LOCK_ONLY);
		cmx_test_prepare_result = CLUSTER_CTRC_PREPARE_READY;
		cmx_test_bump_pcm_on_prepare = true;
		cmx_test_prepare_calls = 0;
		cmx_test_cancel_calls = 0;
		UT_ASSERT(heap_receipt_test_cmx_stamp_prepare(pages[0].data, update_pair, "aba_test", true,
													  true, &obs));
		UT_ASSERT_EQ(obs.prepare_result, 1); /* CCMH_STAMP_PREPARE_RETRY */
		UT_ASSERT(!obs.caught_refused_error);
		UT_ASSERT(cmx_test_cancel_calls >= 1);
		UT_ASSERT_EQ(obs.operation_restarts, 1);
		UT_ASSERT_EQ(obs.op_id_after_restart, obs.op_id_before_restart);
		UT_ASSERT_EQ(obs.deadline_after_restart, obs.deadline_before_restart);
		UT_ASSERT_NE(obs.deadline_after_restart, 0);

		/* Case B: CLUSTER_CTRC_PREPARE_CAPACITY keeps retry disposition and
		 * preserves deadline + op_id across restart (no immediate ERROR). */
		cmx_init_test_pages(pages, (TransactionId)4195122,
							HEAP_XMAX_KEYSHR_LOCK | HEAP_XMAX_LOCK_ONLY);
		cmx_test_prepare_result = CLUSTER_CTRC_PREPARE_CAPACITY;
		cmx_test_bump_pcm_on_prepare = false;
		cmx_test_prepare_calls = 0;
		cmx_test_cancel_calls = 0;
		UT_ASSERT(heap_receipt_test_cmx_stamp_prepare(pages[0].data, update_pair, "cap_test", true,
													  true, &obs));
		UT_ASSERT_EQ(obs.prepare_result, 1); /* CCMH_STAMP_PREPARE_RETRY */
		UT_ASSERT(!obs.caught_refused_error);
		UT_ASSERT_EQ(obs.operation_restarts, 1);
		UT_ASSERT_EQ(obs.op_id_after_restart, obs.op_id_before_restart);
		UT_ASSERT_EQ(obs.deadline_after_restart, obs.deadline_before_restart);
		UT_ASSERT_NE(obs.deadline_after_restart, 0);
	}

	cmx_test_prepare_result = CLUSTER_CTRC_PREPARE_READY;
	cmx_test_bump_pcm_on_prepare = false;
	ClusterConfShmem = saved_conf;
	cluster_enabled = saved_enabled;
	cluster_node_id = saved_node_id;
}

int
main(void)
{
	UT_PLAN(17);
	UT_RUN(own_lock_handoff_gets_fresh_data_receipt_and_full_predecessor);
	UT_RUN(logical_tid_cannot_authorize_another_tuple_address);
	UT_RUN(insert_undo_target_matches_real_empty_or_reused_line_pointer);
	UT_RUN(cleanout_preserves_exact_unpublished_resource_after_prepare_deadline);
	UT_RUN(final_itl_predecessor_is_captured_from_current_page);
	UT_RUN(final_plan_drift_is_rejected_even_when_intent_is_compatible);
	UT_RUN(reuse_applied_and_identity_drift_are_not_page_version_refreshes);
	UT_RUN(test_ready_identity_mismatch_is_not_hidden_by_lifetime_fix);
	UT_RUN(test_retry_after_apply_refuses_without_canceling_shared_owner);
	UT_RUN(test_retry_requalification_keeps_ready_and_proves_actual_invalidation);
	UT_RUN(cancel_evidence_belongs_only_to_the_exact_retry);
	UT_RUN(final_error_keeps_the_exact_cancel_snapshot_and_both_page_observations);
	UT_RUN(reacquired_current_keeps_unpublished_receipt_not_old_dml_plan);
	UT_RUN(reacquisition_cannot_cross_membership_or_retained_identity);
	UT_RUN(test_current_mx_retry_chain_preserves_deadline_and_restarts);
	UT_RUN(test_current_mx_prepare_refused_errors_without_restart);
	UT_RUN(test_current_mx_aba_drift_and_capacity_still_restart);
	UT_DONE();
	return ut_failed_count != 0;
}

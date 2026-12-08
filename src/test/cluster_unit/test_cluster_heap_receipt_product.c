/*-------------------------------------------------------------------------
 *
 * test_cluster_heap_receipt_product.c
 *    Runtime-boundary adapter for real heap receipt consumers.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_heap_receipt_product.c
 *
 * NOTES
 *    This is a pgrac-original test file. No USE_CLUSTER_UNIT: target capture,
 *    final planning and final recheck are the actual heap implementation.
 *    A single buffer, stable PCM and epoch are runtime fixture boundaries.
 *-------------------------------------------------------------------------
 */
#define USE_PGRAC_CLUSTER 1
#include "../../backend/access/heap/heapam.c"

bool heap_receipt_test_capture(Page page, bool first, uint8 operation, ClusterCtrcTargetV1 *target);
uint32 heap_receipt_test_authority_mismatch(void);
bool heap_receipt_test_final(ClusterUndoRecordPrepareReceipt *receipt, ClusterCtrcTargetV1 *target);
bool heap_receipt_test_plan_capture(ClusterUndoRecordPrepareReceipt *receipt);
bool heap_receipt_test_plan_recheck(ClusterUndoRecordPrepareReceipt *receipt);
int heap_receipt_test_error_detail(const ClusterUndoRecordPrepareReceipt *receipt,
								   const ClusterCtrcTargetV1 *observed);
void heap_receipt_test_current_handoff(void);
void heap_receipt_test_current_mode(uint8 state);
OffsetNumber heap_receipt_test_insert_offset(Page page, HeapTuple tuple);

int NBuffers = 1;
int NLocBuffer = 0;
int wal_level = WAL_LEVEL_REPLICA;
char *BufferBlocks = NULL;
Block *LocalBufferBlockPointers = NULL;
static BufferDescPadded probe_descriptors[2];
BufferDescPadded *BufferDescriptors = probe_descriptors;
bool cluster_recmerge_window_active = false;
bool cluster_recmerge_apply_foreign = false;
uint64 cluster_recmerge_window_scn = 0;
uint64 cluster_recmerge_window_own_lsn = 0;
bool cluster_shared_config = false;
static ClusterPcmOwnSnapshot probe_pcm;
static ClusterPcmOwnSnapshot probe_pcm_second;
static ClusterHeapDmlAuthorityGuard probe_guard;

int
cluster_smgr_which_for(RelFileLocator locator pg_attribute_unused(),
					   BackendId backend pg_attribute_unused())
{
	return 0;
}

BlockNumber
BufferGetBlockNumber(Buffer buffer)
{
	Assert(buffer == 1 || buffer == 2);
	return probe_descriptors[buffer - 1].bufferdesc.tag.blockNum;
}

OffsetNumber
heap_receipt_test_insert_offset(Page page, HeapTuple tuple)
{
	BufferBlocks = page;
	return cluster_heap_insert_undo_offset(1, tuple);
}

void
heap_receipt_test_current_handoff(void)
{
	/* Runtime-boundary fixture: the same pinned descriptor has acquired a
	 * later current ownership, without a membership or logical tag change. */
	probe_pcm.generation++;
}

void
heap_receipt_test_current_mode(uint8 state)
{
	probe_pcm.pcm_state = state;
}

ClusterPcmOwnResult
cluster_bufmgr_pcm_own_snapshot(BufferDesc *buf, ClusterPcmOwnSnapshot *out)
{
	if (out == NULL)
		return CLUSTER_PCM_OWN_CORRUPT;
	if (buf == &probe_descriptors[0].bufferdesc) {
		*out = probe_pcm;
		return CLUSTER_PCM_OWN_OK;
	}
	if (buf == &probe_descriptors[1].bufferdesc) {
		*out = probe_pcm_second;
		return CLUSTER_PCM_OWN_OK;
	}
	return CLUSTER_PCM_OWN_CORRUPT;
}

uint64
cluster_epoch_get_current(void)
{
	return 19;
}

bool
heap_receipt_test_capture(Page page, bool first, uint8 operation, ClusterCtrcTargetV1 *target)
{
	RelationData relation = { 0 };
	FormData_pg_class form = { 0 };
	ClusterHeapDmlAuthorityGuard current;
	HeapTupleData tuple = { 0 };
	ItemId item;

	BufferBlocks = page;
	if (first) {
		memset(probe_descriptors, 0, sizeof(probe_descriptors));
		memset(&probe_pcm, 0, sizeof(probe_pcm));
		probe_pcm.tag.spcOid = 1663;
		probe_pcm.tag.dbOid = 5;
		probe_pcm.tag.relNumber = 9001;
		probe_pcm.tag.forkNum = MAIN_FORKNUM;
		probe_pcm.tag.blockNum = 44;
		probe_pcm.generation = 17;
		/* Installed ordinary current authority has no direct-init sidecar. */
		probe_pcm.resource_x_activation_generation = 0;
		probe_pcm.pcm_state = PCM_STATE_X;
		probe_descriptors[0].bufferdesc.tag = probe_pcm.tag;
	}
	item = PageGetItemId(page, FirstOffsetNumber);
	tuple.t_data = (HeapTupleHeader)PageGetItem(page, item);
	tuple.t_len = ItemIdGetLength(item);
	ItemPointerSet(&tuple.t_self, 44, FirstOffsetNumber);
	if (!cluster_heap_dml_authority_guard_capture(1, &tuple, &current))
		return false;
	if (first)
		probe_guard = current;
	form.relpersistence = RELPERSISTENCE_PERMANENT;
	relation.rd_rel = &form;
	return cluster_heap_ctrc_pending_itl_target(&relation, 1, &current, operation, NULL, target);
}

uint32
heap_receipt_test_authority_mismatch(void)
{
	return cluster_heap_dml_authority_guard_mismatch(1, &probe_guard);
}

bool heap_receipt_test_tuple_address(Page page, int leg);
bool
heap_receipt_test_tuple_address(Page page, int leg)
{
	ClusterHeapDmlAuthorityGuard guard;
	HeapTupleData tuple = { 0 };
	PGAlignedBlock private_image;
	ItemId item = PageGetItemId(page, FirstOffsetNumber);

	BufferBlocks = page;
	tuple.t_data = (HeapTupleHeader)PageGetItem(page, item);
	tuple.t_len = ItemIdGetLength(item);
	ItemPointerSet(&tuple.t_self, 44, FirstOffsetNumber);
	if (leg == 1)
		tuple.t_data = (HeapTupleHeader)((char *)tuple.t_data + 1);
	else if (leg == 2)
		tuple.t_len--;
	else if (leg == 3) {
		memcpy(private_image.data, tuple.t_data, tuple.t_len);
		tuple.t_data = (HeapTupleHeader)private_image.data;
	}
	return cluster_heap_dml_authority_guard_capture(1, &tuple, &guard);
}

static ClusterHeapPreparedUndoTargetPlan probe_plan;

bool
heap_receipt_test_final(ClusterUndoRecordPrepareReceipt *receipt, ClusterCtrcTargetV1 *target)
{
	UBA uba = InvalidUba_init;

	return cluster_heap_ctrc_final_itl_target(1, 700, false, receipt, 0, 64, 0, 1000, target, &uba);
}

bool
heap_receipt_test_plan_capture(ClusterUndoRecordPrepareReceipt *receipt)
{
	MemSet(&probe_plan, 0, sizeof(probe_plan));
	if (!cluster_heap_dml_authority_guard_capture(1, NULL, &probe_plan.guard)
		|| !cluster_heap_dml_authority_guard_bind_itl_slot(1, 0, &probe_plan.guard)
		|| !cluster_heap_ctrc_final_itl_target(1, 700, false, receipt, 0, 64, 0, 1000,
											   &probe_plan.final_target, &probe_plan.planned_uba))
		return false;
	probe_plan.valid = true;
	probe_plan.buffer = 1;
	probe_plan.xid = 700;
	probe_plan.payload_len = 64;
	probe_plan.write_scn = 1000;
	probe_plan.history.block = 44;
	probe_plan.history.after_kind = ITL_FLAG_ACTIVE;
	probe_plan.history.after_write_scn = 1000;
	probe_plan.history.prior = probe_plan.guard.itl_slot;
	return cluster_undo_record_stage_history(receipt, 0, &probe_plan.history);
}

bool
heap_receipt_test_plan_recheck(ClusterUndoRecordPrepareReceipt *receipt)
{
	RelationData relation = { 0 };
	FormData_pg_class form = { 0 };

	form.relpersistence = RELPERSISTENCE_PERMANENT;
	relation.rd_rel = &form;
	return cluster_heap_itl_prepared_undo_target_recheck(&relation, receipt, &probe_plan);
}

int
heap_receipt_test_error_detail(const ClusterUndoRecordPrepareReceipt *receipt,
							   const ClusterCtrcTargetV1 *observed)
{
	ClusterCtrcTargetV1 targets[CLUSTER_UNDO_RECORD_CTRC_TARGETS] = { { 0 } };

	targets[0] = *observed;
	return cluster_heap_undo_retry_errdetail(receipt, targets, 1, 0, 1);
}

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

bool heap_receipt_test_cmx_retry_chain(Page pages, bool use_authorize,
									   HeapCmxRetryObservation *obs);

static void
heap_receipt_test_cmx_init_buffers(Page pages)
{
	NBuffers = 2;
	BufferBlocks = pages;
	memset(probe_descriptors, 0, sizeof(probe_descriptors));
	memset(&probe_pcm, 0, sizeof(probe_pcm));
	probe_pcm.tag.spcOid = 1663;
	probe_pcm.tag.dbOid = 5;
	probe_pcm.tag.relNumber = 9001;
	probe_pcm.tag.forkNum = MAIN_FORKNUM;
	probe_pcm.tag.blockNum = 44;
	probe_pcm.generation = 17;
	probe_pcm.pcm_state = PCM_STATE_X;
	probe_descriptors[0].bufferdesc.tag = probe_pcm.tag;

	probe_pcm_second = probe_pcm;
	probe_pcm_second.tag.blockNum = 45;
	probe_pcm_second.generation = 23;
	probe_descriptors[1].bufferdesc.tag = probe_pcm_second.tag;
}

bool
heap_receipt_test_cmx_retry_chain(Page pages, bool use_authorize, HeapCmxRetryObservation *obs)
{
	RelationData relation = { 0 };
	FormData_pg_class form = { 0 };
	HeapTupleData tuple = { 0 };
	ClusterCurrentMxHeapResult heap_result = { 0 };
	ClusterCurrentMxOperationState operation = { 0 };
	ClusterCurrentMxHeapDisposition disp1;
	ClusterCurrentMxHeapDisposition disp2;
	ItemId item;

	memset(obs, 0, sizeof(*obs));
	heap_receipt_test_cmx_init_buffers(pages);
	form.relpersistence = RELPERSISTENCE_PERMANENT;
	relation.rd_rel = &form;
	item = PageGetItemId(pages, FirstOffsetNumber);
	tuple.t_data = (HeapTupleHeader)PageGetItem(pages, item);
	tuple.t_len = ItemIdGetLength(item);
	ItemPointerSet(&tuple.t_self, 44, FirstOffsetNumber);

	if (use_authorize)
		disp1 = cluster_current_mx_authorize(&relation, 1, &tuple, 700, CCM_ACTION_LOCK,
											 LockTupleShare, false, LockWaitBlock, true, false,
											 &heap_result, &operation);
	else
		disp1 = cluster_current_mx_compose_remote_single(1, &tuple, 700, LockTupleShare, false,
														 &heap_result, &operation);

	obs->decided_1 = (disp1 == CCMH_DECIDED && heap_result.result == TM_Ok);
	obs->active_after_decide_1 = operation.active;
	obs->finished_after_decide_1 = operation.finished;
	obs->op_id_1 = operation.operation_id;
	obs->deadline_1 = operation.proof_deadline;
	obs->restarts_1 = operation.restarts;
	obs->attempt_1 = heap_result.attempt_generation;

	cluster_current_mx_operation_restart(&operation);
	obs->op_id_after_restart = operation.operation_id;
	obs->deadline_after_restart = operation.proof_deadline;
	obs->restarts_after_restart = operation.restarts;

	if (use_authorize)
		disp2 = cluster_current_mx_authorize(&relation, 1, &tuple, 700, CCM_ACTION_LOCK,
											 LockTupleShare, false, LockWaitBlock, true, false,
											 &heap_result, &operation);
	else
		disp2 = cluster_current_mx_compose_remote_single(1, &tuple, 700, LockTupleShare, false,
														 &heap_result, &operation);

	obs->decided_2 = (disp2 == CCMH_DECIDED && heap_result.result == TM_Ok);
	obs->op_id_2 = operation.operation_id;
	obs->deadline_2 = operation.proof_deadline;
	obs->attempt_2 = heap_result.attempt_generation;

	cluster_current_mx_operation_finish(&operation);
	obs->finished_after_finish = operation.finished && !operation.active;
	NBuffers = 1;
	return obs->decided_1 && obs->decided_2;
}

typedef struct HeapCmxStampObservation {
	int prepare_result; /* ClusterCurrentMxStampPrepareResult */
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

bool heap_receipt_test_cmx_stamp_prepare(Page pages, bool update_pair, const char *site,
										 bool raise_on_refused, bool do_restart_on_retry,
										 HeapCmxStampObservation *obs);

bool
heap_receipt_test_cmx_stamp_prepare(Page pages, bool update_pair, const char *site,
									bool raise_on_refused, bool do_restart_on_retry,
									HeapCmxStampObservation *obs)
{
	RelationData relation = { 0 };
	FormData_pg_class form = { 0 };
	HeapTupleData tuple = { 0 };
	ClusterCurrentMxHeapResult heap_result = { 0 };
	ClusterCurrentMxOperationState operation = { 0 };
	ClusterCurrentMxStampPlan plan_old = { 0 };
	ClusterCurrentMxStampPlan plan_new = { 0 };
	ClusterCurrentMxStampPrepareFailure failure = { 0 };
	ClusterCurrentMxStampPrepareResult res;
	ClusterCurrentMxHeapDisposition disp;
	TransactionId xmax_old = InvalidTransactionId;
	TransactionId xmax_new = InvalidTransactionId;
	uint16 infomask_old = 0, infomask2_old = 0;
	uint16 infomask_new = 0, infomask2_new = 0;
	ItemId item;

	memset(obs, 0, sizeof(*obs));
	heap_receipt_test_cmx_init_buffers(pages);
	form.relpersistence = RELPERSISTENCE_PERMANENT;
	relation.rd_rel = &form;
	item = PageGetItemId(pages, FirstOffsetNumber);
	tuple.t_data = (HeapTupleHeader)PageGetItem(pages, item);
	tuple.t_len = ItemIdGetLength(item);
	ItemPointerSet(&tuple.t_self, 44, FirstOffsetNumber);

	disp = cluster_current_mx_compose_remote_single(
		1, &tuple, 700, update_pair ? LockTupleNoKeyExclusive : LockTupleShare, update_pair,
		&heap_result, &operation);
	if (disp != CCMH_DECIDED) {
		NBuffers = 1;
		return false;
	}
	obs->op_id_before_restart = operation.operation_id;
	obs->deadline_before_restart = operation.proof_deadline;

	if (update_pair)
		res = cluster_current_mx_stamp_prepare_update_pair(
			&relation, 1, &tuple, 2, &heap_result, 700, LockTupleNoKeyExclusive, NULL, &plan_old,
			&plan_new, &xmax_old, &infomask_old, &infomask2_old, &xmax_new, &infomask_new,
			&infomask2_new, &failure);
	else
		res = cluster_current_mx_stamp_prepare_existing(
			&relation, 1, &tuple, &heap_result, 700, CCMH_STAMP_TEMP_LOCK, LockTupleShare, NULL,
			&plan_old, &xmax_old, &infomask_old, &infomask2_old, &failure);

	obs->prepare_result = (int)res;
	obs->failure_prepare_result = (uint32)failure.prepare_result;
	obs->failure_member_xid = failure.member_xid;
	obs->failure_participant_node_id = failure.participant_node_id;

	if (res == CCMH_STAMP_PREPARE_REFUSED && raise_on_refused) {
		NBuffers = 1;
		cluster_current_mx_stamp_prepare_refused_error(&operation, site, &failure);
	} else if (res == CCMH_STAMP_PREPARE_RETRY && do_restart_on_retry) {
		cluster_current_mx_operation_restart(&operation);
		obs->op_id_after_restart = operation.operation_id;
		obs->deadline_after_restart = operation.proof_deadline;
	}

	obs->operation_finished = operation.finished;
	obs->operation_restarts = operation.restarts;
	cluster_current_mx_stamp_cancel(&plan_old);
	cluster_current_mx_stamp_cancel(&plan_new);
	cluster_current_mx_operation_finish(&operation);
	NBuffers = 1;
	return true;
}

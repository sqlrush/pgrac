/*-------------------------------------------------------------------------
 * cluster_side_online_plan.c
 *    RF-SIDE immutable online operation plan implementation.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#ifdef USE_PGRAC_CLUSTER

#include "access/clog.h"
#include "access/commit_ts.h"
#include "access/multixact.h"
#include "access/slru.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "catalog/pg_control.h"
#include "catalog/pg_tablespace_d.h"
#include "catalog/storage_xlog.h"
#include "storage/standbydefs.h"
#include "storage/checksum.h"
#include "cluster/cluster_side_online_plan.h"
#include "cluster/cluster_native_startup.h"
#include "cluster/cluster_xid_stripe.h"
#include "cluster/cluster_xid_stripe_xlog.h"
#include "cluster/storage/cluster_undo_alloc.h"
#include "cluster/storage/cluster_undo_xlog.h"

#ifdef RF_SIDE_ONLINE_TESTING
#include <stdlib.h>
#define side_alloc0(bytes_) calloc(1, (bytes_))
#define side_realloc(ptr_, bytes_) realloc((ptr_), (bytes_))
#define side_free(ptr_) free((ptr_))
#else
#define side_alloc0(bytes_) palloc0(bytes_)
#define side_realloc(ptr_, bytes_) repalloc((ptr_), (bytes_))
#define side_free(ptr_) pfree(ptr_)
#endif

#define RF_SIDE_ONLINE_PLAN_MAGIC UINT32_C(0x53495031)

struct RfSideOnlinePlanV1 {
	uint32 magic;
	bool sealed;
	bool failed;
	RfSidePlanPurposeV1 purpose;
	uint64 system_identifier;
	uint64 database_incarnation;
	uint8 storage_uuid[16];
	Size memory_budget;
	Size memory_used;
	uint32 participant_count;
	RfContributorStreamCutV1 *physical_cuts;
	XLogRecPtr *redo_starts;
	XLogRecPtr *last_record_end;
	bool *participant_seen;
	RfSideOnlineOperationV1 *operations;
	uint32 operation_count;
	uint32 operation_capacity;
	uint8 *owned_payload;
	uint32 owned_payload_bytes;
	uint32 owned_payload_capacity;
	ClusterSpaceIdentityKey *space_targets;
	uint32 space_target_count;
};

static bool
side_bytes_nonzero(const uint8 *bytes, Size length)
{
	uint8 seen = 0;
	Size i;

	for (i = 0; i < length; i++)
		seen |= bytes[i];
	return seen != 0;
}

/* Native offsets retain the page containing the ID immediately before the
 * horizon; members retain the segment containing the new member offset. */
bool
rf_side_online_plan_multixact_page_retired_v1(const RfSideOnlinePlanV1 *plan, uint32 origin_thread,
											  XLogRecPtr source_lsn, XLogRecPtr source_end_lsn,
											  bool members, uint32 page)
{
	uint32 per_page
		= members ? CLUSTER_NATIVE_MX_MEMBERS_PER_PAGE : CLUSTER_NATIVE_MX_OFFSETS_PER_PAGE;
	uint32 source_index = UINT32_MAX;
	uint32 segment = page / SLRU_PAGES_PER_SEGMENT;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| page > UINT32_MAX / per_page || source_lsn == InvalidXLogRecPtr
		|| source_end_lsn <= source_lsn || origin_thread > UINT16_MAX
		|| rf_side_online_plan_origin_operation_count_v1(plan, (uint16)origin_thread) == UINT32_MAX)
		return false;
	for (uint32 i = 0; i < plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *entry = &plan->operations[i];
		const ClusterSideProjectionOperationV1 *op = &entry->projection;
		uint32 first, last;

		if (entry->identity.record.origin_thread != origin_thread
			|| entry->identity.record.read_rec_ptr != source_lsn
			|| entry->identity.record.end_rec_ptr != source_end_lsn
			|| entry->kind != RF_SIDE_ONLINE_OPERATION_PROJECTION
			|| op->kind != CLUSTER_SIDE_PROJECTION_MULTIXACT
			|| op->action != CLUSTER_SIDE_PROJECTION_ACTION_CREATE)
			continue;
		first = members ? op->member_offset : op->multixact_id;
		last = members ? op->member_offset + op->member_count - 1 : op->multixact_id + 1;
		if (!members && last < FirstMultiXactId)
			last = FirstMultiXactId;
		if (page != first / per_page && page != last / per_page)
			return false;
		source_index = i;
		break;
	}
	if (source_index == UINT32_MAX)
		return false;
	for (uint32 i = source_index + 1; i < plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *entry = &plan->operations[i];
		const ClusterSideProjectionOperationV1 *op = &entry->projection;
		uint32 first, last;

		if (entry->identity.record.origin_thread != origin_thread
			|| entry->kind != RF_SIDE_ONLINE_OPERATION_PROJECTION
			|| op->kind != CLUSTER_SIDE_PROJECTION_MULTIXACT
			|| op->action != CLUSTER_SIDE_PROJECTION_ACTION_TRUNCATE)
			continue;
		if (members) {
			first = op->truncate_start_member;
			last = op->truncate_end_member;
		} else {
			if (op->truncate_start_multixact == op->truncate_end_multixact
				|| (int32)(op->truncate_end_multixact - op->truncate_start_multixact) < 0)
				continue;
			first = op->truncate_start_multixact == FirstMultiXactId
						? MaxMultiXactId
						: op->truncate_start_multixact - 1;
			last = op->truncate_end_multixact == FirstMultiXactId ? MaxMultiXactId
																  : op->truncate_end_multixact - 1;
		}
		first /= per_page * SLRU_PAGES_PER_SEGMENT;
		last /= per_page * SLRU_PAGES_PER_SEGMENT;
		if (first < last ? segment >= first && segment < last
						 : first > last && (segment >= first || segment < last))
			return true;
	}
	return false;
}

static bool
side_plan_reserve(RfSideOnlinePlanV1 *plan, Size bytes)
{
	if (plan->memory_used > plan->memory_budget - Min(plan->memory_budget, bytes))
		return false;
	plan->memory_used += bytes;
	return true;
}

static RfPageProofDetailV1
side_record_identity_validate(RfSideOnlinePlanV1 *plan, const RfDetachedRecordPlanV1 *record_plan,
							  const RfPageOnlineRecordIdentityV1 *identity)
{
	const RfContributorStreamCutV1 *cut;
	const RfPageReplayRecordIdentityV1 *record;
	const XLogReaderState *reader;
	const DecodedXLogRecord *decoded;

	if (record_plan == NULL || !record_plan->preflight_complete
		|| record_plan->source_record == NULL || record_plan->source_record->record == NULL
		|| identity == NULL)
		return RF_PAGE_PROOF_DETAIL_SOURCE_GAP;
	reader = record_plan->source_record;
	decoded = reader->record;
	record = &identity->record;
	if (identity->reserved_zero != 0 || record->reserved_zero != 0 || record->reserved_zero2 != 0
		|| identity->participant_index >= plan->participant_count
		|| record->system_identifier != plan->system_identifier
		|| memcmp(record->storage_uuid, plan->storage_uuid, 16) != 0 || record->origin_thread == 0
		|| record->timeline_id == 0 || record->read_rec_ptr == InvalidXLogRecPtr
		|| record->end_rec_ptr <= record->read_rec_ptr
		|| reader->system_identifier != record->system_identifier
		|| reader->ReadRecPtr != record->read_rec_ptr || reader->EndRecPtr != record->end_rec_ptr
		|| decoded->lsn != record->read_rec_ptr || decoded->next_lsn != record->end_rec_ptr
		|| (uint32)decoded->header.xl_crc != record->record_crc
		|| decoded->header.xl_rmid != record->rmid || decoded->header.xl_info != record->info)
		return RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
	cut = &plan->physical_cuts[identity->participant_index];
	if (record->origin_thread != cut->failed_thread || record->timeline_id != cut->timeline_id
		|| (cut->flags & RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY) != 0
		|| record->read_rec_ptr < cut->scan_begin_inclusive
		|| record->end_rec_ptr > cut->scan_end_exclusive
		|| (record->read_rec_ptr < plan->redo_starts[identity->participant_index]
			&& record->end_rec_ptr > plan->redo_starts[identity->participant_index])
		|| (plan->participant_seen[identity->participant_index]
			&& record->read_rec_ptr < plan->last_record_end[identity->participant_index]))
		return RF_PAGE_PROOF_DETAIL_SOURCE_GAP;
	return RF_PAGE_PROOF_DETAIL_OK;
}

static bool
side_ensure_operation_capacity(RfSideOnlinePlanV1 *plan)
{
	RfSideOnlineOperationV1 *operations;
	uint32 capacity;
	Size delta;

	if (plan->operation_count < plan->operation_capacity)
		return true;
	capacity = plan->operation_capacity == 0 ? 16 : plan->operation_capacity * 2;
	if (capacity < plan->operation_capacity)
		return false;
	delta = (Size)(capacity - plan->operation_capacity) * sizeof(*operations);
	if (!side_plan_reserve(plan, delta))
		return false;
	if (plan->operations == NULL)
		operations = (RfSideOnlineOperationV1 *)side_alloc0((Size)capacity * sizeof(*operations));
	else {
		operations = (RfSideOnlineOperationV1 *)side_realloc(plan->operations,
															 (Size)capacity * sizeof(*operations));
		if (operations != NULL)
			memset(operations + plan->operation_capacity, 0, delta);
	}
	if (operations == NULL) {
		plan->memory_used -= delta;
		return false;
	}
	plan->operations = operations;
	plan->operation_capacity = capacity;
	return true;
}

static bool
side_ensure_payload_capacity(RfSideOnlinePlanV1 *plan, uint32 additional)
{
	uint8 *payload;
	uint32 needed;
	uint32 capacity;
	Size delta;

	if (additional == 0)
		return true;
	if (additional > UINT32_MAX - plan->owned_payload_bytes)
		return false;
	needed = plan->owned_payload_bytes + additional;
	if (needed <= plan->owned_payload_capacity)
		return true;
	capacity = plan->owned_payload_capacity == 0 ? BLCKSZ : plan->owned_payload_capacity;
	while (capacity < needed) {
		if (capacity > UINT32_MAX / 2) {
			capacity = needed;
			break;
		}
		capacity *= 2;
	}
	delta = (Size)capacity - plan->owned_payload_capacity;
	if (!side_plan_reserve(plan, delta))
		return false;
	if (plan->owned_payload == NULL)
		payload = (uint8 *)side_alloc0(capacity);
	else
		payload = (uint8 *)side_realloc(plan->owned_payload, capacity);
	if (payload == NULL) {
		plan->memory_used -= delta;
		return false;
	}
	plan->owned_payload = payload;
	plan->owned_payload_capacity = capacity;
	return true;
}

static bool
side_space_key_matches_plan(const RfSideOnlinePlanV1 *plan, const ClusterSpaceIdentityKey *key)
{
	return key->system_identifier == plan->system_identifier
		   && memcmp(key->storage_uuid, plan->storage_uuid, 16) == 0
		   && (plan->database_incarnation == 0
			   || key->database_incarnation == plan->database_incarnation);
}

static bool
side_space_decode(const RfSideOnlinePlanV1 *plan, const RfDetachedRecordPlanV1 *record_plan,
				  RfSideOnlineOperationV1 *candidate)
{
	XLogReaderState *record = record_plan->source_record;
	uint8 info = record_plan->route.normalized_info;
	ClusterSpaceIdentityKey key;

	if (XLogRecHasAnyBlockRefs(record))
		return false;
	if (info == XLOG_SMGR_SPACE_IDENTITY) {
		ClusterSpaceStructureChange change;

		if (!cluster_space_structure_wal_decode(XLogRecGetData(record), XLogRecGetDataLen(record),
												&change)
			|| change.identity.action == CLUSTER_SPACE_WAL_TOMBSTONE)
			return false;
		key = change.identity.result.key;
	} else if (info == XLOG_SMGR_SPACE_RESERVATION) {
		ClusterSpaceReservationChange change;

		if (!cluster_space_reservation_wal_decode(XLogRecGetData(record), XLogRecGetDataLen(record),
												  &change)
			|| change.action != CLUSTER_SPACE_RESERVATION_ADVANCE)
			return false;
		key = change.result.identity.key;
	} else
		return false;
	if (!side_space_key_matches_plan(plan, &key))
		return false;
	candidate->kind = RF_SIDE_ONLINE_OPERATION_SPACE;
	candidate->space_key = key;
	candidate->owned_payload_length = XLogRecGetDataLen(record);
	return true;
}

static uint32
side_operation_space_count(const RfSideOnlineOperationV1 *op)
{
	return op->kind == RF_SIDE_ONLINE_OPERATION_SPACE  ? 1
		   : op->kind == RF_SIDE_ONLINE_OPERATION_XACT ? op->xact.space_drop_count
													   : 0;
}

static uint32
side_operation_replay_space_count(const RfSideOnlineOperationV1 *op)
{
	return op->history_only ? 0 : side_operation_space_count(op);
}

/* A COMMIT can own several different locators. Each still points to this
 * original record, never to a synthetic standalone structural operation. */
static bool
side_operation_space_input(const RfSideOnlinePlanV1 *plan, const RfSideOnlineOperationV1 *op,
						   uint32 item, ClusterSpaceIdentityKey *key,
						   ClusterSpaceRecoveryInput *input)
{
	ClusterSpaceRecoveryInput candidate;
	ClusterSpaceIdentityKey identity;

	if (item >= side_operation_space_count(op)
		|| op->owned_payload_offset > plan->owned_payload_bytes
		|| op->owned_payload_length > plan->owned_payload_bytes - op->owned_payload_offset)
		return false;
	candidate = (ClusterSpaceRecoveryInput){ plan->owned_payload + op->owned_payload_offset,
											 op->owned_payload_length };
	if (op->kind == RF_SIDE_ONLINE_OPERATION_XACT) {
		ClusterSpaceStructureChange drop;

		if (op->owned_payload_length != op->xact.completion_payload_length
			|| (plan->purpose == RF_SIDE_PLAN_PI_CONTRIBUTIONS
				? !rf_side_xact_inspection_preflight_v1(&op->xact)
				: !rf_side_xact_structural_preflight_v1(&op->xact)))
			return false;
		candidate.data = (const uint8 *)candidate.data + op->xact.space_drop_offset
						 + (Size)item * CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
		candidate.length = CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
		if (!cluster_space_structure_wal_decode(candidate.data, candidate.length, &drop)
			|| drop.identity.action != CLUSTER_SPACE_WAL_TOMBSTONE)
			return false;
		identity = drop.identity.result.key;
	} else
		identity = op->space_key;
	if (!side_space_key_matches_plan(plan, &identity))
		return false;
	*key = identity;
	*input = candidate;
	return true;
}

static bool
side_projection_decode(const RfDetachedRecordPlanV1 *record_plan,
					   RfSideOnlineOperationV1 *candidate, uint32 *payload_offset,
					   uint32 *payload_length)
{
	const XLogReaderState *record = record_plan->source_record;
	const char *data = XLogRecGetData(record);
	uint32 data_length = XLogRecGetDataLen(record);
	uint8 info = record_plan->route.normalized_info;
	ClusterSideProjectionOperationV1 *projection = &candidate->projection;

	*payload_offset = 0;
	*payload_length = 0;
	projection->normalized_info = info;
	projection->page_number = -1;
	if (record_plan->route.rmid == RM_CLOG_ID) {
		projection->kind = CLUSTER_SIDE_PROJECTION_CLOG;
		if (info == CLOG_ZEROPAGE) {
			if (data_length != sizeof(int))
				return false;
			memcpy(&projection->page_number, data, sizeof(int));
			projection->action = CLUSTER_SIDE_PROJECTION_ACTION_ZERO_PAGE;
			return projection->page_number >= 0;
		}
		if (info == CLOG_TRUNCATE) {
			xl_clog_truncate trunc;

			if (data_length != sizeof(trunc))
				return false;
			memcpy(&trunc, data, sizeof(trunc));
			projection->action = CLUSTER_SIDE_PROJECTION_ACTION_TRUNCATE;
			projection->page_number = trunc.pageno;
			projection->oldest_xid = trunc.oldestXact;
			projection->oldest_database = trunc.oldestXactDb;
			return trunc.pageno >= 0 && TransactionIdIsNormal(trunc.oldestXact)
				   && OidIsValid(trunc.oldestXactDb);
		}
		return false;
	}
	if (record_plan->route.rmid == RM_COMMIT_TS_ID) {
		projection->kind = CLUSTER_SIDE_PROJECTION_COMMIT_TS;
		if (info == COMMIT_TS_ZEROPAGE) {
			if (data_length != sizeof(int))
				return false;
			memcpy(&projection->page_number, data, sizeof(int));
			projection->action = CLUSTER_SIDE_PROJECTION_ACTION_ZERO_PAGE;
			return projection->page_number >= 0;
		}
		if (info == COMMIT_TS_TRUNCATE) {
			xl_commit_ts_truncate trunc;

			if (data_length != SizeOfCommitTsTruncate)
				return false;
			memset(&trunc, 0, sizeof(trunc));
			memcpy(&trunc, data, SizeOfCommitTsTruncate);
			projection->action = CLUSTER_SIDE_PROJECTION_ACTION_TRUNCATE;
			projection->page_number = trunc.pageno;
			projection->oldest_xid = trunc.oldestXid;
			return trunc.pageno >= 0 && TransactionIdIsNormal(trunc.oldestXid);
		}
		return false;
	}
	if (record_plan->route.rmid == RM_MULTIXACT_ID) {
		projection->kind = CLUSTER_SIDE_PROJECTION_MULTIXACT;
		if (info == XLOG_MULTIXACT_ZERO_OFF_PAGE || info == XLOG_MULTIXACT_ZERO_MEM_PAGE) {
			if (data_length != sizeof(int))
				return false;
			memcpy(&projection->page_number, data, sizeof(int));
			projection->action = CLUSTER_SIDE_PROJECTION_ACTION_ZERO_PAGE;
			return projection->page_number >= 0;
		}
		if (info == XLOG_MULTIXACT_CREATE_ID) {
			xl_multixact_create header;
			Size expected;
			int i;

			if (data_length < SizeOfMultiXactCreate)
				return false;
			memset(&header, 0, sizeof(header));
			memcpy(&header, data, SizeOfMultiXactCreate);
			if (header.nmembers <= 0 || header.nmembers > 256 || !MultiXactIdIsValid(header.mid)
				|| header.moff == 0)
				return false;
			expected = SizeOfMultiXactCreate + (Size)header.nmembers * sizeof(MultiXactMember);
			if (expected != data_length)
				return false;
			for (i = 0; i < header.nmembers; i++) {
				MultiXactMember member;

				memcpy(&member, data + SizeOfMultiXactCreate + (Size)i * sizeof(member),
					   sizeof(member));
				if (!TransactionIdIsNormal(member.xid) || member.status < MultiXactStatusForKeyShare
					|| member.status > MaxMultiXactStatus)
					return false;
			}
			projection->action = CLUSTER_SIDE_PROJECTION_ACTION_CREATE;
			projection->multixact_id = header.mid;
			projection->member_offset = header.moff;
			projection->member_count = (uint32)header.nmembers;
			*payload_offset = SizeOfMultiXactCreate;
			*payload_length = data_length - SizeOfMultiXactCreate;
			return true;
		}
		if (info == XLOG_MULTIXACT_TRUNCATE_ID) {
			xl_multixact_truncate trunc;

			if (data_length != SizeOfMultiXactTruncate)
				return false;
			memcpy(&trunc, data, sizeof(trunc));
			projection->action = CLUSTER_SIDE_PROJECTION_ACTION_TRUNCATE;
			projection->oldest_database = trunc.oldestMultiDB;
			projection->truncate_start_multixact = trunc.startTruncOff;
			projection->truncate_end_multixact = trunc.endTruncOff;
			projection->truncate_start_member = trunc.startTruncMemb;
			projection->truncate_end_member = trunc.endTruncMemb;
			return OidIsValid(trunc.oldestMultiDB) && MultiXactIdIsValid(trunc.startTruncOff)
				   && MultiXactIdIsValid(trunc.endTruncOff);
		}
	}
	return false;
}

static bool
side_plan_commit_prepared_dependencies_closed(const RfSideOnlinePlanV1 *plan, uint32 terminal_index)
{
	const RfSideOnlineOperationV1 *terminal = &plan->operations[terminal_index];
	RfSideXactCommitPreparedRequirementsV1 requirements;
	uint16 i;

	if (rf_side_xact_commit_prepared_requirements_v1(&terminal->xact, &requirements)
		!= RF_SIDE_XACT_APPLY_OK)
		return false;
	for (i = 0; i < requirements.count; i++) {
		const RfSideXactTTCommitRequirementV1 *required = &requirements.bindings[i];
		uint32 matches = 0;
		uint32 j;

		if (!required->requires_apply)
			continue;
		for (j = 0; j < terminal_index; j++) {
			const RfSideOnlineOperationV1 *candidate = &plan->operations[j];
			const ClusterUndoDecoded *undo = &candidate->undo;

			if (candidate->kind == RF_SIDE_ONLINE_OPERATION_UNDO
				&& candidate->identity.participant_index == terminal->identity.participant_index
				&& undo->kind == CLUSTER_UNDO_KIND_TT_COMMIT && undo->instance == required->instance
				&& undo->segment_id == required->segment_id
				&& undo->slot_offset == required->slot_offset && undo->wrap == required->wrap
				&& undo->xid == required->xid && undo->commit_scn == required->commit_scn)
				matches++;
		}
		if (matches != 1)
			return false;
	}
	return true;
}

static bool
side_plan_abort_prepared_dependencies_closed(const RfSideOnlinePlanV1 *plan, uint32 terminal_index)
{
	const RfSideOnlineOperationV1 *terminal = &plan->operations[terminal_index];
	RfSideXactAbortPreparedRequirementsV1 requirements;
	uint16 i;

	if (rf_side_xact_abort_prepared_requirements_v1(&terminal->xact, &requirements)
		!= RF_SIDE_XACT_APPLY_OK)
		return false;
	for (i = 0; i < requirements.count; i++) {
		const RfSideXactTTAbortRequirementV1 *required = &requirements.bindings[i];
		uint32 matches = 0;
		uint32 j;

		if (!required->requires_apply)
			continue;
		for (j = 0; j < terminal_index; j++) {
			const RfSideOnlineOperationV1 *candidate = &plan->operations[j];
			const ClusterUndoDecoded *undo = &candidate->undo;
			if (candidate->kind != RF_SIDE_ONLINE_OPERATION_UNDO
				|| candidate->identity.participant_index != terminal->identity.participant_index)
				continue;
			if (undo->kind == CLUSTER_UNDO_KIND_TT_ABORT && undo->instance == required->instance
				&& undo->segment_id == required->segment_id
				&& undo->slot_offset == required->slot_offset && undo->wrap == required->wrap
				&& undo->xid == required->xid)
				matches++;
		}
		if (matches != 1)
			return false;
	}
	return true;
}

RfPageProofDetailV1
rf_side_online_plan_create_v1(const RfSideOnlinePlanRequestV1 *request,
							  RfSideOnlinePlanV1 **out_plan)
{
	RfSideOnlinePlanV1 *plan;
	Size budget;
	Size arrays_size;
	uint32 i;

	if (out_plan == NULL)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	*out_plan = NULL;
	if (request == NULL || request->system_identifier == 0
		|| (request->purpose != RF_SIDE_PLAN_RECOVERY
			&& request->purpose != RF_SIDE_PLAN_PI_CONTRIBUTIONS)
		|| (request->purpose == RF_SIDE_PLAN_PI_CONTRIBUTIONS && request->redo_starts != NULL)
		|| !side_bytes_nonzero(request->storage_uuid, 16) || request->physical_cuts == NULL
		|| request->participant_count == 0
		|| request->participant_count > RF_PAGE_STABLE_MAX_PARTICIPANTS)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	budget = request->memory_budget == 0 ? RF_SIDE_ONLINE_PLAN_MAX_BYTES : request->memory_budget;
	if (budget > RF_SIDE_ONLINE_PLAN_MAX_BYTES || budget < sizeof(*plan))
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	for (i = 0; i < request->participant_count; i++) {
		const RfContributorStreamCutV1 *cut = &request->physical_cuts[i];
		bool empty = (cut->flags & RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY) != 0;

		if (cut->failed_thread == 0 || cut->timeline_id == 0
			|| cut->origin_owner_incarnation == UINT64_MAX
			|| (cut->flags & RF_CONTRIBUTOR_CUT_COMPLETE) == 0
			|| (cut->flags & ~RF_CONTRIBUTOR_CUT_KNOWN_MASK) != 0
			|| (empty && cut->scan_begin_inclusive != cut->scan_end_exclusive)
			|| (!empty && cut->scan_begin_inclusive >= cut->scan_end_exclusive)
			|| (i > 0
				&& (!rf_contributor_cut_precedes_v1(&request->physical_cuts[i - 1], cut)
					|| (request->physical_cuts[i - 1].failed_thread == cut->failed_thread
						&& (cut->origin_owner_incarnation == 0
							|| request->physical_cuts[i - 1].origin_owner_incarnation
								   == cut->origin_owner_incarnation)))))
			return RF_PAGE_PROOF_DETAIL_PARTICIPANT_MISSING;
		if (request->redo_starts != NULL
			&& (request->redo_starts[i] < cut->scan_begin_inclusive
				|| request->redo_starts[i] > cut->scan_end_exclusive))
			return RF_PAGE_PROOF_DETAIL_SOURCE_GAP;
	}
	arrays_size = (Size)request->participant_count
				  * (sizeof(*plan->physical_cuts) + sizeof(*plan->last_record_end)
					 + sizeof(*plan->participant_seen));
	arrays_size += (Size)request->participant_count * sizeof(*plan->redo_starts);
	if (sizeof(*plan) > budget - Min(budget, arrays_size))
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	plan = (RfSideOnlinePlanV1 *)side_alloc0(sizeof(*plan));
	if (plan == NULL)
		return RF_PAGE_PROOF_DETAIL_OOM;
	plan->memory_budget = budget;
	plan->memory_used = sizeof(*plan) + arrays_size;
	plan->physical_cuts = (RfContributorStreamCutV1 *)side_alloc0((Size)request->participant_count
																  * sizeof(*plan->physical_cuts));
	plan->last_record_end = (XLogRecPtr *)side_alloc0((Size)request->participant_count
													  * sizeof(*plan->last_record_end));
	plan->redo_starts
		= (XLogRecPtr *)side_alloc0((Size)request->participant_count * sizeof(*plan->redo_starts));
	plan->participant_seen
		= (bool *)side_alloc0((Size)request->participant_count * sizeof(*plan->participant_seen));
	if (plan->physical_cuts == NULL || plan->last_record_end == NULL
		|| plan->participant_seen == NULL || plan->redo_starts == NULL) {
		rf_side_online_plan_destroy_v1(&plan);
		return RF_PAGE_PROOF_DETAIL_OOM;
	}
	memcpy(plan->physical_cuts, request->physical_cuts,
		   (Size)request->participant_count * sizeof(*plan->physical_cuts));
	for (i = 0; i < request->participant_count; i++)
		plan->redo_starts[i] = request->redo_starts != NULL
								   ? request->redo_starts[i]
								   : request->physical_cuts[i].scan_begin_inclusive;
	plan->magic = RF_SIDE_ONLINE_PLAN_MAGIC;
	plan->purpose = request->purpose;
	plan->system_identifier = request->system_identifier;
	memcpy(plan->storage_uuid, request->storage_uuid, 16);
	plan->participant_count = request->participant_count;
	*out_plan = plan;
	return RF_PAGE_PROOF_DETAIL_OK;
}

/* Standby records have no PCM target, but retain their source obligation.
 * LOCK/RUNNING can be a no-op only in the original owner's proved primary
 * context. INVALIDATIONS still need delivery/reset coverage. Validate the
 * bounded native shape here; never infer either completion from the rmgr. */
static bool
side_native_standby_valid(const uint8 *data, uint32 length, uint8 info)
{
	switch (info) {
	case XLOG_STANDBY_LOCK: {
		int count;
		Size base = offsetof(xl_standby_locks, locks);
		if (length < base)
			return false;
		memcpy(&count, data + offsetof(xl_standby_locks, nlocks), sizeof(count));
		if (count < 0 || (uint64)count * sizeof(xl_standby_lock) != length - base)
			return false;
		for (int i = 0; i < count; i++) {
			xl_standby_lock lock;
			memcpy(&lock, data + base + (Size)i * sizeof(lock), sizeof(lock));
			/* Shared relations legitimately have database OID zero. */
			if (!TransactionIdIsNormal(lock.xid) || !OidIsValid(lock.relOid))
				return false;
		}
		return true;
	}
	case XLOG_RUNNING_XACTS: {
		xl_running_xacts running;
		Size base = offsetof(xl_running_xacts, xids);
		uint64 count;
		if (length < base || data[offsetof(xl_running_xacts, subxid_overflow)] > 1)
			return false;
		memcpy(&running, data, base);
		if (running.xcnt < 0 || running.subxcnt < 0 || (running.xcnt == 0 && running.subxcnt != 0)
			|| !TransactionIdIsNormal(running.nextXid)
			|| !TransactionIdIsNormal(running.oldestRunningXid)
			|| !TransactionIdIsValid(running.latestCompletedXid))
			return false;
		count = (uint64)running.xcnt + (uint64)running.subxcnt;
		if (count * sizeof(TransactionId) != length - base)
			return false;
		for (uint64 i = 0; i < count; i++) {
			TransactionId xid;
			memcpy(&xid, data + base + (Size)i * sizeof(xid), sizeof(xid));
			if (!TransactionIdIsNormal(xid))
				return false;
		}
		/* XID wrap is native; numeric ordering of the snapshot is not a
		 * source-completeness or cross-thread visibility proof. */
		return true;
	}
	case XLOG_INVALIDATIONS: {
		int count;
		if (length < MinSizeOfInvalidations
			|| data[offsetof(xl_invalidations, relcacheInitFileInval)] > 1)
			return false;
		memcpy(&count, data + offsetof(xl_invalidations, nmsgs), sizeof(count));
		return count >= 0
			   && (uint64)count * sizeof(SharedInvalidationMessage)
					  == length - MinSizeOfInvalidations;
	}
	default:
		return false;
	}
}

/* Stripe knowledge belongs to its native owner, not a PCM page. JOIN is
 * emitted by the joining source; RETIRE is emitted by the removal coordinator
 * and can name another slot. Neither shape alone authorizes replay. */
static bool
side_native_stripe_valid(const uint8 *data, uint32 length, uint8 info,
						 const RfPageOnlineRecordIdentityV1 *identity)
{
	if (info == XLOG_CLUSTER_XID_STRIPE_JOIN) {
		xl_cluster_xid_stripe_join join;
		Size fields_end = offsetof(xl_cluster_xid_stripe_join, slot) + sizeof(join.slot);
		if (length != sizeof(join)
			|| side_bytes_nonzero(data + fields_end, sizeof(join) - fields_end))
			return false;
		memcpy(&join, data, sizeof(join));
		return join.activated_floor_full != 0 && join.stride_mode_epoch != 0 && join.slot >= 0
			   && join.slot < CLUSTER_XID_STRIDE
			   && identity->record.origin_thread == (uint16)(join.slot + 1);
	}
	if (info == XLOG_CLUSTER_XID_STRIPE_RETIRE) {
		xl_cluster_xid_stripe_retire retire;
		if (length != sizeof(retire))
			return false;
		memcpy(&retire, data, sizeof(retire));
		return retire.slot >= 0 && retire.slot < CLUSTER_XID_STRIDE;
	}
	return false;
}

/* Native control records retain their exact payload and source identity.
 * They are not PAGE work, but dropping them would lose checkpoint/capacity/
 * OID/recovery/cache obligations. The native control consumer must close them. */
static bool
side_native_control_valid(XLogReaderState *reader, const RfPageOnlineRecordIdentityV1 *identity)
{
	uint32 length = XLogRecGetDataLen(reader);
	const uint8 *data = (const uint8 *)XLogRecGetData(reader);
	uint8 info = XLogRecGetInfo(reader) & ~XLR_INFO_MASK;
	if (XLogRecMaxBlockId(reader) >= 0 || reader->record->has_page_version_edge
		|| (length > 0 && data == NULL) || (XLogRecGetInfo(reader) & XLR_INFO_MASK) != 0)
		return false;
	if (XLogRecGetRmid(reader) == RM_STANDBY_ID)
		return side_native_standby_valid(data, length, info);
	if (XLogRecGetRmid(reader) == RM_CLUSTER_XID_STRIPE_ID)
		return side_native_stripe_valid(data, length, info, identity);
	if (XLogRecGetRmid(reader) != RM_XLOG_ID)
		return false;
	switch (info) {
	case XLOG_CHECKPOINT_SHUTDOWN:
	case XLOG_CHECKPOINT_ONLINE: {
		CheckPoint checkpoint;
		if (length != sizeof(checkpoint) || data[offsetof(CheckPoint, fullPageWrites)] > 1)
			return false;
		memcpy(&checkpoint, data, sizeof(checkpoint));
		return checkpoint.ThisTimeLineID == identity->record.timeline_id
			   && checkpoint.PrevTimeLineID > 0
			   && checkpoint.PrevTimeLineID <= checkpoint.ThisTimeLineID
			   && checkpoint.redo != InvalidXLogRecPtr && checkpoint.redo <= reader->ReadRecPtr
			   && (info != XLOG_CHECKPOINT_SHUTDOWN || checkpoint.redo == reader->ReadRecPtr)
			   && TransactionIdIsNormal(XidFromFullTransactionId(checkpoint.nextXid));
	}
	case XLOG_PARAMETER_CHANGE: {
		xl_parameter_change parameters;
		if (length != sizeof(parameters) || data[offsetof(xl_parameter_change, wal_log_hints)] > 1
			|| data[offsetof(xl_parameter_change, track_commit_timestamp)] > 1)
			return false;
		memcpy(&parameters, data, sizeof(parameters));
		return parameters.MaxConnections > 0 && parameters.max_worker_processes >= 0
			   && parameters.max_wal_senders >= 0 && parameters.max_prepared_xacts >= 0
			   && parameters.max_locks_per_xact > 0 && parameters.wal_level >= WAL_LEVEL_MINIMAL
			   && parameters.wal_level <= WAL_LEVEL_LOGICAL;
	}
	case XLOG_FPW_CHANGE:
		return length == sizeof(bool) && data[0] <= 1;
	case XLOG_NEXTOID:
		/* Preserve native OID wrap semantics; payload is not allocator authority. */
		return length == sizeof(Oid);
	case XLOG_SWITCH:
		return length == 0;
	case XLOG_NOOP:
		return true;
	case XLOG_BACKUP_END: {
		XLogRecPtr start;
		if (length != sizeof(start))
			return false;
		memcpy(&start, data, sizeof(start));
		return start != InvalidXLogRecPtr;
	}
	case XLOG_RESTORE_POINT:
		return length == sizeof(xl_restore_point)
			   && memchr(data + offsetof(xl_restore_point, rp_name), '\0', MAXFNAMELEN) != NULL;
	case XLOG_END_OF_RECOVERY: {
		xl_end_of_recovery end;
		if (length != sizeof(end))
			return false;
		memcpy(&end, data, sizeof(end));
		return end.ThisTimeLineID == identity->record.timeline_id && end.PrevTimeLineID > 0
			   && end.PrevTimeLineID <= end.ThisTimeLineID;
	}
	case XLOG_OVERWRITE_CONTRECORD: {
		xl_overwrite_contrecord overwrite;
		if (length != sizeof(overwrite))
			return false;
		memcpy(&overwrite, data, sizeof(overwrite));
		return overwrite.overwritten_lsn != InvalidXLogRecPtr;
	}
	default:
		return false;
	}
}

/* Decode one record without allocating or retaining its payload. Both the
 * immutable replay plan and the streaming census use this same validator. */
static RfPageProofDetailV1
side_decode_record(RfSideOnlinePlanV1 *plan, const RfDetachedRecordPlanV1 *record_plan,
				   const RfPageOnlineRecordIdentityV1 *identity, RfSideOnlineOperationV1 *candidate,
				   const uint8 **payload)
{
	RfPageProofDetailV1 detail;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || plan->sealed || plan->failed)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	detail = side_record_identity_validate(plan, record_plan, identity);
	if (detail != RF_PAGE_PROOF_DETAIL_OK)
		return detail;
	if (record_plan->component_count > RF_PAGE_STABLE_MAX_COMPONENTS
		|| (record_plan->component_count != 0
			&& record_plan->route.record_owner != RF_ROUTE_OWNER_PAGE_CODEC))
		return RF_PAGE_PROOF_DETAIL_COMPONENT_INCOMPLETE;
	for (uint32 i = 0; i < record_plan->component_count; i++) {
		const RfDetachedComponentPlanV1 *component = &record_plan->components[i];
		if (component->owner == RF_DETACHED_COMPONENT_SIDE_TYPED
			|| component->page_class == RF_PAGE_CLASS_ROUTED_HEADER
			|| component->page_class == RF_PAGE_CLASS_ROUTED_SIDE
			|| component->page_class == RF_PAGE_CLASS_ROUTED_SPACE)
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		if (!((component->owner == RF_DETACHED_COMPONENT_PAGE_CODEC
			   && component->page_class == RF_PAGE_CLASS_ORDINARY)
			  || (component->owner == RF_DETACHED_COMPONENT_REBUILDABLE
				  && component->page_class == RF_PAGE_CLASS_REBUILDABLE_FSM)))
			return RF_PAGE_PROOF_DETAIL_COMPONENT_INCOMPLETE;
	}
	memset(candidate, 0, sizeof(*candidate));
	*payload = NULL;
	if (record_plan->route.record_owner == RF_ROUTE_OWNER_SIDE_TYPED) {
		if (((record_plan->route.rmid == RM_XLOG_ID || record_plan->route.rmid == RM_STANDBY_ID)
			 && record_plan->route.codec_id == RF_ROUTE_CODEC_SIDE_STANDARD)
			|| (record_plan->route.rmid == RM_CLUSTER_XID_STRIPE_ID
				&& record_plan->route.codec_id == RF_ROUTE_CODEC_SIDE_XID_STRIPE_SHMEM)) {
			if (!side_native_control_valid(record_plan->source_record, identity))
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			candidate->kind = RF_SIDE_ONLINE_OPERATION_NATIVE_CONTROL;
			candidate->control_scn = XLogRecGetScn(record_plan->source_record);
			candidate->owned_payload_length = XLogRecGetDataLen(record_plan->source_record);
			*payload = (const uint8 *)XLogRecGetData(record_plan->source_record);
		} else if (record_plan->route.rmid == RM_XACT_ID
				   && record_plan->route.codec_id == RF_ROUTE_CODEC_SIDE_STANDARD) {
			if (!(plan->purpose == RF_SIDE_PLAN_PI_CONTRIBUTIONS
				  ? rf_side_xact_inspect_pi_v1(record_plan->source_record, plan->system_identifier,
											 identity->record.origin_thread, &candidate->xact)
				  : rf_side_xact_decode_v1(record_plan->source_record, plan->system_identifier,
										  identity->record.origin_thread, &candidate->xact)))
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			candidate->kind = RF_SIDE_ONLINE_OPERATION_XACT;
			if (candidate->xact.kind == RF_SIDE_XACT_PREPARE
				|| candidate->xact.completion_payload_length != 0) {
				uint32 length = XLogRecGetDataLen(record_plan->source_record);
				uint32 expected = candidate->xact.kind == RF_SIDE_XACT_PREPARE
									  ? candidate->xact.prepare_payload_length
									  : candidate->xact.completion_payload_length;
				for (uint32 i = 0; i < candidate->xact.space_drop_count; i++) {
					ClusterSpaceStructureChange drop;
					if (!cluster_space_structure_wal_decode(
							XLogRecGetData(record_plan->source_record)
								+ candidate->xact.space_drop_offset
								+ (Size)i * CLUSTER_SPACE_STRUCTURE_WAL_BYTES,
							CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &drop)
						|| !side_space_key_matches_plan(plan, &drop.identity.result.key))
						return RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
				}
				if (length == 0 || length != expected)
					return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
				candidate->owned_payload_length = length;
				*payload = (const uint8 *)XLogRecGetData(record_plan->source_record);
			}
		} else if (record_plan->route.rmid == RM_CLUSTER_UNDO_ID
				   && record_plan->route.codec_id == RF_ROUTE_CODEC_SIDE_CLUSTER_UNDO) {
			uint32 length = XLogRecGetDataLen(record_plan->source_record);
			if (!cluster_undo_decode(record_plan->source_record, &candidate->undo)
				|| (candidate->undo.format_version == CLUSTER_UNDO_TT_IDENTITY_V2_VERSION
					? (plan->purpose == RF_SIDE_PLAN_PI_CONTRIBUTIONS
						? !cluster_undo_inspect_pi_tt_v2(&candidate->undo)
						: !cluster_undo_preflight_tt_v2(&candidate->undo))
					: (plan->purpose == RF_SIDE_PLAN_PI_CONTRIBUTIONS
						? !cluster_undo_inspect_pi(&candidate->undo)
						: !cluster_undo_preflight(&candidate->undo)))
				|| candidate->undo.instance != identity->record.origin_thread
				|| candidate->undo.payload_offset > length
				|| candidate->undo.payload_length > length - candidate->undo.payload_offset)
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			candidate->kind = RF_SIDE_ONLINE_OPERATION_UNDO;
			candidate->owned_payload_length = candidate->undo.payload_length;
			*payload = (const uint8 *)XLogRecGetData(record_plan->source_record)
					   + candidate->undo.payload_offset;
			if (plan->purpose == RF_SIDE_PLAN_PI_CONTRIBUTIONS
				&& candidate->undo.kind == CLUSTER_UNDO_KIND_TT_CTRC_RELEASE) {
				candidate->owned_payload_length = length;
				*payload = (const uint8 *)XLogRecGetData(record_plan->source_record);
			}
		} else if (record_plan->route.rmid == RM_SMGR_ID
				   && record_plan->route.codec_id == RF_ROUTE_CODEC_SIDE_STANDARD) {
			if (plan->purpose == RF_SIDE_PLAN_PI_CONTRIBUTIONS
				&& record_plan->route.normalized_info == XLOG_SMGR_CREATE) {
				xl_smgr_create create;
				if (XLogRecHasAnyBlockRefs(record_plan->source_record)
					|| XLogRecGetInfo(record_plan->source_record)
						   != (XLOG_SMGR_CREATE | XLR_SPECIAL_REL_UPDATE)
					|| XLogRecGetDataLen(record_plan->source_record) != sizeof(create))
					return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
				memcpy(&create, XLogRecGetData(record_plan->source_record), sizeof(create));
				/* Other fork creation has no demonstrated typed pairing here. */
				if (create.forkNum != MAIN_FORKNUM || create.rlocator.relNumber == 0
					|| !OidIsValid(create.rlocator.spcOid)
					|| ((create.rlocator.spcOid == GLOBALTABLESPACE_OID)
						!= (create.rlocator.dbOid == InvalidOid)))
					return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
				candidate->kind = RF_SIDE_ONLINE_OPERATION_NATIVE_STRUCTURE;
				candidate->owned_payload_length = sizeof(create);
			} else if (!side_space_decode(plan, record_plan, candidate))
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			*payload = (const uint8 *)XLogRecGetData(record_plan->source_record);
		} else if ((record_plan->route.rmid == RM_CLOG_ID
					|| record_plan->route.rmid == RM_MULTIXACT_ID
					|| record_plan->route.rmid == RM_COMMIT_TS_ID)
				   && record_plan->route.codec_id == RF_ROUTE_CODEC_SIDE_STANDARD) {
			uint32 offset, length;
			if (!side_projection_decode(record_plan, candidate, &offset, &length))
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			candidate->kind = RF_SIDE_ONLINE_OPERATION_PROJECTION;
			candidate->owned_payload_length = length;
			*payload = (const uint8 *)XLogRecGetData(record_plan->source_record) + offset;
		} else
			return RF_PAGE_PROOF_DETAIL_OPCODE_UNSUPPORTED;
		candidate->identity = *identity;
		candidate->route = record_plan->route;
		candidate->purpose = plan->purpose;
		candidate->source_xid = XLogRecGetXid(record_plan->source_record);
		candidate->history_only
			= identity->record.end_rec_ptr <= plan->redo_starts[identity->participant_index];
	} else if (record_plan->route.record_owner != RF_ROUTE_OWNER_PAGE_CODEC
			   && record_plan->route.record_owner != RF_ROUTE_OWNER_LOGICAL_NOOP)
		return RF_PAGE_PROOF_DETAIL_OPCODE_UNSUPPORTED;
	return RF_PAGE_PROOF_DETAIL_OK;
}

RfPageProofDetailV1
rf_side_online_plan_feed_record_v1(RfSideOnlinePlanV1 *plan,
								   const RfDetachedRecordPlanV1 *record_plan,
								   const RfPageOnlineRecordIdentityV1 *identity)
{
	RfSideOnlineOperationV1 candidate;
	const uint8 *payload;
	RfPageProofDetailV1 detail;

	detail = side_decode_record(plan, record_plan, identity, &candidate, &payload);
	if (detail != RF_PAGE_PROOF_DETAIL_OK) {
		if (plan != NULL && plan->magic == RF_SIDE_ONLINE_PLAN_MAGIC
			&& plan->purpose == RF_SIDE_PLAN_PI_CONTRIBUTIONS)
			plan->failed = true;
		return detail;
	}
	if (candidate.kind != RF_SIDE_ONLINE_OPERATION_INVALID) {
		if (!side_ensure_operation_capacity(plan)
			|| !side_ensure_payload_capacity(plan, candidate.owned_payload_length))
		{
			if (plan->purpose == RF_SIDE_PLAN_PI_CONTRIBUTIONS)
				plan->failed = true;
			return RF_PAGE_PROOF_DETAIL_CAPACITY;
		}
		candidate.owned_payload_offset = plan->owned_payload_bytes;
		if (candidate.owned_payload_length > 0) {
			memcpy(plan->owned_payload + candidate.owned_payload_offset, payload,
				   candidate.owned_payload_length);
			plan->owned_payload_bytes += candidate.owned_payload_length;
		}
		plan->operations[plan->operation_count++] = candidate;
	}
	plan->participant_seen[identity->participant_index] = true;
	plan->last_record_end[identity->participant_index] = identity->record.end_rec_ptr;
	return RF_PAGE_PROOF_DETAIL_OK;
}

bool
rf_side_online_plan_bind_database_v1(RfSideOnlinePlanV1 *plan, uint64 database_incarnation)
{
	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || plan->sealed
		|| database_incarnation == 0
		|| (plan->database_incarnation != 0 && plan->database_incarnation != database_incarnation))
		return false;
	for (uint32 i = 0; i < plan->operation_count; i++)
		for (uint32 j = 0; j < side_operation_space_count(&plan->operations[i]); j++) {
			ClusterSpaceIdentityKey key;
			ClusterSpaceRecoveryInput input;

			if (!side_operation_space_input(plan, &plan->operations[i], j, &key, &input)
				|| key.database_incarnation != database_incarnation)
				return false;
		}
	plan->database_incarnation = database_incarnation;
	return true;
}

uint32
rf_side_online_plan_participant_count_v1(const RfSideOnlinePlanV1 *plan)
{
	return plan != NULL && plan->magic == RF_SIDE_ONLINE_PLAN_MAGIC && plan->sealed
			   ? plan->participant_count
			   : UINT32_MAX;
}

bool
rf_side_online_plan_replay_start_matches_v1(const RfSideOnlinePlanV1 *plan, uint32 thread,
											uint64 incarnation, uint64 database_incarnation,
											XLogRecPtr native_redo)
{
	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| plan->purpose != RF_SIDE_PLAN_RECOVERY
		|| database_incarnation == 0 || plan->database_incarnation != database_incarnation
		|| XLogRecPtrIsInvalid(native_redo))
		return false;
	for (uint32 i = 0; i < plan->participant_count; i++)
		if (plan->physical_cuts[i].failed_thread == thread
			&& plan->physical_cuts[i].origin_owner_incarnation == incarnation)
			return plan->redo_starts[i] == native_redo;
	return false;
}

bool
rf_side_online_plan_source_matches_v1(const RfSideOnlinePlanV1 *plan, uint64 system_identifier,
									  const uint8 storage_uuid[16],
									  const RfContributorStreamCutV1 *cut)
{
	const RfContributorStreamCutV1 *source;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| plan->database_incarnation == 0 || system_identifier != plan->system_identifier
		|| storage_uuid == NULL || cut == NULL || memcmp(storage_uuid, plan->storage_uuid, 16) != 0)
		return false;
	source = NULL;
	for (uint32 i = 0; i < plan->participant_count; i++)
		if (plan->physical_cuts[i].failed_thread == cut->failed_thread
			&& plan->physical_cuts[i].origin_owner_incarnation == cut->origin_owner_incarnation) {
			source = &plan->physical_cuts[i];
			break;
		}
	if (source == NULL)
		return false;
	return cut->flags == RF_CONTRIBUTOR_CUT_COMPLETE && cut->flags == source->flags
		   && cut->failed_thread == source->failed_thread && cut->timeline_id == source->timeline_id
		   && cut->scan_begin_inclusive == source->scan_begin_inclusive
		   && cut->scan_end_exclusive == source->scan_end_exclusive;
}

static RfPageProofDetailV1
side_plan_prepare_space(const RfSideOnlinePlanV1 *plan, const ClusterSpaceIdentityKey *expected,
						const void *identity_page, const void *reservation_page, uint32 *order,
						uint32 capacity, uint32 *out_count, ClusterSpaceRecoveryImage *out,
						bool prefix, uint32 through)
{
	ClusterSpaceRecoveryInput *inputs = NULL;
	uint32 *indices = NULL, *sorted = NULL;
	ClusterSpaceRecoveryImage prepared;
	uint32 count = 0, next = 0;
	Size bytes;
	size_t scratch;
	RfPageProofDetailV1 detail = RF_PAGE_PROOF_DETAIL_VERSION_MISMATCH;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| expected == NULL || identity_page == NULL || reservation_page == NULL || order == NULL
		|| out_count == NULL || out == NULL)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	if (plan->database_incarnation == 0
		|| expected->database_incarnation != plan->database_incarnation
		|| expected->system_identifier != plan->system_identifier
		|| memcmp(expected->storage_uuid, plan->storage_uuid, 16) != 0)
		return RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
	for (uint32 i = 0; i < plan->operation_count; i++)
		for (uint32 j = 0; j < side_operation_replay_space_count(&plan->operations[i]); j++) {
			ClusterSpaceIdentityKey key;
			ClusterSpaceRecoveryInput input;

			if (!side_operation_space_input(plan, &plan->operations[i], j, &key, &input))
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			if (RelFileLocatorEquals(key.locator, expected->locator))
				count++;
		}
	if (count == 0)
		return RF_PAGE_PROOF_DETAIL_COMPONENT_INCOMPLETE;
	if (prefix && through >= count)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	bytes = (Size)count * (sizeof(*inputs) + sizeof(*indices) + sizeof(*sorted));
	scratch = cluster_space_recovery_scratch_bytes(count);
	if (scratch == 0 || scratch > SIZE_MAX - bytes)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	bytes += scratch;
	if (count > capacity || bytes > plan->memory_budget
		|| plan->memory_used > plan->memory_budget - bytes)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	inputs = side_alloc0((Size)count * sizeof(*inputs));
	indices = side_alloc0((Size)count * sizeof(*indices));
	sorted = side_alloc0((Size)count * sizeof(*sorted));
	if (inputs == NULL || indices == NULL || sorted == NULL) {
		detail = RF_PAGE_PROOF_DETAIL_OOM;
		goto done;
	}
	for (uint32 i = 0; i < plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];

		for (uint32 j = 0; j < side_operation_replay_space_count(op); j++) {
			ClusterSpaceIdentityKey key;
			ClusterSpaceRecoveryInput input;

			if (!side_operation_space_input(plan, op, j, &key, &input))
				goto done;
			if (!RelFileLocatorEquals(key.locator, expected->locator))
				continue;
			inputs[next] = input;
			indices[next++] = i;
		}
	}
	if (!cluster_space_recovery_prepare_through(inputs, count, prefix ? through : count - 1,
												expected, identity_page, reservation_page, sorted,
												&prepared))
		goto done;
	for (uint32 i = 0; i < count; i++)
		order[i] = indices[sorted[i]];
	for (uint32 i = 0; i < 2; i++)
		if (prepared.source_index[i] != UINT32_MAX)
			prepared.source_index[i] = indices[prepared.source_index[i]];
	*out = prepared;
	*out_count = count;
	detail = RF_PAGE_PROOF_DETAIL_OK;
done:
	if (sorted != NULL)
		side_free(sorted);
	if (indices != NULL)
		side_free(indices);
	if (inputs != NULL)
		side_free(inputs);
	return detail;
}

RfPageProofDetailV1
rf_side_online_plan_prepare_space_v1(const RfSideOnlinePlanV1 *plan,
									 const ClusterSpaceIdentityKey *expected,
									 const void *identity_page, const void *reservation_page,
									 uint32 *order, uint32 capacity, uint32 *out_count,
									 ClusterSpaceRecoveryImage *out)
{
	return side_plan_prepare_space(plan, expected, identity_page, reservation_page, order, capacity,
								   out_count, out, false, 0);
}

RfPageProofDetailV1
rf_side_online_plan_prepare_space_through_v1(const RfSideOnlinePlanV1 *plan,
											 const ClusterSpaceIdentityKey *expected,
											 const void *identity_page,
											 const void *reservation_page, uint32 through,
											 uint32 *order, uint32 capacity, uint32 *out_count,
											 ClusterSpaceRecoveryImage *out)
{
	return side_plan_prepare_space(plan, expected, identity_page, reservation_page, order, capacity,
								   out_count, out, true, through);
}

/* Return only TT slot operations on this exact segment. */
static bool
side_plan_slot_operation(const RfSideOnlineOperationV1 *op, uint8 instance, uint32 segment,
						 uint16 *slot)
{
	if (op->kind == RF_SIDE_ONLINE_OPERATION_XACT && op->xact.kind == RF_SIDE_XACT_COMMIT
		&& op->xact.has_tt_delta && op->xact.tt_delta.instance == instance
		&& op->xact.tt_delta.segment_id == segment) {
		*slot = op->xact.tt_delta.slot_offset;
		return true;
	}
	if (op->kind != RF_SIDE_ONLINE_OPERATION_UNDO || op->undo.instance != instance
		|| op->undo.segment_id != segment
		|| (op->undo.kind != CLUSTER_UNDO_KIND_TT_BIND
			&& op->undo.kind != CLUSTER_UNDO_KIND_TT_COMMIT
			&& op->undo.kind != CLUSTER_UNDO_KIND_TT_ABORT
			&& op->undo.kind != CLUSTER_UNDO_KIND_TT_SET_HEAD
			&& op->undo.kind != CLUSTER_UNDO_KIND_TT_CTRC_RELEASE))
		return false;
	*slot = op->undo.slot_offset;
	return true;
}

bool
rf_side_online_plan_contains_commit_v1(const RfSideOnlinePlanV1 *plan,
									   const RfSideXactOperationV1 *operation)
{
	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| operation == NULL || operation->kind != RF_SIDE_XACT_COMMIT
		|| rf_side_online_plan_origin_operation_count_v1(plan, operation->origin_thread)
			   == UINT32_MAX)
		return false;
	for (uint32 i = 0; i < plan->operation_count; i++)
		if (!plan->operations[i].history_only
			&& plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_XACT
			&& memcmp(&plan->operations[i].xact, operation, sizeof(*operation)) == 0)
			return true;
	return false;
}

/* Preserve the original cold payload check when that producer API is present.
 * The ordinary carrier has no separately owned effects. */
static bool
side_plan_abort_carrier_preflight(const RfSideOnlineOperationV1 *operation)
{
#ifdef CLUSTER_SIDE_XACT_COLD_COMPLETION_V1
	if (operation->xact.cold_completion_effects)
		return rf_side_xact_cold_completion_preflight_v1(
			&operation->xact, operation->owned_payload, operation->owned_payload_length);
#endif
	return operation->owned_payload == NULL && operation->owned_payload_length == 0
		   && rf_side_xact_structural_preflight_v1(&operation->xact);
}

static bool
side_plan_abort_identity(const RfSideOnlinePlanV1 *plan, const RfSideOnlineOperationV1 *operation,
						 ClusterUndoDecoded *out, bool include_history)
{
	const RfSideOnlineOperationV1 *abort = NULL;
	uint32 native_count = 0;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || plan->failed
		|| plan->purpose != RF_SIDE_PLAN_RECOVERY || operation == NULL || out == NULL
		|| operation->purpose != RF_SIDE_PLAN_RECOVERY
		|| (operation->history_only && !include_history)
		|| operation->kind != RF_SIDE_ONLINE_OPERATION_XACT
		|| operation->xact.kind != RF_SIDE_XACT_ABORT
		|| !side_plan_abort_carrier_preflight(operation)
		|| rf_side_online_plan_origin_operation_count_v1(plan, operation->xact.origin_thread)
			   == UINT32_MAX)
		return false;

	/* A raw xid cannot choose among retained incarnations or terminal records.
	 * Match the complete exported native operation, not a caller-supplied xid. */
	for (uint32 i = 0; i < plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];

		if (op->identity.record.origin_thread != operation->xact.origin_thread)
			continue;
		if (op->kind == RF_SIDE_ONLINE_OPERATION_XACT && op->xact.xid == operation->xact.xid) {
			RfSideOnlineOperationV1 expected = *op;

			if (expected.owned_payload_length != 0) {
				if (expected.owned_payload_offset > plan->owned_payload_bytes
					|| expected.owned_payload_length
						   > plan->owned_payload_bytes - expected.owned_payload_offset)
					return false;
				expected.owned_payload = plan->owned_payload + expected.owned_payload_offset;
			}
			if (memcmp(&expected, operation, sizeof(expected)) != 0 || ++native_count != 1)
				return false;
		}
		if (op->kind != RF_SIDE_ONLINE_OPERATION_UNDO || op->undo.kind != CLUSTER_UNDO_KIND_TT_ABORT
			|| op->undo.xid != operation->xact.xid)
			continue;
		if (abort != NULL || op->identity.participant_index != operation->identity.participant_index
			|| op->identity.record.end_rec_ptr > operation->identity.record.read_rec_ptr
			|| (op->undo.format_version != CLUSTER_UNDO_TT_ABORT_EXACT_VERSION
				&& op->undo.format_version != CLUSTER_UNDO_TT_IDENTITY_V2_VERSION)
			|| (op->undo.format_version == CLUSTER_UNDO_TT_IDENTITY_V2_VERSION
				? !cluster_undo_preflight_tt_v2(&op->undo)
				: !cluster_undo_preflight(&op->undo)))
			return false;
		abort = op;
	}
	if (native_count != 1 || abort == NULL)
		return false;
	for (uint32 i = 0; i < plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];
		const ClusterUndoDecoded *d = &op->undo;
		const ClusterUndoDecoded *key = &abort->undo;
		uint16 slot;

		if (op->identity.record.origin_thread != operation->xact.origin_thread
			|| op->kind != RF_SIDE_ONLINE_OPERATION_UNDO || op == abort)
			continue;
		if (d->xid == key->xid
			&& (d->kind == CLUSTER_UNDO_KIND_TT_BIND || d->kind == CLUSTER_UNDO_KIND_TT_COMMIT
				|| d->kind == CLUSTER_UNDO_KIND_TT_SET_HEAD)) {
			if (d->kind == CLUSTER_UNDO_KIND_TT_COMMIT || d->instance != key->instance
				|| d->segment_id != key->segment_id || d->slot_offset != key->slot_offset
				|| d->wrap != key->wrap
				|| (d->format_version == CLUSTER_UNDO_TT_IDENTITY_V2_VERSION)
					   != (key->format_version == CLUSTER_UNDO_TT_IDENTITY_V2_VERSION)
				|| d->original_full_xid != key->original_full_xid
				|| (d->kind == CLUSTER_UNDO_KIND_TT_BIND
					&& d->expected_generation != key->expected_generation))
				return false;
		}
		/* The producer emits TT_ABORT before native ABORT. A later reuse or
		 * mutation inside that interval cannot be assigned to the old carrier. */
		if (op->identity.participant_index != abort->identity.participant_index
			|| op->identity.record.read_rec_ptr < abort->identity.record.end_rec_ptr
			|| op->identity.record.read_rec_ptr >= operation->identity.record.read_rec_ptr
			|| d->instance != key->instance || d->segment_id != key->segment_id)
			continue;
		if (d->kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
			|| d->kind == CLUSTER_UNDO_KIND_SEGMENT_RECYCLE
			|| d->kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE
			|| (side_plan_slot_operation(op, key->instance, key->segment_id, &slot)
				&& slot == key->slot_offset))
			return false;
	}
	*out = abort->undo;
	return true;
}

bool
rf_side_online_plan_abort_target_v1(const RfSideOnlinePlanV1 *plan,
									const RfSideOnlineOperationV1 *operation,
									ClusterUndoDecoded *out)
{
	return side_plan_abort_identity(plan, operation, out, false);
}

bool
rf_side_online_plan_abort_identity_v1(const RfSideOnlinePlanV1 *plan,
									  const RfSideOnlineOperationV1 *operation,
									  ClusterUndoDecoded *out)
{
	return side_plan_abort_identity(plan, operation, out, true);
}

static ClusterUndoHeaderPrepareResultV1
side_plan_slot_step(const RfSideOnlineOperationV1 *op, const char *base, char *out)
{
	if (op->owned_payload_length != 0)
		return CLUSTER_UNDO_HEADER_BLOCKED;
	if (op->kind == RF_SIDE_ONLINE_OPERATION_XACT) {
		const xl_xact_tt_commit *d = &op->xact.tt_delta;

		return cluster_undo_prepare_xact_commit_v1(d, op->xact.tt_original_full_xid, base, out);
	} else {
		const ClusterUndoDecoded *d = &op->undo;
		const UndoSegmentHeaderData *h = (const UndoSegmentHeaderData *)base;

		if (d->slot_offset >= TT_SLOTS_PER_SEGMENT)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		if (d->format_version != CLUSTER_UNDO_TT_IDENTITY_V2_VERSION
			&& (d->kind == CLUSTER_UNDO_KIND_TT_COMMIT || d->kind == CLUSTER_UNDO_KIND_TT_SET_HEAD
				|| (d->kind == CLUSTER_UNDO_KIND_TT_ABORT && d->format_version == 0))
			&& cluster_undo_preflight_legacy_slot_v1(d, &h->tt_slots[d->slot_offset])
				   == CLUSTER_UNDO_TARGET_BLOCKED)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		return cluster_undo_prepare_header_v1(d, NULL, 0, base, out);
	}
}

/* A slot anchor describes source result bytes, never a target predecessor.
 * The original DATA must separately be an admitted first predecessor or an
 * exact member of the complete source evolution below. */
static void
side_plan_slot_anchor(const RfSideOnlineOperationV1 *op, TTSlot *slot)
{
	static const UBA invalid_head = InvalidUba_init;

	if (op->kind == RF_SIDE_ONLINE_OPERATION_UNDO && op->undo.kind == CLUSTER_UNDO_KIND_TT_BIND)
		memset(slot, 0, sizeof(*slot));
	else if (op->kind == RF_SIDE_ONLINE_OPERATION_XACT
			 || op->undo.kind == CLUSTER_UNDO_KIND_TT_COMMIT
			 || op->undo.kind == CLUSTER_UNDO_KIND_TT_ABORT) {
		memset(slot, 0, sizeof(*slot));
		slot->xid
			= op->kind == RF_SIDE_ONLINE_OPERATION_XACT ? op->xact.tt_delta.xid : op->undo.xid;
		slot->wrap
			= op->kind == RF_SIDE_ONLINE_OPERATION_XACT ? op->xact.tt_delta.wrap : op->undo.wrap;
		slot->status = TT_SLOT_ACTIVE;
		slot->first_undo_block = invalid_head;
	}
}

static RfPageProofDetailV1
side_plan_prepare_slots(const RfSideOnlinePlanV1 *plan, uint8 instance, uint32 segment,
						uint32 begin, uint32 end, const char *base, const char *observed,
						bool full_image, RfSideUndoHeaderImageV1 *prepared)
{
	PGAlignedBlock scratch;
	const UndoSegmentHeaderData *original = (const UndoSegmentHeaderData *)observed;
	UndoSegmentHeaderData *candidate = (UndoSegmentHeaderData *)scratch.data;
	UndoSegmentHeaderData *final = (UndoSegmentHeaderData *)prepared->page.data;

	if (base == NULL || !UndoSegmentHeader_identity_matches(base, segment, instance))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	for (uint16 s = 0; s < TT_SLOTS_PER_SEGMENT; s++) {
		bool started = false, proved = original == NULL;
		uint32 last_source = UINT32_MAX;

		memcpy(scratch.data, base, BLCKSZ);
		if (full_image && original != NULL)
			proved = memcmp(&candidate->tt_slots[s], &original->tt_slots[s], sizeof(TTSlot)) == 0;
		for (uint32 i = begin; i < end; i++) {
			const RfSideOnlineOperationV1 *op = &plan->operations[i];
			ClusterUndoHeaderPrepareResultV1 result;
			uint16 slot;

			if (!side_plan_slot_operation(op, instance, segment, &slot) || slot != s)
				continue;
			if (!started) {
				if (!full_image) {
					if (original != NULL) {
						result = side_plan_slot_step(op, observed, scratch.data);
						proved = result == CLUSTER_UNDO_HEADER_APPLY
								 || result == CLUSTER_UNDO_HEADER_ALREADY;
					}
					memcpy(scratch.data, base, BLCKSZ);
					side_plan_slot_anchor(op, &candidate->tt_slots[s]);
					/* A retired prefix has no publishable DATA predecessor. These
					 * first-operation constraints validate its source suffix only;
					 * the following full REUSE image discards this entire page. */
					if (original == NULL && op->kind == RF_SIDE_ONLINE_OPERATION_UNDO
						&& (op->undo.kind == CLUSTER_UNDO_KIND_TT_SET_HEAD
							|| op->undo.kind == CLUSTER_UNDO_KIND_TT_CTRC_RELEASE)) {
						TTSlot *slot_image = &candidate->tt_slots[s];
						memset(slot_image, 0, sizeof(*slot_image));
						slot_image->xid = op->undo.xid;
						slot_image->wrap = op->undo.wrap;
						slot_image->status = op->undo.kind == CLUSTER_UNDO_KIND_TT_SET_HEAD
												 ? TT_SLOT_ABORTED
												 : op->undo.terminal_status;
						/* CTRC does not carry the old SCN; only its validity is
						 * constrained. This representative is never published. */
						slot_image->commit_scn
							= slot_image->status == TT_SLOT_COMMITTED ? 1 : InvalidScn;
						slot_image->first_undo_block = (UBA)InvalidUba_init;
					}
				}
				started = true;
			}
			result = side_plan_slot_step(op, scratch.data, scratch.data);
			/* Stale source is not evidence of a target's membership. */
			if (result == CLUSTER_UNDO_HEADER_BLOCKED || result == CLUSTER_UNDO_HEADER_SKIP_STALE)
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			if (original != NULL
				&& memcmp(&candidate->tt_slots[s], &original->tt_slots[s], sizeof(TTSlot)) == 0)
				proved = true;
			prepared->operation_count++;
			last_source = i;
		}
		if ((started || full_image) && !proved)
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		if (started) {
			final->tt_slots[s] = candidate->tt_slots[s];
			if ((original == NULL
				 || memcmp(&candidate->tt_slots[s], &original->tt_slots[s], sizeof(TTSlot)) != 0)
				&& (prepared->source_index == UINT32_MAX || last_source > prepared->source_index))
				prepared->source_index = last_source;
		}
	}
	/* RECYCLE changes no slot and follows the same exact generation. */
	for (uint32 i = begin; i < end; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];

		if (op->kind == RF_SIDE_ONLINE_OPERATION_UNDO && op->undo.instance == instance
			&& op->undo.segment_id == segment
			&& op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_RECYCLE) {
			if (cluster_undo_prepare_header_v1(&op->undo, NULL, 0, prepared->page.data,
											   prepared->page.data)
				!= CLUSTER_UNDO_HEADER_APPLY)
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			prepared->source_index = i;
			prepared->operation_count++;
		}
	}
	return RF_PAGE_PROOF_DETAIL_OK;
}


/* V2 retains the original complete-source generation walk. Slot equality
 * includes all forty bytes; neither an epoch nor a retired prefix is inferred
 * from raw xid or numeric FullXid order. */
static RfPageProofDetailV1
side_plan_prepare_slots_v2(const RfSideOnlinePlanV1 *plan, uint8 instance, uint32 segment,
						uint32 begin, uint32 end, const char *base, const char *observed,
						bool full_image, RfSideUndoHeaderImageV1 *prepared)
{
	PGAlignedBlock scratch;
	const UndoSegmentHeaderDataV2 *original = (const UndoSegmentHeaderDataV2 *)observed;
	UndoSegmentHeaderDataV2 *candidate = (UndoSegmentHeaderDataV2 *)scratch.data;
	UndoSegmentHeaderDataV2 *final = (UndoSegmentHeaderDataV2 *)prepared->page.data;

	if (base == NULL || !UndoSegmentHeaderV2_identity_matches(base, BLCKSZ, segment, instance))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	for (uint16 s = 0; s < TT_SLOTS_PER_SEGMENT; s++) {
		bool started = false, proved = original == NULL;
		uint32 last_source = UINT32_MAX;

		memcpy(scratch.data, base, BLCKSZ);
		if (full_image && original != NULL)
			proved = memcmp(&candidate->tt_slots[s], &original->tt_slots[s], sizeof(TTSlotV2)) == 0;
		for (uint32 i = begin; i < end; i++) {
			const RfSideOnlineOperationV1 *op = &plan->operations[i];
			ClusterUndoHeaderPrepareResultV1 result;
			uint16 slot;

			if (!side_plan_slot_operation(op, instance, segment, &slot) || slot != s)
				continue;
			if (!started) {
				if (!full_image) {
					if (original != NULL) {
						result = side_plan_slot_step(op, observed, scratch.data);
						proved = result == CLUSTER_UNDO_HEADER_APPLY
								 || result == CLUSTER_UNDO_HEADER_ALREADY;
					}
					memcpy(scratch.data, base, BLCKSZ);
					{
						TTSlot anchor;

						memcpy(&anchor, &candidate->tt_slots[s], sizeof(anchor));
						side_plan_slot_anchor(op, &anchor);
						memcpy(&candidate->tt_slots[s], &anchor, sizeof(anchor));
						if (op->kind == RF_SIDE_ONLINE_OPERATION_XACT
							|| op->undo.kind == CLUSTER_UNDO_KIND_TT_COMMIT
							|| op->undo.kind == CLUSTER_UNDO_KIND_TT_ABORT)
							candidate->tt_slots[s].original_full_xid
								= op->kind == RF_SIDE_ONLINE_OPERATION_XACT
									  ? op->xact.tt_original_full_xid : op->undo.original_full_xid;
						else if (op->undo.kind == CLUSTER_UNDO_KIND_TT_BIND)
							candidate->tt_slots[s].original_full_xid = 0;
					}
					/* A retired prefix has no publishable DATA predecessor. These
					 * first-operation constraints validate its source suffix only;
					 * the following full REUSE image discards this entire page. */
					if (original == NULL && op->kind == RF_SIDE_ONLINE_OPERATION_UNDO
						&& (op->undo.kind == CLUSTER_UNDO_KIND_TT_SET_HEAD
							|| op->undo.kind == CLUSTER_UNDO_KIND_TT_CTRC_RELEASE)) {
						TTSlotV2 *slot_image = &candidate->tt_slots[s];
						memset(slot_image, 0, sizeof(*slot_image));
						slot_image->xid = op->undo.xid;
						slot_image->wrap = op->undo.wrap;
						slot_image->status = op->undo.kind == CLUSTER_UNDO_KIND_TT_SET_HEAD
												 ? TT_SLOT_ABORTED
												 : op->undo.terminal_status;
						/* CTRC does not carry the old SCN; only its validity is
						 * constrained. This representative is never published. */
						slot_image->commit_scn
							= slot_image->status == TT_SLOT_COMMITTED ? 1 : InvalidScn;
						slot_image->first_undo_block = (UBA)InvalidUba_init;
						slot_image->original_full_xid = op->undo.original_full_xid;
					}
				}
				started = true;
			}
			result = side_plan_slot_step(op, scratch.data, scratch.data);
			/* Stale source is not evidence of a target's membership. */
			if (result == CLUSTER_UNDO_HEADER_BLOCKED || result == CLUSTER_UNDO_HEADER_SKIP_STALE)
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			if (original != NULL
				&& memcmp(&candidate->tt_slots[s], &original->tt_slots[s], sizeof(TTSlotV2)) == 0)
				proved = true;
			prepared->operation_count++;
			last_source = i;
		}
		if ((started || full_image) && !proved)
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		if (started) {
			final->tt_slots[s] = candidate->tt_slots[s];
			if ((original == NULL
				 || memcmp(&candidate->tt_slots[s], &original->tt_slots[s], sizeof(TTSlotV2)) != 0)
				&& (prepared->source_index == UINT32_MAX || last_source > prepared->source_index))
				prepared->source_index = last_source;
		}
	}
	/* RECYCLE changes no slot and follows the same exact generation. */
	for (uint32 i = begin; i < end; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];

		if (op->kind == RF_SIDE_ONLINE_OPERATION_UNDO && op->undo.instance == instance
			&& op->undo.segment_id == segment
			&& op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_RECYCLE) {
			if (cluster_undo_prepare_header_v1(&op->undo, NULL, 0, prepared->page.data,
											   prepared->page.data)
				!= CLUSTER_UNDO_HEADER_APPLY)
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			prepared->source_index = i;
			prepared->operation_count++;
		}
	}
	return RF_PAGE_PROOF_DETAIL_OK;
}


static RfPageProofDetailV1
side_plan_prepare_header_v2(const RfSideOnlinePlanV1 *plan, uint8 instance,
										   uint32 segment_id, const char *base,
										   RfSideUndoHeaderImageV1 *out)
{
	RfSideUndoHeaderImageV1 prepared;
	PGAlignedBlock seed;
	Size scratch = sizeof(prepared) + 4 * BLCKSZ;
	const UndoSegmentHeaderDataV2 *original = (const UndoSegmentHeaderDataV2 *)base;
	uint32 first_image = UINT32_MAX, begin = 0;
	bool base_valid, observed = false, full_image = false, found = false;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || out == NULL
		|| instance == 0 || instance > 128 || segment_id == 0
		|| ((segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) + 1 != instance)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	if (scratch > plan->memory_budget || plan->memory_used > plan->memory_budget - scratch)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	memset(&prepared, 0, sizeof(prepared));
	prepared.source_index = UINT32_MAX;
	base_valid = base != NULL && UndoSegmentHeaderV2_identity_matches(base, BLCKSZ, segment_id, instance);
	if (base != NULL) {
		static const char empty[BLCKSZ] = { 0 };

		if (!base_valid) {
			if (memcmp(base, empty, BLCKSZ) != 0)
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		} else {
			memcpy(seed.data, base, BLCKSZ);
			if (original->pd_checksum != pg_checksum_page(seed.data, 0))
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		}
	}
	for (uint32 i = 0; i < plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];
		uint16 slot;

		if (side_plan_slot_operation(op, instance, segment_id, &slot)) {
			found = true;
			if ((op->kind == RF_SIDE_ONLINE_OPERATION_XACT
				 && op->xact.tt_delta.format_version != CLUSTER_XACT_TT_COMMIT_V2_VERSION)
				|| (op->kind == RF_SIDE_ONLINE_OPERATION_UNDO
					&& op->undo.format_version != CLUSTER_UNDO_TT_IDENTITY_V2_VERSION))
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		}
		if (op->kind == RF_SIDE_ONLINE_OPERATION_UNDO && op->undo.instance == instance
			&& op->undo.segment_id == segment_id) {
			found = true;
			if (op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE && base != NULL && !base_valid)
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			if (op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
				|| op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE) {
				const UndoSegmentHeaderDataV2 *image = (const UndoSegmentHeaderDataV2 *)seed.data;

				if (op->owned_payload_length != BLCKSZ)
					return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
				memcpy(seed.data, plan->owned_payload + op->owned_payload_offset, BLCKSZ);
				if (!UndoSegmentHeaderV2_identity_matches(seed.data, BLCKSZ, segment_id, instance)
					|| image->pd_checksum != pg_checksum_page(seed.data, 0))
					return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			}
			if ((op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
				 || op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE)
				&& first_image == UINT32_MAX)
				first_image = i;
		}
	}
	if (!found || (!base_valid && first_image == UINT32_MAX))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	prepared.has_full_image = first_image != UINT32_MAX;
	if (first_image == UINT32_MAX)
		memcpy(seed.data, base, BLCKSZ);
	else {
		const RfSideOnlineOperationV1 *op = &plan->operations[first_image];

		if (cluster_undo_prepare_header_v1(&op->undo,
										   plan->owned_payload + op->owned_payload_offset,
										   op->owned_payload_length, NULL, seed.data)
			!= CLUSTER_UNDO_HEADER_APPLY)
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		/* Prefix state can be discarded only by this explicit REUSE, never
		 * by a numerically greater DATA generation. */
		((UndoSegmentHeaderDataV2 *)seed.data)->wrap_count
			= op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT ? 0 : op->undo.expected_generation;
		if (base_valid && original->wrap_count == ((UndoSegmentHeaderDataV2 *)seed.data)->wrap_count)
			memcpy(seed.data, base, BLCKSZ);
	}
	prepared.page = seed;
	for (uint32 i = 0; i <= plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *op
			= i == plan->operation_count ? NULL : &plan->operations[i];
		const char *target;

		if (op != NULL) {
			if (op->kind != RF_SIDE_ONLINE_OPERATION_UNDO || op->undo.instance != instance
				|| op->undo.segment_id != segment_id
				|| (op->undo.kind != CLUSTER_UNDO_KIND_SEGMENT_INIT
					&& op->undo.kind != CLUSTER_UNDO_KIND_SEGMENT_REUSE))
				continue;
			if (op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT) {
				/* INIT cannot erase a preceding incarnation in the same source. */
				if (full_image || prepared.operation_count != 0)
					return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
				for (uint32 j = begin; j < i; j++) {
					uint16 slot;
					const RfSideOnlineOperationV1 *prior = &plan->operations[j];
					if (side_plan_slot_operation(prior, instance, segment_id, &slot)
						|| (prior->kind == RF_SIDE_ONLINE_OPERATION_UNDO
							&& prior->undo.instance == instance
							&& prior->undo.segment_id == segment_id))
						return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
				}
			}
		}
		target
			= base_valid && original->wrap_count == ((UndoSegmentHeaderDataV2 *)seed.data)->wrap_count
				  ? base
				  : NULL;
		/* Before INIT there is no predecessor to prove. Its full image is
		 * the first state of generation zero and is checked in the next range. */
		if (!(op != NULL && op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT)) {
			if (side_plan_prepare_slots_v2(plan, instance, segment_id, begin, i, seed.data, target,
										full_image, &prepared)
				!= RF_PAGE_PROOF_DETAIL_OK)
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			observed |= target != NULL;
		}
		if (op == NULL)
			break;
		if (op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE
			&& ((UndoSegmentHeaderDataV2 *)prepared.page.data)->wrap_count
				   != op->undo.expected_generation)
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		if (cluster_undo_prepare_header_v1(
				&op->undo, plan->owned_payload + op->owned_payload_offset, op->owned_payload_length,
				prepared.page.data, prepared.page.data)
			!= CLUSTER_UNDO_HEADER_APPLY)
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		seed = prepared.page;
		full_image = true;
		prepared.source_index = i;
		prepared.operation_count++;
		begin = i + 1;
	}
	if (base_valid && !observed)
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	((PageHeader)prepared.page.data)->pd_checksum = pg_checksum_page(prepared.page.data, 0);
	if (base_valid && memcmp(base, prepared.page.data, BLCKSZ) == 0)
		prepared.source_index = UINT32_MAX;
	*out = prepared;
	return RF_PAGE_PROOF_DETAIL_OK;
}

RfPageProofDetailV1
rf_side_online_plan_prepare_undo_block_v1(const RfSideOnlinePlanV1 *plan, uint8 instance,
										  uint32 segment_id, uint32 block_no,
										  RfSideUndoBlockImageV1 *out)
{
	RfSideUndoBlockImageV1 prepared;
	bool anchored = false;
	Size scratch = sizeof(prepared) + BLCKSZ;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || out == NULL
		|| instance == 0 || instance > 128 || segment_id == 0
		|| ((segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) + 1 != instance || block_no == 0
		|| block_no >= UNDO_BLOCKS_PER_SEGMENT)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	if (scratch > plan->memory_budget || plan->memory_used > plan->memory_budget - scratch)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	memset(&prepared, 0, sizeof(prepared));
	prepared.source_index = UINT32_MAX;
	for (uint32 i = 0; i < plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];
		const ClusterUndoDecoded *d = &op->undo;

		if (op->kind != RF_SIDE_ONLINE_OPERATION_UNDO || d->instance != instance
			|| d->segment_id != segment_id)
			continue;
		if (d->kind == CLUSTER_UNDO_KIND_SEGMENT_INIT || d->kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE)
			anchored = false;
		if ((d->kind != CLUSTER_UNDO_KIND_BLOCK_WRITE
			 && d->kind != CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI)
			|| d->block_no != block_no)
			continue;
		if ((!anchored && !d->has_fpi) || op->owned_payload_length == 0
			|| !cluster_undo_prepare_block_v1(
				d, plan->owned_payload + op->owned_payload_offset, op->owned_payload_length,
				op->identity.record.end_rec_ptr, anchored ? prepared.page.data : NULL,
				prepared.page.data))
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		anchored = true;
		prepared.source_index = i;
		prepared.operation_count++;
	}
	if (prepared.operation_count == 0)
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	*out = prepared;
	return RF_PAGE_PROOF_DETAIL_OK;
}

static RfPageProofDetailV1
side_plan_prepare_header_v1(const RfSideOnlinePlanV1 *plan, uint8 instance,
										   uint32 segment_id, const char *base,
										   RfSideUndoHeaderImageV1 *out)
{
	RfSideUndoHeaderImageV1 prepared;
	PGAlignedBlock seed;
	Size scratch = sizeof(prepared) + 4 * BLCKSZ;
	const UndoSegmentHeaderData *original = (const UndoSegmentHeaderData *)base;
	uint32 first_image = UINT32_MAX, begin = 0;
	bool base_valid, observed = false, full_image = false, found = false;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || out == NULL
		|| instance == 0 || instance > 128 || segment_id == 0
		|| ((segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) + 1 != instance)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	if (scratch > plan->memory_budget || plan->memory_used > plan->memory_budget - scratch)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	memset(&prepared, 0, sizeof(prepared));
	prepared.source_index = UINT32_MAX;
	base_valid = base != NULL && UndoSegmentHeader_identity_matches(base, segment_id, instance);
	for (uint32 i = 0; i < plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];
		uint16 slot;

		if (side_plan_slot_operation(op, instance, segment_id, &slot))
			found = true;
		if (op->kind == RF_SIDE_ONLINE_OPERATION_UNDO && op->undo.instance == instance
			&& op->undo.segment_id == segment_id) {
			found = true;
			if (op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE && base != NULL && !base_valid)
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			if ((op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
				 || op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE)
				&& first_image == UINT32_MAX)
				first_image = i;
		}
	}
	if (!found || (!base_valid && first_image == UINT32_MAX))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	prepared.has_full_image = first_image != UINT32_MAX;
	if (first_image == UINT32_MAX)
		memcpy(seed.data, base, BLCKSZ);
	else {
		const RfSideOnlineOperationV1 *op = &plan->operations[first_image];

		if (cluster_undo_prepare_header_v1(&op->undo,
										   plan->owned_payload + op->owned_payload_offset,
										   op->owned_payload_length, NULL, seed.data)
			!= CLUSTER_UNDO_HEADER_APPLY)
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		/* Prefix state can be discarded only by this explicit REUSE, never
		 * by a numerically greater DATA generation. */
		((UndoSegmentHeaderData *)seed.data)->wrap_count
			= op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT ? 0 : op->undo.expected_generation;
		if (base_valid && original->wrap_count == ((UndoSegmentHeaderData *)seed.data)->wrap_count)
			memcpy(seed.data, base, BLCKSZ);
	}
	prepared.page = seed;
	for (uint32 i = 0; i <= plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *op
			= i == plan->operation_count ? NULL : &plan->operations[i];
		const char *target;

		if (op != NULL) {
			if (op->kind != RF_SIDE_ONLINE_OPERATION_UNDO || op->undo.instance != instance
				|| op->undo.segment_id != segment_id
				|| (op->undo.kind != CLUSTER_UNDO_KIND_SEGMENT_INIT
					&& op->undo.kind != CLUSTER_UNDO_KIND_SEGMENT_REUSE))
				continue;
			if (op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT) {
				/* INIT cannot erase a preceding incarnation in the same source. */
				if (full_image || prepared.operation_count != 0)
					return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
				for (uint32 j = begin; j < i; j++) {
					uint16 slot;
					const RfSideOnlineOperationV1 *prior = &plan->operations[j];
					if (side_plan_slot_operation(prior, instance, segment_id, &slot)
						|| (prior->kind == RF_SIDE_ONLINE_OPERATION_UNDO
							&& prior->undo.instance == instance
							&& prior->undo.segment_id == segment_id))
						return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
				}
			}
		}
		target
			= base_valid && original->wrap_count == ((UndoSegmentHeaderData *)seed.data)->wrap_count
				  ? base
				  : NULL;
		/* Before INIT there is no predecessor to prove. Its full image is
		 * the first state of generation zero and is checked in the next range. */
		if (!(op != NULL && op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT)) {
			if (side_plan_prepare_slots(plan, instance, segment_id, begin, i, seed.data, target,
										full_image, &prepared)
				!= RF_PAGE_PROOF_DETAIL_OK)
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			observed |= target != NULL;
		}
		if (op == NULL)
			break;
		if (op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE
			&& ((UndoSegmentHeaderData *)prepared.page.data)->wrap_count
				   != op->undo.expected_generation)
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		if (cluster_undo_prepare_header_v1(
				&op->undo, plan->owned_payload + op->owned_payload_offset, op->owned_payload_length,
				prepared.page.data, prepared.page.data)
			!= CLUSTER_UNDO_HEADER_APPLY)
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		seed = prepared.page;
		full_image = true;
		prepared.source_index = i;
		prepared.operation_count++;
		begin = i + 1;
	}
	if (base_valid && !observed)
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	if (base_valid && memcmp(base, prepared.page.data, BLCKSZ) == 0)
		prepared.source_index = UINT32_MAX;
	*out = prepared;
	return RF_PAGE_PROOF_DETAIL_OK;
}

RfPageProofDetailV1
rf_side_online_plan_prepare_undo_header_v1(const RfSideOnlinePlanV1 *plan, uint8 instance,
										   uint32 segment_id, const char *base,
										   RfSideUndoHeaderImageV1 *out)
{
	Size scratch = sizeof(RfSideUndoHeaderImageV1) + 4 * BLCKSZ;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || out == NULL
		|| instance == 0 || instance > 128 || segment_id == 0
		|| ((segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) + 1 != instance)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	if (scratch > plan->memory_budget || plan->memory_used > plan->memory_budget - scratch)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	if (base != NULL && (uint8)base[57] == CLUSTER_UNDO_TT_LAYOUT_V2)
		return side_plan_prepare_header_v2(plan, instance, segment_id, base, out);
	for (uint32 i = 0; i < plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];
		uint16 slot;

		if ((side_plan_slot_operation(op, instance, segment_id, &slot)
			 && ((op->kind == RF_SIDE_ONLINE_OPERATION_XACT
				  && op->xact.tt_delta.format_version == CLUSTER_XACT_TT_COMMIT_V2_VERSION)
				 || (op->kind == RF_SIDE_ONLINE_OPERATION_UNDO
					 && op->undo.format_version == CLUSTER_UNDO_TT_IDENTITY_V2_VERSION)))
			|| (op->kind == RF_SIDE_ONLINE_OPERATION_UNDO && op->undo.instance == instance
				&& op->undo.segment_id == segment_id && op->owned_payload_length == BLCKSZ
				&& (op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
					|| op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE)
				&& plan->owned_payload[op->owned_payload_offset + 57] != 0))
			return side_plan_prepare_header_v2(plan, instance, segment_id, base, out);
	}
	return side_plan_prepare_header_v1(plan, instance, segment_id, base, out);
}

/* Reconstruct only the selected record's causal prefix. The sealed source and
 * all retained ownership remain unchanged; this returns no replay authority. */
static RfPageProofDetailV1
side_plan_prepare_undo_record(const RfSideOnlinePlanV1 *plan, uint32 index,
	const RfPageOnlineRecordIdentityV1 *identity, const char *base, bool header_only,
	bool allow_history, RfSideUndoHeaderImageV1 *out)
{
	const RfSideOnlineOperationV1 *operation;
	RfSideOnlinePlanV1 prefix;
	uint8 instance;
	uint32 segment;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || plan->failed
		|| plan->purpose != RF_SIDE_PLAN_RECOVERY || out == NULL || identity == NULL
		|| index >= plan->operation_count)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	operation = &plan->operations[index];
	if ((operation->history_only && !allow_history) || operation->purpose != RF_SIDE_PLAN_RECOVERY
		|| identity->reserved_zero != 0
		|| identity->participant_index != operation->identity.participant_index
		|| memcmp(&identity->record, &operation->identity.record, sizeof(identity->record)) != 0
		|| rf_side_online_plan_origin_operation_count_v1(plan, identity->record.origin_thread)
			   == UINT32_MAX)
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	/* Bound only a private view, after validating the complete original source. */
	prefix = *plan;
	prefix.operation_count = index + 1;
	if (operation->kind == RF_SIDE_ONLINE_OPERATION_UNDO) {
		instance = operation->undo.instance;
		segment = operation->undo.segment_id;
		if (!header_only
			&& (operation->undo.kind == CLUSTER_UNDO_KIND_BLOCK_WRITE
				|| operation->undo.kind == CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI))
			return rf_side_online_plan_prepare_undo_block_v1(&prefix, instance, segment,
				operation->undo.block_no, out);
	} else if (operation->kind == RF_SIDE_ONLINE_OPERATION_XACT
			   && operation->xact.kind == RF_SIDE_XACT_COMMIT && operation->xact.has_tt_delta) {
		instance = operation->xact.tt_delta.instance;
		segment = operation->xact.tt_delta.segment_id;
	} else if (header_only && operation->kind == RF_SIDE_ONLINE_OPERATION_XACT
			   && operation->xact.kind == RF_SIDE_XACT_ABORT) {
		RfSideOnlineOperationV1 exported;
		ClusterUndoDecoded target;

		if (!rf_side_online_plan_operation_v1(plan, index, &exported)
			|| !rf_side_online_plan_abort_target_v1(plan, &exported, &target))
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		instance = target.instance;
		segment = target.segment_id;
	} else
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	/* A later full image or terminal cannot supply this prefix's base. */
	return rf_side_online_plan_prepare_undo_header_v1(&prefix, instance, segment, base, out);
}

RfPageProofDetailV1
rf_side_online_plan_prepare_undo_record_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
	const RfPageOnlineRecordIdentityV1 *identity, const char *base, RfSideUndoHeaderImageV1 *out)
{
	return side_plan_prepare_undo_record(plan, index, identity, base, false, false, out);
}

RfPageProofDetailV1
rf_side_online_plan_prepare_undo_record_header_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
	const RfPageOnlineRecordIdentityV1 *identity, const char *base, RfSideUndoHeaderImageV1 *out)
{
	return side_plan_prepare_undo_record(plan, index, identity, base, true, false, out);
}

RfPageProofDetailV1
rf_side_online_plan_prepare_undo_record_input_header_v1(
	const RfSideOnlinePlanV1 *plan, uint32 index, const RfPageOnlineRecordIdentityV1 *identity,
	const char *base, RfSideUndoHeaderImageV1 *out)
{
	return side_plan_prepare_undo_record(plan, index, identity, base, true, true, out);
}

RfPageProofDetailV1
rf_side_online_plan_prepare_undo_head_block_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
	const RfPageOnlineRecordIdentityV1 *identity, RfSideUndoBlockImageV1 *out)
{
	const RfSideOnlineOperationV1 *op;
	RfSideOnlinePlanV1 prefix;
	uint32 segment, block;
	uint16 slot, row;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || plan->failed
		|| plan->purpose != RF_SIDE_PLAN_RECOVERY || index >= plan->operation_count
		|| identity == NULL || out == NULL)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	op = &plan->operations[index];
	if (op->history_only || op->purpose != RF_SIDE_PLAN_RECOVERY
		|| op->kind != RF_SIDE_ONLINE_OPERATION_UNDO
		|| op->undo.kind != CLUSTER_UNDO_KIND_TT_SET_HEAD || identity->reserved_zero != 0
		|| identity->participant_index != op->identity.participant_index
		|| memcmp(&identity->record, &op->identity.record, sizeof(identity->record)) != 0
		|| rf_side_online_plan_origin_operation_count_v1(plan, identity->record.origin_thread)
			   == UINT32_MAX
		|| !(op->undo.format_version == CLUSTER_UNDO_TT_IDENTITY_V2_VERSION
				 ? cluster_undo_preflight_tt_v2(&op->undo) : cluster_undo_preflight(&op->undo))
		|| !uba_decode_record(op->undo.first_undo_block, &segment, &block, &slot, &row))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	/* Only DATA before the selected head can prove that head's predecessor. */
	prefix = *plan;
	prefix.operation_count = index;
	return rf_side_online_plan_prepare_undo_block_v1(&prefix, op->undo.instance, segment, block, out);
}

typedef struct SideSpaceSourceInput {
	ClusterSpaceIdentityKey key;
	ClusterSpaceRecoveryInput input;
} SideSpaceSourceInput;

static int
side_space_input_compare(const void *a, const void *b)
{
	const RelFileLocator *left = &((const SideSpaceSourceInput *)a)->key.locator;
	const RelFileLocator *right = &((const SideSpaceSourceInput *)b)->key.locator;

	if (left->spcOid != right->spcOid)
		return left->spcOid < right->spcOid ? -1 : 1;
	if (left->dbOid != right->dbOid)
		return left->dbOid < right->dbOid ? -1 : 1;
	return left->relNumber < right->relNumber ? -1 : left->relNumber > right->relNumber ? 1 : 0;
}

static RfPageProofDetailV1
side_space_sources_seal(RfSideOnlinePlanV1 *plan)
{
	SideSpaceSourceInput *entries = NULL;
	ClusterSpaceRecoveryInput *inputs = NULL;
	ClusterSpaceIdentityKey *targets = NULL;
	uint32 *order = NULL;
	uint32 count = 0, next = 0, target_count = 0;
	Size bytes, retained;
	size_t scratch;
	RfPageProofDetailV1 detail = RF_PAGE_PROOF_DETAIL_VERSION_MISMATCH;

	for (uint32 i = 0; i < plan->operation_count; i++) {
		uint32 n = side_operation_replay_space_count(&plan->operations[i]);

		if (n > UINT32_MAX - count)
			return RF_PAGE_PROOF_DETAIL_CAPACITY;
		count += n;
	}
	if (count == 0)
		return RF_PAGE_PROOF_DETAIL_OK;
	if (plan->database_incarnation == 0)
		return RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
	if (count > plan->memory_budget
					/ (sizeof(*entries) + sizeof(*inputs) + sizeof(*targets) + sizeof(*order)))
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	bytes = (Size)count * (sizeof(*entries) + sizeof(*inputs) + sizeof(*targets) + sizeof(*order));
	retained = (Size)count * sizeof(*targets);
	scratch = cluster_space_recovery_scratch_bytes(count);
	if (scratch == 0 || scratch > SIZE_MAX - bytes)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	bytes += scratch;
	if (bytes > plan->memory_budget || plan->memory_used > plan->memory_budget - bytes)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	entries = side_alloc0((Size)count * sizeof(*entries));
	inputs = side_alloc0((Size)count * sizeof(*inputs));
	targets = side_alloc0(retained);
	order = side_alloc0((Size)count * sizeof(*order));
	if (entries == NULL || inputs == NULL || targets == NULL || order == NULL) {
		detail = RF_PAGE_PROOF_DETAIL_OOM;
		goto done;
	}
	for (uint32 i = 0; i < plan->operation_count; i++)
		for (uint32 j = 0; j < side_operation_replay_space_count(&plan->operations[i]); j++) {
			SideSpaceSourceInput *entry = &entries[next++];

			if (!side_operation_space_input(plan, &plan->operations[i], j, &entry->key,
											&entry->input)
				|| entry->key.database_incarnation != plan->database_incarnation) {
				detail = RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
				goto done;
			}
		}
	qsort(entries, count, sizeof(*entries), side_space_input_compare);
	for (uint32 first = 0; first < count;) {
		uint32 end = first + 1;

		while (end < count && side_space_input_compare(&entries[first], &entries[end]) == 0)
			end++;
		for (uint32 i = first; i < end; i++)
			inputs[i - first] = entries[i].input;
		if (!cluster_space_recovery_order(inputs, end - first, &entries[first].key, order))
			goto done;
		targets[target_count++] = entries[first].key;
		first = end;
	}
	plan->space_targets = targets;
	plan->space_target_count = target_count;
	plan->memory_used += retained;
	targets = NULL;
	detail = RF_PAGE_PROOF_DETAIL_OK;
done:
	if (order != NULL)
		side_free(order);
	if (targets != NULL)
		side_free(targets);
	if (inputs != NULL)
		side_free(inputs);
	if (entries != NULL)
		side_free(entries);
	return detail;
}

/* The native record has no incarnation. Match the full source and locator
 * to a subsequent typed CREATE; PAGE users must additionally match every
 * version edge to that typed incarnation and respect its creation boundary. */
static bool
side_pi_creation(const RfSideOnlinePlanV1 *plan, uint32 index,
				 ClusterSpaceStructureChange *change, uint32 *typed_index)
{
	const RfSideOnlineOperationV1 *op = &plan->operations[index];
	xl_smgr_create create;

	if (op->kind != RF_SIDE_ONLINE_OPERATION_NATIVE_STRUCTURE
		|| op->owned_payload_length != sizeof(create)
		|| op->owned_payload_offset > plan->owned_payload_bytes
		|| sizeof(create) > plan->owned_payload_bytes - op->owned_payload_offset)
		return false;
	memcpy(&create, plan->owned_payload + op->owned_payload_offset, sizeof(create));
	for (uint32 j = index + 1; j < plan->operation_count; j++) {
		const RfSideOnlineOperationV1 *next = &plan->operations[j];

		if (next->identity.participant_index != op->identity.participant_index)
			continue;
		if (next->kind == RF_SIDE_ONLINE_OPERATION_NATIVE_STRUCTURE) {
			xl_smgr_create other;
			memcpy(&other, plan->owned_payload + next->owned_payload_offset, sizeof(other));
			if (RelFileLocatorEquals(create.rlocator, other.rlocator))
				return false;
		}
		if (next->kind != RF_SIDE_ONLINE_OPERATION_SPACE
			|| next->route.normalized_info != XLOG_SMGR_SPACE_IDENTITY
			|| !RelFileLocatorEquals(create.rlocator, next->space_key.locator))
			continue;
		if (next->source_xid != op->source_xid
			|| next->identity.record.read_rec_ptr < op->identity.record.end_rec_ptr
			|| !cluster_space_structure_wal_decode(
				plan->owned_payload + next->owned_payload_offset,
				next->owned_payload_length, change)
			|| change->identity.action != CLUSTER_SPACE_WAL_CREATE)
			return false;
		*typed_index = j;
		return true;
	}
	return false;
}

static bool
side_pi_structures_covered(const RfSideOnlinePlanV1 *plan)
{
	for (uint32 i = 0; i < plan->operation_count; i++) {
		ClusterSpaceStructureChange change;
		uint32 typed;

		if (plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_NATIVE_STRUCTURE
			&& !side_pi_creation(plan, i, &change, &typed))
			return false;
	}
	return true;
}

bool
rf_side_online_plan_page_lifecycle_v1(const RfSideOnlinePlanV1 *plan,
									const RfPageOnlineTargetViewV1 *target)
{
	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| plan->purpose != RF_SIDE_PLAN_PI_CONTRIBUTIONS || target == NULL
		|| target->page_identity.system_identifier != plan->system_identifier
		|| memcmp(target->page_identity.storage_uuid, plan->storage_uuid, 16) != 0)
		return false;
	for (uint32 i = 0; i < plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];
		ClusterSpaceStructureChange change;
		const RfContributorVectorV1 *contributors = target->contributors;
		uint32 typed;

		if (op->kind != RF_SIDE_ONLINE_OPERATION_NATIVE_STRUCTURE)
			continue;
		if (!side_pi_creation(plan, i, &change, &typed))
			return false;
		if (!RelFileLocatorEquals(target->page_identity.locator, change.identity.result.key.locator))
			continue;
		/* Fork creation/lifecycle for this locator must be proved too; a
		 * MAIN creation does not grant an unrelated VM/FSM incarnation. */
		if (contributors == NULL || contributors->edge_count == 0 || contributors->edges == NULL)
			return false;
		for (uint32 e = 0; e < contributors->edge_count; e++) {
			const RfPageStableEdgeInputV1 *edge = &contributors->edges[e];
			const RfSideOnlineOperationV1 *creation = &plan->operations[typed];

			if (!rf_page_identity_equal_v1(&edge->page_identity, &target->page_identity)
				|| memcmp(edge->edge.result_incarnation, change.identity.result.incarnation, 16) != 0
				|| (edge->edge.before_kind == RF_PAGE_STATE_PRESENT
					&& memcmp(edge->edge.before.segment_incarnation,
							  change.identity.result.incarnation, 16) != 0)
				|| (edge->participant_index == creation->identity.participant_index
					&& edge->record_identity.read_rec_ptr < creation->identity.record.end_rec_ptr))
				return false;
		}
	}
	return true;
}

RfPageProofDetailV1
rf_side_online_plan_seal_v1(RfSideOnlinePlanV1 *plan)
{
	uint32 i;
	RfPageProofDetailV1 detail;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || plan->sealed)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	if (plan->failed)
		return RF_PAGE_PROOF_DETAIL_COMPONENT_INCOMPLETE;
	for (i = 0; i < plan->participant_count; i++) {
		const RfContributorStreamCutV1 *cut = &plan->physical_cuts[i];
		bool empty = (cut->flags & RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY) != 0;

		if ((empty && plan->participant_seen[i])
			|| (!empty
				&& (!plan->participant_seen[i]
					|| plan->last_record_end[i] != cut->scan_end_exclusive)))
			return RF_PAGE_PROOF_DETAIL_SOURCE_GAP;
	}
	if (plan->purpose == RF_SIDE_PLAN_PI_CONTRIBUTIONS && !side_pi_structures_covered(plan))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	detail = side_space_sources_seal(plan);
	if (detail != RF_PAGE_PROOF_DETAIL_OK)
		return detail;
	plan->sealed = true;
	return RF_PAGE_PROOF_DETAIL_OK;
}

uint32
rf_side_online_plan_operation_count_v1(const RfSideOnlinePlanV1 *plan)
{
	return plan != NULL && plan->magic == RF_SIDE_ONLINE_PLAN_MAGIC && plan->sealed
			   ? plan->operation_count
			   : 0;
}

uint32
rf_side_online_plan_space_target_count_v1(const RfSideOnlinePlanV1 *plan)
{
	return plan != NULL && plan->magic == RF_SIDE_ONLINE_PLAN_MAGIC && plan->sealed
			   ? plan->space_target_count
			   : UINT32_MAX;
}

uint32
rf_side_online_plan_space_contribution_count_v1(const RfSideOnlinePlanV1 *plan, uint32 operation)
{
	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| operation >= plan->operation_count)
		return UINT32_MAX;
	return side_operation_space_count(&plan->operations[operation]);
}

bool
rf_side_online_plan_contribution_owners_v1(const RfSideOnlinePlanV1 *plan, uint32 operation,
										   RfSideContributionOwnersV1 *out)
{
	const RfSideOnlineOperationV1 *op;
	RfSideContributionOwnersV1 result = { 0 };

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| operation >= plan->operation_count || out == NULL)
		return false;
	op = &plan->operations[operation];
	/* Feed decoded every component under the original route and forbade
	 * routed PAGE references without an owner. Do not turn a new typed kind
	 * into an empty PCM census by default. */
	switch (op->kind) {
	case RF_SIDE_ONLINE_OPERATION_SPACE:
		result.owners = RF_SIDE_CONTRIBUTION_SPACE;
		break;
	case RF_SIDE_ONLINE_OPERATION_XACT:
		switch (op->xact.kind) {
		case RF_SIDE_XACT_COMMIT:
			result.owners = RF_SIDE_CONTRIBUTION_UNDO_HEADER | RF_SIDE_CONTRIBUTION_TERMINAL;
			if (op->xact.pi_read_only) {
				if (op->xact.invalidation_count != 0
					|| XactCompletionRelcacheInitFileInval(op->xact.xinfo))
					result.owners |= RF_SIDE_CONTRIBUTION_INVALIDATION;
				if (op->xact.relation_count != 0)
					result.owners |= RF_SIDE_CONTRIBUTION_NATIVE_STRUCTURE;
				/* Native pgstat deletion remains its original completion
				 * owner's duty, even without any completion flags. */
				if ((op->xact.xinfo & (XACT_COMPLETION_FORCE_SYNC_COMMIT
					| XACT_COMPLETION_APPLY_FEEDBACK | XACT_XINFO_HAS_AE_LOCKS
					| XACT_XINFO_HAS_DROPPED_STATS)) != 0)
					result.owners |= RF_SIDE_CONTRIBUTION_COMPLETION;
			}
			break;
		case RF_SIDE_XACT_ABORT:
			/* Its TT transition is a separate original UNDO record. */
			result.owners = RF_SIDE_CONTRIBUTION_TERMINAL;
			break;
		case RF_SIDE_XACT_PREPARE:
		case RF_SIDE_XACT_COMMIT_PREPARED:
		case RF_SIDE_XACT_ABORT_PREPARED:
			result.owners = RF_SIDE_CONTRIBUTION_UNDO_HEADER | RF_SIDE_CONTRIBUTION_TERMINAL
							| RF_SIDE_CONTRIBUTION_PREPARED;
			break;
		default:
			return false;
		}
		break;
	case RF_SIDE_ONLINE_OPERATION_UNDO:
		switch (op->undo.kind) {
		case CLUSTER_UNDO_KIND_SEGMENT_INIT:
		case CLUSTER_UNDO_KIND_SEGMENT_REUSE:
			result.owners = RF_SIDE_CONTRIBUTION_UNDO_HEADER | RF_SIDE_CONTRIBUTION_UNDO_BLOCK;
			break;
		case CLUSTER_UNDO_KIND_TT_BIND:
		case CLUSTER_UNDO_KIND_TT_COMMIT:
		case CLUSTER_UNDO_KIND_TT_ABORT:
		case CLUSTER_UNDO_KIND_TT_SET_HEAD:
		case CLUSTER_UNDO_KIND_TT_CTRC_RELEASE:
		case CLUSTER_UNDO_KIND_SEGMENT_RECYCLE:
			result.owners = RF_SIDE_CONTRIBUTION_UNDO_HEADER;
			break;
		case CLUSTER_UNDO_KIND_BLOCK_WRITE:
		case CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI:
			result.owners = RF_SIDE_CONTRIBUTION_UNDO_BLOCK;
			break;
		default:
			return false;
		}
		break;
	case RF_SIDE_ONLINE_OPERATION_PROJECTION:
		switch (op->projection.kind) {
		case CLUSTER_SIDE_PROJECTION_CLOG:
			result.owners = RF_SIDE_CONTRIBUTION_CLOG;
			break;
		case CLUSTER_SIDE_PROJECTION_MULTIXACT:
			result.owners = RF_SIDE_CONTRIBUTION_MULTIXACT;
			break;
		case CLUSTER_SIDE_PROJECTION_COMMIT_TS:
			result.owners = RF_SIDE_CONTRIBUTION_COMMIT_TS;
			break;
		default:
			return false;
		}
		break;
	case RF_SIDE_ONLINE_OPERATION_NATIVE_CONTROL:
		result.owners = RF_SIDE_CONTRIBUTION_NATIVE_CONTROL;
		break;
	case RF_SIDE_ONLINE_OPERATION_NATIVE_STRUCTURE:
		result.owners = RF_SIDE_CONTRIBUTION_NATIVE_STRUCTURE;
		break;
	default:
		return false;
	}
	result.space_locator_count = side_operation_space_count(op);
	if (result.space_locator_count != 0)
		result.owners |= RF_SIDE_CONTRIBUTION_SPACE;
	*out = result;
	return true;
}

static bool
side_space_input_contribution(const ClusterSpaceRecoveryInput *input,
							  RfSideSpaceContributionV1 *out)
{
	RfSideSpaceContributionV1 contribution = { 0 };
	if (input->length == CLUSTER_SPACE_RESERVATION_WAL_BYTES) {
		ClusterSpaceReservationChange change;

		if (!cluster_space_reservation_wal_decode(input->data, input->length, &change)
			|| change.action != CLUSTER_SPACE_RESERVATION_ADVANCE)
			return false;
		contribution.result = change.result.identity;
		contribution.result_token[1] = change.result_token;
		contribution.page_mask = 2;
	} else {
		ClusterSpaceStructureChange change;

		if (!cluster_space_structure_wal_decode(input->data, input->length, &change))
			return false;
		contribution.result = change.identity.result;
		contribution.result_token[0] = change.identity.result_token;
		contribution.result_token[1] = change.reservation.result_token;
		contribution.page_mask = 3;
	}
	*out = contribution;
	return true;
}

bool
rf_side_online_plan_space_contribution_v1(const RfSideOnlinePlanV1 *plan, uint32 operation,
										  uint32 locator_index, RfSideSpaceContributionV1 *out)
{
	ClusterSpaceIdentityKey key;
	ClusterSpaceRecoveryInput input;
	uint32 count = rf_side_online_plan_space_contribution_count_v1(plan, operation);

	if (out == NULL || count == UINT32_MAX || locator_index >= count
		|| plan->database_incarnation == 0
		|| !side_operation_space_input(plan, &plan->operations[operation], locator_index, &key,
									   &input)
		|| key.database_incarnation != plan->database_incarnation)
		return false;
	return side_space_input_contribution(&input, out);
}

static bool
side_space_ancestry(const RfSideOnlinePlanV1 *plan, const ClusterSpaceIdentityKey *key,
					BlockNumber block, uint32 ancestor_operation, uint32 completed_operation,
					bool *terminal, RfSideSpaceTerminalV1 *selected, const uint8 incarnation[16],
					RfSideSpaceIncarnationEndV1 *ended)
{
	ClusterSpaceRecoveryInput *inputs = NULL;
	uint32 *operations = NULL, *order = NULL;
	RfSideSpaceContributionV1 ancestor = { 0 }, completed = { 0 };
	RfSideSpaceIncarnationEndV1 ending = { 0 };
	uint32 count = 0, next = 0;
	uint32 ancestor_position = UINT32_MAX, completed_position = UINT32_MAX;
	uint32 last_position = UINT32_MAX;
	uint32 end_position = UINT32_MAX;
	bool ancestor_found = false, completed_found = false, covered = false;
	uint8 previous_result[CLUSTER_SPACE_RESERVATION_BYTES];
	uint64 previous_token = 0;
	Size bytes;
	size_t scratch;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || key == NULL
		|| block > 1 || plan->database_incarnation == 0
		|| (selected == NULL && completed_operation >= plan->operation_count)
		|| (selected == NULL && ended == NULL
			&& (terminal == NULL || ancestor_operation >= plan->operation_count))
		|| (ended != NULL && (incarnation == NULL || !side_bytes_nonzero(incarnation, 16)))
		|| key->database_incarnation != plan->database_incarnation
		|| !side_space_key_matches_plan(plan, key))
		return false;
	/* Replay deliberately omits history. Ancestry cannot: validate every
	 * retained typed input for this locator before considering either end. */
	for (uint32 i = 0; i < plan->operation_count; i++)
		for (uint32 j = 0; j < side_operation_space_count(&plan->operations[i]); j++) {
			ClusterSpaceIdentityKey observed;
			ClusterSpaceRecoveryInput input;
			RfSideSpaceContributionV1 contribution;

			if (!side_operation_space_input(plan, &plan->operations[i], j, &observed, &input))
				return false;
			if (!RelFileLocatorEquals(observed.locator, key->locator))
				continue;
			if (observed.database_incarnation != key->database_incarnation || count == UINT32_MAX)
				return false;
			count++;
			if (i != ancestor_operation && i != completed_operation)
				continue;
			if (!rf_side_online_plan_space_contribution_v1(plan, i, j, &contribution)
				|| (contribution.page_mask & (1u << block)) == 0)
				return false;
			if (i == ancestor_operation) {
				if (ancestor_found)
					return false;
				ancestor = contribution;
				ancestor_found = true;
			}
			if (i == completed_operation) {
				if (completed_found)
					return false;
				completed = contribution;
				completed_found = true;
			}
		}
	if ((selected == NULL && !completed_found)
		|| (selected == NULL && ended == NULL
			&& (!ancestor_found
				|| memcmp(ancestor.result.incarnation, completed.result.incarnation, 16) != 0))
		|| count == 0
		|| count > plan->memory_budget / (sizeof(*inputs) + sizeof(*operations) + sizeof(*order)))
		return false;
	bytes = (Size)count * (sizeof(*inputs) + sizeof(*operations) + sizeof(*order));
	scratch = cluster_space_recovery_scratch_bytes(count);
	if (scratch == 0 || scratch > SIZE_MAX - bytes)
		return false;
	bytes += scratch;
	if (bytes > plan->memory_budget || plan->memory_used > plan->memory_budget - bytes)
		return false;
	inputs = side_alloc0((Size)count * sizeof(*inputs));
	operations = side_alloc0((Size)count * sizeof(*operations));
	order = side_alloc0((Size)count * sizeof(*order));
	if (inputs == NULL || operations == NULL || order == NULL)
		goto done;
	for (uint32 i = 0; i < plan->operation_count; i++)
		for (uint32 j = 0; j < side_operation_space_count(&plan->operations[i]); j++) {
			ClusterSpaceIdentityKey observed;
			ClusterSpaceRecoveryInput input;
			if (!side_operation_space_input(plan, &plan->operations[i], j, &observed, &input))
				goto done;
			if (!RelFileLocatorEquals(observed.locator, key->locator))
				continue;
			if (next >= count)
				goto done;
			inputs[next] = input;
			operations[next++] = i;
		}
	if (next != count || !cluster_space_recovery_order(inputs, count, key, order))
		goto done;
	for (uint32 i = 0; i < count; i++) {
		uint32 index = order[i];
		ClusterSpaceReservationChange change;
		ClusterSpaceStructureChange structure = { 0 };
		uint8 before[CLUSTER_SPACE_RESERVATION_BYTES];

		if (inputs[index].length == CLUSTER_SPACE_RESERVATION_WAL_BYTES) {
			if (!cluster_space_reservation_wal_decode(inputs[index].data, inputs[index].length,
													  &change))
				goto done;
		} else {
			if (!cluster_space_structure_wal_decode(inputs[index].data, inputs[index].length,
													&structure))
				goto done;
			change = structure.reservation;
		}
		/* Recovery ordering permits survivor-owned gaps, but this query has
		 * no durable target proof for them. Require every retained edge,
		 * including structural ones, to continue the exact reservation. */
		if (i > 0
			&& (previous_token != change.before_token
				|| !cluster_space_reservation_encode(&change.before, before, sizeof(before))
				|| memcmp(previous_result, before, sizeof(before)) != 0))
			goto done;
		if (!cluster_space_reservation_encode(&change.result, previous_result,
											  sizeof(previous_result)))
			goto done;
		previous_token = change.result_token;
		if (ended != NULL) {
			/* A later reuse of the old UUID cannot inherit an earlier end. */
			if (end_position != UINT32_MAX
				&& ((change.before.identity.state == CLUSTER_SPACE_IDENTITY_LIVE
					 && memcmp(change.before.identity.incarnation, incarnation, 16) == 0)
					|| (change.result.identity.state == CLUSTER_SPACE_IDENTITY_LIVE
						&& memcmp(change.result.identity.incarnation, incarnation, 16) == 0)))
				goto done;
			if ((structure.identity.action == CLUSTER_SPACE_WAL_TRUNCATE
				 || structure.identity.action == CLUSTER_SPACE_WAL_TOMBSTONE)
				&& memcmp(structure.identity.expected.incarnation, incarnation, 16) == 0) {
				if (end_position != UINT32_MAX)
					goto done;
				end_position = i;
				ending.operation = operations[index];
				ending.change = structure;
			}
		}
		if (block == 0 && inputs[index].length == CLUSTER_SPACE_RESERVATION_WAL_BYTES)
			continue;
		if (operations[index] == ancestor_operation)
			ancestor_position = i;
		if (operations[index] == completed_operation)
			completed_position = i;
		last_position = i;
	}
	if (selected != NULL) {
		RfSideSpaceTerminalV1 result = { 0 };
		if (last_position == UINT32_MAX
			|| !side_space_input_contribution(&inputs[order[last_position]], &result.contribution))
			goto done;
		result.operation = operations[order[last_position]];
		*selected = result;
	} else if (ended != NULL) {
		if (end_position == UINT32_MAX || completed_position == UINT32_MAX
			|| end_position > completed_position)
			goto done;
		ending.terminal = completed_position == last_position;
		*ended = ending;
	} else {
		if (ancestor_position == UINT32_MAX || completed_position == UINT32_MAX
			|| ancestor_position > completed_position)
			goto done;
		*terminal = completed_position == last_position;
	}
	covered = true;
done:
	if (order != NULL)
		side_free(order);
	if (operations != NULL)
		side_free(operations);
	if (inputs != NULL)
		side_free(inputs);
	return covered;
}

bool
rf_side_online_plan_space_covers_v1(const RfSideOnlinePlanV1 *plan,
									const ClusterSpaceIdentityKey *key, BlockNumber block,
									uint32 ancestor_operation, uint32 completed_operation,
									bool *terminal)
{
	return side_space_ancestry(plan, key, block, ancestor_operation, completed_operation, terminal,
							   NULL, NULL, NULL);
}

bool
rf_side_online_plan_space_terminal_v1(const RfSideOnlinePlanV1 *plan,
									  const ClusterSpaceIdentityKey *key, BlockNumber block,
									  RfSideSpaceTerminalV1 *out)
{
	return out != NULL
		   && side_space_ancestry(plan, key, block, UINT32_MAX, UINT32_MAX, NULL, out, NULL, NULL);
}

bool
rf_side_online_plan_pi_storage_lifecycle_v1(const RfSideOnlinePlanV1 *plan,
	const RfPageOnlineTargetViewV1 *target, const ClusterWalSourceRef *sources,
	uint32 count, const RfSidePiStorageCaptureV1 *capture)
{
	ClusterSpaceIdentityKey key = {0};
	RfSideSpaceTerminalV1 terminal;
	RfSideSpaceContributionV1 captured = {0};
	uint32 captured_operation = UINT32_MAX;
	bool last, typed_seen = false, identity_seen = false, incarnation_ended = false;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| plan->failed || plan->purpose != RF_SIDE_PLAN_PI_CONTRIBUTIONS
		|| target == NULL || sources == NULL || count != plan->participant_count || count == 0
		|| plan->database_incarnation == 0 || target->page_identity.forknum == SPACE_FORKNUM
		|| !rf_page_version_present_v1(&target->expected_result)
		|| !rf_side_online_plan_page_lifecycle_v1(plan, target))
		return false;
	key.system_identifier = plan->system_identifier;
	key.database_incarnation = plan->database_incarnation;
	memcpy(key.storage_uuid, plan->storage_uuid, 16);
	key.locator = target->page_identity.locator;
	for (uint32 i = 0; i < count; i++) {
		const ClusterWalSourceRef *source = &sources[i];
		const RfContributorStreamCutV1 *cut = &plan->physical_cuts[i];
		if (source->claim.identity.system_identifier != key.system_identifier
			|| source->claim.database_incarnation != key.database_incarnation
			|| memcmp(source->claim.identity.storage_uuid, key.storage_uuid, 16) != 0
			|| source->claim.identity.origin_thread_id != cut->failed_thread
			|| source->claim.identity.origin_owner_incarnation == 0
			|| source->claim.identity.origin_owner_incarnation != cut->origin_owner_incarnation
			|| source->timeline != cut->timeline_id)
			return false;
	}
	if (capture != NULL
		&& (capture->key.system_identifier != key.system_identifier
			|| capture->key.database_incarnation != key.database_incarnation
			|| memcmp(capture->key.storage_uuid, key.storage_uuid, 16) != 0
			|| !RelFileLocatorEquals(capture->key.locator, key.locator)
			|| memcmp(capture->incarnation, target->expected_result.segment_incarnation, 16) != 0
			|| capture->token == 0 || capture->token == UINT64_MAX
			|| capture->batch_id == 0 || capture->origin_boot == 0 || capture->origin_node < 0))
		return false;
	for (uint32 i = 0; i < plan->operation_count; i++)
		for (uint32 j = 0; j < side_operation_space_count(&plan->operations[i]); j++) {
			ClusterSpaceIdentityKey observed;
			ClusterSpaceRecoveryInput input;
			if (!side_operation_space_input(plan, &plan->operations[i], j, &observed, &input))
				return false;
			if (!RelFileLocatorEquals(observed.locator, key.locator))
				continue;
			typed_seen = true;
			if (input.length == CLUSTER_SPACE_STRUCTURE_WAL_BYTES) {
				ClusterSpaceStructureChange change;
				identity_seen = true;
				if (!cluster_space_structure_wal_decode(input.data, input.length, &change))
					return false;
				if ((change.identity.action == CLUSTER_SPACE_WAL_TRUNCATE
					 || change.identity.action == CLUSTER_SPACE_WAL_TOMBSTONE)
					&& memcmp(change.identity.expected.incarnation,
						target->expected_result.segment_incarnation, 16) == 0) {
					/* Matching endpoint UUIDs cannot bridge an intervening
					 * TRUNCATE or a later reuse of a tombstoned incarnation. */
					if (change.identity.action == CLUSTER_SPACE_WAL_TRUNCATE)
						return false;
					incarnation_ended = true;
				}
			}
		}
	/* A receiver covers an already authenticated DATA fact, including the
	 * original resident-identity producer. An empty retained SPACE set is
	 * not a replacement identity for a new file observation. */
	if (!typed_seen)
		return capture == NULL;
	/* A resident producer may predate the retained input's SPACE0 edge.
	 * Cover any retained ADVANCE-only history through the original strict
	 * SPACE1 ancestry; it cannot supply a new captured SPACE0 identity. */
	if (!identity_seen)
		return capture == NULL
			&& rf_side_online_plan_space_terminal_v1(plan, &key, 1, &terminal)
			&& terminal.contribution.result.state == CLUSTER_SPACE_IDENTITY_LIVE
			&& memcmp(terminal.contribution.result.incarnation,
				target->expected_result.segment_incarnation, 16) == 0;
	if (!rf_side_online_plan_space_terminal_v1(plan, &key, 0, &terminal)
		|| memcmp(terminal.contribution.result.incarnation,
				  target->expected_result.segment_incarnation, 16) != 0)
		return false;
	/* A captured SPACE0 token selects an exact retained identity, never a
	 * PAGE token or a numerical predecessor. Ancestry includes history. */
	if (capture != NULL) {
		for (uint32 i = 0; i < plan->operation_count; i++)
			for (uint32 j = 0; j < side_operation_space_count(&plan->operations[i]); j++) {
				RfSideSpaceContributionV1 item;
				if (!rf_side_online_plan_space_contribution_v1(plan, i, j, &item))
					return false;
				if ((item.page_mask & 1) == 0 || item.result_token[0] != capture->token
					|| !RelFileLocatorEquals(item.result.key.locator, key.locator)
					|| memcmp(item.result.incarnation, capture->incarnation, 16) != 0)
					continue;
				if (captured_operation != UINT32_MAX
					|| item.result.state != CLUSTER_SPACE_IDENTITY_LIVE)
					return false;
				captured = item;
				captured_operation = i;
			}
		if (captured_operation == UINT32_MAX
			|| !rf_side_online_plan_space_covers_v1(plan, &key, 0, captured_operation,
				terminal.operation, &last) || !last)
			return false;
	}
	if (terminal.contribution.result.state == CLUSTER_SPACE_IDENTITY_LIVE)
		return !incarnation_ended;
	if (terminal.contribution.result.state == CLUSTER_SPACE_IDENTITY_TOMBSTONED) {
		RfSideSpaceIncarnationEndV1 end;
		RfSideOnlineOperationV1 operation;
		xl_xact_parsed_commit parsed;
		uint32 markers = 0;
		if (!rf_side_online_plan_space_incarnation_end_v1(plan, &key,
				target->expected_result.segment_incarnation, terminal.operation, &end)
			|| !end.terminal || end.operation != terminal.operation
			|| end.change.identity.action != CLUSTER_SPACE_WAL_TOMBSTONE
			|| !rf_side_online_plan_operation_v1(plan, end.operation, &operation)
			|| operation.kind != RF_SIDE_ONLINE_OPERATION_XACT
			|| operation.identity.record.rmid != RM_XACT_ID
			|| (operation.identity.record.info & XLOG_XACT_OPMASK) != XLOG_XACT_COMMIT
			|| operation.identity.participant_index >= count
			|| !ParseCommitRecord(operation.identity.record.info,
				(xl_xact_commit *)operation.owned_payload, operation.owned_payload_length, &parsed))
			return false;
		if (capture != NULL) {
			const ClusterWalSourceRef *source = &sources[operation.identity.participant_index];
			uint8 before[CLUSTER_SPACE_IDENTITY_BYTES], expected[CLUSTER_SPACE_IDENTITY_BYTES];
			if (end.change.identity.before_token != capture->token
				|| source->claim.identity.origin_node_id != capture->origin_node
				|| source->claim.identity.origin_owner_incarnation != capture->origin_boot
				|| !cluster_space_identity_encode(&end.change.identity.expected, before, sizeof(before))
				|| !cluster_space_identity_encode(&captured.result, expected, sizeof(expected))
				|| memcmp(before, expected, sizeof(before)) != 0)
				return false;
		}
		/* The authenticated DATA fact can be covered at a peer without a
		 * fresh KO capture. The marker here is ancestry, not publication ACK. */
		for (int i = 0; i < parsed.nmsgs; i++) {
			const SharedInvalidationMessage *message = &parsed.msgs[i];
			if (message->id != SHAREDINVALKO_COMMIT_ID)
				continue;
			if (!SharedInvalKoCommitIsValid(&message->ko))
				return false;
			if (capture == NULL || SharedInvalKoCommitBatchId(&message->ko) == capture->batch_id)
				markers++;
		}
		return capture == NULL ? markers != 0 : markers == 1;
	}
	return false;
}

bool
rf_side_online_plan_space_target_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
									ClusterSpaceIdentityKey *out)
{
	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || out == NULL
		|| index >= plan->space_target_count)
		return false;
	*out = plan->space_targets[index];
	return true;
}

bool
rf_side_online_plan_space_incarnation_end_v1(const RfSideOnlinePlanV1 *plan,
											 const ClusterSpaceIdentityKey *key,
											 const uint8 incarnation[16],
											 uint32 completed_operation,
											 RfSideSpaceIncarnationEndV1 *out)
{
	return out != NULL
		   && side_space_ancestry(plan, key, 0, UINT32_MAX, completed_operation, NULL, NULL,
								  incarnation, out);
}

RfPageProofDetailV1
rf_side_record_census_v1(const RfDetachedRecordPlanV1 *record_plan,
						 const RfPageOnlineRecordIdentityV1 *identity,
						 const RfContributorStreamCutV1 *cut, uint64 database_incarnation,
						 RfSideCensusSpaceVisitorV1 visit_space, void *arg,
						 RfSideContributionOwnersV1 *out)
{
	RfSideOnlinePlanV1 scratch = { 0 };
	RfSideOnlineOperationV1 operation;
	RfSideContributionOwnersV1 owners = { 0 };
	RfContributorStreamCutV1 physical;
	XLogRecPtr redo, last = InvalidXLogRecPtr;
	bool seen = false;
	const uint8 *payload;
	RfPageProofDetailV1 detail;

	if (identity == NULL || cut == NULL || out == NULL || visit_space == NULL
		|| identity->participant_index != 0 || database_incarnation == 0
		|| identity->record.system_identifier == 0
		|| !side_bytes_nonzero(identity->record.storage_uuid, 16)
		|| cut->origin_owner_incarnation == 0 || cut->origin_owner_incarnation == UINT64_MAX
		|| cut->flags != RF_CONTRIBUTOR_CUT_COMPLETE
		|| cut->scan_begin_inclusive == InvalidXLogRecPtr
		|| cut->scan_end_exclusive <= cut->scan_begin_inclusive)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	physical = *cut;
	redo = cut->scan_begin_inclusive;
	scratch.magic = RF_SIDE_ONLINE_PLAN_MAGIC;
	scratch.system_identifier = identity->record.system_identifier;
	scratch.database_incarnation = database_incarnation;
	memcpy(scratch.storage_uuid, identity->record.storage_uuid, 16);
	scratch.participant_count = 1;
	scratch.physical_cuts = &physical;
	scratch.redo_starts = &redo;
	scratch.last_record_end = &last;
	scratch.participant_seen = &seen;
	detail = side_decode_record(&scratch, record_plan, identity, &operation, &payload);
	if (detail != RF_PAGE_PROOF_DETAIL_OK)
		return detail;
	if (operation.kind != RF_SIDE_ONLINE_OPERATION_INVALID) {
		/* A private one-record view only. It never escapes as a sealed replay
		 * plan, and owns no memory. All consumers below only enumerate duties. */
		scratch.sealed = true;
		scratch.operations = &operation;
		scratch.operation_count = 1;
		scratch.owned_payload = (uint8 *)payload;
		scratch.owned_payload_bytes = operation.owned_payload_length;
		if (!rf_side_online_plan_contribution_owners_v1(&scratch, 0, &owners))
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		for (uint32 i = 0; i < owners.space_locator_count; i++) {
			RfSideSpaceContributionV1 space;
			if (!rf_side_online_plan_space_contribution_v1(&scratch, 0, i, &space))
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			if (!visit_space(arg, &space))
				return RF_PAGE_PROOF_DETAIL_WOULD_BLOCK;
		}
	}
	*out = owners;
	return RF_PAGE_PROOF_DETAIL_OK;
}

Size
rf_side_online_plan_scratch_available_v1(const RfSideOnlinePlanV1 *plan)
{
	return plan != NULL && plan->magic == RF_SIDE_ONLINE_PLAN_MAGIC && plan->sealed
				   && plan->memory_used <= plan->memory_budget
			   ? plan->memory_budget - plan->memory_used
			   : 0;
}

bool
rf_side_online_plan_operation_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
								 RfSideOnlineOperationV1 *out_operation)
{
	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| index >= plan->operation_count || out_operation == NULL)
		return false;
	*out_operation = plan->operations[index];
	if (out_operation->owned_payload_length > 0)
		out_operation->owned_payload = plan->owned_payload + out_operation->owned_payload_offset;
	return true;
}

uint32
rf_side_online_plan_origin_operation_count_v1(const RfSideOnlinePlanV1 *plan, uint16 source_thread)
{
	bool found = false;
	uint32 count = 0;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed)
		return UINT32_MAX;
	if (source_thread == 0)
		found = true;
	for (uint32 i = 0; i < plan->participant_count; i++)
		if (plan->physical_cuts[i].failed_thread == source_thread) {
			/* This legacy selector cannot distinguish two generations. */
			if (found)
				return UINT32_MAX;
			found = true;
		}
	if (!found)
		return UINT32_MAX;
	for (uint32 i = 0; i < plan->operation_count; i++)
		if (!plan->operations[i].history_only
			&& (source_thread == 0
				|| plan->operations[i].identity.record.origin_thread == source_thread))
			count++;
	return count;
}

static bool
side_plan_apply_ops_valid(const RfSideOnlinePlanV1 *plan, const RfSideOnlineApplyOpsV1 *ops)
{
	uint32 i;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || ops == NULL
		|| plan->purpose != RF_SIDE_PLAN_RECOVERY)
		return false;
	if (ops->begin_protected_set == NULL || ops->end_protected_set == NULL)
		return false;
	if (rf_side_online_plan_origin_operation_count_v1(plan, ops->source_thread) == UINT32_MAX)
		return false;
	for (i = 0; i < plan->operation_count; i++) {
		if (plan->operations[i].history_only)
			continue;
		if (ops->source_thread != 0
			&& plan->operations[i].identity.record.origin_thread != ops->source_thread)
			continue;
		if ((plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_XACT
			 && (ops->preflight_xact == NULL || ops->apply_xact == NULL))
			|| (plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_UNDO
				&& (ops->preflight_undo == NULL || ops->apply_undo == NULL))
			|| (plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_PROJECTION
				&& (ops->preflight_projection == NULL || ops->apply_projection == NULL))
			|| (plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_SPACE
				&& (ops->preflight_space == NULL || ops->apply_space == NULL))
			/* No projection/TT callback may stand in for native control. */
			|| (plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_NATIVE_CONTROL
				&& (ops->preflight_control == NULL || ops->apply_control == NULL))
			|| plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_INVALID)
			return false;
	}
	return true;
}

static RfPageProofDetailV1
side_plan_preflight_active(const RfSideOnlinePlanV1 *plan, const RfSideOnlineApplyOpsV1 *ops)
{
	uint32 i;

	/*
	 * STOP-06 section 9.2: classify every target before the first target
	 * byte changes.  The caller keeps its protected-set certification stable
	 * across this pass and the mutation pass below.
	 */
	for (i = 0; i < plan->operation_count; i++) {
		RfSideOnlineOperationV1 operation = plan->operations[i];
		bool accepted;

		if (operation.history_only)
			continue;
		if (ops->source_thread != 0
			&& operation.identity.record.origin_thread != ops->source_thread)
			continue;
		if (operation.kind == RF_SIDE_ONLINE_OPERATION_XACT
			&& operation.xact.kind == RF_SIDE_XACT_COMMIT_PREPARED
			&& !side_plan_commit_prepared_dependencies_closed(plan, i))
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		if (operation.kind == RF_SIDE_ONLINE_OPERATION_XACT
			&& operation.xact.kind == RF_SIDE_XACT_ABORT_PREPARED
			&& !side_plan_abort_prepared_dependencies_closed(plan, i))
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		if (operation.owned_payload_length > 0)
			operation.owned_payload = plan->owned_payload + operation.owned_payload_offset;
		if (operation.kind == RF_SIDE_ONLINE_OPERATION_XACT)
			accepted = ops->preflight_xact(ops->arg, &operation);
		else if (operation.kind == RF_SIDE_ONLINE_OPERATION_UNDO)
			accepted = ops->preflight_undo(ops->arg, &operation);
		else if (operation.kind == RF_SIDE_ONLINE_OPERATION_SPACE)
			accepted = ops->preflight_space(ops->arg, &operation);
		else if (operation.kind == RF_SIDE_ONLINE_OPERATION_NATIVE_CONTROL)
			accepted = ops->preflight_control(ops->arg, &operation);
		else
			accepted = ops->preflight_projection(ops->arg, &operation);
		if (!accepted)
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	}
	return RF_PAGE_PROOF_DETAIL_OK;
}

RfPageProofDetailV1
rf_side_online_plan_preflight_v1(const RfSideOnlinePlanV1 *plan, const RfSideOnlineApplyOpsV1 *ops)
{
	RfPageProofDetailV1 detail;

	if (!side_plan_apply_ops_valid(plan, ops))
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	if (rf_side_online_plan_origin_operation_count_v1(plan, ops->source_thread) == 0)
		return RF_PAGE_PROOF_DETAIL_OK;
	if (!ops->begin_protected_set(ops->arg))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	PG_TRY();
	{
		detail = side_plan_preflight_active(plan, ops);
	}
	PG_FINALLY();
	{
		/* A preflight-only pass never publishes a complete protected set. */
		ops->end_protected_set(ops->arg, false);
	}
	PG_END_TRY();
	return detail;
}

static RfPageProofDetailV1
side_plan_apply_active(const RfSideOnlinePlanV1 *plan, const RfSideOnlineApplyOpsV1 *ops)
{
	RfPageProofDetailV1 detail;
	uint32 i;

	detail = side_plan_preflight_active(plan, ops);
	if (detail != RF_PAGE_PROOF_DETAIL_OK)
		return detail;
	for (i = 0; i < plan->operation_count; i++) {
		RfSideOnlineOperationV1 operation = plan->operations[i];
		bool applied;

		if (operation.history_only)
			continue;
		if (ops->source_thread != 0
			&& operation.identity.record.origin_thread != ops->source_thread)
			continue;
		if (operation.owned_payload_length > 0)
			operation.owned_payload = plan->owned_payload + operation.owned_payload_offset;
		if (operation.kind == RF_SIDE_ONLINE_OPERATION_XACT)
			applied = ops->apply_xact(ops->arg, &operation);
		else if (operation.kind == RF_SIDE_ONLINE_OPERATION_UNDO)
			applied = ops->apply_undo(ops->arg, &operation);
		else if (operation.kind == RF_SIDE_ONLINE_OPERATION_SPACE)
			applied = ops->apply_space(ops->arg, &operation);
		else if (operation.kind == RF_SIDE_ONLINE_OPERATION_NATIVE_CONTROL)
			applied = ops->apply_control(ops->arg, &operation);
		else
			applied = ops->apply_projection(ops->arg, &operation);
		if (!applied)
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	}
	return RF_PAGE_PROOF_DETAIL_OK;
}

RfPageProofDetailV1
rf_side_online_plan_apply_v1(const RfSideOnlinePlanV1 *plan, const RfSideOnlineApplyOpsV1 *ops)
{
	RfPageProofDetailV1 detail;
	volatile bool complete = false;

	if (!side_plan_apply_ops_valid(plan, ops))
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	if (rf_side_online_plan_origin_operation_count_v1(plan, ops->source_thread) == 0)
		return RF_PAGE_PROOF_DETAIL_OK;
	if (!ops->begin_protected_set(ops->arg))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	PG_TRY();
	{
		detail = side_plan_apply_active(plan, ops);
		complete = detail == RF_PAGE_PROOF_DETAIL_OK;
	}
	PG_FINALLY();
	{
		ops->end_protected_set(ops->arg, complete);
	}
	PG_END_TRY();
	return detail;
}
void
rf_side_online_plan_destroy_v1(RfSideOnlinePlanV1 **plan_address)
{
	RfSideOnlinePlanV1 *plan;

	if (plan_address == NULL || *plan_address == NULL)
		return;
	plan = *plan_address;
	if (plan->physical_cuts != NULL)
		side_free(plan->physical_cuts);
	if (plan->last_record_end != NULL)
		side_free(plan->last_record_end);
	if (plan->redo_starts != NULL)
		side_free(plan->redo_starts);
	if (plan->participant_seen != NULL)
		side_free(plan->participant_seen);
	if (plan->operations != NULL)
		side_free(plan->operations);
	if (plan->owned_payload != NULL)
		side_free(plan->owned_payload);
	if (plan->space_targets != NULL)
		side_free(plan->space_targets);
	memset(plan, 0, sizeof(*plan));
	side_free(plan);
	*plan_address = NULL;
}

#endif

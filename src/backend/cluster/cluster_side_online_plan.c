/*-------------------------------------------------------------------------
 * cluster_side_online_plan.c
 *    RF-SIDE immutable online operation plan implementation.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "utils/memutils.h"

#ifdef USE_PGRAC_CLUSTER

#include "utils/memutils.h"

#include "access/clog.h"
#include "access/commit_ts.h"
#include "access/multixact.h"
#include "access/slru.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "catalog/pg_control.h"
#include "catalog/pg_tablespace_d.h"
#include "catalog/storage_xlog.h"
#include "replication/origin.h"
#include "storage/standbydefs.h"
#include "storage/checksum.h"
#include "cluster/cluster_side_online_plan.h"
#include "cluster/cluster_cold_relmap.h"
#include "common/cluster_relmap_create.h"
#include "utils/relmapper.h"
#include "cluster_side_online_plan_internal.h"
#include "cluster/cluster_recovery_undo_scan.h"
#include "cluster/cluster_uba.h"
#include "cluster/cluster_undo_segment_init.h"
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

/* Separate from the exported typed payload: ordinary ABORT identity keeps its
 * original empty owned_payload contract. Charged to the original plan budget. */
typedef struct SideNativeTerminalWitness {
	struct SideNativeTerminalWitness *next;
	uint32 operation_index;
	uint32 payload_length;
	XLogRecord header;
	uint8 payload[FLEXIBLE_ARRAY_MEMBER];
} SideNativeTerminalWitness;

/* Keep native CLOG bytes separate from the exported typed projection. Raw
 * ZERO/TRUNCATE retain their original empty owned_payload contract. */
typedef struct SideNativeClogWitness {
	struct SideNativeClogWitness *next;
	uint32 operation_index;
	uint32 payload_length;
	XLogRecord header;
	SideNativeClogReplay replay;
	uint8 payload[FLEXIBLE_ARRAY_MEMBER];
} SideNativeClogWitness;

/* External structural obligation; deliberately not a SIDE apply operation.
 * Its original cold declaration and native carrier remain immutable inputs. */
typedef struct SideNativeRelmapWitness {
	struct SideNativeRelmapWitness *next;
	ClusterColdRelmapInputV1 input;
	RfPageOnlineRecordIdentityV1 identity;
	XLogRecord header;
	uint8 payload[MinSizeOfRelmapUpdate + sizeof(RelMapFile)];
} SideNativeRelmapWitness;

/* Clean creation has no staged owner/pin and cannot borrow an UPDATE
 * witness. Keep the entire native record under the original SIDE budget. */
typedef struct SideNativeRelmapCreateWitness {
	struct SideNativeRelmapCreateWitness *next;
	ClusterColdRelmapCreateInputV1 input;
	RfPageOnlineRecordIdentityV1 identity;
	XLogRecord header;
	uint8 payload[CLUSTER_RELMAP_CREATE_WAL_SIZE_V1];
} SideNativeRelmapCreateWitness;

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
	/* Charged in memory_used: serial preflight/apply needs one aligned copy. */
	Size cold_completion_scratch_bytes;
	uint32 participant_count;
	RfContributorStreamCutV1 *physical_cuts;
	ClusterWalSourceRef *sources;
	uint32 source_count;
	XLogRecPtr *redo_starts;
	XLogRecPtr *last_record_end;
	bool *participant_seen;
	/* Computed once from immutable replay WAL. A refusal is source-local. */
	bool unproved_cursor[RF_PAGE_STABLE_MAX_PARTICIPANTS];
	RfSideOnlineOperationV1 *operations;
	uint32 operation_count;
	uint32 operation_capacity;
	uint8 *owned_payload;
	uint32 owned_payload_bytes;
	uint32 owned_payload_capacity;
	ClusterSpaceIdentityKey *space_targets;
	uint32 space_target_count;
	SideNativeTerminalWitness *native_terminals;
	SideNativeClogWitness *native_clog;
	SideNativeRelmapWitness *native_relmaps;
	SideNativeRelmapCreateWitness *native_relmap_creates;
};

/* A rejected binding cannot leave an earlier sealed view consumable. */
static bool
side_source_bind_failed(RfSideOnlinePlanV1 *plan)
{
	if (plan != NULL && plan->magic == RF_SIDE_ONLINE_PLAN_MAGIC) {
		plan->failed = true;
		plan->sealed = false;
	}
	return false;
}

/* Streamed participants can be only a subset of the retained ROOT inputs.
 * Source array order carries no authority and is not a participant index. */
static uint32
side_cut_source(const RfContributorStreamCutV1 *cut, const ClusterWalSourceRef *sources,
				uint32 count)
{
	uint32 found = UINT32_MAX;

	for (uint32 i = 0; i < count; i++) {
		const ClusterControlRootIdentity *id = &sources[i].claim.identity;
		if (id->origin_thread_id != cut->failed_thread
			|| id->origin_owner_incarnation != cut->origin_owner_incarnation)
			continue;
		if (found != UINT32_MAX || sources[i].timeline != cut->timeline_id)
			return UINT32_MAX;
		found = i;
	}
	return found;
}

bool
rf_side_online_plan_bind_sources_v1(RfSideOnlinePlanV1 *plan, const ClusterWalSourceRef *sources,
									uint32 count)
{
	Size bytes;
	ClusterWalSourceRef *bound;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || plan->sealed || plan->failed
		|| plan->sources != NULL || sources == NULL || count < plan->participant_count || count == 0
		|| count > RF_PAGE_STABLE_MAX_PARTICIPANTS || plan->operation_count != 0)
		return side_source_bind_failed(plan);
	for (uint32 i = 0; i < count; i++) {
		const ClusterWalThreadClaimRefV2 *claim = &sources[i].claim;
		const ClusterControlRootIdentity *id = &claim->identity;

		if (!cluster_wal_claim_v2_ref_valid(claim)
			|| id->system_identifier != plan->system_identifier
			|| memcmp(id->storage_uuid, plan->storage_uuid, 16) != 0 || sources[i].timeline == 0
			|| claim->database_incarnation != sources[0].claim.database_incarnation
			|| (plan->database_incarnation != 0
				&& plan->database_incarnation != claim->database_incarnation))
			return side_source_bind_failed(plan);
		/* A repeated identity is ambiguous even with the same hash/timeline;
		 * a second claim must never repair or override the first one. */
		for (uint32 j = 0; j < i; j++)
			if (sources[j].claim.identity.origin_thread_id == id->origin_thread_id
				&& sources[j].claim.identity.origin_owner_incarnation
					   == id->origin_owner_incarnation)
				return side_source_bind_failed(plan);
	}
	for (uint32 i = 0; i < plan->participant_count; i++)
		if (plan->participant_seen[i]
			|| side_cut_source(&plan->physical_cuts[i], sources, count) == UINT32_MAX)
			return side_source_bind_failed(plan);
	bytes = (Size)count * sizeof(*bound);
	if (bytes > plan->memory_budget || plan->memory_used > plan->memory_budget - bytes)
		return side_source_bind_failed(plan);
	bound = (ClusterWalSourceRef *)side_alloc0(bytes);
	if (bound == NULL)
		return side_source_bind_failed(plan);
	memcpy(bound, sources, bytes);
	plan->sources = bound;
	plan->source_count = count;
	plan->memory_used += bytes;
	return true;
}

bool
rf_side_online_plan_recovery_abort_sources_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
											  ClusterWalSourceRef *writer,
											  ClusterWalSourceRef *target)
{
	const RfSideOnlineOperationV1 *op;
	uint32 writer_index;

	if (writer != NULL)
		memset(writer, 0, sizeof(*writer));
	if (target != NULL)
		memset(target, 0, sizeof(*target));
	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || plan->failed
		|| plan->purpose != RF_SIDE_PLAN_RECOVERY || plan->sources == NULL
		|| index >= plan->operation_count || writer == NULL || target == NULL || writer == target)
		return false;
	op = &plan->operations[index];
	if (op->kind != RF_SIDE_ONLINE_OPERATION_RECOVERY_TT_ABORT
		|| op->identity.participant_index >= plan->participant_count
		|| op->recovery_target_source >= plan->source_count)
		return false;
	writer_index = side_cut_source(&plan->physical_cuts[op->identity.participant_index],
								   plan->sources, plan->source_count);
	if (writer_index == UINT32_MAX)
		return false;
	*writer = plan->sources[writer_index];
	*target = plan->sources[op->recovery_target_source];
	return true;
}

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
				: op->xact.cold_completion_effects
					? !rf_side_xact_cold_completion_payload_v1(&op->xact, candidate.data,
															   candidate.length)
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
					   uint32 *payload_length, bool bounded_members)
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
		if (info == CLOG_ZEROPAGE_FULL) {
			xl_clog_zeropage_full birth;
			TransactionId raw;

			if (data == NULL || data_length != sizeof(birth)
				|| XLogRecGetInfo(record) != CLOG_ZEROPAGE_FULL
				|| XLogRecHasAnyBlockRefs(record)
				|| XLogRecGetOrigin(record) != InvalidRepOriginId
				|| record->record->has_page_version_edge)
				return false;
			memcpy(&birth, data, sizeof(birth));
			raw = (TransactionId)birth.first_full_xid;
			if (birth.reserved_zero != 0 || birth.pageno < 0 || !TransactionIdIsNormal(raw)
				|| (raw % CLUSTER_NATIVE_CLOG_PER_PAGE != 0 && raw != FirstNormalTransactionId)
				|| raw / CLUSTER_NATIVE_CLOG_PER_PAGE != (uint32)birth.pageno)
				return false;
			projection->page_number = birth.pageno;
			projection->action = CLUSTER_SIDE_PROJECTION_ACTION_ZERO_PAGE;
			/* Own every native birth byte; the raw projection is not its era. */
			*payload_length = sizeof(birth);
			return true;
		}
		if (info == CLOG_ZEROPAGE) {
			if (data_length != sizeof(int))
				return false;
			memcpy(&projection->page_number, data, sizeof(int));
			projection->action = CLUSTER_SIDE_PROJECTION_ACTION_ZERO_PAGE;
			return projection->page_number >= 0;
		}
		if (info == CLOG_TRUNCATE_FULL) {
			xl_clog_truncate_full cut;
			if (data == NULL || data_length != sizeof(cut)
				|| XLogRecGetInfo(record) != CLOG_TRUNCATE_FULL
				|| XLogRecHasAnyBlockRefs(record)
				|| XLogRecGetOrigin(record) != InvalidRepOriginId
				|| record->record->has_page_version_edge)
				return false;
			memcpy(&cut, data, sizeof(cut));
			if (!ClogTruncateFullIsValid(&cut) || !OidIsValid(cut.oldestXactDb))
				return false;
			projection->action = CLUSTER_SIDE_PROJECTION_ACTION_TRUNCATE;
			projection->page_number = cut.pageno;
			projection->oldest_xid = cut.oldestXact;
			projection->oldest_database = cut.oldestXactDb;
			*payload_length = sizeof(cut);
			return true;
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
			int i;

			if (data_length < SizeOfMultiXactCreate)
				return false;
			memset(&header, 0, sizeof(header));
			memcpy(&header, data, SizeOfMultiXactCreate);
			if (header.nmembers <= 0 || (bounded_members && header.nmembers > 256)
				|| !MultiXactIdIsValid(header.mid) || header.moff == 0)
				return false;
			if ((data_length - SizeOfMultiXactCreate) % sizeof(MultiXactMember) != 0
				|| (data_length - SizeOfMultiXactCreate) / sizeof(MultiXactMember)
					   != (Size)header.nmembers)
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

bool
rf_side_online_projection_record_shape_v1(XLogReaderState *record, bool bounded_members)
{
	RfDetachedRecordPlanV1 record_plan = { 0 };
	RfSideOnlineOperationV1 candidate = { 0 };
	uint32 payload_offset;
	uint32 payload_length;
	uint8 rmid;

	if (record == NULL || record->record == NULL || XLogRecMaxBlockId(record) >= 0
		|| XLogRecGetData(record) == NULL
		|| (XLogRecGetInfo(record) & XLR_INFO_MASK & ~XLR_CHECK_CONSISTENCY) != 0)
		return false;
	rmid = XLogRecGetRmid(record);
	if (rmid != RM_CLOG_ID && rmid != RM_MULTIXACT_ID && rmid != RM_COMMIT_TS_ID)
		return false;
	record_plan.source_record = record;
	record_plan.route.rmid = rmid;
	record_plan.route.normalized_info = XLogRecGetInfo(record) & ~XLR_INFO_MASK;
	record_plan.route.record_owner = RF_ROUTE_OWNER_SIDE_TYPED;
	record_plan.route.codec_id = RF_ROUTE_CODEC_SIDE_STANDARD;
	return side_projection_decode(&record_plan, &candidate, &payload_offset, &payload_length,
								  bounded_members);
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

bool
rf_side_online_standby_record_shape_v1(XLogReaderState *record)
{
	uint32 length;
	const uint8 *data;

	if (record == NULL || record->record == NULL || XLogRecGetRmid(record) != RM_STANDBY_ID
		|| XLogRecMaxBlockId(record) >= 0 || record->record->has_page_version_edge
		|| (XLogRecGetInfo(record) & XLR_INFO_MASK) != 0)
		return false;
	length = XLogRecGetDataLen(record);
	data = (const uint8 *)XLogRecGetData(record);
	return (length == 0 || data != NULL)
		   && side_native_standby_valid(data, length, XLogRecGetInfo(record) & ~XLR_INFO_MASK);
}

/* Stripe knowledge belongs to its native owner, not a PCM page. JOIN is
 * emitted by the joining source; RETIRE is emitted by the removal coordinator
 * and can name another slot. Neither shape alone authorizes replay. */
bool
rf_side_online_stripe_join_shape_v1(const uint8 *data, uint32 length, uint16 origin_thread,
									 uint64 *floor, uint64 *epoch)
{
	xl_cluster_xid_stripe_join join;
	Size fields_end = offsetof(xl_cluster_xid_stripe_join, slot) + sizeof(join.slot);

	if (floor == NULL || epoch == NULL)
		return false;
	*floor = *epoch = 0;
	if (data == NULL || length != sizeof(join)
		|| side_bytes_nonzero(data + fields_end, sizeof(join) - fields_end))
		return false;
	memcpy(&join, data, sizeof(join));
	if (join.activated_floor_full == 0 || join.stride_mode_epoch == 0 || join.slot < 0
		|| join.slot >= CLUSTER_XID_STRIDE || origin_thread != (uint16)(join.slot + 1))
		return false;
	*floor = join.activated_floor_full;
	*epoch = join.stride_mode_epoch;
	return true;
}

static bool
side_native_stripe_valid(const uint8 *data, uint32 length, uint8 info,
						 const RfPageOnlineRecordIdentityV1 *identity)
{
	if (info == XLOG_CLUSTER_XID_STRIPE_JOIN) {
		uint64 floor, epoch;

		return rf_side_online_stripe_join_shape_v1(data, length, identity->record.origin_thread,
												  &floor, &epoch);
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
	if (XLogRecGetRmid(reader) == RM_XACT_ID) {
		int count;

		if (info == XLOG_XACT_ASSIGNMENT)
			return rf_side_xact_assignment_preflight_v1(data, length);
		/* Preserve the full logical-decoding array, even though physical
		 * xact_redo performs no work for this command-level marker. */
		if (info != XLOG_XACT_INVALIDATIONS || length < MinSizeOfXactInvals)
			return false;
		memcpy(&count, data + offsetof(xl_xact_invals, nmsgs), sizeof(count));
		return count >= 0
			   && (uint64)count * sizeof(SharedInvalidationMessage) == length - MinSizeOfXactInvals;
	}
	if (XLogRecGetRmid(reader) == RM_STANDBY_ID)
		return side_native_standby_valid(data, length, info);
	if (XLogRecGetRmid(reader) == RM_CLUSTER_XID_STRIPE_ID) {
		if (info == XLOG_CLUSTER_XID_STRIPE_JOIN
			&& (TransactionIdIsValid(XLogRecGetXid(reader))
				|| TransactionIdIsValid(reader->record->toplevel_xid)
				|| XLogRecGetOrigin(reader) != InvalidRepOriginId))
			return false;
		return side_native_stripe_valid(data, length, info, identity);
	}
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

/* C0's WAL writer is not the target TT owner. Only the original retained
 * full-source set may identify that target; neither its digest nor these
 * copies grant a mutation scope, a loser verdict or terminal completion. */
static bool
side_recovery_abort_decode(const RfSideOnlinePlanV1 *plan,
						   const RfDetachedRecordPlanV1 *record_plan,
						   const RfPageOnlineRecordIdentityV1 *identity,
						   RfSideOnlineOperationV1 *candidate)
{
	const XLogReaderState *reader = record_plan->source_record;
	const ClusterWalThreadClaimRefV2 *writer;
	ClusterRecoveryTTAbortV1 *c0 = &candidate->recovery_abort;
	uint32 target = UINT32_MAX;
	uint32 writer_index;

	if (plan->purpose != RF_SIDE_PLAN_RECOVERY || plan->sources == NULL
		|| record_plan->route.normalized_info != XLOG_UNDO_RECOVERY_TT_ABORT
		|| XLogRecGetRmid(reader) != RM_CLUSTER_UNDO_ID
		|| XLogRecGetInfo(reader) != XLOG_UNDO_RECOVERY_TT_ABORT || XLogRecHasAnyBlockRefs(reader)
		|| TransactionIdIsValid(XLogRecGetXid(reader))
		|| TransactionIdIsValid(reader->record->toplevel_xid)
		|| XLogRecGetOrigin(reader) != InvalidRepOriginId
		|| !cluster_recovery_tt_abort_decode_v1((const uint8 *)XLogRecGetData(reader),
												XLogRecGetDataLen(reader), c0))
		return false;
	writer_index = side_cut_source(&plan->physical_cuts[identity->participant_index], plan->sources,
								   plan->source_count);
	if (writer_index == UINT32_MAX)
		return false;
	writer = &plan->sources[writer_index].claim;
	if (writer->identity.origin_thread_id != c0->writer_thread
		|| writer->identity.origin_owner_incarnation != c0->writer_incarnation)
		return false;
	for (uint32 i = 0; i < plan->source_count; i++) {
		const ClusterWalThreadClaimRefV2 *claim = &plan->sources[i].claim;
		const ClusterControlRootIdentity *id = &claim->identity;

		if (id->origin_thread_id != c0->target_thread
			|| id->origin_owner_incarnation != c0->target_incarnation)
			continue;
		if (target != UINT32_MAX || memcmp(claim->claim_sha256, c0->target_claim_sha256, 32) != 0
			|| id->system_identifier != writer->identity.system_identifier
			|| memcmp(id->storage_uuid, writer->identity.storage_uuid, 16) != 0
			|| memcmp(id->authority_uuid, writer->identity.authority_uuid, 16) != 0
			|| claim->database_incarnation != writer->database_incarnation)
			return false;
		target = i;
	}
	if (target == UINT32_MAX)
		return false;
	candidate->kind = RF_SIDE_ONLINE_OPERATION_RECOVERY_TT_ABORT;
	candidate->recovery_target_source = (uint16)target;
	candidate->owned_payload_length = XLogRecGetDataLen(reader);
	return true;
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
		if (((record_plan->route.rmid == RM_XLOG_ID || record_plan->route.rmid == RM_STANDBY_ID
			  || (record_plan->route.rmid == RM_XACT_ID
				  && ((XLogRecGetInfo(record_plan->source_record) & ~XLR_INFO_MASK)
						  == XLOG_XACT_ASSIGNMENT
					  || (XLogRecGetInfo(record_plan->source_record) & ~XLR_INFO_MASK)
							 == XLOG_XACT_INVALIDATIONS)))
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
					  ? rf_side_xact_inspect_pi_v1(record_plan->source_record,
												   plan->system_identifier,
												   identity->record.origin_thread, &candidate->xact)
					  : rf_side_xact_decode_recovery_v1(
							record_plan->source_record, plan->system_identifier,
							identity->record.origin_thread, &candidate->xact)))
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			/* A selected compound consumer reconstructs only this immutable
			 * top-level carrier. Reject unsupported frame identity before it
			 * can be lost by capture; PI inspection remains non-executable. */
			if (plan->purpose == RF_SIDE_PLAN_RECOVERY && candidate->xact.space_drop_count != 0
				&& (XLogRecGetOrigin(record_plan->source_record) != InvalidRepOriginId
					|| TransactionIdIsValid(record_plan->source_record->record->toplevel_xid)))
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
				   && record_plan->route.codec_id == RF_ROUTE_CODEC_SIDE_CLUSTER_UNDO
				   && (XLogRecGetInfo(record_plan->source_record) & ~XLR_INFO_MASK)
						  == XLOG_UNDO_RECOVERY_TT_ABORT) {
			if (!side_recovery_abort_decode(plan, record_plan, identity, candidate))
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			*payload = (const uint8 *)XLogRecGetData(record_plan->source_record);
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
			if (record_plan->route.normalized_info == XLOG_SMGR_CREATE) {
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
			if (!side_projection_decode(record_plan, candidate, &offset, &length, true))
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
		candidate->source_top_xid = record_plan->source_record->record->toplevel_xid;
		candidate->history_only
			= identity->record.end_rec_ptr <= plan->redo_starts[identity->participant_index];
	} else if (record_plan->route.record_owner != RF_ROUTE_OWNER_PAGE_CODEC
			   && record_plan->route.record_owner != RF_ROUTE_OWNER_LOGICAL_NOOP)
		return RF_PAGE_PROOF_DETAIL_OPCODE_UNSUPPORTED;
	return RF_PAGE_PROOF_DETAIL_OK;
}

static bool
side_capture_native_terminal(RfSideOnlinePlanV1 *plan, const XLogReaderState *reader)
{
	uint32 length = XLogRecGetDataLen(reader);
	Size bytes;
	SideNativeTerminalWitness *witness;

	if (length == 0 || XLogRecGetData(reader) == NULL
		|| length > MaxAllocSize - offsetof(SideNativeTerminalWitness, payload))
		return false;
	bytes = offsetof(SideNativeTerminalWitness, payload) + (Size)length;
	if (bytes > plan->memory_budget || !side_plan_reserve(plan, bytes))
		return false;
	witness = side_alloc0(bytes);
	if (witness == NULL)
		return false;
	witness->operation_index = plan->operation_count;
	witness->payload_length = length;
	memcpy(&witness->header, &reader->record->header, SizeOfXLogRecord);
	memcpy(witness->payload, XLogRecGetData(reader), length);
	witness->next = plan->native_terminals;
	plan->native_terminals = witness;
	return true;
}

static bool
side_capture_native_clog(RfSideOnlinePlanV1 *plan, const XLogReaderState *reader)
{
	uint32 length = XLogRecGetDataLen(reader);
	Size bytes;
	SideNativeClogWitness *witness;

	if (length == 0 || XLogRecGetData(reader) == NULL
		|| length > MaxAllocSize - offsetof(SideNativeClogWitness, payload))
		return false;
	bytes = offsetof(SideNativeClogWitness, payload) + (Size)length;
	if (bytes > plan->memory_budget || !side_plan_reserve(plan, bytes))
		return false;
	witness = side_alloc0(bytes);
	if (witness == NULL)
		return false;
	witness->operation_index = plan->operation_count;
	witness->payload_length = length;
	memcpy(&witness->header, &reader->record->header, SizeOfXLogRecord);
	memcpy(witness->payload, XLogRecGetData(reader), length);
	witness->next = plan->native_clog;
	plan->native_clog = witness;
	return true;
}

static bool
side_relmap_native_matches(const ClusterColdRelmapInputV1 *input,
	const RfPageOnlineRecordIdentityV1 *identity, const XLogReaderState *reader)
{
	const ClusterColdRecordFrameV1 *frame;
	xl_relmap_update header;
	RelMapFile map;
	pg_crc32c crc;

	if (input == NULL || identity == NULL || reader == NULL || reader->record == NULL)
		return false;
	frame = &input->frame;
	if (reader->cluster_record_crc_failed || input->frame.history
		|| input->frame.participant != input->participant
		|| frame->page_components != 0 || frame->space_effects != 0
		|| frame->rmid != RM_RELMAP_ID || frame->info != XLOG_RELMAP_UPDATE
		|| frame->read_rec_ptr < input->cut.native_redo
		|| frame->end_rec_ptr > input->cut.tail_end
		|| reader->system_identifier != input->source.claim.identity.system_identifier
		|| reader->cluster_expected_thread_id != input->cut.thread_id
		|| reader->seg.ws_tli != input->cut.timeline
		|| reader->ReadRecPtr != frame->read_rec_ptr || reader->EndRecPtr != frame->end_rec_ptr
		|| reader->ReadRecPtr != reader->record->lsn
		|| reader->EndRecPtr != reader->record->next_lsn
		|| frame->read_rec_ptr >= frame->end_rec_ptr
		|| XLogRecGetRmid(reader) != RM_RELMAP_ID || XLogRecGetInfo(reader) != XLOG_RELMAP_UPDATE
		|| reader->record->header.xl_crc != frame->record_crc
		|| reader->record->header.xl_xid != frame->source_xid
		|| reader->record->toplevel_xid != frame->source_top_xid
		|| XLogRecHasAnyBlockRefs(reader) || reader->record->has_page_version_edge
		|| XLogRecGetOrigin(reader) != InvalidRepOriginId
		|| XLogRecGetData(reader) == NULL
		|| XLogRecGetDataLen(reader) != MinSizeOfRelmapUpdate + sizeof(map)
		|| identity->reserved_zero != 0
		|| identity->record.system_identifier != reader->system_identifier
		|| memcmp(identity->record.storage_uuid, input->source.claim.identity.storage_uuid, 16) != 0
		|| identity->record.origin_thread != input->cut.thread_id
		|| identity->record.timeline_id != input->cut.timeline
		|| identity->record.read_rec_ptr != frame->read_rec_ptr
		|| identity->record.end_rec_ptr != frame->end_rec_ptr
		|| identity->record.record_crc != frame->record_crc
		|| identity->record.rmid != frame->rmid || identity->record.info != frame->info
		|| input->staged.identity.system_identifier != reader->system_identifier
		|| input->staged.identity.database_incarnation != input->source.claim.database_incarnation)
		return false;
	memcpy(&header, XLogRecGetData(reader), MinSizeOfRelmapUpdate);
	if (header.nbytes != sizeof(map) || header.dbid != input->staged.identity.dbid
		|| (input->staged.identity.shared ? OidIsValid(header.dbid) : !OidIsValid(header.dbid))
		|| header.tsid != (input->staged.identity.shared ? GLOBALTABLESPACE_OID : DEFAULTTABLESPACE_OID))
		return false;
	memcpy(&map, XLogRecGetData(reader) + MinSizeOfRelmapUpdate, sizeof(map));
	if (map.magic != RELMAPPER_FILEMAGIC || map.num_mappings < 0 || map.num_mappings > MAX_MAPPINGS
		|| memcmp(&map, &input->staged.pending, sizeof(map)) != 0)
		return false;
	INIT_CRC32C(crc);
	COMP_CRC32C(crc, &map, offsetof(RelMapFile, crc));
	FIN_CRC32C(crc);
	if (!EQ_CRC32C(crc, map.crc))
		return false;
	for (int i = 0; i < map.num_mappings; ++i) {
		if (!OidIsValid(map.mappings[i].mapoid) || !OidIsValid(map.mappings[i].mapfilenumber))
			return false;
		for (int j = 0; j < i; ++j)
			if (map.mappings[j].mapoid == map.mappings[i].mapoid)
				return false;
	}
	return true;
}

RfPageProofDetailV1
rf_side_online_plan_feed_relmap_v1(RfSideOnlinePlanV1 *plan,
	const RfDetachedRecordPlanV1 *record_plan, const RfPageOnlineRecordIdentityV1 *identity,
	const ClusterColdRelmapInputV1 *input)
{
	RfPageProofDetailV1 detail;
	const RfContributorStreamCutV1 *cut;
	SideNativeRelmapWitness *witness;
	uint32 source_index;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || plan->sealed || plan->failed)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	detail = side_record_identity_validate(plan, record_plan, identity);
	if (detail != RF_PAGE_PROOF_DETAIL_OK)
		goto refuse;
	cut = &plan->physical_cuts[identity->participant_index];
	source_index = side_cut_source(cut, plan->sources, plan->source_count);
	if (plan->purpose != RF_SIDE_PLAN_RECOVERY || plan->database_incarnation == 0
		|| input == NULL || source_index == UINT32_MAX
		|| memcmp(&plan->sources[source_index], &input->source, sizeof(input->source)) != 0
		|| input->cut.thread_id != cut->failed_thread
		|| input->cut.owner_incarnation != cut->origin_owner_incarnation
		|| input->cut.timeline != cut->timeline_id || input->cut.reserved_zero != 0
		|| input->cut.physical_lower != cut->scan_begin_inclusive
		|| input->cut.tail_end != cut->scan_end_exclusive
		|| input->cut.native_redo != plan->redo_starts[identity->participant_index]
		|| record_plan->component_count != 0
		|| record_plan->route.record_owner != RF_ROUTE_OWNER_SIDE_TYPED
		|| record_plan->route.rmid != RM_RELMAP_ID
		|| record_plan->route.normalized_info != XLOG_RELMAP_UPDATE
		|| record_plan->route.codec_id != RF_ROUTE_CODEC_SIDE_STANDARD
		|| !side_relmap_native_matches(input, identity, record_plan->source_record)) {
		detail = RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		goto refuse;
	}
	/* Even another namespace must not turn this exact frame into two inputs. */
	for (witness = plan->native_relmaps; witness != NULL; witness = witness->next)
		if (witness->identity.participant_index == identity->participant_index
			&& witness->identity.record.read_rec_ptr == identity->record.read_rec_ptr) {
			detail = RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			goto refuse;
		}
	if (!side_plan_reserve(plan, sizeof(*witness))) {
		detail = RF_PAGE_PROOF_DETAIL_CAPACITY;
		goto refuse;
	}
	/* Poison before allocation: an ERROR cannot expose a partial prefix. */
	plan->failed = true;
	witness = side_alloc0(sizeof(*witness));
	if (witness == NULL)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	witness->input = *input;
	witness->identity = *identity;
	memcpy(&witness->header, &record_plan->source_record->record->header, SizeOfXLogRecord);
	memcpy(witness->payload, XLogRecGetData(record_plan->source_record), sizeof(witness->payload));
	witness->next = plan->native_relmaps;
	plan->native_relmaps = witness;
	plan->participant_seen[identity->participant_index] = true;
	plan->last_record_end[identity->participant_index] = identity->record.end_rec_ptr;
	plan->failed = false;
	return RF_PAGE_PROOF_DETAIL_OK;
refuse:
	(void)side_source_bind_failed(plan);
	return detail;
}

uint32
rf_side_online_plan_relmap_count_v1(const RfSideOnlinePlanV1 *plan, const ClusterWalSourceRef *source)
{
	uint32 count = 0;
	if (!rf_side_online_plan_recovery_claim_matches_v1(plan, source))
		return UINT32_MAX;
	for (const SideNativeRelmapWitness *w = plan->native_relmaps; w != NULL; w = w->next)
		if (memcmp(&w->input.source, source, sizeof(*source)) == 0)
			++count;
	return count;
}

bool
rf_side_online_plan_relmap_matches_v1(const RfSideOnlinePlanV1 *plan,
	const ClusterWalSourceRef *source, const XLogReaderState *reader)
{
	const SideNativeRelmapWitness *found = NULL;
	if (rf_side_online_plan_relmap_count_v1(plan, source) == UINT32_MAX)
		return false;
	for (const SideNativeRelmapWitness *w = plan->native_relmaps; w != NULL; w = w->next) {
		if (memcmp(&w->input.source, source, sizeof(*source)) != 0
			|| !side_relmap_native_matches(&w->input, &w->identity, reader)
			|| memcmp(&w->header, &reader->record->header, SizeOfXLogRecord) != 0
			|| memcmp(w->payload, XLogRecGetData(reader), sizeof(w->payload)) != 0)
			continue;
		if (found != NULL)
			return false;
		found = w;
	}
	return found != NULL;
}

bool
rf_side_online_plan_relmap_input_matches_v1(const RfSideOnlinePlanV1 *plan,
	const ClusterColdRelmapInputV1 *input)
{
	bool found = false;
	if (input == NULL || rf_side_online_plan_relmap_count_v1(plan, &input->source) == UINT32_MAX)
		return false;
	for (const SideNativeRelmapWitness *w = plan->native_relmaps; w != NULL; w = w->next) {
#define SAME(field_) (w->input.field_ == input->field_)
		if (!SAME(participant) || !SAME(cut.thread_id) || !SAME(cut.reserved_zero)
			|| !SAME(cut.timeline) || !SAME(cut.owner_incarnation) || !SAME(cut.physical_lower)
			|| !SAME(cut.native_redo) || !SAME(cut.tail_end)
			|| memcmp(&w->input.source, &input->source, sizeof(input->source)) != 0
			|| !SAME(frame.read_rec_ptr) || !SAME(frame.end_rec_ptr) || !SAME(frame.record_crc)
			|| !SAME(frame.participant) || !SAME(frame.source_xid) || !SAME(frame.source_top_xid)
			|| !SAME(frame.page_components) || !SAME(frame.space_effects)
			|| !SAME(frame.rmid) || !SAME(frame.info) || !SAME(frame.history)
			|| !SAME(staged.identity.system_identifier) || !SAME(staged.identity.database_incarnation)
			|| !SAME(staged.identity.dbid) || !SAME(staged.identity.shared)
			|| !SAME(staged.committed_generation) || !SAME(staged.pending_generation)
			|| !SAME(staged.pending_owner.node) || !SAME(staged.pending_owner.top_full_xid)
			|| !SAME(staged.pending_owner.membership_epoch) || !SAME(staged.pending_owner.admitted_incarnation)
			|| !SAME(staged.pending_owner.wal_end) || !SAME(staged.pending_owner.boot_incarnation)
			|| memcmp(&w->input.staged.committed, &input->staged.committed, sizeof(RelMapFile)) != 0
			|| memcmp(&w->input.staged.pending, &input->staged.pending, sizeof(RelMapFile)) != 0
			|| !SAME(retention) || !SAME(retention_lock))
			continue;
#undef SAME
		if (found)
			return false;
		found = true;
	}
	return found;
}

/* Revalidate the complete native envelope and canonical declaration. The
 * original control owner still authenticates the durable creation batch. */
static bool
side_relmap_create_native_matches(const ClusterColdRelmapCreateInputV1 *in,
	const RfPageOnlineRecordIdentityV1 *identity, const XLogReaderState *reader)
{
	const ClusterColdRecordFrameV1 *frame;
	const ClusterRecoveryFileIdentityV2 *id;
	uint8 canonical[CLUSTER_RELMAP_CREATE_WAL_SIZE_V1];

	if (in == NULL || identity == NULL || reader == NULL || reader->record == NULL)
		return false;
	frame = &in->frame;
	id = &in->creation.identity;
	return !reader->cluster_record_crc_failed && !frame->history
		&& frame->participant == in->participant && !frame->page_components && !frame->space_effects
		&& frame->rmid == RM_RELMAP_ID && frame->info == XLOG_RELMAP_CREATE_V1
		&& frame->read_rec_ptr >= in->cut.native_redo
		&& frame->read_rec_ptr < frame->end_rec_ptr && frame->end_rec_ptr <= in->cut.tail_end
		&& reader->system_identifier == in->source.claim.identity.system_identifier
		&& reader->cluster_expected_thread_id == in->cut.thread_id && reader->seg.ws_tli == in->cut.timeline
		&& reader->ReadRecPtr == frame->read_rec_ptr && reader->EndRecPtr == frame->end_rec_ptr
		&& reader->record->lsn == frame->read_rec_ptr && reader->record->next_lsn == frame->end_rec_ptr
		&& XLogRecGetRmid(reader) == frame->rmid && XLogRecGetInfo(reader) == frame->info
		&& reader->record->header.xl_crc == frame->record_crc
		&& reader->record->header.xl_xid == frame->source_xid
		&& reader->record->toplevel_xid == frame->source_top_xid
		&& !XLogRecHasAnyBlockRefs(reader) && !reader->record->has_page_version_edge
		&& XLogRecGetOrigin(reader) == InvalidRepOriginId
		&& XLogRecGetData(reader) != NULL && XLogRecGetDataLen(reader) == sizeof(canonical)
		&& identity->reserved_zero == 0 && identity->record.reserved_zero == 0
		&& identity->record.reserved_zero2 == 0
		&& identity->record.system_identifier == reader->system_identifier
		&& memcmp(identity->record.storage_uuid, in->source.claim.identity.storage_uuid, 16) == 0
		&& identity->record.origin_thread == in->cut.thread_id && identity->record.timeline_id == in->cut.timeline
		&& identity->record.read_rec_ptr == frame->read_rec_ptr && identity->record.end_rec_ptr == frame->end_rec_ptr
		&& identity->record.record_crc == frame->record_crc
		&& identity->record.rmid == frame->rmid && identity->record.info == frame->info
		&& id->system_identifier == reader->system_identifier
		&& id->database_incarnation == in->source.claim.database_incarnation
		&& id->origin == in->source.claim.identity.origin_node_id
		&& id->creation_generation == in->source.claim.identity.origin_owner_incarnation
		&& memcmp(id->storage_uuid, in->source.claim.identity.storage_uuid, 16) == 0
		&& cluster_relmap_create_encode_v1(id, in->creation.batch_uuid, &in->creation.committed,
			canonical, sizeof(canonical))
		&& memcmp(canonical, XLogRecGetData(reader), sizeof(canonical)) == 0;
}

/* Capture only an explicit, original-source-bound external obligation.
 * Poison before allocation so ERROR cannot leave a usable partial prefix. */
RfPageProofDetailV1
rf_side_online_plan_feed_relmap_create_v1(RfSideOnlinePlanV1 *plan,
	const RfDetachedRecordPlanV1 *record_plan, const RfPageOnlineRecordIdentityV1 *identity,
	const ClusterColdRelmapCreateInputV1 *input)
{
	RfPageProofDetailV1 detail;
	const RfContributorStreamCutV1 *cut;
	SideNativeRelmapCreateWitness *witness;
	uint32 source_index;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || plan->sealed || plan->failed)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	detail = side_record_identity_validate(plan, record_plan, identity);
	if (detail != RF_PAGE_PROOF_DETAIL_OK)
		goto refuse;
	cut = &plan->physical_cuts[identity->participant_index];
	source_index = side_cut_source(cut, plan->sources, plan->source_count);
	if (plan->purpose != RF_SIDE_PLAN_RECOVERY || plan->database_incarnation == 0
		|| input == NULL || source_index == UINT32_MAX
		|| memcmp(&plan->sources[source_index], &input->source, sizeof(input->source)) != 0
		|| input->cut.thread_id != cut->failed_thread
		|| input->cut.owner_incarnation != cut->origin_owner_incarnation
		|| input->cut.timeline != cut->timeline_id || input->cut.reserved_zero != 0
		|| input->cut.physical_lower != cut->scan_begin_inclusive
		|| input->cut.tail_end != cut->scan_end_exclusive
		|| input->cut.native_redo != plan->redo_starts[identity->participant_index]
		|| record_plan->component_count != 0
		|| record_plan->route.record_owner != RF_ROUTE_OWNER_SIDE_TYPED
		|| record_plan->route.rmid != RM_RELMAP_ID
		|| record_plan->route.normalized_info != XLOG_RELMAP_CREATE_V1
		|| record_plan->route.codec_id != RF_ROUTE_CODEC_SIDE_STANDARD
		|| !side_relmap_create_native_matches(input, identity, record_plan->source_record)) {
		detail = RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		goto refuse;
	}
	for (witness = plan->native_relmap_creates; witness != NULL; witness = witness->next)
		if ((witness->identity.participant_index == identity->participant_index
			&& witness->identity.record.read_rec_ptr == identity->record.read_rec_ptr)
			|| (witness->input.creation.identity.database_oid == input->creation.identity.database_oid
				&& witness->input.creation.identity.tablespace_oid == input->creation.identity.tablespace_oid)) {
			detail = RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			goto refuse;
		}
	if (sizeof(*witness) > plan->memory_budget || !side_plan_reserve(plan, sizeof(*witness))) {
		detail = RF_PAGE_PROOF_DETAIL_CAPACITY;
		goto refuse;
	}
	plan->failed = true;
	witness = side_alloc0(sizeof(*witness));
	if (witness == NULL)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	witness->input = *input;
	witness->identity = *identity;
	memcpy(&witness->header, &record_plan->source_record->record->header, SizeOfXLogRecord);
	memcpy(witness->payload, XLogRecGetData(record_plan->source_record), sizeof(witness->payload));
	witness->next = plan->native_relmap_creates;
	plan->native_relmap_creates = witness;
	plan->participant_seen[identity->participant_index] = true;
	plan->last_record_end[identity->participant_index] = identity->record.end_rec_ptr;
	plan->failed = false;
	return RF_PAGE_PROOF_DETAIL_OK;
refuse:
	(void)side_source_bind_failed(plan);
	return detail;
}

/* Sealed saved-input count only; never evidence that creation ran. */
uint32
rf_side_online_plan_relmap_create_count_v1(const RfSideOnlinePlanV1 *plan,
	const ClusterWalSourceRef *source)
{
	uint32 count = 0;
	if (!rf_side_online_plan_recovery_claim_matches_v1(plan, source))
		return UINT32_MAX;
	for (const SideNativeRelmapCreateWitness *w = plan->native_relmap_creates; w != NULL; w = w->next)
		if (memcmp(&w->input.source, source, sizeof(*source)) == 0)
			++count;
	return count;
}

/* Require the unique complete saved native header and MAIN image. */
bool
rf_side_online_plan_relmap_create_matches_v1(const RfSideOnlinePlanV1 *plan,
	const ClusterWalSourceRef *source, const XLogReaderState *reader)
{
	const SideNativeRelmapCreateWitness *found = NULL;
	if (rf_side_online_plan_relmap_create_count_v1(plan, source) == UINT32_MAX)
		return false;
	for (const SideNativeRelmapCreateWitness *w = plan->native_relmap_creates; w != NULL; w = w->next) {
		if (memcmp(&w->input.source, source, sizeof(*source)) != 0
			|| !side_relmap_create_native_matches(&w->input, &w->identity, reader)
			|| memcmp(&w->header, &reader->record->header, SizeOfXLogRecord) != 0
			|| memcmp(w->payload, XLogRecGetData(reader), sizeof(w->payload)) != 0)
			continue;
		if (found != NULL)
			return false;
		found = w;
	}
	return found != NULL;
}

/* Compare declaration values without relying on native structure padding. */
bool
rf_side_online_plan_relmap_create_input_matches_v1(const RfSideOnlinePlanV1 *plan,
	const ClusterColdRelmapCreateInputV1 *input)
{
	bool found = false;
	uint8 canonical[CLUSTER_RELMAP_CREATE_WAL_SIZE_V1];
	if (input == NULL || rf_side_online_plan_relmap_create_count_v1(plan, &input->source) == UINT32_MAX
		|| !cluster_relmap_create_encode_v1(&input->creation.identity, input->creation.batch_uuid,
			&input->creation.committed, canonical, sizeof(canonical)))
		return false;
	for (const SideNativeRelmapCreateWitness *w = plan->native_relmap_creates; w != NULL; w = w->next) {
#define SAME(field_) (w->input.field_ == input->field_)
		if (!SAME(participant) || !SAME(cut.thread_id) || !SAME(cut.reserved_zero)
			|| !SAME(cut.timeline) || !SAME(cut.owner_incarnation) || !SAME(cut.physical_lower)
			|| !SAME(cut.native_redo) || !SAME(cut.tail_end)
			|| memcmp(&w->input.source, &input->source, sizeof(input->source)) != 0
			|| !SAME(frame.read_rec_ptr) || !SAME(frame.end_rec_ptr) || !SAME(frame.record_crc)
			|| !SAME(frame.participant) || !SAME(frame.source_xid) || !SAME(frame.source_top_xid)
			|| !SAME(frame.page_components) || !SAME(frame.space_effects)
			|| !SAME(frame.rmid) || !SAME(frame.info) || !SAME(frame.history)
			|| memcmp(w->payload, canonical, sizeof(canonical)) != 0)
			continue;
#undef SAME
		if (found)
			return false;
		found = true;
	}
	return found;
}

RfPageProofDetailV1
rf_side_online_plan_feed_record_v1(RfSideOnlinePlanV1 *plan,
								   const RfDetachedRecordPlanV1 *record_plan,
								   const RfPageOnlineRecordIdentityV1 *identity)
{
	RfSideOnlineOperationV1 candidate;
	const uint8 *payload;
	RfPageProofDetailV1 detail;
	bool recovery_abort = record_plan != NULL && record_plan->source_record != NULL
						  && record_plan->source_record->record != NULL
						  && XLogRecGetRmid(record_plan->source_record) == RM_CLUSTER_UNDO_ID
						  && (XLogRecGetInfo(record_plan->source_record) & ~XLR_INFO_MASK)
								 == XLOG_UNDO_RECOVERY_TT_ABORT;

	detail = side_decode_record(plan, record_plan, identity, &candidate, &payload);
	if (detail != RF_PAGE_PROOF_DETAIL_OK) {
		if (plan != NULL && plan->magic == RF_SIDE_ONLINE_PLAN_MAGIC
			&& (plan->purpose == RF_SIDE_PLAN_PI_CONTRIBUTIONS || plan->sources != NULL
				|| recovery_abort))
			(void)side_source_bind_failed(plan);
		return detail;
	}
	if (candidate.kind != RF_SIDE_ONLINE_OPERATION_INVALID) {
		if (!side_ensure_operation_capacity(plan)
			|| !side_ensure_payload_capacity(plan, candidate.owned_payload_length))
		{
			if (plan->purpose == RF_SIDE_PLAN_PI_CONTRIBUTIONS || plan->sources != NULL)
				(void)side_source_bind_failed(plan);
			return RF_PAGE_PROOF_DETAIL_CAPACITY;
		}
		if (((candidate.kind == RF_SIDE_ONLINE_OPERATION_XACT
			  && candidate.xact.cold_completion_effects)
			 || (candidate.kind == RF_SIDE_ONLINE_OPERATION_NATIVE_CONTROL
				 && plan->purpose == RF_SIDE_PLAN_RECOVERY
				 && ((candidate.identity.record.rmid == RM_STANDBY_ID
					  && (candidate.identity.record.info & ~XLR_INFO_MASK) == XLOG_INVALIDATIONS)
					 || (candidate.identity.record.rmid == RM_XACT_ID
						 && (candidate.identity.record.info & ~XLR_INFO_MASK)
								== XLOG_XACT_ASSIGNMENT))))
			&& candidate.owned_payload_length > plan->cold_completion_scratch_bytes) {
			Size extra = candidate.owned_payload_length - plan->cold_completion_scratch_bytes;

			/* Keep the largest simultaneous native copy separate from both
			 * owned payload storage and the original page/header scratch. */
			if (!side_plan_reserve(plan, extra)) {
				plan->failed = true;
				return RF_PAGE_PROOF_DETAIL_CAPACITY;
			}
			plan->cold_completion_scratch_bytes = candidate.owned_payload_length;
		}
		if (plan->purpose == RF_SIDE_PLAN_RECOVERY && plan->sources != NULL
			&& candidate.kind == RF_SIDE_ONLINE_OPERATION_XACT
			&& (candidate.xact.kind == RF_SIDE_XACT_COMMIT
				|| candidate.xact.kind == RF_SIDE_XACT_ABORT)
			&& !side_capture_native_terminal(plan, record_plan->source_record)) {
			(void)side_source_bind_failed(plan);
			return RF_PAGE_PROOF_DETAIL_CAPACITY;
		}
		if (plan->purpose == RF_SIDE_PLAN_RECOVERY && plan->sources != NULL
			&& candidate.kind == RF_SIDE_ONLINE_OPERATION_PROJECTION
			&& candidate.identity.record.rmid == RM_CLOG_ID
			&& !side_capture_native_clog(plan, record_plan->source_record)) {
			(void)side_source_bind_failed(plan);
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
	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || plan->sealed || plan->failed
		|| database_incarnation == 0
		|| (plan->sources != NULL
			&& plan->sources[0].claim.database_incarnation != database_incarnation)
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
	uint32 flags;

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
	flags = RF_CONTRIBUTOR_CUT_COMPLETE
			| (cut->scan_begin_inclusive == cut->scan_end_exclusive
				   ? RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY
				   : 0);
	return cut->flags == flags && cut->flags == source->flags
		   && cut->failed_thread == source->failed_thread && cut->timeline_id == source->timeline_id
		   && cut->scan_begin_inclusive == source->scan_begin_inclusive
		   && cut->scan_end_exclusive == source->scan_end_exclusive;
}

bool
rf_side_online_plan_recovery_source_matches_v1(const RfSideOnlinePlanV1 *plan,
											   uint64 system_identifier,
											   const uint8 storage_uuid[16],
											   const RfContributorStreamCutV1 *cut)
{
	return rf_side_online_plan_source_matches_v1(plan, system_identifier, storage_uuid, cut)
		   && plan->purpose == RF_SIDE_PLAN_RECOVERY;
}

static bool
side_recovery_claim_matches(const RfSideOnlinePlanV1 *plan, const ClusterWalSourceRef *source,
							bool physical)
{
	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || plan->failed
		|| plan->purpose != RF_SIDE_PLAN_RECOVERY || plan->sources == NULL || source == NULL
		|| !cluster_wal_claim_v2_ref_valid(&source->claim) || source->timeline == 0
		|| plan->database_incarnation != source->claim.database_incarnation)
		return false;
	for (uint32 i = 0; i < (physical ? plan->participant_count : plan->source_count); i++) {
		const ClusterWalSourceRef *bound;
		const ClusterControlRootIdentity *left, *right;

		if (physical) {
			const RfContributorStreamCutV1 *cut = &plan->physical_cuts[i];
			uint32 index;

			if (cut->failed_thread != source->claim.identity.origin_thread_id
				|| cut->origin_owner_incarnation != source->claim.identity.origin_owner_incarnation
				|| cut->timeline_id != source->timeline)
				continue;
			index = side_cut_source(cut, plan->sources, plan->source_count);
			if (index == UINT32_MAX)
				return false;
			bound = &plan->sources[index];
		} else {
			bound = &plan->sources[i];
			if (bound->claim.identity.origin_thread_id != source->claim.identity.origin_thread_id
				|| bound->claim.identity.origin_owner_incarnation
					   != source->claim.identity.origin_owner_incarnation
				|| bound->timeline != source->timeline)
				continue;
		}
		left = &bound->claim.identity;
		right = &source->claim.identity;
		/* Compare logical fields, never native-struct padding. Both reserved
		 * fields were checked by bind_sources and ref_valid respectively. */
		return left->system_identifier == right->system_identifier
			   && memcmp(left->storage_uuid, right->storage_uuid, 16) == 0
			   && memcmp(left->authority_uuid, right->authority_uuid, 16) == 0
			   && left->origin_thread_id == right->origin_thread_id
			   && left->origin_node_id == right->origin_node_id
			   && left->thread_claim_created_at == right->thread_claim_created_at
			   && left->thread_claim_crc32c == right->thread_claim_crc32c
			   && left->origin_owner_incarnation == right->origin_owner_incarnation
			   && left->root_lineage_seq == right->root_lineage_seq
			   && bound->claim.database_incarnation == source->claim.database_incarnation
			   && bound->claim.max_config_generation == source->claim.max_config_generation
			   && memcmp(bound->claim.claim_sha256, source->claim.claim_sha256, 32) == 0
			   && bound->timeline == source->timeline;
	}
	return false;
}

bool
rf_side_online_plan_recovery_claim_matches_v1(const RfSideOnlinePlanV1 *plan,
											  const ClusterWalSourceRef *source)
{
	return side_recovery_claim_matches(plan, source, true);
}

/* Exact complete original declaration; a selected-source match alone must
 * not turn a partial bound census into the episode's original plan. */
bool
rf_side_online_plan_recovery_sources_match_v1(const RfSideOnlinePlanV1 *plan,
	const ClusterWalSourceRef *sources, uint32 count)
{
	if (plan == NULL || sources == NULL || count == 0 || count != plan->source_count)
		return false;
	for (uint32 i = 0; i < count; i++) {
		if (!side_recovery_claim_matches(plan, &sources[i], false))
			return false;
		for (uint32 j = 0; j < i; j++)
			if (sources[j].claim.identity.origin_thread_id == sources[i].claim.identity.origin_thread_id
				&& sources[j].claim.identity.origin_owner_incarnation
					== sources[i].claim.identity.origin_owner_incarnation)
				return false;
	}
	return true;
}

bool
rf_side_online_plan_recovery_single_source_v1(const RfSideOnlinePlanV1 *plan,
											  const ClusterWalSourceRef *source)
{
	uint32 physical = 0, bound = 0;

	if (!rf_side_online_plan_recovery_claim_matches_v1(plan, source))
		return false;
	for (uint32 i = 0; i < plan->participant_count; i++)
		if (plan->physical_cuts[i].failed_thread == source->claim.identity.origin_thread_id)
			physical++;
	for (uint32 i = 0; i < plan->source_count; i++)
		if (plan->sources[i].claim.identity.origin_node_id == source->claim.identity.origin_node_id)
			bound++;
	return physical == 1 && bound == 1;
}

uint32
rf_side_online_plan_native_terminal_count_v1(const RfSideOnlinePlanV1 *plan,
											 const ClusterWalSourceRef *source)
{
	uint32 count = 0;

	if (!rf_side_online_plan_recovery_claim_matches_v1(plan, source))
		return UINT32_MAX;
	for (const SideNativeTerminalWitness *witness = plan->native_terminals; witness != NULL;
		 witness = witness->next) {
		const RfSideOnlineOperationV1 *operation;
		const RfContributorStreamCutV1 *cut;

		if (witness->operation_index >= plan->operation_count)
			return UINT32_MAX;
		operation = &plan->operations[witness->operation_index];
		if (operation->identity.participant_index >= plan->participant_count)
			return UINT32_MAX;
		cut = &plan->physical_cuts[operation->identity.participant_index];
		if (cut->failed_thread != source->claim.identity.origin_thread_id
			|| cut->origin_owner_incarnation != source->claim.identity.origin_owner_incarnation
			|| cut->timeline_id != source->timeline)
			continue;
		if (operation->kind != RF_SIDE_ONLINE_OPERATION_XACT
			|| operation->purpose != RF_SIDE_PLAN_RECOVERY
			|| !TransactionIdIsNormal(operation->source_xid)
			|| TransactionIdIsValid(operation->source_top_xid)
			|| operation->identity.record.read_rec_ptr < cut->scan_begin_inclusive
			|| operation->identity.record.end_rec_ptr > cut->scan_end_exclusive
			|| count == UINT32_MAX - 1)
			return UINT32_MAX;
		count++;
	}
	return count;
}

/* Exact original decoded carrier correspondence only. The caller retains
 * reader CRC/source/cut pins and native FullXid/base/era responsibility. */
bool
rf_side_online_plan_terminal_matches_v1(const RfSideOnlinePlanV1 *plan,
										const ClusterWalSourceRef *source,
										const XLogReaderState *reader)
{
	const SideNativeTerminalWitness *selected = NULL;
	const RfSideOnlineOperationV1 *operation = NULL;
	const RfPageReplayRecordIdentityV1 *identity;
	uint8 kind;

	if (!rf_side_online_plan_recovery_claim_matches_v1(plan, source) || reader == NULL
		|| reader->record == NULL || reader->cluster_record_crc_failed
		|| reader->system_identifier != source->claim.identity.system_identifier
		|| reader->cluster_expected_thread_id != source->claim.identity.origin_thread_id
		|| reader->seg.ws_tli != source->timeline || reader->ReadRecPtr != reader->record->lsn
		|| reader->EndRecPtr != reader->record->next_lsn || reader->ReadRecPtr == InvalidXLogRecPtr
		|| reader->EndRecPtr <= reader->ReadRecPtr || XLogRecGetRmid(reader) != RM_XACT_ID
		|| !TransactionIdIsNormal(XLogRecGetXid(reader)) || XLogRecMaxBlockId(reader) >= 0
		|| reader->record->has_page_version_edge || XLogRecGetOrigin(reader) != InvalidRepOriginId
		|| TransactionIdIsValid(reader->record->toplevel_xid) || XLogRecGetData(reader) == NULL)
		return false;
	kind = XLogRecGetInfo(reader) & XLOG_XACT_OPMASK;
	if (kind != XLOG_XACT_COMMIT && kind != XLOG_XACT_ABORT)
		return false;
	for (const SideNativeTerminalWitness *witness = plan->native_terminals; witness != NULL;
		 witness = witness->next) {
		const RfSideOnlineOperationV1 *op;
		const RfContributorStreamCutV1 *cut;

		if (witness->operation_index >= plan->operation_count)
			return false;
		op = &plan->operations[witness->operation_index];
		if (op->identity.participant_index >= plan->participant_count)
			return false;
		cut = &plan->physical_cuts[op->identity.participant_index];
		if (op->source_xid != XLogRecGetXid(reader)
			|| cut->failed_thread != source->claim.identity.origin_thread_id
			|| cut->origin_owner_incarnation != source->claim.identity.origin_owner_incarnation
			|| cut->timeline_id != source->timeline)
			continue;
		/* A duplicate or opposite terminal for this same physical raw xid is
		 * ambiguous even when its LSN or payload differs. */
		if (selected != NULL || op->kind != RF_SIDE_ONLINE_OPERATION_XACT
			|| op->purpose != RF_SIDE_PLAN_RECOVERY || TransactionIdIsValid(op->source_top_xid)
			|| op->identity.record.read_rec_ptr < cut->scan_begin_inclusive
			|| op->identity.record.end_rec_ptr > cut->scan_end_exclusive)
			return false;
		selected = witness;
		operation = op;
	}
	if (selected == NULL)
		return false;
	identity = &operation->identity.record;
	return identity->system_identifier == reader->system_identifier
		   && memcmp(identity->storage_uuid, source->claim.identity.storage_uuid, 16) == 0
		   && identity->origin_thread == source->claim.identity.origin_thread_id
		   && identity->timeline_id == source->timeline
		   && identity->read_rec_ptr == reader->ReadRecPtr
		   && identity->end_rec_ptr == reader->EndRecPtr
		   && identity->record_crc == (uint32)reader->record->header.xl_crc
		   && identity->rmid == XLogRecGetRmid(reader) && identity->info == XLogRecGetInfo(reader)
		   && operation->xact.kind
				  == (kind == XLOG_XACT_COMMIT ? RF_SIDE_XACT_COMMIT : RF_SIDE_XACT_ABORT)
		   && selected->payload_length == XLogRecGetDataLen(reader)
		   && memcmp(&selected->header, &reader->record->header, SizeOfXLogRecord) == 0
		   && memcmp(selected->payload, XLogRecGetData(reader), selected->payload_length) == 0;
}

static const RfSideOnlineOperationV1 *
side_clog_witness_operation(const RfSideOnlinePlanV1 *plan,
	const SideNativeClogWitness *witness)
{
	const RfSideOnlineOperationV1 *operation;
	const RfContributorStreamCutV1 *cut;

	if (witness->operation_index >= plan->operation_count || witness->payload_length == 0)
		return NULL;
	operation = &plan->operations[witness->operation_index];
	if (operation->identity.participant_index >= plan->participant_count
		|| operation->kind != RF_SIDE_ONLINE_OPERATION_PROJECTION
		|| operation->purpose != RF_SIDE_PLAN_RECOVERY
		|| operation->identity.record.rmid != RM_CLOG_ID
		|| operation->projection.kind != CLUSTER_SIDE_PROJECTION_CLOG)
		return NULL;
	cut = &plan->physical_cuts[operation->identity.participant_index];
	return operation->identity.record.read_rec_ptr >= cut->scan_begin_inclusive
		&& operation->identity.record.end_rec_ptr <= cut->scan_end_exclusive
		&& operation->identity.record.end_rec_ptr > operation->identity.record.read_rec_ptr
		? operation : NULL;
}

static bool
side_clog_witness_source(const RfSideOnlinePlanV1 *plan,
	const RfSideOnlineOperationV1 *operation, const ClusterWalSourceRef *source)
{
	const RfContributorStreamCutV1 *cut = &plan->physical_cuts[operation->identity.participant_index];

	return cut->failed_thread == source->claim.identity.origin_thread_id
		&& cut->origin_owner_incarnation == source->claim.identity.origin_owner_incarnation
		&& cut->timeline_id == source->timeline;
}

uint32
rf_side_online_plan_native_clog_count_v1(const RfSideOnlinePlanV1 *plan,
	const ClusterWalSourceRef *source)
{
	uint32 count = 0;

	if (!rf_side_online_plan_recovery_claim_matches_v1(plan, source))
		return UINT32_MAX;
	for (const SideNativeClogWitness *witness = plan->native_clog; witness != NULL;
		 witness = witness->next) {
		const RfSideOnlineOperationV1 *operation = side_clog_witness_operation(plan, witness);
		if (operation == NULL)
			return UINT32_MAX;
		if (side_clog_witness_source(plan, operation, source)) {
			if (count == UINT32_MAX - 1)
				return UINT32_MAX;
			count++;
		}
	}
	return count;
}

/* Compare against the already validated immutable original, never reconstruct
 * a native header from the typed projection or a legacy raw page number. */
bool
rf_side_online_plan_clog_matches_v1(const RfSideOnlinePlanV1 *plan,
	const ClusterWalSourceRef *source, const XLogReaderState *reader)
{
	const SideNativeClogWitness *selected = NULL;
	const RfSideOnlineOperationV1 *operation = NULL;
	const RfPageReplayRecordIdentityV1 *identity;

	if (!rf_side_online_plan_recovery_claim_matches_v1(plan, source) || reader == NULL
		|| reader->record == NULL || reader->cluster_record_crc_failed
		|| reader->system_identifier != source->claim.identity.system_identifier
		|| reader->cluster_expected_thread_id != source->claim.identity.origin_thread_id
		|| reader->seg.ws_tli != source->timeline || reader->ReadRecPtr != reader->record->lsn
		|| reader->EndRecPtr != reader->record->next_lsn || reader->ReadRecPtr == InvalidXLogRecPtr
		|| reader->EndRecPtr <= reader->ReadRecPtr || XLogRecGetRmid(reader) != RM_CLOG_ID
		|| XLogRecMaxBlockId(reader) >= 0 || reader->record->has_page_version_edge
		|| XLogRecGetOrigin(reader) != InvalidRepOriginId || XLogRecGetData(reader) == NULL)
		return false;
	for (const SideNativeClogWitness *witness = plan->native_clog; witness != NULL;
		 witness = witness->next) {
		const RfSideOnlineOperationV1 *op = side_clog_witness_operation(plan, witness);
		if (op == NULL)
			return false;
		if (!side_clog_witness_source(plan, op, source)
			|| op->identity.record.read_rec_ptr != reader->ReadRecPtr)
			continue;
		if (selected != NULL)
			return false;
		selected = witness;
		operation = op;
	}
	if (selected == NULL)
		return false;
	identity = &operation->identity.record;
	return identity->system_identifier == reader->system_identifier
		&& memcmp(identity->storage_uuid, source->claim.identity.storage_uuid, 16) == 0
		&& identity->origin_thread == source->claim.identity.origin_thread_id
		&& identity->timeline_id == source->timeline
		&& identity->read_rec_ptr == reader->ReadRecPtr && identity->end_rec_ptr == reader->EndRecPtr
		&& identity->record_crc == (uint32)reader->record->header.xl_crc
		&& identity->rmid == XLogRecGetRmid(reader) && identity->info == XLogRecGetInfo(reader)
		&& operation->source_top_xid == reader->record->toplevel_xid
		&& selected->payload_length == XLogRecGetDataLen(reader)
		&& memcmp(&selected->header, &reader->record->header, SizeOfXLogRecord) == 0
		&& memcmp(selected->payload, XLogRecGetData(reader), selected->payload_length) == 0;
}

/* The original production owner resolves its own immutable operation, not a
 * caller's source/count or success boolean. Existing witness allocation and
 * destruction own this state, including on partial execution/ERROR. */
SideNativeClogReplay *
side_plan_clog_replay_state(const RfSideOnlinePlanV1 *plan, uint32 index,
	const RfPageOnlineRecordIdentityV1 *identity)
{
	SideNativeClogWitness *selected = NULL;
	const RfSideOnlineOperationV1 *operation;
	uint32 sources = 0;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| plan->failed || plan->purpose != RF_SIDE_PLAN_RECOVERY || identity == NULL
		|| index >= plan->operation_count)
		return NULL;
	operation = &plan->operations[index];
	if (operation->history_only
		|| memcmp(identity, &operation->identity, sizeof(*identity)) != 0)
		return NULL;
	for (SideNativeClogWitness *witness = plan->native_clog; witness != NULL;
		 witness = witness->next) {
		if (witness->operation_index != index)
			continue;
		if (selected != NULL || side_clog_witness_operation(plan, witness) != operation)
			return NULL;
		selected = witness;
	}
	if (selected == NULL)
		return NULL;
	for (uint32 i = 0; i < plan->source_count; ++i)
		if (rf_side_online_plan_recovery_claim_matches_v1(plan, &plan->sources[i])
			&& side_clog_witness_source(plan, operation, &plan->sources[i]))
			sources++;
	return sources == 1 ? &selected->replay : NULL;
}

bool
rf_side_online_plan_clog_applied_v1(const RfSideOnlinePlanV1 *plan,
	const ClusterWalSourceRef *source, const XLogReaderState *reader)
{
	bool found = false;

	if (!rf_side_online_plan_clog_matches_v1(plan, source, reader))
		return false;
	for (const SideNativeClogWitness *witness = plan->native_clog; witness != NULL;
		 witness = witness->next) {
		const RfSideOnlineOperationV1 *operation = side_clog_witness_operation(plan, witness);

		/* An unfinished attempt invalidates this plan's execution observation
		 * as a group, even if an earlier record completed its local effect. */
		if (operation == NULL || (witness->replay.attempted && !witness->replay.applied))
			return false;
		if (side_clog_witness_source(plan, operation, source)
			&& operation->identity.record.read_rec_ptr == reader->ReadRecPtr)
			found = !operation->history_only && witness->replay.attempted && witness->replay.applied;
	}
	return found;
}

bool
side_plan_clog_native_replay(const RfSideOnlinePlanV1 *plan,
	const ClusterWalSourceRef *source, XLogReaderState *reader,
	void (*redo)(XLogReaderState *, void *), bool (*current)(void *), void *arg)
{
	SideNativeClogReplay *replay = NULL;
	ClusterWalSourceRef original;
	XLogRecPtr read_lsn, end_lsn;

	if (redo == NULL || current == NULL
		|| !rf_side_online_plan_clog_matches_v1(plan, source, reader))
		return false;
	memcpy(&original, source, sizeof(original));
	read_lsn = reader->ReadRecPtr;
	end_lsn = reader->EndRecPtr;
	for (const SideNativeClogWitness *witness = plan->native_clog; witness != NULL;
		 witness = witness->next) {
		const RfSideOnlineOperationV1 *operation = side_clog_witness_operation(plan, witness);

		if (operation == NULL)
			return false;
		if (side_clog_witness_source(plan, operation, source)
			&& operation->identity.record.read_rec_ptr == reader->ReadRecPtr) {
			replay = side_plan_clog_replay_state(plan, witness->operation_index,
				&operation->identity);
			break;
		}
	}
	if (replay == NULL || replay->attempted)
		return false;
	/* Native redo and owner checks may ERROR. Never make an interrupted or
	 * late-refused initialization retryable, even if its bytes are now zero. */
	replay->attempted = true;
	if (!current(arg) || memcmp(source, &original, sizeof(original)) != 0
		|| reader->ReadRecPtr != read_lsn || reader->EndRecPtr != end_lsn
		|| !rf_side_online_plan_clog_matches_v1(plan, &original, reader))
		return false;
	redo(reader, arg);
	if (!current(arg) || memcmp(source, &original, sizeof(original)) != 0
		|| reader->ReadRecPtr != read_lsn || reader->EndRecPtr != end_lsn
		|| !rf_side_online_plan_clog_matches_v1(plan, &original, reader))
		return false;
	replay->native_consumed = true;
	return true;
}

bool
rf_side_online_plan_clog_native_consumed_v1(const RfSideOnlinePlanV1 *plan,
	const ClusterWalSourceRef *source, const XLogReaderState *reader)
{
	bool found = false;

	if (!rf_side_online_plan_clog_matches_v1(plan, source, reader))
		return false;
	for (const SideNativeClogWitness *witness = plan->native_clog; witness != NULL;
		 witness = witness->next) {
		const RfSideOnlineOperationV1 *operation = side_clog_witness_operation(plan, witness);

		if (operation == NULL || (witness->replay.attempted
			&& !witness->replay.applied && !witness->replay.native_consumed))
			return false;
		if (side_clog_witness_source(plan, operation, source)
			&& operation->identity.record.read_rec_ptr == reader->ReadRecPtr)
			found = !operation->history_only && witness->replay.attempted
				&& witness->replay.native_consumed;
	}
	return found;
}

bool
rf_side_online_plan_recovery_bound_claim_matches_v1(const RfSideOnlinePlanV1 *plan,
													const ClusterWalSourceRef *source)
{
	return side_recovery_claim_matches(plan, source, false);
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
side_plan_slot_step(const RfSideOnlinePlanV1 *plan, const RfSideOnlineOperationV1 *op,
					const char *base, char *out)
{
	if (op->owned_payload_length != 0
		&& (op->kind != RF_SIDE_ONLINE_OPERATION_XACT
			|| op->owned_payload_offset > plan->owned_payload_bytes
			|| op->owned_payload_length > plan->owned_payload_bytes - op->owned_payload_offset
			|| !rf_side_xact_cold_completion_preflight_v1(
				&op->xact, plan->owned_payload + op->owned_payload_offset,
				op->owned_payload_length)))
		return CLUSTER_UNDO_HEADER_BLOCKED;
	if (op->kind == RF_SIDE_ONLINE_OPERATION_XACT) {
		const xl_xact_tt_commit *d = &op->xact.tt_delta;

		return cluster_undo_prepare_xact_commit_v1(d, op->xact.tt_original_full_xid, base, out);
	} else {
		const ClusterUndoDecoded *d = &op->undo;
		const UndoSegmentHeaderData *h = (const UndoSegmentHeaderData *)base;

		if (d->slot_offset >= TT_SLOTS_PER_SEGMENT)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		/* Operation heads retain an ACTIVE top. Their exact generation/wrap
		 * transition below must not pass the legacy ABORTED-only head gate. */
		if (d->format_version != CLUSTER_UNDO_TT_IDENTITY_V2_VERSION
			&& (d->kind == CLUSTER_UNDO_KIND_TT_COMMIT
			 || (d->kind == CLUSTER_UNDO_KIND_TT_SET_HEAD
				 && d->flags != CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG)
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
	else if (op->kind == RF_SIDE_ONLINE_OPERATION_UNDO
			 && op->undo.kind == CLUSTER_UNDO_KIND_TT_SET_HEAD
			 && op->undo.flags == CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG)
		/* A first operation head has no predecessor UBA in its carrier.
		 * Start at the empty head; nonempty DATA must match a source result. */
		slot->first_undo_block = invalid_head;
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
						result = side_plan_slot_step(plan, op, observed, scratch.data);
						proved = result == CLUSTER_UNDO_HEADER_APPLY
								 || result == CLUSTER_UNDO_HEADER_ALREADY;
						/* The typed transition can replace any ACTIVE head. That
						 * alone cannot prove that a nonempty observed head belongs
						 * to this prefix, especially a later publication. */
						if (op->kind == RF_SIDE_ONLINE_OPERATION_UNDO
							&& op->undo.kind == CLUSTER_UNDO_KIND_TT_SET_HEAD
							&& op->undo.flags == CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG
							&& !UBA_is_invalid(original->tt_slots[s].first_undo_block))
							proved = false;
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
			result = side_plan_slot_step(plan, op, scratch.data, scratch.data);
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
						result = side_plan_slot_step(plan, op, observed, scratch.data);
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
			result = side_plan_slot_step(plan, op, scratch.data, scratch.data);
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

static RfPageProofDetailV1
side_plan_prepare_undo_block(const RfSideOnlinePlanV1 *plan, uint8 instance, uint32 segment_id,
							 uint32 block_no, uint32 end, RfSideUndoBlockImageV1 *out)
{
	RfSideUndoBlockImageV1 prepared;
	bool anchored = false;
	Size scratch = sizeof(prepared) + BLCKSZ;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || out == NULL
		|| end > plan->operation_count || instance == 0 || instance > 128 || segment_id == 0
		|| ((segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) + 1 != instance || block_no == 0
		|| block_no >= UNDO_BLOCKS_PER_SEGMENT)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	if (scratch > plan->memory_budget || plan->memory_used > plan->memory_budget - scratch)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	memset(&prepared, 0, sizeof(prepared));
	prepared.source_index = UINT32_MAX;
	for (uint32 i = 0; i < end; i++) {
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
	if (!anchored || prepared.operation_count == 0)
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	*out = prepared;
	return RF_PAGE_PROOF_DETAIL_OK;
}

static RfPageProofDetailV1
side_plan_prepare_undo_header(const RfSideOnlinePlanV1 *plan, uint8 instance, uint32 segment_id,
							  const char *base, uint32 end, RfSideUndoHeaderImageV1 *out)
{
	RfSideUndoHeaderImageV1 prepared;
	PGAlignedBlock seed;
	Size scratch = sizeof(prepared) + 4 * BLCKSZ;
	const UndoSegmentHeaderData *original = (const UndoSegmentHeaderData *)base;
	uint32 first_image = UINT32_MAX, begin = 0;
	bool base_valid, observed = false, full_image = false, found = false;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || out == NULL
		|| end > plan->operation_count || instance == 0 || instance > 128 || segment_id == 0
		|| ((segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) + 1 != instance)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	if (scratch > plan->memory_budget || plan->memory_used > plan->memory_budget - scratch)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	{
		RfSideOnlinePlanV1 prefix = *plan;
		bool v2 = base != NULL && (uint8)base[57] == CLUSTER_UNDO_TT_LAYOUT_V2;

		prefix.operation_count = end;
		for (uint32 i = 0; !v2 && i < end; i++) {
			const RfSideOnlineOperationV1 *op = &plan->operations[i];
			uint16 slot;

			if (side_plan_slot_operation(op, instance, segment_id, &slot))
				v2 = op->kind == RF_SIDE_ONLINE_OPERATION_XACT
					? op->xact.tt_delta.format_version == CLUSTER_XACT_TT_COMMIT_V2_VERSION
					: op->undo.format_version == CLUSTER_UNDO_TT_IDENTITY_V2_VERSION;
			if (op->kind == RF_SIDE_ONLINE_OPERATION_UNDO && op->undo.instance == instance
				&& op->undo.segment_id == segment_id && op->owned_payload_length == BLCKSZ
				&& (op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
					|| op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE))
				v2 |= plan->owned_payload[op->owned_payload_offset + 57] != 0;
		}
		if (v2)
			return side_plan_prepare_header_v2(&prefix, instance, segment_id, base, out);
	}
	memset(&prepared, 0, sizeof(prepared));
	prepared.source_index = UINT32_MAX;
	base_valid = base != NULL
				 && cluster_undo_segment_header_integrity(base) != CLUSTER_UNDO_HEADER_CORRUPT
				 && UndoSegmentHeader_identity_matches(base, segment_id, instance);
	for (uint32 i = 0; i < end; i++) {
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
	for (uint32 i = 0; i <= end; i++) {
		const RfSideOnlineOperationV1 *op = i == end ? NULL : &plan->operations[i];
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
	/* A checksum is a physical write result, not a WAL field. Preserve an
	 * unchanged predecessor (including legacy zero); replaying its history
	 * alone must not manufacture integrity qualification. */
	if (base_valid)
		((PageHeader)prepared.page.data)->pd_checksum = ((const PageHeaderData *)base)->pd_checksum;
	if (base_valid && memcmp(base, prepared.page.data, BLCKSZ) == 0)
		prepared.source_index = UINT32_MAX;
	else if (prepared.operation_count != 0
			 && !cluster_undo_segment_header_seal(prepared.page.data))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	*out = prepared;
	return RF_PAGE_PROOF_DETAIL_OK;
}

RfPageProofDetailV1
rf_side_online_plan_prepare_undo_block_v1(const RfSideOnlinePlanV1 *plan, uint8 instance,
										  uint32 segment_id, uint32 block_no,
										  RfSideUndoBlockImageV1 *out)
{
	return side_plan_prepare_undo_block(plan, instance, segment_id, block_no,
										plan != NULL ? plan->operation_count : 0, out);
}

RfPageProofDetailV1
rf_side_online_plan_prepare_undo_header_v1(const RfSideOnlinePlanV1 *plan, uint8 instance,
										   uint32 segment_id, const char *base,
										   RfSideUndoHeaderImageV1 *out)
{
	return side_plan_prepare_undo_header(plan, instance, segment_id, base,
										 plan != NULL ? plan->operation_count : 0, out);
}

static RfPageProofDetailV1
side_plan_prepare_undo_record(const RfSideOnlinePlanV1 *plan, uint32 index,
							  const RfPageOnlineRecordIdentityV1 *identity, const char *base,
							  bool header_only, bool allow_history, RfSideUndoHeaderImageV1 *out)
{
	const RfSideOnlineOperationV1 *operation;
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
	if (operation->kind == RF_SIDE_ONLINE_OPERATION_UNDO) {
		const ClusterUndoDecoded *undo = &operation->undo;

		instance = undo->instance;
		segment = undo->segment_id;
		if (!header_only
			&& (undo->kind == CLUSTER_UNDO_KIND_BLOCK_WRITE
				|| undo->kind == CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI))
			return side_plan_prepare_undo_block(plan, instance, segment, undo->block_no, index + 1,
												out);
	} else if (operation->kind == RF_SIDE_ONLINE_OPERATION_XACT
			   && operation->xact.kind == RF_SIDE_XACT_COMMIT && operation->xact.has_tt_delta) {
		instance = operation->xact.tt_delta.instance;
		segment = operation->xact.tt_delta.segment_id;
	} else if (header_only && operation->kind == RF_SIDE_ONLINE_OPERATION_XACT
			   && operation->xact.kind == RF_SIDE_XACT_ABORT) {
		RfSideOnlineOperationV1 exported;
		ClusterUndoDecoded target;

		/* Bind the complete native payload and its unique earlier TT_ABORT.
		 * Native ABORT itself is not another TT transition. */
		if (!rf_side_online_plan_operation_v1(plan, index, &exported)
			|| !rf_side_online_plan_abort_target_v1(plan, &exported, &target))
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		instance = target.instance;
		segment = target.segment_id;
	} else
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	/* Original immutable full-source input stays intact. Only the private
	 * reconstruction endpoint changes; later lifecycle/terminal records
	 * cannot establish the selected prefix's base or enter its output. */
	return side_plan_prepare_undo_header(plan, instance, segment, base, index + 1, out);
}

RfPageProofDetailV1
rf_side_online_plan_prepare_undo_record_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
										   const RfPageOnlineRecordIdentityV1 *identity,
										   const char *base, RfSideUndoHeaderImageV1 *out)
{
	return side_plan_prepare_undo_record(plan, index, identity, base, false, false, out);
}

RfPageProofDetailV1
rf_side_online_plan_prepare_undo_record_header_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
												  const RfPageOnlineRecordIdentityV1 *identity,
												  const char *base, RfSideUndoHeaderImageV1 *out)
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

/* Keep the typed reader and its candidate copies out of the legacy branch's
 * stack frame. This binds bytes only; the original owner still owes source,
 * generation, retained-chain/WAL coverage and installation authority. */
static pg_noinline RfPageProofDetailV1
side_plan_prepare_operation_head_block(const RfSideOnlinePlanV1 *plan, uint32 index,
									   const ClusterUndoDecoded *head, uint32 segment,
									   uint32 block, RfSideUndoBlockImageV1 *out)
{
	RfSideUndoBlockImageV1 prepared;
	ClusterRecoveryUndoRecord record;
	xl_undo_tt_slot_set_head_operation carrier;
	RfPageProofDetailV1 detail;
	/* Include both live candidates, nested block folding and parser scratch. */
	Size scratch = sizeof(prepared) + sizeof(record) + 3 * BLCKSZ;

	if (scratch > plan->memory_budget || plan->memory_used > plan->memory_budget - scratch)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	detail = side_plan_prepare_undo_block(plan, head->instance, segment, block, index, &prepared);
	if (detail != RF_PAGE_PROOF_DETAIL_OK)
		return detail;
	if (!cluster_undo_head_operation_from_decoded(head, &carrier)
		|| cluster_recovery_undo_record_read_typed(prepared.page.data, BLCKSZ, segment, block,
													   head->instance, head->first_undo_block, &record)
			   != CLUSTER_RECOVERY_UNDO_ENTRY
		|| !cluster_undo_head_operation_matches_control(&carrier, &record.header, record.payload,
														  record.header.payload_length))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	/* Cursor publication follows its mark in this same source thread.
	 * A later page in the plan cannot repair this exact prefix. This bound
	 * does not prove that the mark or its complete chain was retained. */
	if (!XLogRecPtrIsInvalid(record.rollback.last_effect_wal_lsn)
		&& record.rollback.last_effect_wal_lsn >= record.block_header.block_lsn)
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	*out = prepared;
	return RF_PAGE_PROOF_DETAIL_OK;
}

RfPageProofDetailV1
rf_side_online_plan_prepare_undo_head_block_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
											   const RfPageOnlineRecordIdentityV1 *identity,
											   RfSideUndoBlockImageV1 *out)
{
	const RfSideOnlineOperationV1 *op;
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
	if (op->undo.flags == CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG)
		return side_plan_prepare_operation_head_block(plan, index, &op->undo, segment, block, out);
	return side_plan_prepare_undo_block(plan, op->undo.instance, segment, block, index, out);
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
side_native_creation(const RfSideOnlinePlanV1 *plan, uint32 index,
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

bool
rf_side_online_plan_native_creation_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
									   ClusterSpaceStructureChange *change)
{
	uint32 typed;

	if (change != NULL)
		memset(change, 0, sizeof(*change));
	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || plan->failed
		|| plan->purpose != RF_SIDE_PLAN_RECOVERY || change == NULL
		|| index >= plan->operation_count)
		return false;
	if (!side_native_creation(plan, index, change, &typed)) {
		memset(change, 0, sizeof(*change));
		return false;
	}
	return true;
}

/* Native ABORT has no SPACE incarnation. Keep every pending-delete locator
 * tied to a unique earlier CREATE pair in this original source and xid.
 * This proves the input binding, not permission to delete any storage. */
static bool
side_native_abort_creation(const RfSideOnlinePlanV1 *plan, uint32 index, RelFileLocator locator,
						   uint32 *typed_index)
{
	const RfSideOnlineOperationV1 *op = &plan->operations[index];
	bool found = false;
	uint32 matched = UINT32_MAX;

	for (uint32 j = 0; j < plan->operation_count; j++) {
		const RfSideOnlineOperationV1 *create = &plan->operations[j];
		ClusterSpaceStructureChange change;
		xl_smgr_create native;
		uint32 typed;

		if (create->kind != RF_SIDE_ONLINE_OPERATION_NATIVE_STRUCTURE)
			continue;
		memcpy(&native, plan->owned_payload + create->owned_payload_offset, sizeof(native));
		if (!RelFileLocatorEquals(native.rlocator, locator))
			continue;
		if (found || j >= index || create->source_xid != op->source_xid
			|| create->identity.participant_index != op->identity.participant_index
			|| create->identity.record.end_rec_ptr > op->identity.record.read_rec_ptr
			|| !side_native_creation(plan, j, &change, &typed) || typed >= index
			|| plan->operations[typed].identity.record.end_rec_ptr
				   > op->identity.record.read_rec_ptr)
			return false;
		/* A completed raw xid cannot lend its CREATE to a later reuse. */
		for (uint32 k = j + 1; k < index; k++) {
			const RfSideOnlineOperationV1 *between = &plan->operations[k];

			if (between->identity.participant_index == op->identity.participant_index
				&& between->kind == RF_SIDE_ONLINE_OPERATION_XACT
				&& between->xact.xid == op->xact.xid)
				return false;
		}
		matched = typed;
		found = true;
	}
	if (found)
		*typed_index = matched;
	return found;
}

static bool
side_native_abort_deletes_covered(const RfSideOnlinePlanV1 *plan, uint32 index)
{
	const RfSideOnlineOperationV1 *op = &plan->operations[index];
	xl_xact_parsed_abort parsed;
	uint8 *copy;
	bool result = false;

	if (plan->purpose != RF_SIDE_PLAN_RECOVERY || !op->xact.cold_completion_effects
		|| op->source_xid != op->xact.xid || op->owned_payload_offset > plan->owned_payload_bytes
		|| op->owned_payload_length > plan->owned_payload_bytes - op->owned_payload_offset
		|| !rf_side_xact_cold_completion_payload_v1(
			&op->xact, plan->owned_payload + op->owned_payload_offset, op->owned_payload_length))
		return false;
	/* The bounded validator freed its aligned copy. Reuse the plan's single
	 * maximum-payload scratch reservation while reading native locators. */
	copy = side_alloc0(op->owned_payload_length);
	if (copy == NULL)
		return false;
	memcpy(copy, plan->owned_payload + op->owned_payload_offset, op->owned_payload_length);
	ParseAbortRecord(XLOG_XACT_ABORT | XLOG_XACT_HAS_INFO, (xl_xact_abort *)copy, &parsed);
	for (int r = 0; r < parsed.nrels; r++) {
		uint32 typed;

		/* Native pending-delete duplicates may share this same exact pair. */
		if (!side_native_abort_creation(plan, index, parsed.xlocators[r], &typed))
			goto done;
	}
	result = true;
done:
	side_free(copy);
	return result;
}

bool
rf_side_online_plan_abort_creation_v1(const RfSideOnlinePlanV1 *plan, uint32 index, uint32 relation,
									  uint32 *creation_index)
{
	const RfSideOnlineOperationV1 *op;
	xl_xact_parsed_abort parsed;
	uint8 *copy;
	bool ok;

	if (creation_index != NULL)
		*creation_index = UINT32_MAX;
	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || plan->failed
		|| plan->purpose != RF_SIDE_PLAN_RECOVERY || creation_index == NULL
		|| index >= plan->operation_count)
		return false;
	op = &plan->operations[index];
	if (op->kind != RF_SIDE_ONLINE_OPERATION_XACT || op->xact.kind != RF_SIDE_XACT_ABORT
		|| relation >= op->xact.relation_count || !op->xact.cold_completion_effects
		|| op->source_xid != op->xact.xid || op->owned_payload_offset > plan->owned_payload_bytes
		|| op->owned_payload_length > plan->owned_payload_bytes - op->owned_payload_offset
		|| !rf_side_xact_cold_completion_payload_v1(
			&op->xact, plan->owned_payload + op->owned_payload_offset, op->owned_payload_length))
		return false;
	copy = side_alloc0(op->owned_payload_length);
	if (copy == NULL)
		return false;
	memcpy(copy, plan->owned_payload + op->owned_payload_offset, op->owned_payload_length);
	ParseAbortRecord(XLOG_XACT_ABORT | XLOG_XACT_HAS_INFO, (xl_xact_abort *)copy, &parsed);
	ok = relation < parsed.nrels
		 && side_native_abort_creation(plan, index, parsed.xlocators[relation], creation_index);
	side_free(copy);
	return ok;
}

static bool
side_native_structures_covered(const RfSideOnlinePlanV1 *plan)
{
	for (uint32 i = 0; i < plan->operation_count; i++) {
		ClusterSpaceStructureChange change;
		uint32 typed;

		if (plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_NATIVE_STRUCTURE
			&& !side_native_creation(plan, i, &change, &typed))
			return false;
		if (plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_XACT
			&& plan->operations[i].xact.kind == RF_SIDE_XACT_ABORT
			&& plan->operations[i].xact.relation_count != 0
			&& !side_native_abort_deletes_covered(plan, i))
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
		if (!side_native_creation(plan, i, &change, &typed))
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

/* Native undo WAL carries a full page or two physical spans following the
 * block prefix. Only records actually present in this frame can witness a
 * savepoint mark. An inherited row outside a delta is not such a witness. */
typedef struct SideUndoWalRows {
	const uint8 *records;
	const uint8 *directory;
	uint32 records_begin, records_end, directory_begin, free_offset;
	uint16 first, end, slot_count;
	bool v1;
} SideUndoWalRows;

static bool
side_undo_wal_rows(const RfSideOnlinePlanV1 *plan, const RfSideOnlineOperationV1 *op,
				   SideUndoWalRows *rows)
{
	const ClusterUndoDecoded *d = &op->undo;
	const uint8 *bytes = plan->owned_payload + op->owned_payload_offset;
	UndoBlockHeader block;
	uint32 dir_end;

	memset(rows, 0, sizeof(*rows));
	/* Framing and span lengths have passed the native WAL decoder. */
	memcpy(&block, bytes, UNDO_BLOCK_HDR_PREFIX_LEN);
	rows->v1 = block.magic == PGRAC_UNDO_BLOCK_MAGIC && block.block_version == UNDO_BLOCK_VERSION_1;
	if (block.slot_count == 0)
		return true;
	if (!cluster_undo_record_slot_index_valid(block.slot_count, block.slot_count - 1)
		|| block.free_offset < sizeof(UndoBlockHeader)
		|| block.free_offset > BLCKSZ - block.slot_count * sizeof(UndoSlotDirEntry))
		return !rows->v1; /* No addressable directory in an opaque legacy image. */
	rows->slot_count = block.slot_count;
	rows->free_offset = block.free_offset;
	if (d->has_fpi) {
		rows->records = bytes;
		rows->records_end = BLCKSZ;
		rows->directory_begin = BLCKSZ - block.slot_count * sizeof(UndoSlotDirEntry);
		rows->directory = bytes + rows->directory_begin;
		rows->end = block.slot_count;
	} else {
		rows->records = bytes + UNDO_BLOCK_HDR_PREFIX_LEN;
		rows->records_begin = d->rec_off;
		rows->records_end = (uint32)d->rec_off + d->rec_len;
		rows->directory = rows->records + d->rec_len;
		rows->directory_begin = d->slot_off;
		dir_end = (uint32)d->slot_off + d->slot_len;
		if ((BLCKSZ - d->slot_off) % sizeof(UndoSlotDirEntry) != 0
			|| d->slot_off < BLCKSZ - block.slot_count * sizeof(UndoSlotDirEntry))
			return false;
		rows->first = (BLCKSZ - dir_end) / sizeof(UndoSlotDirEntry);
		rows->end = (BLCKSZ - d->slot_off) / sizeof(UndoSlotDirEntry);
	}
	return true;
}

/* A mark may span intervening directory entries. An untouched record
 * outside the record span is absent, even if its directory entry is carried. */
static bool
side_undo_wal_slot(const SideUndoWalRows *rows, uint16 row, UndoSlotDirEntry *slot)
{
	if (row < rows->first || row >= rows->end)
		return false;
	memcpy(slot, rows->directory + (UNDO_SLOT_DIR_OFFSET(row) - rows->directory_begin),
		   sizeof(*slot));
	return rows->records_begin == 0
		   || (slot->record_offset < rows->records_end
			   && (uint32)slot->record_offset + slot->record_length > rows->records_begin);
}

static const uint8 *
side_undo_wal_row(const SideUndoWalRows *rows, uint16 row, const UndoSlotDirEntry *slot,
				  UndoRecordHeader *header)
{
	const uint8 *record;

	if (!rows->v1 || !cluster_undo_record_slot_range_valid(rows->slot_count, row,
														   slot->record_offset, slot->record_length)
		|| slot->record_length < sizeof(*header) || slot->record_offset < rows->records_begin
		|| (uint32)slot->record_offset + slot->record_length > rows->records_end
		|| (uint32)slot->record_offset + slot->record_length > rows->free_offset)
		return NULL;
	record = rows->records + (slot->record_offset - rows->records_begin);

	memcpy(header, record, sizeof(*header));
	if (slot->record_type != header->record_type || slot->flags != header->flags
		|| header->payload_length != slot->record_length - sizeof(*header))
		return NULL;
	return record + sizeof(*header);
}

static bool
side_undo_marked_member(const RfSideOnlineOperationV1 *mark, const SideUndoWalRows *rows,
						UBA address, const UndoRecordHeader *control,
						const UndoOperationTrailer *owner, UBA *next)
{
	UndoOperationTrailer operation;
	UndoRecordHeader member;
	UndoSlotDirEntry slot;
	uint32 segment, block;
	uint16 tt, row;
	const uint8 *payload;

	if (!uba_decode_record(address, &segment, &block, &tt, &row)
		|| segment != mark->undo.segment_id || block != mark->undo.block_no
		|| (uint32)tt + 1 != control->tt_slot_id
		|| !side_undo_wal_slot(rows, row, &slot)
		|| (payload = side_undo_wal_row(rows, row, &slot, &member)) == NULL
		|| member.origin_node_id != control->origin_node_id
		|| member.tt_slot_segment_id != control->tt_slot_segment_id
		|| member.tt_slot_id != control->tt_slot_id || member.tt_wrap_plus1 != control->tt_wrap_plus1)
		return false;
	if (member.record_type == UNDO_RECORD_SAVEPOINT_ROLLBACK) {
		UndoSavepointRollbackPayload nested;

		if (!cluster_undo_record_decode_rollback_payload(&member, payload, member.payload_length,
														 &nested, &operation)
			|| nested.phase != UNDO_SAVEPOINT_ROLLBACK_COMPLETE
			|| nested.rollback_sequence != operation.operation_sequence
			|| cluster_undo_rollback_references_self(&nested, address))
			return false;
	} else {
		UndoItlHistoryTrailer history;
		uint16 body_length;

		if (!cluster_undo_record_decode_operation_payload(&member, payload, member.payload_length,
														  &body_length, &history, &operation)
			|| operation.effect_state != CLUSTER_SAVEPOINT_EFFECT_DISCARDED)
			return false;
	}
	if (operation.canonical_top_fxid != owner->canonical_top_fxid
		|| operation.canonical_segment_generation != owner->canonical_segment_generation
		|| operation.operation_sequence == owner->operation_sequence)
		return false;
	*next = member.prev_uba;
	return true;
}

/* Read the same physical control before the mark. A later after-image
 * cannot establish the predecessor, even if the current count looks right. */
static bool
side_undo_mark_predecessor(const RfSideOnlinePlanV1 *plan, uint32 mark_index,
						   const RfSideOnlineOperationV1 *cursor, uint16 row,
						   const UndoRecordHeader *control, const UndoOperationTrailer *owner,
						   const UndoSavepointRollbackPayload *body, UBA *start, uint64 *visited)
{
	for (uint32 i = mark_index; i > 0; i--) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i - 1];
		SideUndoWalRows rows;
		UndoSlotDirEntry slot;
		UndoRecordHeader header;
		UndoSavepointRollbackPayload old;
		UndoOperationTrailer operation;
		const uint8 *payload;

		if (op->identity.participant_index != cursor->identity.participant_index
			|| op->kind != RF_SIDE_ONLINE_OPERATION_UNDO
			|| op->undo.segment_id != cursor->undo.segment_id)
			continue;
		if (op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
			|| op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE)
			break;
		if ((op->undo.kind != CLUSTER_UNDO_KIND_BLOCK_WRITE
			 && op->undo.kind != CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI)
			|| op->undo.block_no != cursor->undo.block_no)
			continue;
		if (!side_undo_wal_rows(plan, op, &rows))
			return false;
		if (!side_undo_wal_slot(&rows, row, &slot))
			continue;
		payload = side_undo_wal_row(&rows, row, &slot, &header);
		if (payload == NULL
			|| !cluster_undo_record_decode_rollback_payload(&header, payload, header.payload_length,
														 &old, &operation)
			|| memcmp(&header, control, sizeof(header)) != 0
			|| memcmp(&operation, owner, sizeof(operation)) != 0
			|| old.rollback_sequence != body->rollback_sequence
			|| (old.phase != UNDO_SAVEPOINT_ROLLBACK_PENDING
				&& old.phase != UNDO_SAVEPOINT_ROLLBACK_MARKING)
			|| old.last_effect_wal_lsn >= body->last_effect_wal_lsn
			|| !cluster_undo_record_uba_equal(old.start_uba, body->start_uba)
			|| !cluster_undo_record_uba_equal(old.stop_uba, body->stop_uba))
			return false;
		*start = old.next_uba;
		*visited = old.visited_count;
		return true;
	}
	/* If the previous control is outside this source, accept only when
	 * the mark itself covers every visit from the immutable start. */
	*start = body->start_uba;
	*visited = 0;
	return true;
}

static bool
side_undo_segment_birth(const RfSideOnlineOperationV1 *op)
{
	return op->kind == RF_SIDE_ONLINE_OPERATION_UNDO
		   && (op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
			   || op->undo.kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE);
}

/* The last visited batch can be on neither the immutable start segment
 * nor the next segment. Take its physical identity from the original WAL. */
static bool
side_undo_mark_range_survives(const RfSideOnlinePlanV1 *plan, uint32 first_birth,
							  uint32 cursor_index, uint32 mark_segment,
							  const UndoSavepointRollbackPayload *body)
{
	const RfSideOnlineOperationV1 *cursor = &plan->operations[cursor_index];

	for (uint32 i = first_birth; i < cursor_index; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];
		uint32 segment;

		if (op->identity.participant_index != cursor->identity.participant_index
			|| !side_undo_segment_birth(op))
			continue;
		segment = op->undo.segment_id;
		if (segment == mark_segment || segment == cursor->undo.segment_id
			|| segment == uba_get_segment_id(body->start_uba)
			|| (!UBA_is_invalid(body->next_uba) && segment == uba_get_segment_id(body->next_uba))
			|| (!UBA_is_invalid(body->stop_uba) && segment == uba_get_segment_id(body->stop_uba)))
			return false;
	}
	return true;
}

static bool
side_undo_cursor_mark(const RfSideOnlinePlanV1 *plan, uint32 index, uint16 row,
					  const UndoRecordHeader *control, const UndoOperationTrailer *owner,
					  const UndoSavepointRollbackPayload *body)
{
	const RfSideOnlineOperationV1 *cursor = &plan->operations[index];
	uint32 participant = cursor->identity.participant_index;
	uint32 first_birth = index;
	XLogRecPtr cut = body->last_effect_wal_lsn;

	/* Pre-redo progress belongs to the original checkpoint/base owner.
	 * This check discharges no checkpoint, retention or terminal obligation. */
	if (cut <= plan->redo_starts[participant])
		return true;
	for (uint32 i = index; i > 0; i--) {
		const RfSideOnlineOperationV1 *mark = &plan->operations[i - 1];
		SideUndoWalRows rows;
		uint32 segment, block;
		uint16 tt, next_row;
		UBA next;
		uint64 visited;

		if (mark->identity.participant_index != participant)
			continue;
		if (mark->identity.record.end_rec_ptr > cut) {
			if (side_undo_segment_birth(mark))
				first_birth = i - 1;
			continue;
		}
		if (mark->identity.record.end_rec_ptr != cut || mark->kind != RF_SIDE_ONLINE_OPERATION_UNDO
			|| mark->undo.kind != CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI
			|| mark->undo.instance != cursor->undo.instance
			|| mark->source_xid != (TransactionId)owner->operation_fxid
			|| (TransactionIdIsValid(mark->source_top_xid)
				&& mark->source_top_xid != (TransactionId)owner->canonical_top_fxid)
			|| !side_undo_mark_range_survives(plan, first_birth, index, mark->undo.segment_id, body)
			|| !side_undo_wal_rows(plan, mark, &rows)
			|| !side_undo_mark_predecessor(plan, i - 1, cursor, row, control, owner,
										   body, &next, &visited)
			|| visited >= body->visited_count
			|| body->visited_count - visited > (uint64)(rows.end - rows.first))
			return false;
		for (; visited < body->visited_count; visited++) {
			if (cluster_undo_record_uba_equal(next, body->stop_uba)
				|| !side_undo_marked_member(mark, &rows, next, control, owner, &next))
				return false;
		}
		/* The live writer exhausts this physical block unless it reaches
		 * the exclusive stop. This also excludes cycles and short batches. */
		return cluster_undo_record_uba_equal(next, body->next_uba)
			   && (cluster_undo_record_uba_equal(next, body->stop_uba)
				   || (uba_decode_record(next, &segment, &block, &tt, &next_row)
					   && (segment != mark->undo.segment_id || block != mark->undo.block_no)));
	}
	return false;
}

static bool
side_undo_cursor_dependencies(const RfSideOnlinePlanV1 *plan, uint32 index)
{
	const RfSideOnlineOperationV1 *op = &plan->operations[index];
	SideUndoWalRows rows;

	if (!side_undo_wal_rows(plan, op, &rows))
		return false;
	for (uint16 row = rows.first; row < rows.end; row++) {
		UndoSlotDirEntry slot;
		UndoRecordHeader header;
		UndoSavepointRollbackPayload body;
		UndoOperationTrailer owner;
		const uint8 *payload;

		if (!side_undo_wal_slot(&rows, row, &slot)
			|| slot.record_type != UNDO_RECORD_SAVEPOINT_ROLLBACK)
			continue;
		payload = side_undo_wal_row(&rows, row, &slot, &header);

		if (payload == NULL
			|| !cluster_undo_record_decode_rollback_payload(&header, payload, header.payload_length,
															&body, &owner)
			|| body.rollback_sequence != owner.operation_sequence
			|| header.origin_node_id + 1 != op->undo.instance
			|| cluster_undo_rollback_references_self(&body, uba_encode(op->undo.segment_id,
													 op->undo.block_no, header.tt_slot_id - 1, row))
			|| !side_undo_cursor_mark(plan, index, row, &header, &owner, &body))
			return false;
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
	if (!side_native_structures_covered(plan))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	detail = side_space_sources_seal(plan);
	if (detail != RF_PAGE_PROOF_DETAIL_OK)
		return detail;
	if (plan->purpose == RF_SIDE_PLAN_RECOVERY) {
		for (i = 0; i < plan->operation_count; i++) {
			const RfSideOnlineOperationV1 *op = &plan->operations[i];
			uint32 p = op->identity.participant_index;

			/* An ordinary append's full image also restores existing cursors on the page. */
			if (!op->history_only && op->kind == RF_SIDE_ONLINE_OPERATION_UNDO
				&& (op->undo.kind == CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI
					|| (op->undo.kind == CLUSTER_UNDO_KIND_BLOCK_WRITE && op->undo.has_fpi))
				&& !plan->unproved_cursor[p] && !side_undo_cursor_dependencies(plan, i))
				plan->unproved_cursor[p] = true;
		}
	}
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
			if (op->xact.pi_read_only || op->xact.cold_completion_effects) {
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
			if (op->xact.cold_completion_effects)
				result.owners |= RF_SIDE_CONTRIBUTION_COMPLETION;
			if (op->xact.relation_count != 0)
				result.owners |= RF_SIDE_CONTRIBUTION_NATIVE_STRUCTURE;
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
rf_side_online_plan_space_abort_v1(const RfSideOnlinePlanV1 *plan, uint32 space_operation,
								   uint32 *abort_operation, uint32 *abort_relation)
{
	const RfSideOnlineOperationV1 *space;
	RfSideSpaceTerminalV1 terminal;
	uint32 selected = UINT32_MAX, ordinal = UINT32_MAX;

	if (plan == NULL || plan->magic != RF_SIDE_ONLINE_PLAN_MAGIC || !plan->sealed || plan->failed
		|| plan->purpose != RF_SIDE_PLAN_RECOVERY || space_operation >= plan->operation_count
		|| abort_operation == NULL || abort_relation == NULL || abort_operation == abort_relation)
		return false;
	space = &plan->operations[space_operation];
	if (space->kind != RF_SIDE_ONLINE_OPERATION_SPACE || space->history_only
		|| !rf_side_online_plan_space_terminal_v1(plan, &space->space_key, 1, &terminal)
		|| terminal.operation != space_operation)
		return false;
	if (space->route.normalized_info == XLOG_SMGR_SPACE_IDENTITY) {
		ClusterSpaceStructureChange change;

		if (!cluster_space_structure_wal_decode(plan->owned_payload + space->owned_payload_offset,
												space->owned_payload_length, &change)
			|| change.identity.action != CLUSTER_SPACE_WAL_CREATE)
			return false;
	} else if (space->route.normalized_info != XLOG_SMGR_SPACE_RESERVATION)
		return false;
	for (uint32 i = 0; i < plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];

		if (op->kind != RF_SIDE_ONLINE_OPERATION_XACT || op->xact.kind != RF_SIDE_XACT_ABORT)
			continue;
		for (uint32 r = 0; r < op->xact.relation_count; r++) {
			uint32 creation;

			/* Reuse the original complete payload, unique native CREATE pair,
			 * source/xid and raw-xid-reuse checks; never match naked locators. */
			if (!rf_side_online_plan_abort_creation_v1(plan, i, r, &creation))
				return false;
			if (!RelFileLocatorEquals(plan->operations[creation].space_key.locator,
									  space->space_key.locator))
				continue;
			if (creation > space_operation || i <= space_operation || op->history_only
				|| op->identity.participant_index != space->identity.participant_index
				|| space->identity.record.end_rec_ptr > op->identity.record.read_rec_ptr
				|| (selected != UINT32_MAX && selected != i))
				return false;
			/* Only the same original current CREATE/ADVANCE prefix may lend
			 * this final binding. Structural transitions need their own owner. */
			for (uint32 j = creation; j < i; j++) {
				const RfSideOnlineOperationV1 *prefix = &plan->operations[j];

				if (prefix->kind != RF_SIDE_ONLINE_OPERATION_SPACE
					|| !RelFileLocatorEquals(prefix->space_key.locator, space->space_key.locator))
					continue;
				if (prefix->history_only || j > space_operation
					|| prefix->identity.participant_index != op->identity.participant_index
					|| prefix->identity.record.end_rec_ptr > op->identity.record.read_rec_ptr
					|| (j != creation
						&& prefix->route.normalized_info != XLOG_SMGR_SPACE_RESERVATION))
					return false;
			}
			if (selected == UINT32_MAX) {
				selected = i;
				ordinal = r;
			}
		}
	}
	*abort_operation = selected;
	*abort_relation = ordinal;
	return true;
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
		if (ops->source_thread != 0
			&& plan->operations[i].identity.record.origin_thread != ops->source_thread)
			continue;
		/* Writer checkpoint coverage alone cannot discharge a target C0.
		 * Its authority/coverage consumer is required even for history. */
		if (plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_RECOVERY_TT_ABORT)
			return false;
		if (plan->operations[i].history_only)
			continue;
		if ((plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_XACT
			 && (ops->preflight_xact == NULL || ops->apply_xact == NULL))
			|| (plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_UNDO
				&& (ops->preflight_undo == NULL || ops->apply_undo == NULL))
			|| (plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_PROJECTION
				&& (ops->preflight_projection == NULL || ops->apply_projection == NULL))
			|| ((plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_SPACE
				 || plan->operations[i].kind == RF_SIDE_ONLINE_OPERATION_NATIVE_STRUCTURE)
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

	/* Structural readers may inspect a sealed source, but it cannot be
	 * applied while an in-window cursor dependency is unproved. */
	for (i = 0; i < plan->participant_count; i++)
		if (plan->unproved_cursor[i]
			&& (ops->source_thread == 0 || ops->source_thread == plan->physical_cuts[i].failed_thread))
			return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;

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
		else if (operation.kind == RF_SIDE_ONLINE_OPERATION_SPACE
				 || operation.kind == RF_SIDE_ONLINE_OPERATION_NATIVE_STRUCTURE)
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
	if (ops->prepare_apply != NULL && !ops->prepare_apply(ops->arg))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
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
		else if (operation.kind == RF_SIDE_ONLINE_OPERATION_SPACE
				 || operation.kind == RF_SIDE_ONLINE_OPERATION_NATIVE_STRUCTURE)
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
	/* External structural effects require the original merged replay and
	 * its joint receipt gate; a whole-SIDE apply cannot retire this source. */
	if (plan->native_relmaps != NULL || plan->native_relmap_creates != NULL)
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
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

RfPageProofDetailV1
rf_side_online_plan_apply_record_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
									const RfPageOnlineRecordIdentityV1 *identity,
									const RfSideOnlineApplyOpsV1 *ops)
{
	RfSideOnlineOperationV1 operation;
	RfPageProofDetailV1 detail;

	if (!side_plan_apply_ops_valid(plan, ops) || plan->failed || identity == NULL
		|| !rf_side_online_plan_operation_v1(plan, index, &operation) || ops->source_thread == 0
		|| operation.history_only || operation.identity.record.origin_thread != ops->source_thread
		|| identity->participant_index != operation.identity.participant_index
		|| identity->reserved_zero != 0
		|| memcmp(&identity->record, &operation.identity.record, sizeof(identity->record)) != 0)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	/* XACT and UNDO require their record callbacks, never the whole-source
	 * consumers. Legacy terminal carriers and SPACE remain separate. */
	if (operation.kind != RF_SIDE_ONLINE_OPERATION_NATIVE_CONTROL
		&& operation.kind != RF_SIDE_ONLINE_OPERATION_PROJECTION
		&& !(operation.kind == RF_SIDE_ONLINE_OPERATION_XACT
			 && (operation.xact.kind == RF_SIDE_XACT_COMMIT
				 || operation.xact.kind == RF_SIDE_XACT_ABORT)
			 && ops->apply_xact_record != NULL)
		&& !(operation.kind == RF_SIDE_ONLINE_OPERATION_UNDO
			 && (operation.undo.kind == CLUSTER_UNDO_KIND_BLOCK_WRITE
				 || operation.undo.kind == CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI
				 || operation.undo.kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
				 || operation.undo.kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE
				 || operation.undo.kind == CLUSTER_UNDO_KIND_SEGMENT_RECYCLE
				 || operation.undo.kind == CLUSTER_UNDO_KIND_TT_BIND
				 || operation.undo.kind == CLUSTER_UNDO_KIND_TT_SET_HEAD
				 || operation.undo.kind == CLUSTER_UNDO_KIND_TT_CTRC_RELEASE
				 || (operation.undo.kind == CLUSTER_UNDO_KIND_TT_ABORT
					 && operation.undo.format_version == CLUSTER_UNDO_TT_ABORT_EXACT_VERSION))
			 && ops->apply_undo_record != NULL))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	if (!ops->begin_protected_set(ops->arg))
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	PG_TRY();
	{
		/* Do not turn record selection into permission to skip an unsupported
		 * later effect in this source. All original preflights still precede
		 * the first mutation and the original source durability barrier. */
		detail = side_plan_preflight_active(plan, ops);
		if (detail == RF_PAGE_PROOF_DETAIL_OK && ops->prepare_apply != NULL
			&& !ops->prepare_apply(ops->arg))
			detail = RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		if (detail == RF_PAGE_PROOF_DETAIL_OK) {
			bool applied = operation.kind == RF_SIDE_ONLINE_OPERATION_XACT
							   ? ops->apply_xact_record(ops->arg, index, &operation)
						   : operation.kind == RF_SIDE_ONLINE_OPERATION_UNDO
							   ? ops->apply_undo_record(ops->arg, index, &operation)
						   : operation.kind == RF_SIDE_ONLINE_OPERATION_NATIVE_CONTROL
							   ? ops->apply_control(ops->arg, &operation)
							   : ops->apply_projection(ops->arg, &operation);
			if (!applied)
				detail = RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		}
	}
	PG_FINALLY();
	{
		/* Only the enclosing ordered replay can close the complete source. */
		ops->end_protected_set(ops->arg, false);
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
	if (plan->sources != NULL)
		side_free(plan->sources);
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
	while (plan->native_terminals != NULL) {
		SideNativeTerminalWitness *witness = plan->native_terminals;
		plan->native_terminals = witness->next;
		side_free(witness);
	}
	while (plan->native_clog != NULL) {
		SideNativeClogWitness *witness = plan->native_clog;
		plan->native_clog = witness->next;
		side_free(witness);
	}
	while (plan->native_relmaps != NULL) {
		SideNativeRelmapWitness *witness = plan->native_relmaps;
		plan->native_relmaps = witness->next;
		side_free(witness);
	}
	while (plan->native_relmap_creates != NULL) {
		SideNativeRelmapCreateWitness *witness = plan->native_relmap_creates;
		plan->native_relmap_creates = witness->next;
		side_free(witness);
	}
	memset(plan, 0, sizeof(*plan));
	side_free(plan);
	*plan_address = NULL;
}

#endif

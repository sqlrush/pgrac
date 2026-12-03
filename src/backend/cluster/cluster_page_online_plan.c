/*-------------------------------------------------------------------------
 *
 * cluster_page_online_plan.c
 *    STOP-06 immutable online PAGE plan assembled before IR.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/nbtree.h"
#include "catalog/pg_control.h"
#include "common/cryptohash.h"
#include "common/hashfn.h"
#include "cluster/cluster_page_online_plan.h"
#include "cluster/cluster_page_wal.h"
#include "storage/bufpage.h"
#include "storage/checksum.h"

#ifdef USE_CLUSTER_UNIT
#define online_alloc0(size_) calloc(1, (size_))
#define online_realloc(pointer_, size_) realloc((pointer_), (size_))
#define online_free(pointer_) free((pointer_))
#else
#define online_alloc0(size_) palloc0(size_)
#define online_realloc(pointer_, size_)                                                            \
	((pointer_) == NULL ? palloc0(size_) : repalloc((pointer_), (size_)))
#define online_free(pointer_) pfree(pointer_)
#endif

#define RF_PAGE_ONLINE_PLAN_MAGIC UINT32_C(0x52504f50)

typedef struct RfPageOnlineTargetV1 {
	RfPageOnlineTargetViewV1 view;
	RfPagePinnedSourceV1 source;
	RfContributorVectorV1 contributors;
	RfPageStableGraphRequestV1 graph;
	RfContributorStreamCutV1 *cuts;
	RfPageStableEdgeInputV1 *edges;
	uint32 edge_count;
	uint32 edge_capacity;
	bool xlog_fpi_omitted_hole;
	PGAlignedBlock canonical;
} RfPageOnlineTargetV1;

typedef struct RfPageQueuedComponentV1 {
	struct RfPageQueuedComponentV1 *hash_next;
	const DecodedBkpBlock *block;
	RfDetachedComponentPlanV1 component;
} RfPageQueuedComponentV1;

/* Own only the used components, version entries, blocks and payloads. A
 * full reader, detached plan and decoder error buffer are needed at replay
 * time for just one record, not for the entire retained WAL interval. */
typedef struct RfPageQueuedRecordV1 {
	struct RfPageQueuedRecordV1 *participant_next;
	Size allocated_bytes;
	RfPageOnlineRecordIdentityV1 identity;
	RfOpcodeRouteV1 route;
	uint64 result_token;
	uint32 component_count;
	int max_block_id;
	char *decoded_prefix;
	Size decoded_prefix_bytes;
	DecodedBkpBlock *blocks;
	char *main_data;
	RfPageQueuedComponentV1 components[FLEXIBLE_ARRAY_MEMBER];
} RfPageQueuedRecordV1;

typedef struct RfPageParticipantQueueV1 {
	RfPageQueuedRecordV1 *head;
	RfPageQueuedRecordV1 *tail;
	XLogRecPtr arrival_last_end;
	bool arrival_seen;
} RfPageParticipantQueueV1;

typedef struct RfPageQueuedIndexV1 {
	RfPageQueuedComponentV1 **buckets;
	uint32 mask;
} RfPageQueuedIndexV1;

struct RfPageOnlinePlanV1 {
	uint32 magic;
	bool sealed;
	uint8 reserved_zero[3];
	uint64 system_identifier;
	uint8 storage_uuid[16];
	uint32 participant_count;
	uint32 target_count;
	uint32 target_capacity;
	RfPageOnlineTargetV1 **target_index;
	Size memory_budget;
	Size memory_used;
	uint64 retention_binding_cookie;
	RfContributorStreamCutV1 *physical_cuts;
	XLogRecPtr *redo_starts;
	ClusterWalSourceRef *sources;
	XLogRecPtr *last_record_end;
	bool *participant_seen;
	RfPageOnlineTargetV1 **targets;
	RfPageParticipantQueueV1 *participants;
	uint32 queued_count;
	uint32 queued_page_components;
	bool queued_feed_started;
	bool queued_history;
	bool queue_failed;
	bool ordered_feed_started;
};

typedef struct RfPageOnlinePendingV1 {
	RfPageOnlineTargetV1 *target;
	bool new_target;
	RfPageStableEdgeInputV1 edge;
	PGAlignedBlock canonical;
} RfPageOnlinePendingV1;

static bool
bytes_nonzero(const uint8 *bytes, Size size)
{
	uint8 value = 0;
	Size i;

	for (i = 0; i < size; i++)
		value |= bytes[i];
	return value != 0;
}

/* The XLOG rmgr carries several physical formats. Keep the WAL writer's
 * exact omitted interval on this terminal image, never across a later edge. */
static bool
xlog_fpi_omitted_hole(const RfPageReplayRecordIdentityV1 *record, const DecodedBkpBlock *block,
					  const PageHeaderData *h)
{
	uint8 op = record->info & ~XLR_INFO_MASK;

	return record->rmid == RM_XLOG_ID && (op == XLOG_FPI || op == XLOG_FPI_FOR_HINT) &&
		block->forknum == MAIN_FORKNUM && block->has_image && block->apply_image &&
		(block->bimg_info & BKPIMAGE_HAS_HOLE) != 0 && block->hole_length > 0 &&
		block->hole_offset == h->pd_lower && block->hole_length == h->pd_upper - h->pd_lower;
}

static int
identity_compare(const RfPageIdentityV1 *left, const RfPageIdentityV1 *right)
{
	int cmp;

#define CMP_FIELD(field_)                                                                          \
	do {                                                                                           \
		if (left->field_ < right->field_)                                                          \
			return -1;                                                                             \
		if (left->field_ > right->field_)                                                          \
			return 1;                                                                              \
	} while (0)
	CMP_FIELD(system_identifier);
	cmp = memcmp(left->storage_uuid, right->storage_uuid, 16);
	if (cmp != 0)
		return cmp;
	CMP_FIELD(locator.spcOid);
	CMP_FIELD(locator.dbOid);
	CMP_FIELD(locator.relNumber);
	CMP_FIELD(forknum);
	CMP_FIELD(blockno);
	return 0;
#undef CMP_FIELD
}

static int
target_pointer_compare(const void *left, const void *right)
{
	const RfPageOnlineTargetV1 *const *left_target = (const RfPageOnlineTargetV1 *const *)left;
	const RfPageOnlineTargetV1 *const *right_target = (const RfPageOnlineTargetV1 *const *)right;

	return identity_compare(&(*left_target)->view.page_identity,
							&(*right_target)->view.page_identity);
}

static bool
plan_reserve(RfPageOnlinePlanV1 *plan, Size additional)
{
	if (additional > plan->memory_budget || plan->memory_used > plan->memory_budget - additional)
		return false;
	plan->memory_used += additional;
	return true;
}

static RfPageOnlineTargetV1 *
target_create(RfPageOnlinePlanV1 *plan, const RfPageIdentityV1 *identity)
{
	RfPageOnlineTargetV1 *target;
	Size bytes = sizeof(*target) + (Size)plan->participant_count * sizeof(*target->cuts);
	uint32 i;

	if (!plan_reserve(plan, bytes))
		return NULL;
	target = (RfPageOnlineTargetV1 *)online_alloc0(sizeof(*target));
	if (target == NULL)
		return NULL;
	target->cuts = (RfContributorStreamCutV1 *)online_alloc0((Size)plan->participant_count
															 * sizeof(*target->cuts));
	if (target->cuts == NULL) {
		online_free(target);
		return NULL;
	}
	target->view.page_identity = *identity;
	target->view.history_only = true;
	for (i = 0; i < plan->participant_count; i++) {
		target->cuts[i] = plan->physical_cuts[i];
		target->cuts[i].flags = RF_CONTRIBUTOR_CUT_COMPLETE | RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY;
		target->cuts[i].scan_end_exclusive = target->cuts[i].scan_begin_inclusive;
		target->cuts[i].contributor_count = 0;
		target->cuts[i].component_count = 0;
	}
	return target;
}

static void
target_destroy(RfPageOnlineTargetV1 *target)
{
	if (target == NULL)
		return;
	if (target->edges != NULL)
		online_free(target->edges);
	if (target->cuts != NULL)
		online_free(target->cuts);
	online_free(target);
}

static uint32
page_target_hash(RelFileLocator locator, ForkNumber forknum, BlockNumber blockno)
{
	uint32 hash = hash_combine(locator.spcOid, locator.dbOid);

	hash = hash_combine(hash, locator.relNumber);
	return murmurhash32(hash_combine(hash_combine(hash, forknum), blockno));
}

/* The index has two slots per target at capacity and contains only identities
 * from this plan. Probing still checks the complete identity. */
static RfPageOnlineTargetV1 **
target_slot(RfPageOnlineTargetV1 **table, uint32 capacity, const RfPageIdentityV1 *id)
{
	uint32 mask = 2 * capacity - 1;
	uint32 pos = page_target_hash(id->locator, id->forknum, id->blockno) & mask;

	while (table[pos] != NULL && !rf_page_identity_equal_v1(&table[pos]->view.page_identity, id))
		pos = (pos + 1) & mask;
	return &table[pos];
}

static RfPageOnlineTargetV1 *
find_target(const RfPageOnlinePlanV1 *plan, const RfPageIdentityV1 *id)
{
	if (!plan->target_capacity)
		return NULL;
	return *target_slot(plan->target_index, plan->target_capacity, id);
}

static bool
ensure_target_capacity(RfPageOnlinePlanV1 *plan, uint32 additional)
{
	uint32 required;
	uint32 capacity;
	Size array_delta;
	Size index_bytes;
	RfPageOnlineTargetV1 **index;
	RfPageOnlineTargetV1 **targets;

	if (additional > RF_PAGE_ONLINE_MAX_TARGETS - plan->target_count)
		return false;
	required = plan->target_count + additional;
	if (required <= plan->target_capacity)
		return true;
	capacity = Max(8U, plan->target_capacity);
	while (capacity < required)
		capacity *= 2;
	array_delta = (Size)(capacity - plan->target_capacity) * sizeof(*targets);
	index_bytes = (Size)2 * capacity * sizeof(*index);
	if (!plan_reserve(plan, array_delta + index_bytes))
		return false;
	index = online_alloc0(index_bytes);
	targets = index == NULL ? NULL : online_realloc(plan->targets, (Size)capacity * sizeof(*targets));
	if (targets == NULL) {
		if (index != NULL)
			online_free(index);
		plan->memory_used -= array_delta + index_bytes;
		return false;
	}
	for (uint32 i = 0; i < plan->target_count; i++)
		*target_slot(index, capacity, &targets[i]->view.page_identity) = targets[i];
	if (plan->target_index != NULL) {
		online_free(plan->target_index);
		plan->memory_used -= (Size)2 * plan->target_capacity * sizeof(*index);
	}
	plan->target_index = index;
	plan->targets = targets;
	plan->target_capacity = capacity;
	return true;
}

static bool
ensure_edge_capacity(RfPageOnlinePlanV1 *plan, RfPageOnlineTargetV1 *target, uint32 additional)
{
	uint32 required = target->edge_count + additional;
	uint32 capacity;
	Size delta;
	void *new_edges;

	if (required <= target->edge_capacity)
		return true;
	capacity = target->edge_capacity == 0 ? 4 : target->edge_capacity;
	while (capacity < required) {
		if (capacity > RF_PAGE_STABLE_MAX_EDGES / 2) {
			capacity = RF_PAGE_STABLE_MAX_EDGES;
			break;
		}
		capacity *= 2;
	}
	if (capacity < required)
		return false;
	delta = (Size)(capacity - target->edge_capacity) * sizeof(*target->edges);
	if (!plan_reserve(plan, delta))
		return false;
	new_edges = online_realloc(target->edges, (Size)capacity * sizeof(*target->edges));
	if (new_edges == NULL)
		return false;
	target->edges = (RfPageStableEdgeInputV1 *)new_edges;
	memset(target->edges + target->edge_capacity, 0, delta);
	target->edge_capacity = capacity;
	return true;
}

static bool
page_sha256(const char page[BLCKSZ], uint8 digest[32])
{
	pg_cryptohash_ctx *context;
	bool ok;

	context = pg_cryptohash_create(PG_SHA256);
	if (context == NULL)
		return false;
	ok = pg_cryptohash_init(context) >= 0
		 && pg_cryptohash_update(context, (const uint8 *)page, BLCKSZ) >= 0
		 && pg_cryptohash_final(context, digest, 32) >= 0;
	pg_cryptohash_free(context);
	return ok;
}

static bool
anchor_flags(uint16 flags)
{
	return (flags & RF_PAGE_EDGE_FULL_COVERAGE) != 0
		   && (flags & (RF_PAGE_EDGE_FULL_IMAGE_APPLY | RF_PAGE_EDGE_WILL_INIT)) != 0;
}

static RfPageProofDetailV1
record_identity_validate(RfPageOnlinePlanV1 *plan, const RfDetachedRecordPlanV1 *record_plan,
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
		|| record->origin_thread > PGRAC_PAGE_LSN_ORIGIN_MAX + 1 || record->timeline_id == 0
		|| record->read_rec_ptr == InvalidXLogRecPtr || record->end_rec_ptr == InvalidXLogRecPtr
		|| record->read_rec_ptr >= record->end_rec_ptr
		|| reader->system_identifier != record->system_identifier
		|| reader->ReadRecPtr != record->read_rec_ptr || reader->EndRecPtr != record->end_rec_ptr
		|| decoded->lsn != record->read_rec_ptr || decoded->next_lsn != record->end_rec_ptr
		|| (uint32)decoded->header.xl_crc != record->record_crc
		|| decoded->header.xl_rmid != record->rmid || decoded->header.xl_info != record->info)
		return RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
	cut = &plan->physical_cuts[identity->participant_index];
	if (record->origin_thread != cut->failed_thread || record->timeline_id != cut->timeline_id)
		return RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
	if ((cut->flags & RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY) != 0
		|| record->read_rec_ptr < cut->scan_begin_inclusive
		|| record->end_rec_ptr > cut->scan_end_exclusive
		|| (record->read_rec_ptr < plan->redo_starts[identity->participant_index]
			&& record->end_rec_ptr > plan->redo_starts[identity->participant_index])
		|| (plan->participant_seen[identity->participant_index]
			&& record->read_rec_ptr < plan->last_record_end[identity->participant_index]))
		return RF_PAGE_PROOF_DETAIL_SOURCE_GAP;
	return RF_PAGE_PROOF_DETAIL_OK;
}

bool
rf_page_online_plan_bind_sources_v1(RfPageOnlinePlanV1 *plan, const ClusterWalSourceRef *sources,
									uint32 participant_count)
{
	Size bytes;
	ClusterWalSourceRef *bound;

	if (plan == NULL || plan->magic != RF_PAGE_ONLINE_PLAN_MAGIC || plan->sealed
		|| plan->queue_failed || plan->sources != NULL || sources == NULL
		|| participant_count != plan->participant_count || participant_count == 0
		|| participant_count > RF_PAGE_STABLE_MAX_PARTICIPANTS || plan->queued_feed_started
		|| plan->queued_count != 0 || plan->ordered_feed_started || plan->target_count != 0)
		return false;
	for (uint32 i = 0; i < participant_count; i++) {
		const ClusterWalThreadClaimRefV2 *claim = &sources[i].claim;
		const ClusterControlRootIdentity *id = &claim->identity;
		const RfContributorStreamCutV1 *cut = &plan->physical_cuts[i];

		if (plan->participant_seen[i] || id->system_identifier != plan->system_identifier
			|| memcmp(id->storage_uuid, plan->storage_uuid, 16) != 0
			|| id->origin_thread_id != cut->failed_thread
			|| cut->origin_owner_incarnation != id->origin_owner_incarnation
			|| id->origin_thread_id > PGRAC_PAGE_LSN_ORIGIN_MAX + 1
			|| id->origin_node_id != (int32)id->origin_thread_id - 1 || id->reserved42 != 0
			|| id->reserved60 != 0 || id->thread_claim_created_at <= 0
			|| id->origin_owner_incarnation == 0 || id->root_lineage_seq == 0
			|| !bytes_nonzero(id->authority_uuid, 16) || claim->database_incarnation == 0
			|| claim->database_incarnation != sources[0].claim.database_incarnation
			|| claim->max_config_generation == 0 || !bytes_nonzero(claim->claim_sha256, 32)
			|| sources[i].timeline != cut->timeline_id)
			return false;
	}
	bytes = (Size)participant_count * sizeof(*bound);
	if (bytes > plan->memory_budget || plan->memory_used > plan->memory_budget - bytes)
		return false;
	bound = (ClusterWalSourceRef *)online_alloc0(bytes);
	if (bound == NULL)
		return false;
	memcpy(bound, sources, bytes);
	plan->sources = bound;
	plan->memory_used += bytes;
	return true;
}

bool
rf_page_online_plan_source_v1(const RfPageOnlinePlanV1 *plan, uint32 participant_index,
							  ClusterWalSourceRef *out)
{
	if (plan == NULL || plan->magic != RF_PAGE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| plan->sources == NULL || participant_index >= plan->participant_count || out == NULL)
		return false;
	*out = plan->sources[participant_index];
	return true;
}

RfPageProofDetailV1
rf_page_online_plan_create_v1(const RfPageOnlinePlanRequestV1 *request,
							  RfPageOnlinePlanV1 **out_plan)
{
	RfPageOnlinePlanV1 *plan;
	Size budget;
	Size arrays_size;
	uint32 i;

	if (out_plan == NULL)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	*out_plan = NULL;
	if (request == NULL || request->system_identifier == 0
		|| !bytes_nonzero(request->storage_uuid, 16) || request->physical_cuts == NULL
		|| request->participant_count == 0
		|| request->participant_count > RF_PAGE_STABLE_MAX_PARTICIPANTS
		|| request->retention_binding_cookie == 0)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	budget = request->memory_budget == 0 ? RF_PAGE_ONLINE_PLAN_MAX_BYTES : request->memory_budget;
	if (budget > RF_PAGE_ONLINE_PLAN_MAX_BYTES || budget < sizeof(*plan))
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
					 + sizeof(*plan->participant_seen) + sizeof(*plan->participants));
	arrays_size += (Size)request->participant_count * sizeof(*plan->redo_starts);
	if (sizeof(*plan) > budget - Min(budget, arrays_size))
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	plan = (RfPageOnlinePlanV1 *)online_alloc0(sizeof(*plan));
	if (plan == NULL)
		return RF_PAGE_PROOF_DETAIL_OOM;
	plan->memory_budget = budget;
	plan->memory_used = sizeof(*plan);
	if (!plan_reserve(plan, arrays_size)) {
		online_free(plan);
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	}
	plan->participants = (RfPageParticipantQueueV1 *)online_alloc0(
		(Size)request->participant_count * sizeof(*plan->participants));
	plan->physical_cuts = (RfContributorStreamCutV1 *)online_alloc0((Size)request->participant_count
																	* sizeof(*plan->physical_cuts));
	plan->last_record_end = (XLogRecPtr *)online_alloc0((Size)request->participant_count
														* sizeof(*plan->last_record_end));
	plan->redo_starts = (XLogRecPtr *)online_alloc0((Size)request->participant_count
													* sizeof(*plan->redo_starts));
	plan->participant_seen
		= (bool *)online_alloc0((Size)request->participant_count * sizeof(*plan->participant_seen));
	if (plan->physical_cuts == NULL || plan->last_record_end == NULL
		|| plan->participant_seen == NULL || plan->redo_starts == NULL || plan->participants == NULL) {
		rf_page_online_plan_destroy_v1(&plan);
		return RF_PAGE_PROOF_DETAIL_OOM;
	}
	memcpy(plan->physical_cuts, request->physical_cuts,
		   (Size)request->participant_count * sizeof(*plan->physical_cuts));
	for (i = 0; i < request->participant_count; i++)
		plan->redo_starts[i] = request->redo_starts != NULL
								   ? request->redo_starts[i]
								   : request->physical_cuts[i].scan_begin_inclusive;
	plan->magic = RF_PAGE_ONLINE_PLAN_MAGIC;
	plan->system_identifier = request->system_identifier;
	memcpy(plan->storage_uuid, request->storage_uuid, 16);
	plan->participant_count = request->participant_count;
	plan->retention_binding_cookie = request->retention_binding_cookie;
	*out_plan = plan;
	return RF_PAGE_PROOF_DETAIL_OK;
}

static RfPageProofDetailV1
apply_ordered_record(RfPageOnlinePlanV1 *plan, const RfDetachedRecordPlanV1 *record_plan,
					 const RfPageOnlineRecordIdentityV1 *identity)
{
	RfPageOnlinePendingV1 *pending;
	uint32 page_count = 0;
	uint32 new_target_count = 0;
	uint32 i;
	RfPageProofDetailV1 detail;

	if (plan == NULL || plan->magic != RF_PAGE_ONLINE_PLAN_MAGIC || plan->sealed)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	detail = record_identity_validate(plan, record_plan, identity);
	if (detail != RF_PAGE_PROOF_DETAIL_OK)
		return detail;
	if (record_plan->component_count > RF_PAGE_STABLE_MAX_COMPONENTS)
		return RF_PAGE_PROOF_DETAIL_COMPONENT_INCOMPLETE;
	for (i = 0; i < record_plan->component_count; i++)
		if (record_plan->components[i].owner == RF_DETACHED_COMPONENT_PAGE_CODEC)
			page_count++;
	if (page_count == 0) {
		plan->participant_seen[identity->participant_index] = true;
		plan->last_record_end[identity->participant_index] = identity->record.end_rec_ptr;
		return RF_PAGE_PROOF_DETAIL_OK;
	}
	if (plan->memory_used
		> plan->memory_budget - Min(plan->memory_budget, (Size)page_count * sizeof(*pending)))
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	pending = (RfPageOnlinePendingV1 *)online_alloc0((Size)page_count * sizeof(*pending));
	if (pending == NULL)
		return RF_PAGE_PROOF_DETAIL_OOM;
	page_count = 0;
	for (i = 0; i < record_plan->component_count; i++) {
		const RfDetachedComponentPlanV1 *component = &record_plan->components[i];
		const DecodedBkpBlock *block;
		RfPageOnlinePendingV1 *item;
		RfPageIdentityV1 page_identity;
		const char *old_page;
		uint32 j;

		if (component->owner != RF_DETACHED_COMPONENT_PAGE_CODEC)
			continue;
		if (component->block_id > record_plan->source_record->record->max_block_id) {
			detail = RF_PAGE_PROOF_DETAIL_COMPONENT_INCOMPLETE;
			goto fail;
		}
		block = &record_plan->source_record->record->blocks[component->block_id];
		memset(&page_identity, 0, sizeof(page_identity));
		page_identity.system_identifier = plan->system_identifier;
		memcpy(page_identity.storage_uuid, plan->storage_uuid, 16);
		page_identity.locator = block->rlocator;
		page_identity.forknum = (uint32)block->forknum;
		page_identity.blockno = block->blkno;
		if (!rf_page_identity_valid_v1(&page_identity)) {
			detail = RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
			goto fail;
		}
		for (j = 0; j < page_count; j++)
			if (rf_page_identity_equal_v1(&pending[j].edge.page_identity, &page_identity)) {
				detail = RF_PAGE_PROOF_DETAIL_COMPONENT_INCOMPLETE;
				goto fail;
			}
		item = &pending[page_count++];
		item->target = find_target(plan, &page_identity);
		if (item->target == NULL) {
			if (!anchor_flags(component->edge_flags)) {
				detail = RF_PAGE_PROOF_DETAIL_ANCHOR_MISSING;
				goto fail;
			}
			item->target = target_create(plan, &page_identity);
			if (item->target == NULL) {
				detail = RF_PAGE_PROOF_DETAIL_CAPACITY;
				goto fail;
			}
			item->new_target = true;
			new_target_count++;
			old_page = item->target->canonical.data;
		} else {
			if (component->before_kind != RF_PAGE_STATE_PRESENT
				|| !rf_page_version_equal_v1(&item->target->view.expected_result,
											 &component->before)) {
				detail = RF_PAGE_PROOF_DETAIL_EDGE_GAP;
				goto fail;
			}
			old_page = item->target->canonical.data;
		}
		/* A closed contribution chain can never revisit a version. An
		 * image does not make such an alias safe for later DATA receipts. */
		if (rf_page_version_equal_v1(&component->before, &component->result)
			|| (!item->new_target
				&& rf_page_version_equal_v1(&item->target->view.expected_before,
											&component->result))) {
			detail = RF_PAGE_PROOF_DETAIL_EDGE_CYCLE;
			goto fail;
		}
		/* The closed queue indexes and checks every result once before replay.
		 * Ordered feed has no such closed input. */
		for (j = 0; !plan->queued_feed_started && j < item->target->edge_count; j++) {
			const RfPageStableEdgeInputV1 *previous = &item->target->edges[j];

			if (previous->result_token == component->result.mutation_token
				&& memcmp(previous->edge.result_incarnation, component->result.segment_incarnation,
						  16)
					   == 0) {
				detail = RF_PAGE_PROOF_DETAIL_EDGE_CYCLE;
				goto fail;
			}
		}
		detail = rf_page_detached_apply_v1(record_plan, i, old_page, item->canonical.data);
		if (detail != RF_PAGE_PROOF_DETAIL_OK)
			goto fail;
		if (!cluster_page_wal_image_layout_valid_v1(item->canonical.data)
			|| ((PageHeader)item->canonical.data)->pd_block_scn
				   != component->result.mutation_token) {
			detail = RF_PAGE_PROOF_DETAIL_IMAGE_INTEGRITY_FAILED;
			goto fail;
		}
		/* Detached PG redo may run in a merged window and stamp the local
		 * process's coordinate. Canonical bytes retain their exact source. */
		PageSetLSNPreserveOrigin(item->canonical.data, identity->record.end_rec_ptr);
		if (!PageSetLSNOrigin(item->canonical.data, identity->record.origin_thread - 1)) {
			detail = RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
			goto fail;
		}
		item->edge.page_identity = page_identity;
		item->edge.edge.block_id = component->block_id;
		item->edge.edge.page_class = component->page_class;
		item->edge.edge.before_kind = component->before_kind;
		item->edge.edge.result_kind = component->result_kind;
		item->edge.edge.edge_flags = component->edge_flags;
		item->edge.edge.component_ordinal = component->component_ordinal;
		item->edge.edge.before = component->before;
		memcpy(item->edge.edge.result_incarnation, component->result.segment_incarnation, 16);
		item->edge.result_token = component->result.mutation_token;
		item->edge.record_identity = identity->record;
		item->edge.participant_index = identity->participant_index;
		item->edge.component_count = (uint16)record_plan->component_count;
		item->edge.record_complete = true;
		item->edge.opcode_supported = true;
		item->edge.side_complete = true;
		item->edge.image_integrity_ok = true;
		if (anchor_flags(component->edge_flags)
			&& !page_sha256(item->canonical.data, item->edge.anchor_digest)) {
			detail = RF_PAGE_PROOF_DETAIL_INTERNAL;
			goto fail;
		}
	}
	if (!ensure_target_capacity(plan, new_target_count)) {
		detail = RF_PAGE_PROOF_DETAIL_CAPACITY;
		goto fail;
	}
	for (i = 0; i < page_count; i++)
		if (!ensure_edge_capacity(plan, pending[i].target, 1)) {
			detail = RF_PAGE_PROOF_DETAIL_CAPACITY;
			goto fail;
		}
	for (i = 0; i < page_count; i++) {
		RfPageOnlinePendingV1 *item = &pending[i];
		RfPageOnlineTargetV1 *target = item->target;
		RfContributorStreamCutV1 *cut = &target->cuts[identity->participant_index];

		if (item->new_target) {
			target->view.before_kind = item->edge.edge.before_kind;
			target->view.expected_before = item->edge.edge.before;
			plan->targets[plan->target_count++] = target;
			*target_slot(plan->target_index, plan->target_capacity, &target->view.page_identity) = target;
			item->new_target = false;
		}
		target->edges[target->edge_count++] = item->edge;
		target->xlog_fpi_omitted_hole = xlog_fpi_omitted_hole(&identity->record,
			&record_plan->source_record->record->blocks[item->edge.edge.block_id],
			(const PageHeaderData *)item->canonical.data);
		if (identity->record.end_rec_ptr > plan->redo_starts[identity->participant_index])
			target->view.history_only = false;
		target->view.expected_result.segment_incarnation[0] = 0;
		memcpy(target->view.expected_result.segment_incarnation, item->edge.edge.result_incarnation,
			   16);
		target->view.expected_result.mutation_token = item->edge.result_token;
		memcpy(target->canonical.data, item->canonical.data, BLCKSZ);
		if ((cut->flags & RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY) != 0) {
			cut->flags = RF_CONTRIBUTOR_CUT_COMPLETE;
			cut->scan_begin_inclusive = identity->record.read_rec_ptr;
		}
		cut->scan_end_exclusive = identity->record.end_rec_ptr;
		cut->contributor_count++;
		cut->component_count += record_plan->component_count;
		if (anchor_flags(item->edge.edge.edge_flags))
			target->source.source_version = target->view.expected_result;
	}
	plan->participant_seen[identity->participant_index] = true;
	plan->last_record_end[identity->participant_index] = identity->record.end_rec_ptr;
	online_free(pending);
	return RF_PAGE_PROOF_DETAIL_OK;

fail:
	for (i = 0; i < page_count; i++)
		if (pending[i].new_target)
			target_destroy(pending[i].target);
	online_free(pending);
	return detail;
}

RfPageProofDetailV1
rf_page_online_plan_feed_record_v1(RfPageOnlinePlanV1 *plan,
								   const RfDetachedRecordPlanV1 *record_plan,
								   const RfPageOnlineRecordIdentityV1 *identity)
{
	RfPageProofDetailV1 detail;

	if (plan == NULL || plan->queued_feed_started || plan->queue_failed)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	detail = apply_ordered_record(plan, record_plan, identity);
	if (detail == RF_PAGE_PROOF_DETAIL_OK)
		plan->ordered_feed_started = true;
	return detail;
}

static char *
copy_record_bytes(char **next, const char *source, Size length)
{
	char *result;

	if (length == 0)
		return NULL;
	result = *next;
	memcpy(result, source, length);
	*next += MAXALIGN(length);
	return result;
}

static void
note_arrival(RfPageOnlinePlanV1 *plan, const RfPageOnlineRecordIdentityV1 *identity)
{
	uint16 p = identity->participant_index;

	plan->queued_feed_started = true;
	plan->participants[p].arrival_seen = plan->participant_seen[p] = true;
	plan->participants[p].arrival_last_end = plan->last_record_end[p] = identity->record.end_rec_ptr;
}

RfPageProofDetailV1
rf_page_online_plan_queue_record_v1(RfPageOnlinePlanV1 *plan,
									const RfDetachedRecordPlanV1 *record_plan,
									const RfPageOnlineRecordIdentityV1 *identity)
{
	const DecodedXLogRecord *source;
	RfPageQueuedRecordV1 *queued;
	RfPageParticipantQueueV1 *participant;
	RfPageProofDetailV1 detail;
	Size prefix_bytes, block_bytes, header_bytes, bytes;
	char *next;
	uint32 page_count = 0;
	int i;

	if (plan == NULL || plan->magic != RF_PAGE_ONLINE_PLAN_MAGIC || plan->sealed
		|| plan->queue_failed || plan->ordered_feed_started)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	detail = record_identity_validate(plan, record_plan, identity);
	if (detail != RF_PAGE_PROOF_DETAIL_OK)
		return detail;
	source = record_plan->source_record->record;
	if (source->max_block_id < -1 || source->max_block_id > XLR_MAX_BLOCK_ID
		|| record_plan->component_count > RF_PAGE_STABLE_MAX_COMPONENTS
		|| (source->has_page_version_edge
			&& source->page_version_edge.entry_count > XLR_PAGE_VERSION_EDGE_MAX_ENTRIES)
		|| source->main_data_len > plan->memory_budget
		|| (source->main_data_len != 0 && source->main_data == NULL))
		return RF_PAGE_PROOF_DETAIL_COMPONENT_INCOMPLETE;
	for (i = 0; i < (int)record_plan->component_count; i++) {
		const RfDetachedComponentPlanV1 *component = &record_plan->components[i];

		if (component->block_id > source->max_block_id
			|| !source->blocks[component->block_id].in_use
			|| (component->owner != RF_DETACHED_COMPONENT_PAGE_CODEC
				&& component->owner != RF_DETACHED_COMPONENT_REBUILDABLE
				&& component->owner != RF_DETACHED_COMPONENT_SIDE_TYPED))
			return RF_PAGE_PROOF_DETAIL_COMPONENT_INCOMPLETE;
		if (component->owner == RF_DETACHED_COMPONENT_PAGE_CODEC)
			page_count++;
	}
	prefix_bytes = offsetof(DecodedXLogRecord, page_version_edge);
	if (source->has_page_version_edge)
		prefix_bytes = offsetof(DecodedXLogRecord, page_version_edge.entries)
			+ source->page_version_edge.entry_count * sizeof(RfPageVersionEdgeEntryV1);
	block_bytes = (Size)(source->max_block_id + 1) * sizeof(DecodedBkpBlock);
	header_bytes = MAXALIGN(offsetof(RfPageQueuedRecordV1, components)
							+ record_plan->component_count * sizeof(RfPageQueuedComponentV1));
	bytes = header_bytes + MAXALIGN(prefix_bytes) + MAXALIGN(block_bytes)
		+ MAXALIGN((Size)source->main_data_len);
	for (i = 0; i <= source->max_block_id; i++) {
		const DecodedBkpBlock *block = &source->blocks[i];

		if (!block->in_use)
			continue;
		if ((block->has_data && block->data_len != 0 && block->data == NULL)
			|| (block->has_image && block->bimg_len != 0 && block->bkp_image == NULL))
			return RF_PAGE_PROOF_DETAIL_COMPONENT_INCOMPLETE;
		if (block->has_data)
			bytes += MAXALIGN((Size)block->data_len);
		if (block->has_image)
			bytes += MAXALIGN((Size)block->bimg_len);
	}
	if (page_count == 0) {
		note_arrival(plan, identity);
		return RF_PAGE_PROOF_DETAIL_OK;
	}
	if (plan->queued_count >= RF_PAGE_ONLINE_MAX_QUEUED_RECORDS || !plan_reserve(plan, bytes))
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	queued = (RfPageQueuedRecordV1 *)online_alloc0(bytes);
	if (queued == NULL) {
		plan->memory_used -= bytes;
		return RF_PAGE_PROOF_DETAIL_OOM;
	}
	next = (char *)queued + header_bytes;
	queued->decoded_prefix = copy_record_bytes(&next, (const char *)source, prefix_bytes);
	queued->decoded_prefix_bytes = prefix_bytes;
	queued->blocks = (DecodedBkpBlock *)copy_record_bytes(&next, (const char *)source->blocks,
														  block_bytes);
	queued->main_data = copy_record_bytes(&next, source->main_data, source->main_data_len);
	for (i = 0; i <= source->max_block_id; i++) {
		DecodedBkpBlock *block = &queued->blocks[i];

		block->prefetch_buffer = InvalidBuffer;
		block->data = block->bkp_image = NULL;
		if (!block->in_use) {
			memset(block, 0, sizeof(*block));
			continue;
		}
		if (block->has_data) {
			block->data = copy_record_bytes(&next, source->blocks[i].data, block->data_len);
			block->data_bufsz = block->data_len;
		} else
			block->data_len = block->data_bufsz = 0;
		if (block->has_image)
			block->bkp_image = copy_record_bytes(&next, source->blocks[i].bkp_image, block->bimg_len);
		else {
			block->apply_image = false;
			block->bimg_len = block->hole_offset = block->hole_length = 0;
			block->bimg_info = 0;
		}
	}
	queued->allocated_bytes = bytes;
	queued->identity = *identity;
	queued->route = record_plan->route;
	queued->result_token = record_plan->result_token;
	queued->component_count = record_plan->component_count;
	queued->max_block_id = source->max_block_id;
	for (i = 0; i < (int)record_plan->component_count; i++) {
		const RfDetachedComponentPlanV1 *component = &record_plan->components[i];

		queued->components[i].component = *component;
		queued->components[i].block = &queued->blocks[component->block_id];
	}
	participant = &plan->participants[identity->participant_index];
	if (participant->tail == NULL)
		participant->head = queued;
	else
		participant->tail->participant_next = queued;
	participant->tail = queued;
	plan->queued_count++;
	plan->queued_page_components += page_count;
	if (identity->record.end_rec_ptr <= plan->redo_starts[identity->participant_index])
		plan->queued_history = true;
	note_arrival(plan, identity);
	return RF_PAGE_PROOF_DETAIL_OK;
}

static bool
same_block(const DecodedBkpBlock *left, const DecodedBkpBlock *right)
{
	return RelFileLocatorEquals(left->rlocator, right->rlocator) && left->forknum == right->forknum
		   && left->blkno == right->blkno;
}

/* Active incarnations use the same block key but omit the version token.
 * Once history is pruned the buckets are reused for the unapplied results. */
static RfPageQueuedComponentV1 **
queued_index_slot(const RfPageQueuedIndexV1 *index, const DecodedBkpBlock *block,
				  const RfPageVersionV1 *version, bool by_incarnation)
{
	uint32 hash = hash_bytes(version->segment_incarnation, sizeof(version->segment_incarnation));
	RfPageQueuedComponentV1 **slot;

	hash = hash_combine(hash, page_target_hash(block->rlocator, block->forknum, block->blkno));
	if (!by_incarnation) {
		hash = hash_combine(hash, (uint32)version->mutation_token);
		hash = hash_combine(hash, (uint32)(version->mutation_token >> 32));
	}
	slot = &index->buckets[murmurhash32(hash) & index->mask];
	while (*slot != NULL) {
		const RfPageVersionV1 *present = &(*slot)->component.result;

		if (same_block((*slot)->block, block) &&
			(by_incarnation || version->mutation_token == present->mutation_token) &&
			memcmp(version->segment_incarnation, present->segment_incarnation, 16) == 0)
			break;
		slot = &(*slot)->hash_next;
	}
	return slot;
}

static void
prune_queued_history(RfPageOnlinePlanV1 *plan, RfPageQueuedIndexV1 *index)
{
	for (uint32 p = 0; p < plan->participant_count; p++) {
		for (RfPageQueuedRecordV1 *r = plan->participants[p].head; r; r = r->participant_next) {
			if (r->identity.record.end_rec_ptr <= plan->redo_starts[p])
				continue;
			for (uint32 i = 0; i < r->component_count; i++) {
				RfPageQueuedComponentV1 *c = &r->components[i];
				RfPageQueuedComponentV1 **slot;

				if (c->component.owner != RF_DETACHED_COMPONENT_PAGE_CODEC)
					continue;
				slot = queued_index_slot(index, c->block, &c->component.result, true);
				if (*slot == NULL)
					*slot = c;
			}
		}
	}
	for (uint32 p = 0; p < plan->participant_count; p++) {
		for (RfPageQueuedRecordV1 *r = plan->participants[p].head; r; r = r->participant_next) {
			uint32 kept = 0;

			if (r->identity.record.end_rec_ptr > plan->redo_starts[p])
				break;
			for (uint32 i = 0; i < r->component_count; i++) {
				RfPageQueuedComponentV1 *c = &r->components[i];

				if (c->component.owner != RF_DETACHED_COMPONENT_PAGE_CODEC ||
					*queued_index_slot(index, c->block, &c->component.result, true) != NULL)
					r->components[kept++] = *c;
			}
			r->component_count = kept;
		}
	}
	memset(index->buckets, 0, (Size)(index->mask + 1) * sizeof(*index->buckets));
}

/* No arrival/SCN/foreign LSN order is a PageVersion dependency. Full images
 * wait too when their predecessor belongs to the closed input. */
static bool
queued_record_ready(const RfPageOnlinePlanV1 *plan, const RfPageQueuedRecordV1 *record,
					const RfPageQueuedIndexV1 *index, RfPageProofDetailV1 *blocked)
{
	uint32 i;

	for (i = 0; i < record->component_count; i++) {
		const RfDetachedComponentPlanV1 *component = &record->components[i].component;
		const DecodedBkpBlock *block;
		RfPageIdentityV1 identity = { 0 };
		RfPageOnlineTargetV1 *target;

		if (component->owner != RF_DETACHED_COMPONENT_PAGE_CODEC)
			continue;
		block = record->components[i].block;
		identity.system_identifier = plan->system_identifier;
		memcpy(identity.storage_uuid, plan->storage_uuid, 16);
		identity.locator = block->rlocator;
		identity.forknum = block->forknum;
		identity.blockno = block->blkno;
		target = find_target(plan, &identity);
		if (target != NULL) {
			if (component->before_kind != RF_PAGE_STATE_PRESENT
				|| !rf_page_version_equal_v1(&target->view.expected_result, &component->before))
				return false;
		} else {
			if (component->before_kind == RF_PAGE_STATE_PRESENT
				&& *queued_index_slot(index, block, &component->before, false) != NULL)
				return false;
			if (!anchor_flags(component->edge_flags)) {
				*blocked = RF_PAGE_PROOF_DETAIL_ANCHOR_MISSING;
				return false;
			}
		}
	}
	return true;
}

static RfPageProofDetailV1
apply_queued_record(RfPageOnlinePlanV1 *plan, const RfPageQueuedRecordV1 *record)
{
	union {
		DecodedXLogRecord decoded;
		char bytes[sizeof(DecodedXLogRecord) + (XLR_MAX_BLOCK_ID + 1) * sizeof(DecodedBkpBlock)];
	} storage;
	RfDetachedRecordPlanV1 detached;
	XLogReaderState reader = { 0 };
	char error[1024] = { 0 };
	DecodedXLogRecord *decoded = &storage.decoded;
	Size block_bytes = (Size)(record->max_block_id + 1) * sizeof(DecodedBkpBlock);

	memcpy(decoded, record->decoded_prefix, record->decoded_prefix_bytes);
	decoded->next = NULL;
	decoded->oversized = false;
	decoded->size = sizeof(*decoded) + block_bytes;
	decoded->main_data = record->main_data;
	decoded->max_block_id = record->max_block_id;
	memcpy(decoded->blocks, record->blocks, block_bytes);
	reader.system_identifier = record->identity.record.system_identifier;
	reader.ReadRecPtr = record->identity.record.read_rec_ptr;
	reader.EndRecPtr = record->identity.record.end_rec_ptr;
	reader.record = decoded;
	reader.errormsg_buf = error;
	detached.source_record = &reader;
	detached.route = record->route;
	detached.result_token = record->result_token;
	detached.preflight_complete = true;
	detached.component_count = record->component_count;
	for (uint32 i = 0; i < record->component_count; i++)
		detached.components[i] = record->components[i].component;
	return apply_ordered_record(plan, &detached, &record->identity);
}

static RfPageProofDetailV1
drain_queued_records(RfPageOnlinePlanV1 *plan)
{
	RfPageQueuedIndexV1 index;
	uint32 capacity = 1;
	Size bytes;
	RfPageProofDetailV1 detail = RF_PAGE_PROOF_DETAIL_OK;

	/* Cut completeness is about all arriving records, including SIDE-only
	 * records that never enter a PAGE queue. A truncated feed can be extended
	 * and sealed again only before any destructive drain work begins. */
	for (uint32 p = 0; p < plan->participant_count; p++) {
		const RfPageParticipantQueueV1 *q = &plan->participants[p];
		const RfContributorStreamCutV1 *cut = &plan->physical_cuts[p];
		bool empty = (cut->flags & RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY) != 0;

		if (empty != !q->arrival_seen || (!empty && q->arrival_last_end != cut->scan_end_exclusive))
			return RF_PAGE_PROOF_DETAIL_SOURCE_GAP;
	}
	if (plan->queued_count == 0)
		return RF_PAGE_PROOF_DETAIL_OK;
	while (capacity < plan->queued_page_components)
		capacity <<= 1;
	bytes = (Size)capacity * sizeof(*index.buckets);
	if (!plan_reserve(plan, bytes))
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	index.buckets = (RfPageQueuedComponentV1 **)online_alloc0(bytes);
	if (index.buckets == NULL) {
		plan->memory_used -= bytes;
		return RF_PAGE_PROOF_DETAIL_OOM;
	}
	index.mask = capacity - 1;
	if (plan->queued_history)
		prune_queued_history(plan, &index);
	for (uint32 p = 0; p < plan->participant_count; p++) {
		for (RfPageQueuedRecordV1 *r = plan->participants[p].head; r; r = r->participant_next) {
			for (uint32 i = 0; i < r->component_count; i++) {
				RfPageQueuedComponentV1 *c = &r->components[i];
				RfPageQueuedComponentV1 **slot;

				if (c->component.owner != RF_DETACHED_COMPONENT_PAGE_CODEC)
					continue;
				slot = queued_index_slot(&index, c->block, &c->component.result, false);
				if (*slot != NULL) {
					detail = RF_PAGE_PROOF_DETAIL_EDGE_CYCLE;
					goto done;
				}
				c->hash_next = NULL;
				*slot = c;
			}
		}
	}
	memset(plan->participant_seen, 0, plan->participant_count * sizeof(*plan->participant_seen));
	memset(plan->last_record_end, 0, plan->participant_count * sizeof(*plan->last_record_end));
	while (plan->queued_count != 0) {
		bool progress = false;
		RfPageProofDetailV1 blocked = RF_PAGE_PROOF_DETAIL_EDGE_GAP;

		for (uint32 p = 0; p < plan->participant_count; p++) {
			RfPageParticipantQueueV1 *q = &plan->participants[p];
			RfPageQueuedRecordV1 *r = q->head;

			if (r == NULL || !queued_record_ready(plan, r, &index, &blocked))
				continue;
			detail = apply_queued_record(plan, r);
			if (detail != RF_PAGE_PROOF_DETAIL_OK)
				goto done;
			for (uint32 i = 0; i < r->component_count; i++) {
				RfPageQueuedComponentV1 *c = &r->components[i];

				if (c->component.owner == RF_DETACHED_COMPONENT_PAGE_CODEC)
					*queued_index_slot(&index, c->block, &c->component.result, false) = c->hash_next;
			}
			q->head = r->participant_next;
			if (q->head == NULL)
				q->tail = NULL;
			plan->queued_count--;
			plan->memory_used -= r->allocated_bytes;
			online_free(r);
			progress = true;
		}
		if (!progress) {
			detail = blocked;
			goto done;
		}
	}
	for (uint32 p = 0; p < plan->participant_count; p++) {
		plan->participant_seen[p] = plan->participants[p].arrival_seen;
		plan->last_record_end[p] = plan->participants[p].arrival_last_end;
	}
done:
	online_free(index.buckets);
	plan->memory_used -= bytes;
	if (detail != RF_PAGE_PROOF_DETAIL_OK)
		plan->queue_failed = true;
	return detail;
}

RfPageProofDetailV1
rf_page_online_plan_seal_v1(RfPageOnlinePlanV1 *plan)
{
	uint32 i;

	if (plan == NULL || plan->magic != RF_PAGE_ONLINE_PLAN_MAGIC || plan->sealed
		|| plan->queue_failed)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	if (plan->queued_feed_started) {
		RfPageProofDetailV1 detail = drain_queued_records(plan);

		if (detail != RF_PAGE_PROOF_DETAIL_OK)
			return detail;
	}
	for (i = 0; i < plan->participant_count; i++) {
		bool empty = (plan->physical_cuts[i].flags & RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY) != 0;

		if (empty != !plan->participant_seen[i]
			|| (!empty && plan->last_record_end[i] != plan->physical_cuts[i].scan_end_exclusive))
			return RF_PAGE_PROOF_DETAIL_SOURCE_GAP;
	}
	qsort(plan->targets, plan->target_count, sizeof(*plan->targets), target_pointer_compare);
	for (i = 0; i < plan->target_count; i++) {
		RfPageOnlineTargetV1 *target = plan->targets[i];

		if (target->edge_count == 0 || !rf_page_version_present_v1(&target->source.source_version))
			return RF_PAGE_PROOF_DETAIL_ANCHOR_MISSING;
		target->source.page_identity = target->view.page_identity;
		target->source.binding_cookie = plan->retention_binding_cookie;
		target->source.current_binding_cookie = plan->retention_binding_cookie;
		target->source.identity_verified = true;
		target->source.integrity_verified = true;
		target->contributors.system_identifier = plan->system_identifier;
		memcpy(target->contributors.storage_uuid, plan->storage_uuid, 16);
		target->contributors.participant_count = plan->participant_count;
		target->contributors.edge_count = target->edge_count;
		target->contributors.cuts = target->cuts;
		target->contributors.edges = target->edges;
		memset(&target->graph, 0, sizeof(target->graph));
		target->graph.page_identity = target->view.page_identity;
		target->graph.expected_result = target->view.expected_result;
		target->graph.contributors = &target->contributors;
		target->graph.source = &target->source;
		target->graph.participant_count = plan->participant_count;
		target->view.canonical_page = target->canonical.data;
		target->view.source = &target->source;
		target->view.contributors = &target->contributors;
		target->view.graph = &target->graph;
	}
	if (plan->target_index != NULL) {
		online_free(plan->target_index);
		plan->target_index = NULL;
		plan->memory_used -= (Size)2 * plan->target_capacity * sizeof(*plan->target_index);
	}
	plan->sealed = true;
	return RF_PAGE_PROOF_DETAIL_OK;
}

uint32
rf_page_online_plan_target_count_v1(const RfPageOnlinePlanV1 *plan)
{
	return plan != NULL && plan->magic == RF_PAGE_ONLINE_PLAN_MAGIC && plan->sealed
			   ? plan->target_count
			   : 0;
}

bool
rf_page_online_plan_target_v1(const RfPageOnlinePlanV1 *plan, uint32 index,
							  RfPageOnlineTargetViewV1 *out_target)
{
	if (plan == NULL || plan->magic != RF_PAGE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| index >= plan->target_count || out_target == NULL)
		return false;
	*out_target = plan->targets[index]->view;
	return true;
}

static int
target_key_compare(const void *key, const void *element)
{
	const RfPageOnlineTargetV1 *const *target = element;

	return identity_compare(key, &(*target)->view.page_identity);
}

bool
rf_page_online_plan_find_target_v1(const RfPageOnlinePlanV1 *plan, const RfPageIdentityV1 *id,
								   RfPageOnlineTargetViewV1 *out_target)
{
	RfPageOnlineTargetV1 *const *found;

	if (plan == NULL || plan->magic != RF_PAGE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| !rf_page_identity_valid_v1(id) || id->reserved_zero != 0
		|| out_target == NULL || plan->target_count == 0)
		return false;
	found = bsearch(id, plan->targets, plan->target_count, sizeof(*plan->targets), target_key_compare);
	if (found == NULL)
		return false;
	*out_target = (*found)->view;
	return true;
}

static bool
image_edge_matches(const RfPageOnlinePlanV1 *plan, const RfPageStableEdgeInputV1 *edge,
				   const ClusterPageWalBindingV1 *binding)
{
	const RfPageReplayRecordIdentityV1 *record = &edge->record_identity;
	const ClusterWalSourceRef *source;
	ClusterWalThreadClaimRefV2 original;

	if (edge->participant_index >= plan->participant_count)
		return false;
	source = &plan->sources[edge->participant_index];
	/* Same contribution join as original DATA coverage: the decoder ceiling
	 * is not immutable claim identity. This comparison grants no authority. */
	if (binding->source.claim.max_config_generation > source->claim.max_config_generation)
		return false;
	original = binding->source.claim;
	original.max_config_generation = source->claim.max_config_generation;
	return memcmp(&original, &source->claim, sizeof(original)) == 0
		   && binding->source.timeline == source->timeline
		   && rf_page_identity_equal_v1(&edge->page_identity, &binding->identity)
		   && edge->result_token == binding->version.mutation_token
		   && memcmp(edge->edge.result_incarnation, binding->version.segment_incarnation, 16) == 0
		   && record->system_identifier == binding->identity.system_identifier
		   && memcmp(record->storage_uuid, binding->identity.storage_uuid, 16) == 0
		   && record->origin_thread == binding->source.claim.identity.origin_thread_id
		   && record->timeline_id == binding->source.timeline
		   && record->read_rec_ptr == binding->record_start
		   && record->end_rec_ptr == binding->record_end && record->record_crc == binding->record_crc
		   && record->rmid == binding->rmid && record->info == binding->info;
}

/*
 * Header bounds alone do not identify a slot page. For example, VM payload
 * starts after the header, and a B-tree metapage has a private fixed body.
 * Inspect the sealed bytes, never layout hints supplied by the candidate.
 */
static bool
holder_has_slot_hole(const ClusterPageWalBindingV1 *image, const char *canonical, bool fpi_hole)
{
	const PageHeaderData *h = (const PageHeaderData *)canonical;
	bool heap;
	bool plain_heap_fpi = false;
	bool has_tuple = false;
	OffsetNumber slots;

	if (image->identity.forknum != MAIN_FORKNUM || (h->pd_flags & ~PD_VALID_FLAG_BITS) != 0 ||
		(h->pd_flags & (PD_UNDO_SEG_HEADER | PD_SPACE_METADATA)) != 0 ||
		(h->pd_lower - SizeOfPageHeaderData) % sizeof(ItemIdData) != 0 ||
		h->pd_upper != MAXALIGN(h->pd_upper) || h->pd_upper == h->pd_lower)
		return false;
	heap = (h->pd_flags & PD_HAS_ITL) != 0;
	if (heap) {
		if (h->pd_special != BLCKSZ - MAXALIGN(CLUSTER_ITL_SPECIAL_SIZE))
			return false;
	} else if (image->rmid == RM_HEAP_ID || image->rmid == RM_HEAP2_ID ||
			   (fpi_hole && h->pd_special == BLCKSZ)) {
		if (h->pd_special != BLCKSZ)
			return false;
		heap = true;
		plain_heap_fpi = fpi_hole;
	} else if ((image->rmid == RM_BTREE_ID || fpi_hole) && image->identity.blockno != BTREE_METAPAGE &&
			   h->pd_special == BLCKSZ - MAXALIGN(sizeof(BTPageOpaqueData))) {
		const BTPageOpaqueData *opaque = (const BTPageOpaqueData *)(canonical + h->pd_special);

		const uint16 data_flags = BTP_LEAF | BTP_ROOT | BTP_SPLIT_END |
			BTP_HAS_GARBAGE | BTP_INCOMPLETE_SPLIT;

		if (P_ISMETA(opaque) || P_IGNORE(opaque) || P_HAS_FULLXID(opaque))
			return false;
		if (fpi_hole && ((opaque->btpo_flags & ~data_flags) != 0 ||
						 P_ISLEAF(opaque) != (opaque->btpo_level == 0) ||
						 opaque->btpo_cycleid > MAX_BT_CYCLE_ID))
			return false;
	} else
		return false;

	slots = (h->pd_lower - SizeOfPageHeaderData) / sizeof(ItemIdData);
	for (OffsetNumber i = 0; i < slots; i++) {
		const ItemIdData *item = &h->pd_linp[i];

		if (ItemIdHasStorage(item)) {
			Size start = ItemIdGetOffset(item);
			Size len = ItemIdGetLength(item);

			if ((!ItemIdIsNormal(item) && !ItemIdIsDead(item)) || start != MAXALIGN(start) ||
				start < h->pd_upper || start + MAXALIGN(len) > h->pd_special)
				return false;
			if (plain_heap_fpi) {
				const HeapTupleHeaderData *tuple = (const HeapTupleHeaderData *)(canonical + start);

				if (len < MinHeapTupleSize || tuple->t_hoff < MinHeapTupleSize ||
					tuple->t_hoff > len || tuple->t_hoff != MAXALIGN(tuple->t_hoff))
					return false;
			} else if (fpi_hole && !heap) {
				const IndexTupleData *tuple = (const IndexTupleData *)(canonical + start);

				if (len < sizeof(*tuple) || IndexTupleSize(tuple) < sizeof(*tuple) ||
					IndexTupleSize(tuple) > len || MAXALIGN(IndexTupleSize(tuple)) != MAXALIGN(len))
					return false;
			}
			has_tuple = true;
		} else if (!heap || ItemIdIsNormal(item) ||
				   (ItemIdIsRedirected(item) ?
					(ItemIdGetRedirect(item) == 0 || ItemIdGetRedirect(item) > slots) :
					ItemIdGetOffset(item) != 0))
			return false;
	}
	/* With neither a heap rmgr nor the ITL marker, an empty flat page has
	 * no type witness to distinguish a plain heap from a raw page body. */
	return !plain_heap_fpi || has_tuple;
}

static const char *
holder_payload_difference(const ClusterPageWalBindingV1 *image, const char *page,
						  const char *canonical, bool fpi_hole)
{
	const PageHeaderData *h = (const PageHeaderData *)canonical;

	if (memcmp(page + SizeOfPageHeaderData, canonical + SizeOfPageHeaderData,
			   h->pd_lower - SizeOfPageHeaderData) != 0)
		return "line_pointer_or_header_data";
	if (memcmp(page + h->pd_upper, canonical + h->pd_upper, BLCKSZ - h->pd_upper) != 0)
		return "tuple_or_special";
	if (memcmp(page + h->pd_lower, canonical + h->pd_lower, h->pd_upper - h->pd_lower) != 0 &&
		!holder_has_slot_hole(image, canonical, fpi_hole))
		return "page_payload";
	return NULL;
}

bool
cluster_page_resident_images_equal_v1(const ClusterPageWalBindingV1 *image,
									  const char page[BLCKSZ], const char retained[BLCKSZ])
{
	const Size start = offsetof(PageHeaderData, pd_flags);

	return cluster_page_wal_image_layout_valid_v1(retained)
		&& memcmp(page + start, retained + start, SizeOfPageHeaderData - start) == 0
		&& holder_payload_difference(image, page, retained, false) == NULL;
}

static const char *
holder_image_difference(const ClusterPageWalBindingV1 *image, const char *page,
						const RfPageOnlineTargetV1 *target, bool checksums_enabled)
{
	const char *canonical = target->canonical.data;
	const PageHeaderData *h = (const PageHeaderData *)canonical;
	const PageHeaderData *held = (const PageHeaderData *)page;
	const Size checksum_start = offsetof(PageHeaderData, pd_checksum);
	const Size checksum_end = checksum_start + sizeof(h->pd_checksum);

	if (memcmp(page, canonical, checksum_start) != 0 ||
		memcmp(page + checksum_end, canonical + checksum_end, SizeOfPageHeaderData - checksum_end) != 0)
		return "page_header";
	if (held->pd_checksum != h->pd_checksum) {
		PGAlignedBlock scratch;

		if (!checksums_enabled)
			return "checksum_disabled";
		/* pg_checksum_page temporarily clears the checksum. The holder and the
		 * sealed plan are immutable even if they share storage with a caller. */
		memcpy(scratch.data, page, BLCKSZ);
		if (pg_checksum_page(scratch.data, image->identity.blockno) != held->pd_checksum)
			return "checksum";
	}
	return holder_payload_difference(image, page, canonical, target->xlog_fpi_omitted_hole);
}

static const char *
image_coverage_failure(const RfPageOnlinePlanV1 *plan,
	const ClusterPageWalBindingV1 *image, const char page[BLCKSZ],
	const ClusterPageWalBindingV1 *first, const ClusterPageWalBindingV1 *last,
	bool holder, bool checksums_enabled)
{
	if (plan == NULL || plan->magic != RF_PAGE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| plan->sources == NULL || page == NULL || !cluster_page_wal_binding_shape_v1(image)
		|| !cluster_page_wal_binding_shape_v1(first) || !cluster_page_wal_binding_shape_v1(last)
		|| !rf_page_identity_valid_v1(&image->identity)
		|| !rf_page_identity_valid_v1(&first->identity)
		|| !rf_page_identity_valid_v1(&last->identity)
		|| (image->identity.forknum != MAIN_FORKNUM
			&& image->identity.forknum != VISIBILITYMAP_FORKNUM)
		|| !rf_page_identity_equal_v1(&image->identity, &first->identity)
		|| !rf_page_identity_equal_v1(&image->identity, &last->identity)
		|| memcmp(image->version.segment_incarnation, first->version.segment_incarnation, 16) != 0
		|| memcmp(image->version.segment_incarnation, last->version.segment_incarnation, 16) != 0
		|| image->identity.reserved_zero != 0 || first->identity.reserved_zero != 0
		|| last->identity.reserved_zero != 0 || !cluster_page_wal_image_layout_valid_v1(page)
		|| !cluster_page_wal_binding_matches_v1(image, image->identity.locator,
			image->identity.forknum, image->identity.blockno, (Page)page))
		return "image_binding";
	for (uint32 i = 0; i < plan->target_count; i++) {
		const RfPageOnlineTargetV1 *target = plan->targets[i];
		uint32 first_index = UINT32_MAX, last_index = UINT32_MAX;

		if (!rf_page_identity_equal_v1(&image->identity, &target->view.page_identity))
			continue;
		if (target->view.history_only || target->edge_count == 0
			|| !rf_page_version_equal_v1(&image->version, &target->view.expected_result)
			|| !image_edge_matches(plan, &target->edges[target->edge_count - 1], image))
			return "terminal_record";
		if (holder) {
			const char *difference = holder_image_difference(image, page, target,
															 checksums_enabled);

			if (difference != NULL)
				return difference;
		} else if (memcmp(page, target->canonical.data, BLCKSZ) != 0)
			return "image_bytes";
		/* Sealing already proved a complete, unique chain. Locate both full
		 * original records on it; endpoint magnitudes establish no ancestry. */
		for (uint32 j = 0; j < target->edge_count; j++) {
			const RfPageStableEdgeInputV1 *edge = &target->edges[j];

			if (image_edge_matches(plan, edge, first)) first_index = j;
			if (image_edge_matches(plan, edge, last)) last_index = j;
		}
		if (first_index == UINT32_MAX || last_index == UINT32_MAX || first_index > last_index)
			return "endpoint_ancestry";
		return NULL;
	}
	return "target_missing";
}

bool
rf_page_online_plan_image_covers_v1(const RfPageOnlinePlanV1 *plan,
	const ClusterPageWalBindingV1 *image, const char page[BLCKSZ],
	const ClusterPageWalBindingV1 *first, const ClusterPageWalBindingV1 *last)
{
	return image_coverage_failure(plan, image, page, first, last, false, false) == NULL;
}

bool
rf_page_online_plan_holder_image_covers_v1(const RfPageOnlinePlanV1 *plan,
	const ClusterPageWalBindingV1 *image, const char page[BLCKSZ],
	const ClusterPageWalBindingV1 *first, const ClusterPageWalBindingV1 *last,
	bool checksums_enabled, const char **reason)
{
	const char *failure = image_coverage_failure(plan, image, page, first, last, true,
												 checksums_enabled);

	if (reason != NULL)
		*reason = failure;
	return failure == NULL;
}

bool
rf_page_online_plan_clean_mirror_v1(const RfPageOnlinePlanV1 *plan,
	const RfPageIdentityV1 *identity, const uint8 incarnation[16], char page[BLCKSZ],
	bool checksums_enabled)
{
	RfPageOnlineTargetViewV1 view;
	PageHeader header = (PageHeader)page;
	int origin;
	uint16 checksum;
	if (page == NULL || identity == NULL || incarnation == NULL
		|| (identity->forknum != MAIN_FORKNUM && identity->forknum != VISIBILITYMAP_FORKNUM)
		|| !rf_page_online_plan_find_target_v1(plan, identity, &view)
		|| view.contributors == NULL || view.contributors->edge_count == 0
		|| !cluster_page_wal_image_layout_valid_v1(page) || !PageGetLSNOrigin(page, &origin))
		return false;
	checksum = header->pd_checksum;
	if (checksum != 0 && (!checksums_enabled || checksum != pg_checksum_page(page, identity->blockno)))
		return false;
	for (uint32 i = 0; i < view.contributors->edge_count; i++) {
		const RfPageStableEdgeInputV1 *edge = &view.contributors->edges[i];
		uint8 digest[32];
		bool same;
		if (edge->result_token != header->pd_block_scn || edge->record_identity.end_rec_ptr != PageGetLSN(page)
			|| edge->record_identity.origin_thread != origin + 1
			|| memcmp(edge->edge.result_incarnation, incarnation, 16) != 0)
			continue;
		if (i + 1 == view.contributors->edge_count && !view.history_only
			&& view.canonical_page != NULL) {
			/* Only the storage checksum may differ from canonical bytes. */
			uint16 expected_checksum = ((const PageHeaderData *)view.canonical_page)->pd_checksum;
			if (checksum != expected_checksum && checksum == 0)
				return false;
			header->pd_checksum = expected_checksum;
			same = memcmp(page, view.canonical_page, BLCKSZ) == 0;
			header->pd_checksum = checksum;
			if (same) return true;
		}
		if (!anchor_flags(edge->edge.edge_flags) || !bytes_nonzero(edge->anchor_digest, 32))
			return false;
		if (page_sha256(page, digest) && memcmp(edge->anchor_digest, digest, 32) == 0)
			return true;
		if (checksum == 0) return false;
		header->pd_checksum = 0;
		same = page_sha256(page, digest) && memcmp(edge->anchor_digest, digest, 32) == 0;
		header->pd_checksum = checksum;
		return same;
	}
	return false;
}

bool
rf_page_online_plan_page_prefix_v1(const RfPageOnlinePlanV1 *plan,
								   const RfPageDataCoverageV1 *coverage, uint32 coverage_count,
								   RfPageContributionPrefixV1 *prefixes, uint32 participant_count)
{
	RfPageContributionPrefixV1 candidate[RF_PAGE_STABLE_MAX_PARTICIPANTS] = { { 0 } };
	uint32 next_coverage = 0;

	if (plan == NULL || plan->magic != RF_PAGE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| prefixes == NULL || participant_count != plan->participant_count
		|| participant_count == 0 || participant_count > RF_PAGE_STABLE_MAX_PARTICIPANTS
		|| coverage_count > plan->target_count || (coverage_count != 0 && coverage == NULL))
		return false;
	for (uint32 i = 0; i < coverage_count; i++)
		if (!rf_page_identity_valid_v1(&coverage[i].page_identity)
			|| !rf_page_version_present_v1(&coverage[i].version)
			|| (i > 0
				&& identity_compare(&coverage[i - 1].page_identity, &coverage[i].page_identity)
					   >= 0))
			return false;
	for (uint32 i = 0; i < participant_count; i++) {
		candidate[i].origin_thread = plan->physical_cuts[i].failed_thread;
		candidate[i].timeline = plan->physical_cuts[i].timeline_id;
		candidate[i].first_uncovered_lsn = plan->physical_cuts[i].scan_end_exclusive;
		candidate[i].origin_owner_incarnation = plan->physical_cuts[i].origin_owner_incarnation;
	}
	for (uint32 i = 0; i < plan->target_count; i++) {
		const RfPageOnlineTargetV1 *target = plan->targets[i];
		uint32 covered_edges = 0;

		if (next_coverage < coverage_count) {
			const RfPageDataCoverageV1 *observed = &coverage[next_coverage];
			int cmp = identity_compare(&observed->page_identity, &target->view.page_identity);

			if (cmp < 0)
				return false; /* Completion for an object outside this closed input. */
			if (cmp == 0) {
				bool found = target->view.before_kind == RF_PAGE_STATE_PRESENT
							 && rf_page_version_equal_v1(&observed->version,
														 &target->view.expected_before);

				for (uint32 j = 0; j < target->edge_count; j++) {
					const RfPageStableEdgeInputV1 *edge = &target->edges[j];

					if (observed->version.mutation_token == edge->result_token
						&& memcmp(observed->version.segment_incarnation,
								  edge->edge.result_incarnation, 16)
							   == 0) {
						if (found)
							return false;
						found = true;
						covered_edges = j + 1;
					}
				}
				if (!found)
					return false;
				next_coverage++;
			}
		}
		/* Keep the first unresolved record in each ORIGINAL stream. Taking
		 * the max acknowledged LSN would jump over another page's hole or
		 * an uncompleted component of the very same multi-page record. */
		for (uint32 j = covered_edges; j < target->edge_count; j++) {
			const RfPageStableEdgeInputV1 *edge = &target->edges[j];
			RfPageContributionPrefixV1 *prefix = &candidate[edge->participant_index];

			prefix->first_uncovered_lsn
				= Min(prefix->first_uncovered_lsn, edge->record_identity.read_rec_ptr);
		}
	}
	if (next_coverage != coverage_count)
		return false;
	memcpy(prefixes, candidate, participant_count * sizeof(*prefixes));
	return true;
}

bool
rf_page_online_plan_dependency_prefix_v1(const RfPageOnlinePlanV1 *plan,
										 const RfPageContributionPrefixV1 *checkpoints,
										 uint32 participant_count,
										 RfPageContributionPrefixV1 *retained)
{
	RfPageContributionPrefixV1 candidate[RF_PAGE_STABLE_MAX_PARTICIPANTS] = { { 0 } };

	if (plan == NULL || plan->magic != RF_PAGE_ONLINE_PLAN_MAGIC || !plan->sealed
		|| checkpoints == NULL || retained == NULL || participant_count != plan->participant_count
		|| participant_count == 0 || participant_count > RF_PAGE_STABLE_MAX_PARTICIPANTS)
		return false;
	for (uint32 i = 0; i < participant_count; i++) {
		const RfContributorStreamCutV1 *cut = &plan->physical_cuts[i];
		const RfPageContributionPrefixV1 *checkpoint = &checkpoints[i];

		if (checkpoint->origin_thread != cut->failed_thread
			|| checkpoint->origin_owner_incarnation != cut->origin_owner_incarnation
			|| checkpoint->timeline != cut->timeline_id || checkpoint->reserved_zero != 0
			|| checkpoint->first_uncovered_lsn < cut->scan_begin_inclusive
			|| checkpoint->first_uncovered_lsn > cut->scan_end_exclusive)
			return false;
		candidate[i] = *checkpoint;
	}
	for (uint32 i = 0; i < plan->target_count; i++) {
		const RfPageOnlineTargetV1 *target = plan->targets[i];
		bool needed = false;

		for (uint32 j = 0; j < target->edge_count; j++) {
			const RfPageStableEdgeInputV1 *edge = &target->edges[j];
			XLogRecPtr checkpoint;

			if (edge->participant_index >= participant_count)
				return false;
			checkpoint = checkpoints[edge->participant_index].first_uncovered_lsn;
			if (checkpoint > edge->record_identity.read_rec_ptr
				&& checkpoint < edge->record_identity.end_rec_ptr)
				return false;
			if (checkpoint < edge->record_identity.end_rec_ptr)
				needed = true;
		}
		if (!needed)
			continue;
		/* Keep both ancestors needed to reconstruct a base and successors
		 * needed to prove that a later DATA version covers this obligation.
		 * Use the original checkpoint inputs above, never candidate: retained
		 * history is not a newly uncovered obligation on another page. */
		for (uint32 j = 0; j < target->edge_count; j++) {
			const RfPageStableEdgeInputV1 *edge = &target->edges[j];
			RfPageContributionPrefixV1 *prefix = &candidate[edge->participant_index];

			prefix->first_uncovered_lsn
				= Min(prefix->first_uncovered_lsn, edge->record_identity.read_rec_ptr);
		}
	}
	memcpy(retained, candidate, participant_count * sizeof(*retained));
	return true;
}

void
rf_page_online_plan_destroy_v1(RfPageOnlinePlanV1 **plan_pointer)
{
	RfPageOnlinePlanV1 *plan;

	if (plan_pointer == NULL || *plan_pointer == NULL)
		return;
	plan = *plan_pointer;
	if (plan->participants != NULL) {
		for (uint32 p = 0; p < plan->participant_count; p++) {
			RfPageQueuedRecordV1 *record = plan->participants[p].head;

			while (record != NULL) {
				RfPageQueuedRecordV1 *next = record->participant_next;

				online_free(record);
				record = next;
			}
		}
		online_free(plan->participants);
	}
	if (plan->magic == RF_PAGE_ONLINE_PLAN_MAGIC) {
		uint32 i;

		for (i = 0; i < plan->target_count; i++)
			target_destroy(plan->targets[i]);
	}
	if (plan->target_index != NULL)
		online_free(plan->target_index);
	if (plan->targets != NULL)
		online_free(plan->targets);
	if (plan->participant_seen != NULL)
		online_free(plan->participant_seen);
	if (plan->last_record_end != NULL)
		online_free(plan->last_record_end);
	if (plan->redo_starts != NULL)
		online_free(plan->redo_starts);
	if (plan->physical_cuts != NULL)
		online_free(plan->physical_cuts);
	if (plan->sources != NULL)
		online_free(plan->sources);
	plan->magic = 0;
	online_free(plan);
	*plan_pointer = NULL;
}

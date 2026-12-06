/*-------------------------------------------------------------------------
 * test_cluster_resource_x_pi_replace.c
 *    Actual holder capacity, PI references, PAGE coverage and LMS handoff.
 *
 * Authenticated input, native completion, DATA proof and detached redo are
 * explicit fixture seams. The real immutable plan queue/seal/coverage and
 * PCM owners run here; ordinary native callers are not qualified here.
 *
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *-------------------------------------------------------------------------
 */
#define cluster_page_wal_ref_retain_v1 replace_ref_retain
#define cluster_page_wal_ref_release_v1 replace_ref_release
#define cluster_pcm_local_pi_record_first_v1 replace_initial_first
#include "test_cluster_resource_x_pi_fixture.inc"
#undef cluster_pcm_local_pi_record_first_v1
#undef cluster_page_wal_ref_retain_v1
#undef cluster_page_wal_ref_release_v1
#include "cluster/cluster_wait_trace.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_page_online_plan.h"
#include "access/xlogreader.h"
#include "access/nbtree.h"
#include "catalog/pg_control.h"
#include "commands/sequence.h"
#include "storage/checksum.h"
#include <unistd.h>

/* On the parent, exercise its real refusal, not a missing-symbol stub. */
#if !defined(CLUSTER_PCM_COVERED_PI_SOURCE_V1) || defined(CLUSTER_TEST_PI_REPLACE_BASELINE)
#define cluster_pcm_lock_resource_x_acquire_s_source_covered_prepare_exact(                        \
	block_, master_, id_, native_, page_, wal_, rc_, mc_, r4_, auth_, plan_)                       \
	cluster_pcm_lock_resource_x_acquire_s_source_service_prepare_exact(                            \
		block_, master_, id_, native_, page_, wal_, rc_, mc_, r4_, auth_)
#endif

typedef struct ReplaceFixture {
	PiFixture old;
	ResourceXDecodedFrame request, block;
	ClusterPcmOwnSnapshot prepared, finished;
	ClusterPageWalBindingV1 last;
	PGAlignedBlock page;
	RfPageOnlinePlanV1 *plan;
} ReplaceFixture;

/* Standalone allocation and version comparison leaves for the actual plan. */
static bool replace_checksums;
bool
DataChecksumsEnabled(void)
{
	return replace_checksums;
}
static int replace_allocations, replace_references;
static bool replace_cancel_after_retain;
extern bool cluster_page_wal_ref_retain_v1(const ClusterPageWalBindingV1 *, ClusterPageWalRefV1 *);
extern bool cluster_page_wal_ref_release_v1(ClusterPageWalRefV1 *);
extern bool cluster_pcm_local_pi_record_first_v1(BufferTag, const ClusterPageWalBindingV1 *,
												 const ClusterPageWalBindingV1 *);
static bool replace_mixed_origin;
bool
replace_initial_first(BufferTag tag, const ClusterPageWalBindingV1 *first,
					  const ClusterPageWalBindingV1 *last)
{
	ClusterPageWalBindingV1 imported;
	if (!replace_mixed_origin || first == NULL)
		return cluster_pcm_local_pi_record_first_v1(tag, first, last);
	imported = *first;
	imported.source.claim.identity.origin_node_id = 1;
	imported.source.claim.identity.origin_thread_id = 2;
	imported.source.claim.identity.origin_owner_incarnation = 71;
	return cluster_pcm_local_pi_record_first_v1(tag, &imported, last);
}
void *
palloc(Size size)
{
	void *p = malloc(size);
	if (!p)
		abort();
	replace_allocations++;
	return p;
}
void
pfree(void *p)
{
	if (p)
		replace_allocations--;
	free(p);
}
bool
replace_ref_retain(const ClusterPageWalBindingV1 *binding, ClusterPageWalRefV1 *ref)
{
	bool retained = cluster_page_wal_ref_retain_v1(binding, ref);
	if (retained)
		replace_references++;
	/* Explicit cancellation seam after actual reference reservation, with
	 * the original WAL lock already released. */
	if (retained && replace_cancel_after_retain && binding->version.mutation_token == 90) {
		replace_cancel_after_retain = false;
		pg_re_throw();
	}
	return retained;
}
bool
replace_ref_release(ClusterPageWalRefV1 *ref)
{
	bool released = cluster_page_wal_ref_release_v1(ref);
	if (released)
		replace_references--;
	return released;
}
bool
rf_page_version_equal_v1(const RfPageVersionV1 *a, const RfPageVersionV1 *b)
{
	return a != NULL && b != NULL && a->mutation_token == b->mutation_token
		   && memcmp(a->segment_incarnation, b->segment_incarnation, 16) == 0;
}

/* The detached codec is a named input boundary. An invalid dependency or
 * changed image must still be rejected by the actual sealed plan/consumer. */
RfPageProofDetailV1
rf_page_detached_apply_v1(const RfDetachedRecordPlanV1 *plan, uint32 index,
						  const char old_page[BLCKSZ], char new_page[BLCKSZ])
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	memset(new_page, 0, BLCKSZ);
	((PageHeader)new_page)->pd_lower = SizeOfPageHeaderData;
	((PageHeader)new_page)->pd_upper = BLCKSZ;
	((PageHeader)new_page)->pd_special = BLCKSZ;
	((PageHeader)new_page)->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	((PageHeader)new_page)->pd_block_scn = plan->components[index].result.mutation_token;
	new_page[BLCKSZ - 1] = (char)plan->components[index].result.mutation_token;
	return RF_PAGE_PROOF_DETAIL_OK;
}

static bool
replace_plan(ReplaceFixture *f)
{
	const ClusterPageWalBindingV1 *bindings[] = { &f->old.first, &f->old.last, &f->last };
	RfContributorStreamCutV1 cut = { 0 };
	RfPageOnlinePlanRequestV1 request = { 0 };
	RfPageOnlineTargetViewV1 target = { 0 };
	cut.failed_thread = f->last.source.claim.identity.origin_thread_id;
	cut.timeline_id = f->last.source.timeline;
	cut.origin_owner_incarnation = f->last.source.claim.identity.origin_owner_incarnation;
	cut.flags = RF_CONTRIBUTOR_CUT_COMPLETE;
	cut.scan_begin_inclusive = 80;
	cut.scan_end_exclusive = 200;
	request.system_identifier = f->last.identity.system_identifier;
	memcpy(request.storage_uuid, f->last.identity.storage_uuid, 16);
	request.physical_cuts = &cut;
	request.participant_count = 1;
	request.retention_binding_cookie = 41;
	UT_ASSERT_EQ(rf_page_online_plan_create_v1(&request, &f->plan), RF_PAGE_PROOF_DETAIL_OK);
	if (!f->plan)
		return false;
	UT_ASSERT(rf_page_online_plan_bind_sources_v1(f->plan, &f->last.source, 1));
	for (unsigned n = 0; n < 3; n++) {
		const ClusterPageWalBindingV1 *b = bindings[n];
		XLogReaderState reader = { 0 };
		union {
			DecodedXLogRecord record;
			char bytes[sizeof(DecodedXLogRecord) + sizeof(DecodedBkpBlock)];
		} storage = { 0 };
		RfDetachedRecordPlanV1 plan = { 0 };
		RfDetachedComponentPlanV1 *c = &plan.components[0];
		RfPageOnlineRecordIdentityV1 identity = { 0 };
		reader.record = &storage.record;
		reader.system_identifier = b->identity.system_identifier;
		reader.ReadRecPtr = storage.record.lsn = b->record_start;
		reader.EndRecPtr = storage.record.next_lsn = b->record_end;
		storage.record.header.xl_crc = b->record_crc;
		storage.record.header.xl_rmid = b->rmid;
		storage.record.header.xl_info = b->info;
		storage.record.blocks[0].in_use = true;
		storage.record.blocks[0].rlocator = b->identity.locator;
		storage.record.blocks[0].forknum = b->identity.forknum;
		storage.record.blocks[0].blkno = b->identity.blockno;
		plan.source_record = &reader;
		plan.preflight_complete = true;
		plan.component_count = 1;
		c->page_class = RF_PAGE_CLASS_ORDINARY;
		c->owner = RF_DETACHED_COMPONENT_PAGE_CODEC;
		c->before_kind = c->result_kind = RF_PAGE_STATE_PRESENT;
		c->before = n ? bindings[n - 1]->version : b->version;
		if (n == 0)
			c->before.mutation_token = 60;
		c->result = b->version;
		if (n == 0)
			c->edge_flags = RF_PAGE_EDGE_FULL_IMAGE_APPLY | RF_PAGE_EDGE_FULL_COVERAGE;
		identity.record.system_identifier = b->identity.system_identifier;
		memcpy(identity.record.storage_uuid, b->identity.storage_uuid, 16);
		identity.record.origin_thread = cut.failed_thread;
		identity.record.timeline_id = cut.timeline_id;
		identity.record.read_rec_ptr = b->record_start;
		identity.record.end_rec_ptr = b->record_end;
		identity.record.record_crc = b->record_crc;
		identity.record.rmid = b->rmid;
		identity.record.info = b->info;
		UT_ASSERT_EQ(rf_page_online_plan_queue_record_v1(f->plan, &plan, &identity),
					 RF_PAGE_PROOF_DETAIL_OK);
	}
	UT_ASSERT_EQ(rf_page_online_plan_seal_v1(f->plan), RF_PAGE_PROOF_DETAIL_OK);
	UT_ASSERT(rf_page_online_plan_target_v1(f->plan, 0, &target));
	if (!target.canonical_page)
		return false;
	memcpy(f->page.data, target.canonical_page, BLCKSZ);
	UT_ASSERT(rf_page_online_plan_image_covers_v1(f->plan, &f->last, f->page.data, &f->old.first,
												  &f->old.last));
	return true;
}

static bool
replace_start_phase(ReplaceFixture *f, unsigned phase)
{
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	uint16 length;
	ResourceXWireReject reject;
	memset(f, 0, sizeof(*f));
	PcmState mode = PCM_STATE_S;
#ifdef PGRAC_TEST_REAL_SOURCE_COVERAGE
	if (coverage_space)
		mode = coverage_space_mode;
	else if (coverage_holder == PCM_STATE_X)
		mode = PCM_STATE_X;
#endif
	if (!pi_start_target_service_connection(&f->old, true, 2, mode, PCM_STATE_S, 0, 2))
		return false;
	f->request = pi_request(&f->old);
	if (phase > 0)
		UT_ASSERT_EQ(clean_receive(&f->request), RESOURCE_X_APPLY_APPLIED);
	if (phase > 1)
		clean_send(&f->old.source.m.state->holder_status_intent.slot);
	f->block = f->old.source.block;
	f->block.common.logical_assertion.requester_node = 3;
	f->block.common.assertion_sequence = 1;
	f->block.common.base_authority_generation = f->block.common.authority_generation++;
	f->block.body.acquire_decision.enqueue_order++;
	f->block.body.acquire_decision.source_service_generation++;
	f->block.body.acquire_decision.episode.requester_incarnation
		= f->block.body.acquire_decision.holders[3].boot_incarnation;
#ifdef PGRAC_TEST_REAL_SOURCE_COVERAGE
	if (mode == PCM_STATE_X)
		f->block.body.acquire_decision.episode.requester_incarnation = 103;
#endif
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &f->block, bytes,
											 sizeof(bytes), &length, &reject));
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, length, &f->block,
											 &reject));
	f->prepared = f->old.source.prepared;
	f->finished = f->old.source.finished;
	f->last = f->old.last;
	f->last.record_start = 160;
	f->last.record_end = 200;
	f->last.version.mutation_token = 90;
#ifdef PGRAC_TEST_REAL_SOURCE_COVERAGE
	if (coverage_holder != PCM_STATE_N)
		return true; /* The resident handoff compares the same WAL mutation. */
	if (coverage_space) {
		if (coverage_space_target == PCM_STATE_S) {
			f->last = f->old.last;
			memcpy(f->page.data, f->old.source.page.data, BLCKSZ);
			f->prepared.generation = f->old.source.finished.generation + 1;
			return true;
		}
		f->block.common.target_mode = PCM_STATE_X;
		f->block.body.acquire_decision.required_holders_bitmap
			= f->block.body.acquire_decision.holders_bitmap & ~(UINT32_C(1) << 3);
		if (!cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &f->block, bytes,
											sizeof(bytes), &length, &reject)
			|| !cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, length, &f->block,
											   &reject))
			return false;
		f->prepared.generation = f->old.source.finished.generation + 1;
		f->finished = f->prepared;
		f->finished.generation++;
		f->finished.pcm_state = PCM_STATE_N;
		f->finished.buffer_type = BUF_TYPE_PI;
		coverage_space_page(&f->last, 27, f->page.data);
		return true;
	}
#endif
	return replace_plan(f);
}

static bool
replace_start(ReplaceFixture *f, bool quiet)
{
	return replace_start_phase(f, quiet ? 2 : 1);
}

static bool
replace_block_encode(ReplaceFixture *f)
{
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	uint16 length;
	ResourceXWireReject reject;
	return cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &f->block, bytes,
										  sizeof(bytes), &length, &reject)
		   && cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, length, &f->block,
											 &reject);
}

static ResourceXApplyResult
replace_prepare(ReplaceFixture *f)
{
	return cluster_pcm_lock_resource_x_acquire_s_source_covered_prepare_exact(
		&f->block, 2, 7, &f->prepared, f->page.data, &f->last, 83, 61, 87, 61, f->plan);
}

static bool
replace_claim(ResourceXSourceDrainWork *work)
{
	BackendType saved = MyBackendType;
	ResourceXIntentSlot slot;
	ResourceXAcquisitionRef delivery;
	uint8 payload[RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES];
	uint32 examined;
	bool found = false;
	MyBackendType = B_LMS;
	for (int n = 0; n < 256; n++) {
		ResourceXIntentProbeResult r = cluster_pcm_lock_resource_x_outbound_work_probe_exact(
			4, &slot, payload, sizeof(payload), &examined, &delivery);
		UT_ASSERT(r != RESOURCE_X_INTENT_PROBE_CORRUPT);
		if (r == RESOURCE_X_INTENT_PROBE_SOURCE_DRAIN) {
			memcpy(work, payload, sizeof(*work));
			found = true;
			break;
		}
		if (r == RESOURCE_X_INTENT_PROBE_IDLE || r == RESOURCE_X_INTENT_PROBE_COMPLETE)
			break;
	}
	MyBackendType = saved;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	return found;
}

static void
replace_end(ReplaceFixture *f)
{
	rf_page_online_plan_destroy_v1(&f->plan);
	pi_end();
}

static ResourceXDecodedFrame
replace_receipt(ReplaceFixture *f)
{
	ResourceXDecodedFrame grant = f->block, request = f->old.source.done, status;
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	uint16 length;
	ResourceXWireReject reject;
	grant.kind = RESOURCE_X_WIRE_AUTHORITY_GRANT;
	grant.common.sender_connection_generation = PGRAC_RESOURCE_X_RETAINED_SENDER_GENERATION;
	grant.common.action_node = grant.common.logical_assertion.requester_node;
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant, bytes,
											 sizeof(bytes), &length, &reject));
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, bytes, length, &grant,
											 &reject));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_holder_status_exact(&f->block.common.logical_assertion,
																 &status),
				 RESOURCE_X_APPLY_APPLIED);
	request.common = f->block.common;
	request.common.action_node = 0;
	request.common.outcome = RESOURCE_X_OUTCOME_OK;
	request.body.acquire_completion.decision = f->block.body.acquire_decision;
	request.body.acquire_completion.native_generation
		= f->block.body.acquire_decision.episode.base_generation + 1;
	request.body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	request.body.acquire_completion.page_lsn = 200;
	request.body.acquire_completion.page_scn
		= status.body.acquire_witness.original_proof.page_scn_lsn;
	request.body.acquire_completion.page_crc32c
		= status.body.acquire_witness.original_proof.page_checksum;
	request.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
	UT_ASSERT(clean_encode(&request));
	return request;
}

/* Two-source plan inputs use original PAGE create/bind/queue/seal.
 * Record identity and dependency edges, never cross-thread LSN order, prove coverage. */
static bool
replace_dependency_plan(ReplaceFixture *f, bool first_covered,
						const ClusterPageWalBindingV1 *foreign, bool foreign_covered)
{
	const ClusterPageWalBindingV1 *bindings[4];
	ClusterWalSourceRef sources[2];
	RfContributorStreamCutV1 cuts[2] = { { 0 } };
	RfPageOnlinePlanRequestV1 request = { 0 };
	RfPageOnlineTargetViewV1 target = { 0 };
	unsigned count = 0, participants = foreign && foreign_covered ? 2 : 1;
	if (first_covered)
		bindings[count++] = &f->old.first;
	if (!cluster_page_wal_same_mutation_v1(&f->old.last, &f->last))
		bindings[count++] = &f->old.last;
	if (participants == 2)
		bindings[count++] = foreign;
	bindings[count++] = &f->last;
	sources[0] = f->old.last.source;
	if (participants == 2)
		sources[1] = foreign->source;
	for (unsigned i = 0; i < participants; i++) {
		cuts[i].failed_thread = sources[i].claim.identity.origin_thread_id;
		cuts[i].timeline_id = sources[i].timeline;
		cuts[i].origin_owner_incarnation = sources[i].claim.identity.origin_owner_incarnation;
		cuts[i].flags = RF_CONTRIBUTOR_CUT_COMPLETE;
		cuts[i].scan_begin_inclusive = i ? 5 : 80;
		/* Bound each participant in its own stream; the external dependency
		 * need not have scanned through the local writer's numeric LSN. */
		for (unsigned n = 0; n < count; n++)
			if (bindings[n]->source.claim.identity.origin_thread_id
				== sources[i].claim.identity.origin_thread_id)
				cuts[i].scan_end_exclusive
					= Max(cuts[i].scan_end_exclusive, bindings[n]->record_end);
	}
	request.system_identifier = f->last.identity.system_identifier;
	memcpy(request.storage_uuid, f->last.identity.storage_uuid, 16);
	request.physical_cuts = cuts;
	request.participant_count = participants;
	request.retention_binding_cookie = 41;
	rf_page_online_plan_destroy_v1(&f->plan);
	UT_ASSERT_EQ(rf_page_online_plan_create_v1(&request, &f->plan), RF_PAGE_PROOF_DETAIL_OK);
	if (!f->plan)
		return false;
	UT_ASSERT(rf_page_online_plan_bind_sources_v1(f->plan, sources, participants));
	for (unsigned n = 0; n < count; n++) {
		const ClusterPageWalBindingV1 *b = bindings[n];
		XLogReaderState reader = { 0 };
		union {
			DecodedXLogRecord record;
			char bytes[sizeof(DecodedXLogRecord) + sizeof(DecodedBkpBlock)];
		} storage = { 0 };
		RfDetachedRecordPlanV1 plan = { 0 };
		RfDetachedComponentPlanV1 *c = &plan.components[0];
		RfPageOnlineRecordIdentityV1 identity = { 0 };
		reader.record = &storage.record;
		reader.system_identifier = b->identity.system_identifier;
		reader.ReadRecPtr = storage.record.lsn = b->record_start;
		reader.EndRecPtr = storage.record.next_lsn = b->record_end;
		storage.record.header.xl_crc = b->record_crc;
		storage.record.header.xl_rmid = b->rmid;
		storage.record.header.xl_info = b->info;
		storage.record.blocks[0].in_use = true;
		storage.record.blocks[0].rlocator = b->identity.locator;
		storage.record.blocks[0].forknum = b->identity.forknum;
		storage.record.blocks[0].blkno = b->identity.blockno;
		plan.source_record = &reader;
		plan.preflight_complete = true;
		plan.component_count = 1;
		c->page_class = RF_PAGE_CLASS_ORDINARY;
		c->owner = RF_DETACHED_COMPONENT_PAGE_CODEC;
		c->before_kind = c->result_kind = RF_PAGE_STATE_PRESENT;
		c->before = n ? bindings[n - 1]->version : b->version;
		if (n == 0) {
			c->before.mutation_token = 60;
			c->edge_flags = RF_PAGE_EDGE_FULL_IMAGE_APPLY | RF_PAGE_EDGE_FULL_COVERAGE;
		}
		c->result = b->version;
		identity.record.system_identifier = b->identity.system_identifier;
		memcpy(identity.record.storage_uuid, b->identity.storage_uuid, 16);
		identity.record.origin_thread = b->source.claim.identity.origin_thread_id;
		identity.participant_index = participants == 2
											 && b->source.claim.identity.origin_thread_id
													== sources[1].claim.identity.origin_thread_id
										 ? 1
										 : 0;
		identity.record.timeline_id = b->source.timeline;
		identity.record.read_rec_ptr = b->record_start;
		identity.record.end_rec_ptr = b->record_end;
		identity.record.record_crc = b->record_crc;
		identity.record.rmid = b->rmid;
		identity.record.info = b->info;
		UT_ASSERT_EQ(rf_page_online_plan_queue_record_v1(f->plan, &plan, &identity),
					 RF_PAGE_PROOF_DETAIL_OK);
	}
	UT_ASSERT_EQ(rf_page_online_plan_seal_v1(f->plan), RF_PAGE_PROOF_DETAIL_OK);
	UT_ASSERT(rf_page_online_plan_target_v1(f->plan, 0, &target));
	if (!target.canonical_page)
		return false;
	memcpy(f->page.data, target.canonical_page, BLCKSZ);
	return true;
}

static ClusterPageWalBindingV1
replace_dependency(ReplaceFixture *f)
{
	ClusterPageWalBindingV1 foreign = f->old.last;
	foreign.source.claim.identity.origin_node_id = 1;
	foreign.source.claim.identity.origin_thread_id = 2;
	foreign.source.claim.identity.origin_owner_incarnation = 71;
	foreign.record_start
		= f->old.first.source.claim.identity.origin_thread_id == 2 ? f->old.first.record_end : 5;
	foreign.record_end = foreign.record_start + 4;
	foreign.version.mutation_token = 85;
	UT_ASSERT(cluster_pcm_local_pi_record_v1(f->old.local.resource, &foreign));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f->old.local.resource, &f->old.local));
	return foreign;
}

static void
replace_dependency_finish(ReplaceFixture *f, int refs)
{
	ResourceXSourceDrainWork work;
	ResourceXDecodedFrame request;
	ClusterPcmLocalPiSnapshotV1 local;
	ClusterPcmLocalPiFloorV1 floor;
	ClusterPageWalBindingV1 first, last;
	ClusterPcmResourceXMasterState *state = f->old.source.m.state;
	UT_ASSERT(cluster_page_wal_ref_read_v1(&state->pi_carrier.first, f->last.identity.locator,
										   MAIN_FORKNUM, f->last.identity.blockno, &first));
	UT_ASSERT(cluster_page_wal_ref_read_v1(&state->pi_carrier.last, f->last.identity.locator,
										   MAIN_FORKNUM, f->last.identity.blockno, &last));
	UT_ASSERT_EQ(first.version.mutation_token, 70);
	UT_ASSERT_EQ(first.record_start, 80);
	UT_ASSERT_EQ(last.version.mutation_token, 90);
	UT_ASSERT_EQ(last.record_end, 200);
	UT_ASSERT_EQ(last.source.claim.identity.origin_thread_id, 1);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f->old.local.resource, &local));
	UT_ASSERT(memcmp(&local, &f->old.local, sizeof(local)) == 0);
	UT_ASSERT_EQ(local.last.source.claim.identity.origin_thread_id, 2);
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f->last.source, &floor));
	UT_ASSERT_EQ(floor.floor, 80);
	UT_ASSERT_EQ(floor.bounded, 2);
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&local.last.source, &floor));
	UT_ASSERT_EQ(floor.unbounded, 1); /* Foreign first cannot supply this source's lower. */
	UT_ASSERT(replace_claim(&work));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f->block, 2, 7, &f->prepared, &f->finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	clean_send(&state->holder_status_intent.slot);
	clean_send(&state->holder_image_intent);
	request = replace_receipt(f);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	clean_send(&state->holder_status_intent.slot);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(replace_references, refs);
}
static bool
replace_without_foreign_DATA(const ClusterPcmLocalPiSnapshotV1 *scope)
{
	return scope->last.source.claim.identity.origin_thread_id == 1;
}
static bool
replace_without_carrier_DATA(const ClusterPcmLocalPiSnapshotV1 *scope)
{
	return scope->last.source.claim.identity.origin_thread_id == 2;
}

UT_TEST(test_covered_successor_keeps_earliest_ref_and_original_lms_work)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPageWalBindingV1 first, last;
	ClusterPcmLocalPiSnapshotV1 local;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	if (replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	UT_ASSERT_EQ(f.old.source.m.state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT(cluster_page_wal_ref_read_v1(&f.old.source.m.state->pi_carrier.first,
										   f.last.identity.locator, MAIN_FORKNUM,
										   f.last.identity.blockno, &first));
	UT_ASSERT_EQ(first.version.mutation_token, 70);
	UT_ASSERT(cluster_page_wal_ref_read_v1(&f.old.source.m.state->pi_carrier.last,
										   f.last.identity.locator, MAIN_FORKNUM,
										   f.last.identity.blockno, &last));
	UT_ASSERT_EQ(last.version.mutation_token, 90);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.old.local.resource, &local));
	UT_ASSERT(memcmp(&local, &f.old.local, sizeof(local)) == 0);
	UT_ASSERT(replace_claim(&work));
	UT_ASSERT_EQ(work.r4_record_generation, 87);
	UT_ASSERT_EQ(work.request.authority_generation, f.block.common.authority_generation);
	replace_end(&f);
}

UT_TEST(test_covered_pending_publication_keeps_transport_and_pi_separate)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPcmLocalPiFloorV1 floor;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	if (replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	UT_ASSERT(replace_claim(&work));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.old.source.m.state->holder_image_intent.state, RESOURCE_X_INTENT_SLOT_ARMED);
	clean_send(&f.old.source.m.state->holder_status_intent.slot);
	clean_send(&f.old.source.m.state->holder_image_intent);
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f.last.source, &floor));
	UT_ASSERT_EQ(floor.floor, 80);
	UT_ASSERT_EQ(floor.bounded, 2);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
	replace_end(&f);
}

static int capture_exit;
static uint64 capture_actual, capture_expected, capture_attempt;

void
cluster_wait_probe_report(const ClusterWaitProbeState *state, const ClusterWaitProbeReason *reason)
{
	if (state->site == 21) {
		capture_exit = reason->id;
		capture_actual = reason->actual;
		capture_expected = reason->expected;
		capture_attempt = state->request;
	}
}

UT_TEST(test_covered_replacement_waits_for_original_ack_callback)
{
	ReplaceFixture f;
	ClusterPcmResourceXMasterState before;
	if (!replace_start(&f, false)) {
		UT_ASSERT(false);
		return;
	}
	before = *f.old.source.m.state;
	capture_exit = 0;
	UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(capture_exit, 0);
	cluster_trace_tx_identity = true;
	UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_LOCAL_WAIT);
	cluster_trace_tx_identity = false;
	UT_ASSERT_EQ(capture_exit, 2101);
	UT_ASSERT_EQ(capture_actual, before.holder_status_intent.slot.state);
	UT_ASSERT_EQ(capture_expected, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT_EQ(capture_attempt, f.block.common.assertion_sequence);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	clean_send(&f.old.source.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_APPLIED);
	replace_end(&f);
}

UT_TEST(test_bad_full_page_or_source_never_drops_old_body)
{
	for (unsigned fault = 0; fault < 6; fault++) {
		ReplaceFixture f;
		ClusterPcmResourceXMasterState before;
		RfPageOnlinePlanV1 *plan;
		if (!replace_start(&f, true)) {
			UT_ASSERT(false);
			return;
		}
		before = *f.old.source.m.state;
		plan = f.plan;
		switch (fault) {
		case 0:
			((PageHeader)f.page.data)->pd_prune_xid++;
			break;
		case 1:
			f.last.source.claim.claim_sha256[0]++;
			break;
		case 2:
			f.last.version.segment_incarnation[0]++;
			break;
		case 3:
			f.last.record_crc++;
			break;
		case 4:
			f.plan = NULL;
			break;
		case 5:
			f.last.source.claim.identity.origin_owner_incarnation++;
			break;
		}
		UT_ASSERT(replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
		f.plan = plan;
		replace_end(&f);
	}
}

UT_TEST(test_direct_prepare_supersedes_quiet_pi)
{
	ReplaceFixture f;
	ClusterPcmResourceXMasterState before;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	before = *f.old.source.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_service_prepare_exact(
					 &f.block, 2, 7, &f.prepared, f.page.data, &f.last, 83, 61, 87, 61),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_revision, before.pi_carrier.pi_revision + 1);
	UT_ASSERT(memcmp(&before.pi_carrier.first, &f.old.source.m.state->pi_carrier.first,
					 sizeof(before.pi_carrier.first))
			  == 0);
	replace_end(&f);
}

UT_TEST(test_late_old_request_cannot_touch_successor_descriptor_or_refs)
{
	ReplaceFixture f;
	ClusterPcmResourceXMasterState before;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	if (replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	before = *f.old.source.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
					 &f.old.source.block, 2, 7, &f.old.source.prepared, f.old.source.page.data,
					 &f.old.last, 83, 61),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(clean_receive(&f.request) != RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	replace_end(&f);
}

UT_TEST(test_pending_error_keeps_original_lms_owner)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	if (replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	UT_ASSERT(replace_claim(&work));
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_BAD_STATE),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.old.source.m.state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
	UT_ASSERT(!replace_claim(&next));
	cluster_pcm_lock_resource_x_source_drain_content_released();
	UT_ASSERT(replace_claim(&next));
	UT_ASSERT(next.attempt_generation > work.attempt_generation);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
	replace_end(&f);
}

UT_TEST(test_data_during_pending_keeps_native_completion_responsibility)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	if (replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f.old, false));
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(f.old.source.m.state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
	UT_ASSERT(replace_claim(&work));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 0);
	replace_end(&f);
}

UT_TEST(test_successor_settlement_then_data_retires_each_owner_once)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXDecodedFrame request;
	ClusterPcmLocalPiFloorV1 floor;
	int refs;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	refs = replace_references;
	if (replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	UT_ASSERT_EQ(replace_references, refs);
	UT_ASSERT(replace_claim(&work));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.old.source.m.state->holder_status_intent.slot);
	clean_send(&f.old.source.m.state->holder_image_intent);
	request = replace_receipt(&f);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
	clean_send(&f.old.source.m.state->holder_status_intent.slot);
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f.old, false));
	UT_ASSERT_EQ(replace_references, refs - 4);
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f.last.source, &floor));
	UT_ASSERT_EQ(floor.floor, 0);
	UT_ASSERT_EQ(floor.bounded, 0);
	UT_ASSERT_EQ(f.old.source.m.state->holder_status.valid, 0);
	UT_ASSERT(!pi_retire(&f.old, false));
	UT_ASSERT_EQ(replace_references, refs - 4);
	replace_end(&f);
}

UT_TEST(test_pending_duplicate_and_failed_rearm_preserve_live_refs)
{
	ReplaceFixture f;
	ClusterPcmResourceXPiCarrier carrier;
	int refs;
	uint64 floor;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	if (replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	refs = replace_references;
	carrier = f.old.source.m.state->pi_carrier;
	UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(replace_references, refs);
	floor = f.old.source.m.state->holder_image_intent.first_armed_us;
	f.old.source.m.state->holder_image_intent.first_armed_us = UINT64_MAX - 1;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT(memcmp(&carrier, &f.old.source.m.state->pi_carrier, sizeof(carrier)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	UT_ASSERT_EQ(f.old.source.m.state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
	f.old.source.m.state->holder_image_intent.first_armed_us = floor;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(replace_references, refs);
	replace_end(&f);
}

static ReplaceFixture *replace_race;
static unsigned replace_lock_visits;
static void
replace_local_progress(void)
{
	ClusterPageWalBindingV1 next;
	if (++replace_lock_visits < 3) {
		object_entry_lock_hook = replace_local_progress;
		return;
	}
	next = replace_race->old.last;
	next.version.mutation_token = 95;
	next.record_start = 240;
	next.record_end = 250;
	UT_ASSERT(cluster_pcm_local_pi_record_v1(replace_race->old.local.resource, &next));
}

UT_TEST(test_local_pi_progress_after_proof_resamples_exact_handoff)
{
	ReplaceFixture f;
	ClusterPcmResourceXMasterState before;
	int refs;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	before = *f.old.source.m.state;
	refs = replace_references;
	replace_race = &f;
	replace_lock_visits = 0;
	object_entry_lock_hook = replace_local_progress;
	UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT_EQ(replace_lock_visits, 3);
	UT_ASSERT_EQ(replace_references, refs);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	object_entry_lock_hook = NULL;
	replace_race = NULL;
	replace_end(&f);
}

UT_TEST(test_cancel_after_new_ref_reservation_releases_only_temporary_owner)
{
	ReplaceFixture f;
	ClusterPcmResourceXMasterState before;
	int refs, allocations;
	volatile bool caught = false;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	before = *f.old.source.m.state;
	refs = replace_references;
	allocations = replace_allocations;
	replace_cancel_after_retain = true;
	PG_TRY();
	{
		(void)replace_prepare(&f);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT(!replace_cancel_after_retain);
	UT_ASSERT_EQ(replace_references, refs);
	UT_ASSERT_EQ(replace_allocations, allocations);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	replace_end(&f);
}

UT_TEST(test_unsettled_old_transport_keeps_original_capacity)
{
	ReplaceFixture f;
	ClusterPcmResourceXMasterState before;
	int refs;
	ResourceXTraceEvent rows[32];
	const ResourceXTraceEvent *blocked = NULL, *released = NULL;
	uint32 count;
	if (!replace_start_phase(&f, 0)) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT(
		cluster_pcm_lock_resource_x_trace_begin(&f.block.common.logical_assertion.resource, 1));
	before = *f.old.source.m.state;
	refs = replace_references;
	UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	UT_ASSERT_EQ(clean_receive(&f.request), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_lock_resource_x_trace_seal(1));
	count = cluster_pcm_lock_resource_x_trace_read(1, 0, rows, lengthof(rows));
	for (uint32 i = 0; i < count; i++) {
		if (rows[i].kind == RESOURCE_X_TRACE_APPLY
			&& rows[i].detail == RESOURCE_X_DELIVERY_TRACE_CARRIER_BUSY)
			blocked = &rows[i];
		if (rows[i].kind == RESOURCE_X_TRACE_APPLY
			&& rows[i].detail == RESOURCE_X_DELIVERY_TRACE_CARRIER_RELEASE)
			released = &rows[i];
	}
	UT_ASSERT(blocked && released);
	if (blocked && released) {
		UT_ASSERT(blocked < released
				  && resource_x_assertion_equal(&blocked->assertion, &released->assertion));
		UT_ASSERT_EQ(blocked->formation, released->formation);
		UT_ASSERT_EQ(blocked->master_session, released->master_session);
		UT_ASSERT_EQ(blocked->attempt, released->attempt);
		UT_ASSERT_EQ(blocked->base_generation, released->base_generation);
		UT_ASSERT_EQ(blocked->value[0], released->value[0]);
		UT_ASSERT_EQ(blocked->value[1], released->value[1]);
		UT_ASSERT_EQ(blocked->value[2], f.block.common.logical_assertion.requester_node);
		UT_ASSERT_EQ(blocked->value[3], f.block.common.assertion_sequence);
	}
	UT_ASSERT(cluster_pcm_lock_resource_x_trace_release(1));
	clean_send(&f.old.source.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(replace_references, refs);
	replace_end(&f);
}

UT_TEST(test_domain_floor_and_native_backstep_preserve_old_owner)
{
	for (unsigned fault = 0; fault < 8; fault++) {
		ReplaceFixture f;
		ClusterPcmResourceXMasterState before;
		int refs;
		uint64 session = ut_master_session;
		if (!replace_start(&f, true)) {
			UT_ASSERT(false);
			return;
		}
		switch (fault) {
		case 0:
			f.prepared.generation--;
			break;
		case 1:
			f.block.common.master_session_incarnation++;
			break;
		case 2:
			f.block.body.acquire_decision.resource_binding++;
			break;
		case 3:
			f.block.common.authority_generation--;
			f.block.common.base_authority_generation--;
			break;
		case 4:
			f.old.source.m.state->settlement_retry.retired_authority++;
			break;
		case 5:
			f.old.source.m.state->pi_carrier.pi_revision = UINT64_MAX - 1;
			break;
		case 6:
			f.block.body.acquire_decision.holders[0].boot_incarnation++;
			break;
		case 7:
			ut_master_session++;
			f.block.body.acquire_decision.holders[0].boot_incarnation = ut_master_session;
			break;
		}
		UT_ASSERT(replace_block_encode(&f));
		before = *f.old.source.m.state;
		refs = replace_references;
		UT_ASSERT(replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
		UT_ASSERT_EQ(replace_references, refs);
		ut_master_session = session;
		replace_end(&f);
	}
}

UT_TEST(test_foreign_local_wal_scope_cannot_disappear_in_replacement)
{
	ReplaceFixture f;
	ClusterPageWalBindingV1 foreign;
	ClusterPcmResourceXMasterState before;
	int refs;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	foreign = f.old.last;
	foreign.source.claim.identity.origin_node_id = 1;
	foreign.source.claim.identity.origin_thread_id = 2;
	foreign.source.claim.identity.origin_owner_incarnation = 71;
	foreign.record_start = 5;
	foreign.record_end = 9;
	foreign.version.mutation_token = 19;
	UT_ASSERT(cluster_pcm_local_pi_record_v1(f.old.local.resource, &foreign));
	before = *f.old.source.m.state;
	refs = replace_references;
	UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	replace_end(&f);
}

static bool
replace_only_old_data(const ClusterPcmLocalPiSnapshotV1 *scope)
{
	return scope->last.version.mutation_token == 80;
}

UT_TEST(test_data_covering_old_local_scope_cannot_retire_new_carrier)
{
	ReplaceFixture f;
	ClusterPcmResourceXPiCarrier before;
	int refs;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	if (replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	before = f.old.source.m.state->pi_carrier;
	refs = replace_references;
	local_pi_covered = true;
	local_pi_coverage_filter = replace_only_old_data;
	UT_ASSERT(!pi_retire(&f.old, false));
	UT_ASSERT(memcmp(&before, &f.old.source.m.state->pi_carrier, sizeof(before)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	local_pi_coverage_filter = NULL;
	UT_ASSERT(pi_retire(&f.old, false));
	UT_ASSERT_EQ(replace_references, refs - 4);
	UT_ASSERT_EQ(f.old.source.m.state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
	replace_end(&f);
}

UT_TEST(test_covered_writer_target_requires_its_own_native_quiet_receipt)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPcmOwnSnapshot quiet;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	f.block.common.target_mode = PCM_STATE_X;
	f.block.body.acquire_decision.required_holders_bitmap
		= f.block.body.acquire_decision.holders_bitmap & ~(UINT32_C(1) << 3);
	UT_ASSERT(replace_block_encode(&f));
	f.finished = f.prepared;
	f.finished.generation++;
	f.finished.pcm_state = PCM_STATE_N;
	f.finished.buffer_type = BUF_TYPE_PI;
	if (replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	UT_ASSERT(replace_claim(&work));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	quiet = f.finished;
	quiet.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(&f.block, 2, 7,
																			&f.finished, &quiet),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.completed.flags, 0);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 1);
	replace_end(&f);
}

UT_TEST(test_covered_foreign_dependency_keeps_both_scopes_until_DATA)
{
	ReplaceFixture f;
	ClusterPageWalBindingV1 foreign;
	ClusterPcmResourceXMasterState before;
	ClusterPcmLocalPiFloorV1 floor;
	int refs;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	foreign = replace_dependency(&f);
	if (!replace_dependency_plan(&f, true, &foreign, true)) {
		replace_end(&f);
		return;
	}
	refs = replace_references;
	if (replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	replace_dependency_finish(&f, refs);
	before = *f.old.source.m.state;
	local_pi_covered = true;
	local_pi_coverage_filter = replace_without_foreign_DATA;
	UT_ASSERT(!pi_retire(&f.old, false));
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	local_pi_coverage_filter = replace_without_carrier_DATA;
	UT_ASSERT(!pi_retire(&f.old, false));
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	local_pi_coverage_filter = NULL;
	UT_ASSERT(pi_retire(&f.old, false));
	UT_ASSERT_EQ(replace_references, refs - 4);
	UT_ASSERT_EQ(f.old.source.m.state->holder_image.valid, 0);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&foreign.source, &floor));
	UT_ASSERT_EQ(floor.unbounded, 0);
	UT_ASSERT_EQ(floor.bounded, 0);
	UT_ASSERT_EQ(floor.floor, 0);
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f.last.source, &floor));
	UT_ASSERT_EQ(floor.bounded, 0);
	UT_ASSERT_EQ(floor.floor, 0);
	UT_ASSERT(!pi_retire(&f.old, false));
	UT_ASSERT_EQ(replace_references, refs - 4);
	replace_end(&f);
}
static void
replace_non_source_foreign_pi(bool same_resident)
{
	ReplaceFixture f;
	ClusterPageWalBindingV1 foreign;
	ClusterPcmResourceXMasterState *state;
	ClusterPcmResourceXPiCarrier old;
	ClusterPcmResourceXLocalPiBody body;
	ClusterPcmLocalPiSnapshotV1 local;
	ClusterPcmOwnSnapshot quiet;
	ResourceXDecodedFrame ack, receipt;
	ResourceXSourceDrainWork work;
	ResourceXApplyResult result;
	int refs;

	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	state = f.old.source.m.state;
	old = state->pi_carrier;
	foreign = replace_dependency(&f);
	if (same_resident)
		f.last = f.old.last;
	f.block.common.target_mode = PCM_STATE_X;
	f.block.body.acquire_decision.source_node = 2;
	f.block.body.acquire_decision.required_holders_bitmap
		= f.block.body.acquire_decision.holders_bitmap & ~(UINT32_C(1) << 3);
	f.prepared.semantic_buf_state = BM_TAG_VALID | BM_VALID;
	if (!replace_block_encode(&f)) {
		UT_ASSERT(false);
		goto done;
	}
	refs = replace_references;
	if (!replace_dependency_plan(&f, true, &foreign, false)) {
		UT_ASSERT(false);
		goto done;
	}
	UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(replace_references, refs);
	if (!replace_dependency_plan(&f, true, &foreign, true)) {
		UT_ASSERT(false);
		goto done;
	}
	/* This resident page is the actual capture input, including its unused bytes. */
	if (same_resident)
		f.page = f.old.source.page;
	result = replace_prepare(&f);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		goto done;
	UT_ASSERT(replace_claim(&work));
	f.finished = f.prepared;
	f.finished.generation++;
	f.finished.pcm_state = PCM_STATE_N;
	f.finished.buffer_type = BUF_TYPE_PI;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	quiet = f.finished;
	quiet.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(&f.block, 2, 7,
																			&f.finished, &quiet),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_holder_status_exact(&f.block.common.logical_assertion, &ack),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!ack.body.acquire_witness.has_source_proof);
	clean_send(&state->holder_status_intent.slot);
	clean_send(&state->holder_image_intent);
	receipt = replace_receipt(&f);
	UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(state->holder_image.valid, RESOURCE_X_HOLDER_LOCAL_PI);
	memcpy(&body, state->holder_image.payload, sizeof(body));
	UT_ASSERT(memcmp(body.page, f.old.source.page.data, BLCKSZ) == 0);
	UT_ASSERT(memcmp(&old.first, &state->pi_carrier.first, sizeof(old.first)) == 0);
	UT_ASSERT(memcmp(&old.last, &state->pi_carrier.last, sizeof(old.last)) == 0);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.old.local.resource, &local));
	UT_ASSERT(cluster_page_wal_same_mutation_v1(&local.last, &foreign));
	clean_send(&state->holder_status_intent.slot);
	if (!same_resident) {
		/* No transport owns this seal. The retained page is not evidence
		 * for the resident mutation or its independent local WAL scope. */
		UT_ASSERT(!cluster_page_wal_same_mutation_v1(&f.last, &body.last));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&quiet, body.page),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(replace_references, refs);
	}
	if (same_resident) {
		ClusterPcmOwnSnapshot released = quiet;
		released.reservation_token++;
		UT_ASSERT(body.covered_local_revision == local.revision && local.revision != 0);
		UT_ASSERT(!cluster_page_wal_same_mutation_v1(&f.last, &local.last));
		UT_ASSERT(cluster_pcm_lock_resource_x_quiet_pi_exact(7, &released, &f.last, f.page.data));
		UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(7, &released, &foreign, f.page.data));
		UT_ASSERT(memcmp(body.page, f.page.data, BLCKSZ) == 0);
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&quiet, f.page.data),
			RESOURCE_X_APPLY_APPLIED);
		f.page.data[BLCKSZ - 1] ^= 1;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&quiet, f.page.data),
			RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		f.page.data[BLCKSZ - 1] ^= 1;
	}
	local_pi_covered = true;
	local_pi_coverage_filter = replace_without_foreign_DATA;
	UT_ASSERT(!pi_retire(&f.old, false));
	local_pi_coverage_filter = replace_without_carrier_DATA;
	UT_ASSERT(!pi_retire(&f.old, false));
	UT_ASSERT_EQ(replace_references, refs);
	if (same_resident) {
		/* A later local PI is independently recorded and was absent from the sealed plan. */
		foreign.record_start = foreign.record_end;
		foreign.record_end++;
		foreign.version.mutation_token++;
		UT_ASSERT(cluster_pcm_local_pi_record_v1(f.old.local.resource, &foreign));
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.old.local.resource, &f.old.local));
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&quiet, f.page.data),
			RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(replace_references, refs);
	}
	local_pi_coverage_filter = NULL;
	UT_ASSERT(pi_retire(&f.old, false));
	UT_ASSERT_EQ(replace_references, refs - 4);
done:
	replace_end(&f);
}

UT_TEST(test_non_source_revoke_keeps_covered_foreign_local_PI)
{
	replace_non_source_foreign_pi(false);
}

UT_TEST(test_resident_current_accepts_only_the_proven_dual_scope_LOCAL_PI)
{
	replace_non_source_foreign_pi(true);
}

UT_TEST(test_uncovered_foreign_record_or_first_keeps_original_body)
{
	for (unsigned fault = 0; fault < 4; fault++) {
		ReplaceFixture f;
		ClusterPageWalBindingV1 foreign;
		ClusterPcmResourceXMasterState before;
		int refs, allocations;
		if (!replace_start(&f, true)) {
			UT_ASSERT(false);
			return;
		}
		foreign = replace_dependency(&f);
		if (!replace_dependency_plan(&f, fault != 0, &foreign, fault != 1)) {
			replace_end(&f);
			return;
		}
		if (fault >= 2) {
			foreign.source.claim.identity.origin_owner_incarnation += fault == 2;
			foreign.record_crc += fault == 3;
			UT_ASSERT(cluster_pcm_local_pi_record_v1(f.old.local.resource, &foreign));
		}
		before = *f.old.source.m.state;
		refs = replace_references;
		allocations = replace_allocations;
		UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
		UT_ASSERT_EQ(replace_references, refs);
		UT_ASSERT_EQ(replace_allocations, allocations);
		replace_end(&f);
	}
}
UT_TEST(test_foreign_dependency_waits_for_real_old_ACK_completion)
{
	ReplaceFixture f;
	ClusterPageWalBindingV1 foreign;
	ResourceXIntentSlot ack;
	ClusterPcmResourceXMasterState before;
	int refs;
	if (!replace_start(&f, false)) {
		UT_ASSERT(false);
		return;
	}
	foreign = replace_dependency(&f);
	if (!replace_dependency_plan(&f, true, &foreign, true)) {
		replace_end(&f);
		return;
	}
	ack = clean_stage(&f.old.source.m.state->holder_status_intent.slot);
	before = *f.old.source.m.state;
	refs = replace_references;
	UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&ack, true,
																			++fake_pcm_clock_us));
	if (replace_prepare(&f) != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	replace_dependency_finish(&f, refs);
	replace_end(&f);
}
UT_TEST(test_foreign_dependency_cancel_releases_only_temporary_reference)
{
	ReplaceFixture f;
	ClusterPageWalBindingV1 foreign;
	ClusterPcmResourceXMasterState before;
	int refs, allocations;
	volatile bool caught = false;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	foreign = replace_dependency(&f);
	if (!replace_dependency_plan(&f, true, &foreign, true)) {
		replace_end(&f);
		return;
	}
	before = *f.old.source.m.state;
	refs = replace_references;
	allocations = replace_allocations;
	replace_cancel_after_retain = true;
	PG_TRY();
	{
		(void)replace_prepare(&f);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT(!replace_cancel_after_retain);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	UT_ASSERT_EQ(replace_allocations, allocations);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	replace_cancel_after_retain = false;
	replace_end(&f);
}
UT_TEST(test_foreign_scope_progress_after_coverage_resamples_handoff)
{
	ReplaceFixture f;
	ClusterPageWalBindingV1 foreign;
	ClusterPcmResourceXMasterState before;
	int refs;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	foreign = replace_dependency(&f);
	if (!replace_dependency_plan(&f, true, &foreign, true)) {
		replace_end(&f);
		return;
	}
	before = *f.old.source.m.state;
	refs = replace_references;
	replace_race = &f;
	replace_lock_visits = 0;
	object_entry_lock_hook = replace_local_progress;
	UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT_EQ(replace_lock_visits, 3);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	object_entry_lock_hook = NULL;
	replace_race = NULL;
	replace_end(&f);
}
UT_TEST(test_covered_dependency_does_not_relabel_the_carrier_WAL_source)
{
	for (int cut = 0; cut < 5; cut++) {
		bool writer = cut != 0;
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		ClusterPageWalBindingV1 foreign;
		ClusterPcmResourceXPiCarrier old;
		ClusterPcmResourceXMasterState *state;
		ClusterPageWalBindingV1 retained;
		ClusterPcmLocalPiFloorV1 floor;
		ResourceXDecodedFrame receipt, image;
		ClusterPcmOwnSnapshot prepared, quiet;
		ResourceXAcquireSSourceState phase;
		ResourceXApplyResult result;
		int32 id;
		int refs;

		if (cut == 1 || cut == 3) {
			/* The old X holder settled X->N, then reacquired X without
			 * a local mutation. Its next native receipt is a later generation. */
			memset(&f, 0, sizeof(f));
			if (!pi_start_target_service_connection(&f.old, true, 2, PCM_STATE_X, PCM_STATE_X, 0,
													2)) {
				UT_ASSERT(false);
				return;
			}
			quiet = f.old.source.finished;
			quiet.flags = 0;
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(
							 &f.old.source.block, 2, 7, &f.old.source.finished, &quiet),
						 RESOURCE_X_APPLY_APPLIED);
			f.block = f.old.source.block;
			f.old.source.done.has_acquire_decision = true;
			f.old.source.done.payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
			clean_send(&f.old.source.m.state->holder_status_intent.slot);
			clean_send(&f.old.source.m.state->holder_image_intent);
			receipt = replace_receipt(&f);
			UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
			clean_send(&f.old.source.m.state->holder_status_intent.slot);
			f.block.common.logical_assertion.requester_node = 3;
			f.block.common.assertion_sequence++;
			f.block.common.base_authority_generation = f.block.common.authority_generation++;
			f.block.body.acquire_decision.enqueue_order++;
			f.block.body.acquire_decision.source_service_generation++;
			f.block.body.acquire_decision.episode.requester_incarnation = 103;
			f.prepared = f.old.source.prepared;
			f.prepared.generation = quiet.generation + 1;
			f.last = f.old.last;
			f.last.record_start = 160;
			f.last.record_end = 200;
			f.last.version.mutation_token = 90;
		} else if (!replace_start(&f, true)) {
			UT_ASSERT(false);
			return;
		}
		foreign = replace_dependency(&f);
		f.last.source = foreign.source;
		f.prepared.semantic_buf_state = BM_VALID | BM_TAG_VALID;
		f.finished = f.prepared;
		f.finished.flags = 0;
		if (writer) {
			f.block.common.target_mode = PCM_STATE_X;
			f.block.body.acquire_decision.required_holders_bitmap
				= f.block.body.acquire_decision.holders_bitmap & ~(UINT32_C(1) << 3);
			UT_ASSERT(replace_block_encode(&f));
			f.finished.generation++;
			f.finished.flags = PCM_OWN_FLAG_REVOKING;
			f.finished.buffer_type = BUF_TYPE_PI;
			f.finished.pcm_state = PCM_STATE_N;
		}
		state = f.old.source.m.state;
		old = state->pi_carrier;
		refs = replace_references;
		if (!replace_dependency_plan(&f, false, &foreign, true)) {
			replace_end(&f);
			return;
		}
		UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT(memcmp(&old, &state->pi_carrier, sizeof(old)) == 0);
		if (!replace_dependency_plan(&f, true, &foreign, true)) {
			replace_end(&f);
			return;
		}
		result = replace_prepare(&f);
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		if (result != RESOURCE_X_APPLY_APPLIED) {
			replace_end(&f);
			continue;
		}
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(
						 &f.block, 2, &id, &prepared, &image, &phase),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(phase, RESOURCE_X_ACQUIRE_S_SOURCE_PENDING);
		UT_ASSERT(cluster_page_wal_same_mutation_v1(
			&image.body.acquire_image.original_image.page_wal, &f.last));
		UT_ASSERT(memcmp(image.body.acquire_image.original_image.page_bytes, f.page.data, BLCKSZ)
				  == 0);
		UT_ASSERT(replace_claim(&work));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
						 &f.block, 2, 7, &f.prepared, &f.finished),
					 RESOURCE_X_APPLY_APPLIED);
		if (writer) {
			quiet = f.finished;
			quiet.flags = 0;
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(
							 &f.block, 2, 7, &f.finished, &quiet),
						 RESOURCE_X_APPLY_APPLIED);
		}
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						 &work, RESOURCE_X_APPLY_APPLIED),
					 RESOURCE_X_APPLY_APPLIED);
		if (cut == 3) {
			/* A covered DATA receipt can release WAL refs before either
			 * transport callback. The immutable image and native work survive. */
			local_pi_covered = true;
			UT_ASSERT(pi_retire(&f.old, false));
			UT_ASSERT_EQ(state->pi_carrier.pi_refs, 0);
			UT_ASSERT_EQ(state->pi_carrier.foreign_image_revision, 0);
			UT_ASSERT_EQ(replace_references, refs - 4);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(
							 &f.block, 2, &id, &prepared, &image, &phase),
						 RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(phase, RESOURCE_X_ACQUIRE_S_SOURCE_PUBLISHED);
		}
		clean_send(&state->holder_status_intent.slot);
		clean_send(&state->holder_image_intent);
		receipt = replace_receipt(&f);
		UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
		clean_send(&state->holder_status_intent.slot);
		if (cut == 3) {
			UT_ASSERT_EQ(state->holder_image.valid, 0);
			UT_ASSERT_EQ(replace_references, refs - 4);
			replace_end(&f);
			continue;
		}
		UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
		UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
		UT_ASSERT_EQ(state->holder_image.valid,
					 writer ? RESOURCE_X_HOLDER_LOCAL_PI : RESOURCE_X_HOLDER_PAIR_PUBLISHED);
		UT_ASSERT(memcmp(&old.first, &state->pi_carrier.first, sizeof(old.first)) == 0);
		UT_ASSERT(memcmp(&old.last, &state->pi_carrier.last, sizeof(old.last)) == 0);
		UT_ASSERT(cluster_page_wal_ref_read_v1(&state->pi_carrier.last, f.last.identity.locator,
											   MAIN_FORKNUM, f.last.identity.blockno, &retained));
		UT_ASSERT(cluster_page_wal_same_mutation_v1(&retained, &f.old.last));
		if (writer)
			UT_ASSERT_EQ(
				cluster_pcm_lock_resource_x_resident_image_preserved_exact(&quiet, f.page.data),
				RESOURCE_X_APPLY_APPLIED);
		if (cut == 4) {
			/* Reacquired S becomes a non-source under the next X authority. */
			f.block.common.assertion_sequence++;
			f.block.common.base_authority_generation = f.block.common.authority_generation++;
			f.block.body.acquire_decision.enqueue_order++;
			f.block.body.acquire_decision.source_service_generation++;
			f.block.body.acquire_decision.source_node = 2;
			f.block.body.acquire_decision.holders[0].grant_generation
				= f.block.common.base_authority_generation;
			f.prepared.generation = quiet.generation + 1;
			f.prepared.reservation_token++;
			f.finished = f.prepared;
			f.finished.generation++;
			f.finished.pcm_state = PCM_STATE_N;
			f.finished.buffer_type = BUF_TYPE_PI;
			UT_ASSERT(replace_block_encode(&f));
			result = replace_prepare(&f);
			UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
			if (result != RESOURCE_X_APPLY_APPLIED) {
				replace_end(&f);
				continue;
			}
			if (!replace_claim(&work))
				UT_ASSERT(replace_claim(&work));
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
							 &f.block, 2, 7, &f.prepared, &f.finished),
						 RESOURCE_X_APPLY_APPLIED);
			quiet = f.finished;
			quiet.flags = 0;
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(
							 &f.block, 2, 7, &f.finished, &quiet),
						 RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
							 &work, RESOURCE_X_APPLY_APPLIED),
						 RESOURCE_X_APPLY_APPLIED);
			clean_send(&state->holder_status_intent.slot);
			clean_send(&state->holder_image_intent);
			receipt = replace_receipt(&f);
			UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
			clean_send(&state->holder_status_intent.slot);
			UT_ASSERT_EQ(state->holder_image.valid, RESOURCE_X_HOLDER_LOCAL_PI);
			UT_ASSERT_EQ(
				cluster_pcm_lock_resource_x_resident_image_preserved_exact(&quiet, f.page.data),
				RESOURCE_X_APPLY_APPLIED);
		}
		local_pi_covered = true;
		local_pi_coverage_filter = replace_without_foreign_DATA;
		UT_ASSERT(!pi_retire(&f.old, writer));
		local_pi_coverage_filter = replace_without_carrier_DATA;
		UT_ASSERT(!pi_retire(&f.old, writer));
		UT_ASSERT_EQ(replace_references, refs);
		UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f.old.first.source, &floor));
		UT_ASSERT_EQ(floor.floor, f.old.first.record_start);
		UT_ASSERT_EQ(floor.bounded, 2);
		UT_ASSERT(cluster_pcm_local_pi_floor_v1(&foreign.source, &floor));
		UT_ASSERT_EQ(floor.unbounded, 1);
		local_pi_coverage_filter = NULL;
		UT_ASSERT(pi_retire(&f.old, writer));
		UT_ASSERT_EQ(replace_references, refs - 4);
		UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f.old.first.source, &floor));
		UT_ASSERT_EQ(floor.bounded, 0);
		replace_end(&f);
	}
}

UT_TEST(test_covered_IMAGE_with_only_the_first_claim_on_another_thread)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPageWalBindingV1 foreign;
	ClusterPcmResourceXPiCarrier old;
	ClusterPcmResourceXMasterState *state;
	ClusterPcmOwnSnapshot quiet;
	ResourceXDecodedFrame receipt, image;
	ResourceXAcquireSSourceState phase;
	ClusterPcmOwnSnapshot prepared;
	ResourceXApplyResult result;
	int32 id;
	bool ready;
	int refs;

	replace_mixed_origin = true;
	ready = replace_start(&f, true);
	replace_mixed_origin = false;
	if (!ready) {
		UT_ASSERT(false);
		return;
	}
	state = f.old.source.m.state;
	old = state->pi_carrier;
	refs = replace_references;
	UT_ASSERT(cluster_page_wal_ref_read_v1(&old.first, f.last.identity.locator, MAIN_FORKNUM,
										   f.last.identity.blockno, &f.old.first));
	UT_ASSERT_EQ(f.old.first.source.claim.identity.origin_thread_id, 2);
	foreign = replace_dependency(&f);
	UT_ASSERT_EQ(f.last.source.claim.identity.origin_thread_id, 1);
	if (!replace_dependency_plan(&f, true, &foreign, true)) {
		replace_end(&f);
		return;
	}
	f.block.common.target_mode = PCM_STATE_X;
	f.block.body.acquire_decision.required_holders_bitmap
		= f.block.body.acquire_decision.holders_bitmap & ~(UINT32_C(1) << 3);
	UT_ASSERT(replace_block_encode(&f));
	f.prepared.semantic_buf_state = BM_TAG_VALID | BM_VALID;
	f.finished = f.prepared;
	f.finished.generation++;
	f.finished.pcm_state = PCM_STATE_N;
	f.finished.buffer_type = BUF_TYPE_PI;
	UT_ASSERT_EQ(replace_prepare(&f), RESOURCE_X_APPLY_APPLIED);
	result = cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(&f.block, 2, &id,
																		 &prepared, &image, &phase);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED) {
		replace_end(&f);
		return;
	}
	if (!replace_claim(&work)) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	quiet = f.finished;
	quiet.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(&f.block, 2, 7,
																			&f.finished, &quiet),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	clean_send(&state->holder_status_intent.slot);
	clean_send(&state->holder_image_intent);
	receipt = replace_receipt(&f);
	UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
	clean_send(&state->holder_status_intent.slot);
	UT_ASSERT_EQ(state->holder_image.valid, RESOURCE_X_HOLDER_LOCAL_PI);
	pi_abort_unissued(&quiet, 3);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&quiet, f.page.data),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&old.first, &state->pi_carrier.first, sizeof(old.first)) == 0);
	UT_ASSERT(memcmp(&old.last, &state->pi_carrier.last, sizeof(old.last)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	replace_end(&f);
}

UT_TEST(test_ordinary_forward_retains_service_without_releasing_old_PI)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPcmResourceXPiCarrier before;
	int refs;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	before = f.old.source.m.state->pi_carrier;
	refs = replace_references;
	ResourceXApplyResult result
		= cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&before, &f.old.source.m.state->pi_carrier, sizeof(before)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	if (result == RESOURCE_X_APPLY_APPLIED) {
		ResourceXDecodedFrame retained;
		UT_ASSERT(replace_claim(&work));
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_s_source_drain_snapshot_exact(&work, &retained),
			RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(memcmp(&retained.common, &f.block.common, sizeof(retained.common)) == 0);
		UT_ASSERT(memcmp(&retained.body.acquire_decision, &f.block.body.acquire_decision,
						 sizeof(retained.body.acquire_decision))
				  == 0);
	}
	replace_end(&f);
}


UT_TEST(test_parked_forward_coverage_consumes_the_original_claim)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next;
	int refs;
	ResourceXApplyResult result;
	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	refs = replace_references;
	result = cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED || !replace_claim(&work)) {
		replace_end(&f);
		return;
	}
#ifdef CLUSTER_PCM_SOURCE_COVERAGE_JOB_V1
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_coverage_claim_exact(&work, &f.block, true, false),
		RESOURCE_X_APPLY_APPLIED);
	result = cluster_pcm_lock_resource_x_acquire_s_source_covered_capture_exact(
		&work, 7, &f.prepared, f.page.data, &f.last, 83, 61,
		&(ClusterPcmSourceCoverage){ .page = f.plan }, NULL, NULL);
#else
	result = cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
		&work, 7, &f.prepared, f.page.data, &f.last, 83, 61, true);
#endif
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result == RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 1);
		UT_ASSERT_EQ(replace_references, refs);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						 &work, RESOURCE_X_APPLY_BAD_STATE),
					 RESOURCE_X_APPLY_APPLIED);
		cluster_pcm_lock_resource_x_source_drain_content_released();
		if (!replace_claim(&next))
			UT_ASSERT(replace_claim(&next));
		UT_ASSERT(resource_x_assertion_equal(&next.request.logical_assertion,
											 &work.request.logical_assertion));
		UT_ASSERT_EQ(next.attempt_generation, work.attempt_generation + 2);
	}
	replace_end(&f);
}

static uint32 pi_observed_outcomes[CLUSTER_PI_OUTCOME_COUNT];
static BufferTag pi_observed_tag;

static void
pi_observe_outcome(const BufferTag *tag, ClusterPiTraceOutcome outcome)
{
	if (tag != NULL && BufferTagsEqual(tag, &pi_observed_tag))
		pi_observed_outcomes[outcome]++;
}

/* A new FORWARD owns a single claimed attempt.  Use its real capture entry
 * with no coverage job or WAL history input. */
static void
capture_new_version(uint64 token, bool newer)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPcmResourceXMasterState before;
	ResourceXApplyResult result;
	ClusterPcmLocalPiSnapshotV1 after;
	ClusterPiVersionEvents events;
	int refs;

	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	result = cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED || !replace_claim(&work)) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	/* The bytes and held references survive recycling. No historical
	 * record or decoded graph remains available when the FORWARD runs. */
	rf_page_online_plan_destroy_v1(&f.plan);
	before = *f.old.source.m.state;
	refs = replace_references;
	f.last.version.mutation_token = token;
	((PageHeader)f.page.data)->pd_block_scn = token;
	events = cluster_pcm_pi_version_events();
	pi_observed_tag = f.old.local.resource;
	memset(pi_observed_outcomes, 0, sizeof(pi_observed_outcomes));
	cluster_pcm_pi_trace_hook = pi_observe_outcome;
	result = cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
		&work, 7, &f.prepared, f.page.data, &f.last, 83, 61, true);
	if (newer) {
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 1);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_revision,
					 before.pi_carrier.pi_revision + 1);
		UT_ASSERT(cluster_page_wal_ref_read_v1(&f.old.source.m.state->pi_carrier.last,
											   f.last.identity.locator, f.last.identity.forknum,
											   f.last.identity.blockno, &after.last));
		UT_ASSERT(cluster_page_wal_same_mutation_v1(&f.last, &after.last));
		/* Endpoints alone cannot exclude an intermediate WAL source. */
		ClusterWalSourceRef middle = f.last.source;
		ClusterPcmLocalPiFloorV1 floor;
		middle.claim.identity.origin_node_id = 2;
		middle.claim.identity.origin_thread_id = 3;
		middle.claim.identity.origin_owner_incarnation = 73;
		UT_ASSERT(cluster_pcm_local_pi_floor_v1(&middle, &floor));
		UT_ASSERT(floor.unbounded > 0);
		UT_ASSERT(memcmp(&before.pi_carrier.first, &f.old.source.m.state->pi_carrier.first,
						 sizeof(before.pi_carrier.first))
				  == 0);
	} else {
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	}
	cluster_pcm_pi_trace_hook = NULL;
	UT_ASSERT_EQ(pi_observed_outcomes[newer ? CLUSTER_PI_SUPERSEDE
											: (scn_local(token) == 80 ? CLUSTER_PI_REPLACE_REFUSED
																	  : CLUSTER_PI_REVERSE)],
				 1);
	UT_ASSERT_EQ(pi_observed_outcomes[CLUSTER_PI_RELEASE_HOLDER]
					 + pi_observed_outcomes[CLUSTER_PI_CLEAR_MASTER],
				 0);
	UT_ASSERT_EQ(cluster_pcm_pi_version_events().supersede_not_newer,
				 events.supersede_not_newer + !newer);
	UT_ASSERT_EQ(cluster_pcm_pi_version_events().superseded, events.superseded + newer);
	UT_ASSERT_EQ(replace_references, refs);
	replace_end(&f);
}

UT_TEST(test_requester_orders_received_page_against_held_pi)
{
	ReplaceFixture f;
	PGAlignedBlock page;
	ClusterPageDataTargetV1 target;
	BufferTag tag;
	uint64 revision;
	int refs;

	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	tag = f.old.local.resource;
	revision = f.old.source.m.state->pi_carrier.pi_revision;
	refs = replace_references;
	for (int fault = 0; fault < 7; fault++) {
		target.database_incarnation = f.old.last.source.claim.database_incarnation;
		target.identity = f.old.last.identity;
		target.version = f.old.last.version;
		memcpy(page.data, f.old.source.page.data, BLCKSZ);
		switch (fault) {
		case 0:
			break;
		case 1:
			target.version.mutation_token++;
			break;
		case 2:
			target.version.mutation_token--;
			break;
		case 3:
			target.database_incarnation++;
			break;
		case 4:
			target.version.segment_incarnation[0] ^= 1;
			break;
		case 5:
			((PageHeader)page.data)->pd_prune_xid++;
			break;
		case 6:
			target.identity.blockno++;
			break;
		}
		((PageHeader)page.data)->pd_block_scn = target.version.mutation_token;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_predecessor_version(&tag, &target, page.data, true),
			fault < 2 ? RESOURCE_X_APPLY_APPLIED : RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	}
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_revision, revision);
	UT_ASSERT_EQ(replace_references, refs);
	replace_end(&f);
}

UT_TEST(test_newer_page_supersedes_quiet_pi_without_plan)
{
	capture_new_version(90, true);
}
UT_TEST(test_equal_logical_time_preserves_quiet_pi)
{
	capture_new_version((UINT64_C(1) << 56) | 80, false);
}
UT_TEST(test_older_logical_time_preserves_quiet_pi)
{
	capture_new_version((UINT64_C(1) << 56) | 79, false);
}

UT_TEST(test_resident_handoff_checks_layout_independently_of_disk_checksum)
{
	for (int fault = 0; fault < 4; fault++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		ClusterPcmResourceXMasterState before;
		int refs;

		if (!replace_start(&f, true)) {
			UT_ASSERT(false);
			return;
		}
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61),
			RESOURCE_X_APPLY_APPLIED);
		if (!replace_claim(&work)) {
			UT_ASSERT(false);
			replace_end(&f);
			return;
		}
		before = *f.old.source.m.state;
		refs = replace_references;
		replace_checksums = fault >= 2;
		if (fault == 0)
			((PageHeader)f.page.data)->pd_lower = BLCKSZ + 1;
		else if (fault == 1)
			((PageHeader)f.page.data)->pd_checksum = 1;
		else {
			PageHeader page = (PageHeader)f.page.data;
			page->pd_checksum = pg_checksum_page(f.page.data, f.last.identity.blockno);
			if (fault == 2) {
				/* A dirty resident page still has the checksum of the previous write. */
				f.page.data[BLCKSZ - 1] ^= 1;
				UT_ASSERT(page->pd_checksum
						  != pg_checksum_page(f.page.data, f.last.identity.blockno));
			}
		}
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
						 &work, 7, &f.prepared, f.page.data, &f.last, 83, 61, true),
					 fault == 0 ? RESOURCE_X_APPLY_RECOVERY_BLOCKED : RESOURCE_X_APPLY_APPLIED);
		if (fault == 0)
			UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
		else
			UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_revision,
						 before.pi_carrier.pi_revision + 1);
		replace_checksums = false;
		UT_ASSERT_EQ(replace_references, refs);
		replace_end(&f);
	}
}

static void
seed_btree_hint_fpi(Page page, ClusterPageWalBindingV1 *binding)
{
	PageHeader h = (PageHeader)page;
	IndexTupleData tuple = { 0 };

	binding->rmid = RM_XLOG_ID;
	binding->info = XLOG_FPI_FOR_HINT;
	h->pd_special = BLCKSZ - MAXALIGN(sizeof(BTPageOpaqueData));
	h->pd_upper = h->pd_special - MAXALIGN(sizeof(tuple));
	h->pd_lower = SizeOfPageHeaderData + sizeof(ItemIdData);
	BTPageGetOpaque(page)->btpo_flags = BTP_LEAF;
	ItemIdSetNormal(&h->pd_linp[0], h->pd_upper, sizeof(tuple));
	tuple.t_info = sizeof(tuple);
	memcpy(page + h->pd_upper, &tuple, sizeof(tuple));
}

enum ResidentTestPage {
	TEST_EMPTY_LEAF,
	TEST_LEAF,
	TEST_INTERNAL,
	TEST_META,
	TEST_HEAP,
	TEST_SEQUENCE,
	TEST_RAW,
	TEST_INVALID
};
static enum ResidentTestPage resident_test_page;

static void
seed_managed_page(Page page, ClusterPageWalBindingV1 *binding)
{
	PageHeader h = (PageHeader)page;
	BTPageOpaque opaque;

	seed_btree_hint_fpi(page, binding);
	opaque = BTPageGetOpaque(page);
	switch (resident_test_page) {
	case TEST_EMPTY_LEAF:
		h->pd_lower = SizeOfPageHeaderData;
		h->pd_upper = h->pd_special;
		break;
	case TEST_INTERNAL:
		opaque->btpo_flags = 0;
		opaque->btpo_level = 1;
		break;
	case TEST_META:
		h->pd_lower = SizeOfPageHeaderData + MAXALIGN(sizeof(BTMetaPageData));
		h->pd_upper = h->pd_special;
		((BTMetaPageData *)PageGetContents(page))->btm_magic = BTREE_MAGIC;
		opaque->btpo_flags = BTP_META;
		break;
	case TEST_HEAP:
	case TEST_SEQUENCE:
	case TEST_RAW:
		h->pd_special
			= resident_test_page == TEST_SEQUENCE ? BLCKSZ - MAXALIGN(sizeof(uint32)) : BLCKSZ;
		h->pd_upper = h->pd_special - MAXALIGN(MinHeapTupleSize);
		ItemIdSetNormal(&h->pd_linp[0], h->pd_upper, MAXALIGN(MinHeapTupleSize));
		((HeapTupleHeader)(page + h->pd_upper))->t_hoff = MAXALIGN(MinHeapTupleSize);
		if (resident_test_page == TEST_SEQUENCE)
			((sequence_magic *)(page + h->pd_special))->magic = SEQ_MAGIC;
		break;
	case TEST_INVALID:
		h->pd_lower = h->pd_upper + sizeof(ItemIdData);
		break;
	case TEST_LEAF:
		break;
	}
}

static void
check_resident_handoff(enum ResidentTestPage kind)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	PGAlignedBlock copy;
	PageHeader h = (PageHeader)copy.data;
	bool ready;

	resident_test_page = kind;
	pi_seed_page = seed_managed_page;
	ready = replace_start(&f, true);
	pi_seed_page = NULL;
	if (!ready) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61),
				 RESOURCE_X_APPLY_APPLIED);
	if (!replace_claim(&work)) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	memcpy(copy.data, f.old.source.page.data, BLCKSZ);
	/* A failed capture leaves the initial claim available for the next probe. */
	{
		Size offsets[] = { offsetof(PageHeaderData, pd_upper), SizeOfPageHeaderData, h->pd_upper,
						   h->pd_special };
		for (unsigned i = 0; i < lengthof(offsets); i++) {
			if (offsets[i] >= BLCKSZ || (i == 1 && offsets[i] == h->pd_lower))
				continue;
			copy.data[offsets[i]] ^= 1;
			UT_ASSERT_EQ(
				cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
					&work, 7, &f.prepared, copy.data, &f.old.last, 83, 61, kind != TEST_RAW),
				RESOURCE_X_APPLY_RECOVERY_BLOCKED);
			copy.data[offsets[i]] ^= 1;
		}
	}
	copy.data[h->pd_lower + 2] ^= 1;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
					 &work, 7, &f.prepared, copy.data, &f.old.last, 83, 61, kind != TEST_RAW),
				 kind == TEST_RAW || kind == TEST_INVALID ? RESOURCE_X_APPLY_RECOVERY_BLOCKED
														  : RESOURCE_X_APPLY_APPLIED);
	if (kind == TEST_RAW || kind == TEST_INVALID) {
		copy.data[h->pd_lower + 2] ^= 1;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
						 &work, 7, &f.prepared, copy.data, &f.old.last, 83, 61, kind != TEST_RAW),
					 RESOURCE_X_APPLY_APPLIED);
	}
	replace_end(&f);
}

UT_TEST(test_managed_main_page_handoffs)
{
	for (enum ResidentTestPage kind = TEST_EMPTY_LEAF; kind <= TEST_SEQUENCE; kind++)
		check_resident_handoff(kind);
}

UT_TEST(test_unclassified_main_page_keeps_all_bytes)
{
	check_resident_handoff(TEST_RAW);
	check_resident_handoff(TEST_INVALID);
}

UT_TEST(test_equal_reader_requires_canonical_content_and_incarnation)
{
	for (int fault = 0; fault < 7; fault++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		ClusterPcmResourceXMasterState before;
		ClusterPageWalBindingV1 wal;
		ClusterPiVersionEvents events;
		ResourceXDecodedFrame image;
		PGAlignedBlock copy;
		ResourceXWireReject reject;
		ResourceXApplyResult result;
		bool ready;
		FILE *trace = NULL;
		int saved_stderr = -1;

		pi_seed_page = fault >= 4 ? seed_btree_hint_fpi : NULL;
		ready = replace_start(&f, true);
		pi_seed_page = NULL;
		if (!ready) {
			UT_ASSERT(false);
			return;
		}
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61),
			RESOURCE_X_APPLY_APPLIED);
		if (!replace_claim(&work)) {
			UT_ASSERT(false);
			replace_end(&f);
			return;
		}
		before = *f.old.source.m.state;
		events = cluster_pcm_pi_version_events();
		wal = f.old.last;
		memcpy(copy.data, f.old.source.page.data, BLCKSZ);
		if (fault == 0)
			((PageHeader)copy.data)->pd_prune_xid++;
		else if (fault == 1) {
			wal.record_start = wal.record_end;
			wal.record_end += 32;
			wal.record_crc++;
			PageSetLSNPreserveOrigin(copy.data, wal.record_end);
		} else if (fault == 5) {
			PageHeader h = (PageHeader)copy.data;

			/* Earlier differences in the checksum and slot-page hole must
			 * not hide the first unequal tuple byte in the diagnostic. */
			h->pd_checksum ^= 1;
			copy.data[h->pd_lower] ^= 1;
			copy.data[h->pd_upper] ^= 1;
			trace = tmpfile();
			saved_stderr = dup(STDERR_FILENO);
			UT_ASSERT(trace && saved_stderr >= 0);
			if (!trace || saved_stderr < 0) {
				if (trace)
					fclose(trace);
				if (saved_stderr >= 0)
					close(saved_stderr);
				replace_end(&f);
				return;
			}
			fflush(stderr);
			UT_ASSERT_EQ(dup2(fileno(trace), STDERR_FILENO), STDERR_FILENO);
			cluster_trace_tx_identity = true;
		} else if (fault == 6)
			BTPageGetOpaque(copy.data)->btpo_next++;
		else if (fault == 3 || fault == 4) {
			PageHeader h = (PageHeader)copy.data;
			UT_ASSERT(h->pd_lower < h->pd_upper);
			copy.data[h->pd_lower] ^= 1;
		} else {
			replace_checksums = true;
			((PageHeader)copy.data)->pd_checksum
				= pg_checksum_page(copy.data, wal.identity.blockno);
		}
		pi_observed_tag = f.block.common.logical_assertion.resource;
		memset(pi_observed_outcomes, 0, sizeof(pi_observed_outcomes));
		cluster_pcm_pi_trace_hook = pi_observe_outcome;
		result = cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
			&work, 7, &f.prepared, copy.data, &wal, 83, 61, true);
		cluster_pcm_pi_trace_hook = NULL;
		if (trace) {
			char line[512], expected[96];
			bool found = false;

			cluster_trace_tx_identity = false;
			fflush(stderr);
			UT_ASSERT_EQ(dup2(saved_stderr, STDERR_FILENO), STDERR_FILENO);
			close(saved_stderr);
			rewind(trace);
			snprintf(expected, sizeof(expected),
					 "first_diff=%u held_pd_flags=0x%04x live_pd_flags=0x%04x",
					 (unsigned)((PageHeader)copy.data)->pd_upper,
					 (unsigned)((PageHeader)f.old.source.page.data)->pd_flags,
					 (unsigned)((PageHeader)copy.data)->pd_flags);
			while (fgets(line, sizeof(line), trace) != NULL)
				if (strstr(line, "event=PI_SUPERSEDE_IMAGE_CONFLICT") && strstr(line, expected))
					found = true;
			fclose(trace);
			UT_ASSERT(found);
		}
		/* A new reader at equal version owns a fresh transport authorization. */
		UT_ASSERT_EQ(pi_observed_outcomes[CLUSTER_PI_REPLAY], 0);
		if (fault == 0 || fault >= 5) {
			UT_ASSERT_EQ(result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
			UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
			UT_ASSERT_EQ(cluster_pcm_pi_version_events().supersede_not_newer,
						 events.supersede_not_newer + 1);
		} else {
			const ClusterPcmResourceXHolderImage *fresh = &f.old.source.m.state->holder_image;
			UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, fresh->payload,
													 fresh->payload_bytes, &image, &reject));
			UT_ASSERT(memcmp(image.body.acquire_image.original_image.page_bytes,
							 f.old.source.page.data, BLCKSZ)
					  == 0);
			UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_revision,
						 before.pi_carrier.pi_revision);
			UT_ASSERT(memcmp(&before.pi_carrier.first, &f.old.source.m.state->pi_carrier.first,
							 sizeof(before.pi_carrier.first))
					  == 0);
			UT_ASSERT(memcmp(&before.pi_carrier.last, &f.old.source.m.state->pi_carrier.last,
							 sizeof(before.pi_carrier.last))
					  == 0);
			UT_ASSERT_EQ(image.common.authority_generation, f.block.common.authority_generation);
		}
		replace_checksums = false;
		replace_end(&f);
	}
}

/* A settled holder can serve two readers without an intervening writer.
 * Use the original page and exact WAL binding for the second reader, then
 * offer that same version through the DATA receipt provider seam. */
UT_TEST(test_durable_notice_cannot_retire_a_superseding_carrier)
{
	ReplaceFixture f;
	ClusterPageDataTargetV1 disk = { 0 };
	ClusterPcmLocalPiSnapshotV1 local;
	ResourceXSourceDrainWork work;
	ClusterPiDataConsumption pending = { .check_revision = true };
	int refs;

	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	disk.identity = f.old.last.identity;
	disk.database_incarnation = f.old.last.source.claim.database_incarnation;
	disk.version = f.old.last.version;
	disk.version.mutation_token = 100;
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.prepared.tag, &local));
	UT_ASSERT(cluster_pcm_local_pi_data_admissible_v1(&local, &disk, false,
													  &pending.carrier_revision, NULL, NULL));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61),
				 RESOURCE_X_APPLY_APPLIED);
	if (!replace_claim(&work)) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
					 &work, 7, &f.prepared, f.page.data, &f.last, 83, 61, true),
				 RESOURCE_X_APPLY_APPLIED);
	refs = replace_references;
	local_pi_covered = pi_receipt_valid = true;
	pi_ack_available = 1;
	pi_ack_imported = 0;
	memset(&pi_receipt_cut, 0, sizeof(pi_receipt_cut));
	pi_ack_cut = pi_receipt_cut;
	pi_disk_token = disk.version.mutation_token;
	UT_ASSERT(!cluster_pcm_local_pi_consume_v1(&local, (const void *)&pi_receipt_fixture, NULL,
											   NULL, 0, pi_acks[0], &pending));
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(replace_references, refs);
	pi_disk_token = 0;
	replace_end(&f);
}

UT_TEST(test_equal_reader_keeps_pi_until_equal_durable_notice)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPcmResourceXMasterState before;
	ResourceXApplyResult capture;
	ClusterPcmLocalPiFloorV1 floor;
	bool released;
	int refs;

	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT_EQ(f.old.source.finished.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(f.block.common.target_mode, PCM_STATE_S);
	UT_ASSERT(f.block.common.authority_generation
			  != f.old.source.block.common.authority_generation);
	UT_ASSERT(f.block.common.logical_assertion.requester_node
			  != f.old.source.block.common.logical_assertion.requester_node);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61),
				 RESOURCE_X_APPLY_APPLIED);
	if (!replace_claim(&work)) {
		UT_ASSERT(false);
		replace_end(&f);
		return;
	}
	before = *f.old.source.m.state;
	refs = replace_references;
	UT_ASSERT_EQ(before.pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(before.pi_carrier.transport_refs, 0);
	capture = cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
		&work, 7, &f.prepared, f.old.source.page.data, &f.old.last, 83, 61, true);
	UT_ASSERT_EQ(capture, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(before.pi_carrier.pi_revision, f.old.source.m.state->pi_carrier.pi_revision);
	UT_ASSERT(memcmp(&before.pi_carrier.first, &f.old.source.m.state->pi_carrier.first,
					 sizeof(before.pi_carrier.first))
			  == 0);
	UT_ASSERT(memcmp(&before.pi_carrier.last, &f.old.source.m.state->pi_carrier.last,
					 sizeof(before.pi_carrier.last))
			  == 0);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(replace_references, refs);
	local_pi_covered = true;
	pi_disk_token = f.old.last.version.mutation_token;
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f.old.first.source, &floor));
	UT_ASSERT_EQ(floor.floor, f.old.first.record_start);
	UT_ASSERT(floor.bounded > 0);
	released = pi_retire(&f.old, false);
	UT_ASSERT(released);
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f.old.first.source, &floor));
	UT_ASSERT_EQ(floor.bounded, 0);
	UT_ASSERT_EQ(floor.unbounded, 0);
	UT_ASSERT_EQ(floor.floor, InvalidXLogRecPtr);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 1);
	printf("# successive readers %d/%d authorities %llu/%llu, page and disk %llu, capture %d, "
		   "released %d, pi_refs %u, transport_refs %u\n",
		   f.old.source.block.common.logical_assertion.requester_node,
		   work.request.logical_assertion.requester_node,
		   (unsigned long long)f.old.source.block.common.authority_generation,
		   (unsigned long long)work.request.authority_generation, (unsigned long long)pi_disk_token,
		   capture, released, f.old.source.m.state->pi_carrier.pi_refs,
		   f.old.source.m.state->pi_carrier.transport_refs);
	pi_disk_token = 0;
	replace_end(&f);
}

int
main(void)
{
	UT_PLAN(38);
	UT_RUN(test_requester_orders_received_page_against_held_pi);
	UT_RUN(test_managed_main_page_handoffs);
	UT_RUN(test_unclassified_main_page_keeps_all_bytes);
	UT_RUN(test_durable_notice_cannot_retire_a_superseding_carrier);
	UT_RUN(test_equal_reader_requires_canonical_content_and_incarnation);
	UT_RUN(test_resident_handoff_checks_layout_independently_of_disk_checksum);
	UT_RUN(test_equal_reader_keeps_pi_until_equal_durable_notice);
	UT_RUN(test_newer_page_supersedes_quiet_pi_without_plan);
	UT_RUN(test_equal_logical_time_preserves_quiet_pi);
	UT_RUN(test_older_logical_time_preserves_quiet_pi);
	UT_RUN(test_covered_successor_keeps_earliest_ref_and_original_lms_work);
	UT_RUN(test_covered_pending_publication_keeps_transport_and_pi_separate);
	UT_RUN(test_covered_replacement_waits_for_original_ack_callback);
	UT_RUN(test_bad_full_page_or_source_never_drops_old_body);
	UT_RUN(test_direct_prepare_supersedes_quiet_pi);
	UT_RUN(test_late_old_request_cannot_touch_successor_descriptor_or_refs);
	UT_RUN(test_pending_error_keeps_original_lms_owner);
	UT_RUN(test_data_during_pending_keeps_native_completion_responsibility);
	UT_RUN(test_successor_settlement_then_data_retires_each_owner_once);
	UT_RUN(test_pending_duplicate_and_failed_rearm_preserve_live_refs);
	UT_RUN(test_local_pi_progress_after_proof_resamples_exact_handoff);
	UT_RUN(test_cancel_after_new_ref_reservation_releases_only_temporary_owner);
	UT_RUN(test_unsettled_old_transport_keeps_original_capacity);
	UT_RUN(test_domain_floor_and_native_backstep_preserve_old_owner);
	UT_RUN(test_foreign_local_wal_scope_cannot_disappear_in_replacement);
	UT_RUN(test_data_covering_old_local_scope_cannot_retire_new_carrier);
	UT_RUN(test_covered_writer_target_requires_its_own_native_quiet_receipt);
	UT_RUN(test_covered_foreign_dependency_keeps_both_scopes_until_DATA);
	UT_RUN(test_non_source_revoke_keeps_covered_foreign_local_PI);
	UT_RUN(test_resident_current_accepts_only_the_proven_dual_scope_LOCAL_PI);
	UT_RUN(test_uncovered_foreign_record_or_first_keeps_original_body);
	UT_RUN(test_foreign_dependency_waits_for_real_old_ACK_completion);
	UT_RUN(test_foreign_dependency_cancel_releases_only_temporary_reference);
	UT_RUN(test_foreign_scope_progress_after_coverage_resamples_handoff);
	UT_RUN(test_covered_dependency_does_not_relabel_the_carrier_WAL_source);
	UT_RUN(test_covered_IMAGE_with_only_the_first_claim_on_another_thread);
	UT_RUN(test_ordinary_forward_retains_service_without_releasing_old_PI);
	UT_RUN(test_parked_forward_coverage_consumes_the_original_claim);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

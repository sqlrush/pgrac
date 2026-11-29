/*-------------------------------------------------------------------------
 * test_cluster_cold_relmap.c
 *     Original cold planner/sequencer and real dual-copy relmap staging.
 *
 * Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *     src/test/cluster_unit/test_cluster_cold_relmap.c
 * NOTES
 *     Source authority and PAGE application are controlled boundaries.
 *     Planning, ordering, retention pins and dual-copy file I/O are real.
 *     Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md
 *-------------------------------------------------------------------------
 */
int storage_fixture_main(void);
#define main storage_fixture_main
#define cluster_relmap_authority_x_held cold_original_namespace_x_held
#define LWLockAcquire cold_storage_lock_acquire
#define LWLockRelease cold_storage_lock_release
#define LWLockHeldByMeInMode cold_storage_lock_held_in_mode
#include "test_cluster_relmap_v2_storage.c"
#undef LWLockHeldByMeInMode
#undef LWLockRelease
#undef LWLockAcquire
#undef cluster_relmap_authority_x_held
#undef main

static bool shared_mapping;
static unsigned exclusive_acquires, exclusive_releases;
static bool acquired_exclusive;
static unsigned physical_checks_under_x;
static bool original_source_current;
static bool revoke_on_mapping_grant;
static unsigned shared_x_checks_to_error;
static bool exclusive_x_read_error;
static bool managed_stage_finished(void);
static unsigned shared_acquires, shared_releases;
bool LWLockAcquire(LWLock *lock, LWLockMode mode);
void LWLockRelease(LWLock *lock);
bool LWLockHeldByMeInMode(LWLock *lock, LWLockMode mode);

bool
LWLockAcquire(LWLock *lock, LWLockMode mode)
{
	if (lock != RelationMappingLock)
		return cold_storage_lock_acquire(lock, mode);
	if (mode == LW_EXCLUSIVE) {
		if (!relmap_x_held) abort();
		cold_storage_lock_acquire(lock, mode);
		HOLD_INTERRUPTS();
		acquired_exclusive = true;
		exclusive_acquires++;
		if (revoke_on_mapping_grant) original_source_current = false;
		return true;
	}
	if (mapping_held || retention_held || !relmap_x_held)
		abort();
	HOLD_INTERRUPTS();
	mapping_held = shared_mapping = true;
	shared_acquires++;
	return true;
}

void
LWLockRelease(LWLock *lock)
{
	cold_storage_lock_release(lock);
	if (lock == RelationMappingLock && acquired_exclusive) {
		if (!InterruptHoldoffCount) abort();
		acquired_exclusive = false;
		exclusive_releases++;
		RESUME_INTERRUPTS();
	}
	if (lock == RelationMappingLock && shared_mapping) {
		if (!InterruptHoldoffCount)
			abort();
		shared_mapping = false;
		shared_releases++;
		RESUME_INTERRUPTS();
	}
}

bool
LWLockHeldByMeInMode(LWLock *lock, LWLockMode mode)
{
	if (lock == RelationMappingLock && shared_mapping)
		return mode == LW_SHARED;
	return cold_storage_lock_held_in_mode(lock, mode);
}

/* Retain the original provider; the new fixture can lose X specifically
 * at the executor's final owner check, after its managed read completed. */
static unsigned namespace_x_checks_until_loss;
bool cluster_relmap_authority_x_held(void);
bool
cluster_relmap_authority_x_held(void)
{
	if ((shared_mapping && shared_x_checks_to_error && --shared_x_checks_to_error == 0)
		|| (acquired_exclusive && exclusive_x_read_error && managed_stage_finished())) {
		exclusive_x_read_error = false;
		/* errfinish(ERROR) resets the LWLock interrupt holdoff before unwinding. */
		InterruptHoldoffCount = 0;
		siglongjmp(*PG_exception_stack, 1);
	}
	if (namespace_x_checks_until_loss != 0 && --namespace_x_checks_until_loss == 0)
		relmap_x_held = false;
	return cold_original_namespace_x_held();
}
#include "access/xlogreader.h"
#include "access/xlogrecovery.h"
#include "cluster/cluster_cold_relmap.h"
#include "cluster/cluster_side_online_plan.h"
#include "cluster/cluster_cold_recovery_plan_internal.h"
#include "utils/relmapper.h"

volatile uint32 InterruptHoldoffCount;

static ClusterColdTypedV1 replay;
static ClusterColdRelmapInputV1 declared;
static ClusterColdRecordV1 records[2][2];
static ClusterColdComponentV1 pages[2];
static unsigned next_record[2], current_record[2], page_observations;
static unsigned source_checks, source_error_at;
static XLogReaderState map_reader;
static DecodedXLogRecord map_decoded;
static char map_payload[CLUSTER_RELMAP_FILE_SIZE_V2];
static RfSideOnlinePlanV1 *detached_side;
static unsigned late_side_fault;
static unsigned side_source_limit;

static bool
cold_map_sources_match(ClusterColdTypedV1 *typed,
	ClusterRecoveryFencePlan *fence)
{
	if (++source_checks == source_error_at)
		siglongjmp(*PG_exception_stack, 1);
	return !shared_mapping && typed == &replay && fence == (ClusterRecoveryFencePlan *)&replay
		&& original_source_current && typed->refusal == CLUSTER_COLD_OK;
}

bool
cluster_cold_typed_sources_current_v1(ClusterColdTypedV1 *typed, ClusterRecoveryFencePlan *fence)
{
	if (acquired_exclusive)
		physical_checks_under_x++;
	return cold_map_sources_match(typed, fence);
}

bool
cold_relmap_write_sources_current(ClusterColdTypedV1 *typed, ClusterRecoveryFencePlan *fence)
{
	return LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE)
		&& cold_map_sources_match(typed, fence);
}

static RfPageVersionV1
cold_map_version(uint64 token)
{
	RfPageVersionV1 v = { 0 };
	memset(v.segment_incarnation, 7, sizeof(v.segment_incarnation));
	v.mutation_token = token;
	return v;
}

static bool
cold_map_observe(void *arg, const RfPageIdentityV1 *page, ClusterColdDataV1 *out)
{
	(void)arg;
	(void)page;
	memset(out, 0, sizeof(*out));
	out->kind = CLUSTER_COLD_DATA_PRESENT;
	out->flags = CLUSTER_COLD_DATA_FLAG_CONTENT_VERIFIED;
	out->version = cold_map_version(10);
	return true;
}

static void
cold_map_setup(void)
{
	xl_relmap_update *wal = (xl_relmap_update *)map_payload;
	setup(&identity);
	/* The original namespace owner retains X for this entire replay. */
	relmap_x_held = true;
	memset(&replay, 0, sizeof(replay));
	memset(&declared, 0, sizeof(declared));
	memset(records, 0, sizeof(records));
	memset(pages, 0, sizeof(pages));
	memset(next_record, 0, sizeof(next_record));
	page_observations = 0;
	detached_side = NULL;
	late_side_fault = 0;
	side_source_limit = 2;
	original_source_current = true;
	source_checks = source_error_at = 0;
	replay.system_identifier = identity.system_identifier;
	replay.participant_count = replay.replay_count = 2;
	replay.own_participant = 0;
	replay.participants[0] = (ClusterColdParticipantV1){4, 0, 1, 101, 800, 800, 909};
	replay.participants[1] = (ClusterColdParticipantV1){5, 0, 1, 102, 100, 100, 250};
	for (unsigned i = 0; i < 2; ++i) {
		ClusterWalSourceRef *source = &replay.sources[i];
		source->timeline = 1;
		source->claim.database_incarnation = identity.database_incarnation;
		source->claim.max_config_generation = 1;
		source->claim.identity.system_identifier = identity.system_identifier;
		source->claim.identity.origin_thread_id = 4 + i;
		source->claim.identity.origin_node_id = 3 + i;
		source->claim.identity.origin_owner_incarnation = 101 + i;
		source->claim.identity.thread_claim_created_at = 42;
		source->claim.identity.root_lineage_seq = 1;
		source->claim.identity.authority_uuid[6] = 0x40;
		source->claim.identity.authority_uuid[8] = 0x80;
		memset(source->claim.identity.storage_uuid, 3, 16);
		memset(source->claim.claim_sha256, 4 + i, 32);
	}
	declared.participant = 0;
	declared.cut = replay.participants[0];
	declared.source = replay.sources[0];
	declared.frame = (ClusterColdRecordFrameV1){800, 909, 77, 0, 0x123, 0, 0, 0,
		RM_RELMAP_ID, XLOG_RELMAP_UPDATE, false};
	declared.staged.identity = identity;
	declared.staged.committed_generation = 7;
	declared.staged.committed = map_image(40000);
	declared.staged.pending_generation = 8;
	declared.staged.pending_owner = owner;
	declared.staged.pending = map_image(40001);
	declared.retention = &writer_retention;
	declared.retention_lock = &retention_lock;
	memset(&map_reader, 0, sizeof(map_reader));
	memset(&map_decoded, 0, sizeof(map_decoded));
	memset(map_payload, 0, sizeof(map_payload));
	wal->dbid = InvalidOid;
	wal->tsid = GLOBALTABLESPACE_OID;
	wal->nbytes = sizeof(RelMapFile);
	memcpy(wal->data, &declared.staged.pending, sizeof(RelMapFile));
	map_reader.system_identifier = identity.system_identifier;
	map_reader.cluster_expected_thread_id = 4;
	map_reader.seg.ws_tli = 1;
	map_reader.ReadRecPtr = 800;
	map_reader.EndRecPtr = 909;
	map_reader.record = &map_decoded;
	map_decoded.lsn = 800;
	map_decoded.next_lsn = 909;
	map_decoded.header.xl_tot_len = SizeOfXLogRecord + 3 + MinSizeOfRelmapUpdate + sizeof(RelMapFile);
	map_decoded.header.xl_rmid = RM_RELMAP_ID;
	map_decoded.header.xl_info = XLOG_RELMAP_UPDATE;
	map_decoded.header.xl_xid = 0x123;
	map_decoded.header.xl_crc = 77;
	map_decoded.max_block_id = -1;
	map_decoded.main_data = map_payload;
	map_decoded.main_data_len = MinSizeOfRelmapUpdate + sizeof(RelMapFile);
	records[0][0].read_rec_ptr = 800;
	records[0][0].end_rec_ptr = 909;
	records[0][0].record_crc = 77;
	records[0][0].source_xid = 0x123;
	records[0][0].scn = 20;
	records[0][0].rmid = RM_RELMAP_ID;
	records[0][0].info = XLOG_RELMAP_UPDATE;
	records[0][0].record_flags = CLUSTER_COLD_RECORD_STRUCTURAL;
	records[0][0].relmap_image = &declared.staged.pending;
	records[0][0].relmap_dbid = InvalidOid;
	records[0][0].relmap_tsid = GLOBALTABLESPACE_OID;
	for (unsigned i = 0; i < 2; ++i) {
		ClusterColdRecordV1 *r = &records[1][i];
		ClusterColdComponentV1 *p = &pages[i];
		r->read_rec_ptr = 100 + i * 100;
		r->end_rec_ptr = 150 + i * 100;
		r->prev_rec_ptr = i == 0 ? 0 : 100;
		r->scn = 10 + i * 20;
		r->rmid = RM_HEAP_ID;
		r->component_count = 1;
		r->components = p;
		p->page.system_identifier = identity.system_identifier;
		memset(p->page.storage_uuid, 3, 16);
		p->page.locator = (RelFileLocator){1663, 5, 500};
		p->page_class = RF_PAGE_CLASS_ORDINARY;
		p->before_kind = RF_PAGE_STATE_PRESENT;
		p->result_kind = RF_PAGE_STATE_PRESENT;
		p->before = cold_map_version(10 + i);
		p->result = cold_map_version(11 + i);
	}
	UT_ASSERT_EQ(cluster_cold_plan_create_v1(replay.participants, 2, 4194304, &replay.plan),
		CLUSTER_COLD_OK);
}

/* The complete SIDE carrier is real; its all-source claim uses the same
 * two participants while the per-source SIDE stream has local index zero. */
static RfSideOnlinePlanV1 *
cold_map_side(const ClusterColdRelmapInputV1 *input, bool seal)
{
	RfSideOnlinePlanV1 *side = NULL;
	RfContributorStreamCutV1 cut = {.failed_thread = 4, .timeline_id = 1,
		.origin_owner_incarnation = 101, .scan_begin_inclusive = 800,
		.scan_end_exclusive = input->cut.tail_end, .flags = RF_CONTRIBUTOR_CUT_COMPLETE};
	RfSideOnlinePlanRequestV1 request = {0};
	RfDetachedRecordPlanV1 record = {0};
	RfPageOnlineRecordIdentityV1 frame = {0};
	XLogRecPtr redo = 800;
	request.system_identifier = identity.system_identifier;
	memcpy(request.storage_uuid, replay.sources[0].claim.identity.storage_uuid, 16);
	request.physical_cuts = &cut;
	request.participant_count = 1;
	request.redo_starts = &redo;
	request.memory_budget = 1048576;
	request.purpose = RF_SIDE_PLAN_RECOVERY;
	UT_ASSERT_EQ(rf_side_online_plan_create_v1(&request, &side), 0);
	UT_ASSERT(rf_side_online_plan_bind_sources_v1(side, replay.sources, side_source_limit));
	UT_ASSERT(rf_side_online_plan_bind_database_v1(side, identity.database_incarnation));
	record.source_record = &map_reader;
	record.preflight_complete = true;
	record.route.record_owner = RF_ROUTE_OWNER_SIDE_TYPED;
	record.route.rmid = RM_RELMAP_ID;
	record.route.normalized_info = input->frame.info;
	record.route.codec_id = RF_ROUTE_CODEC_SIDE_STANDARD;
	frame.record.system_identifier = identity.system_identifier;
	memcpy(frame.record.storage_uuid, request.storage_uuid, 16);
	frame.record.origin_thread = 4;
	frame.record.timeline_id = 1;
	frame.record.read_rec_ptr = 800;
	frame.record.end_rec_ptr = input->frame.end_rec_ptr;
	frame.record.record_crc = 77;
	frame.record.rmid = RM_RELMAP_ID;
	frame.record.info = input->frame.info;
	UT_ASSERT_EQ(rf_side_online_plan_feed_relmap_v1(side, &record, &frame, input), 0);
	if (seal) UT_ASSERT_EQ(rf_side_online_plan_seal_v1(side), 0);
	return side;
}

static ClusterColdDetailV1
cold_map_seal(bool declaration, bool include_map)
{
	ClusterColdDiagV1 diag;
	ClusterColdDetailV1 detail;
	if (declaration) {
		detail = cluster_cold_plan_relmap_declare_v1(replay.plan, &declared, 1);
		if (detail != CLUSTER_COLD_OK) return detail;
	}
	if (include_map) {
		detail = cluster_cold_plan_feed_v1(replay.plan, 0, &records[0][0]);
		if (detail != CLUSTER_COLD_OK) return detail;
		if (declaration || declared.frame.info == XLOG_RELMAP_UPDATE_V2) replay.side_plans[0] = cold_map_side(&declared, true);
	}
	for (unsigned i = 0; i < 2; ++i) {
		detail = cluster_cold_plan_feed_v1(replay.plan, 1, &records[1][i]);
		if (detail != CLUSTER_COLD_OK) return detail;
	}
	return cluster_cold_plan_seal_v1(replay.plan, cold_map_observe, NULL, &diag);
}

static bool
cold_map_next(void *arg, uint32 p, ClusterColdReplayRecordV1 *out)
{
	ClusterColdRecordV1 *r;
	(void)arg;
	if (next_record[p] == (p == 0 ? 1 : 2)) return false;
	current_record[p] = next_record[p]++;
	r = &records[p][current_record[p]];
	*out = (ClusterColdReplayRecordV1){r->read_rec_ptr, r->end_rec_ptr,
		r->record_crc, r->rmid, r->info, {0, 0}};
	return true;
}

static bool
cold_map_unscheduled(void *arg, uint32 p)
{
	(void)arg; (void)p;
	return false;
}

static bool
cold_map_scheduled(void *arg, uint32 p, const ClusterColdStepV1 *step,
	ClusterColdPageActionV1 action)
{
	ClusterRelmapV2View view;
	(void)arg;
	if (p == 0) {
		if (action != CLUSTER_COLD_RELMAP_STEP || step->step_kind != CLUSTER_COLD_STEP_RELMAP)
			return false;
		return cluster_cold_typed_relmap_record_v1(&replay,
			(ClusterRecoveryFencePlan *)&replay, step, &map_reader);
	}
	if (action != CLUSTER_COLD_PAGE_APPLY)
		return false;
	if (declared.frame.info == XLOG_RELMAP_UPDATE_V2) {
		ClusterRelmapFilePairV2 pair;
		if (!cluster_relmap_authority_managed_read_v2(&declared.file_identity, &pair)) return false;
		view = pair.view;
	} else if (cluster_relmap_authority_v2_read(&identity, &view) != CLUSTER_RELMAP_V2_PAIR_VALID) return false;
	if (view.has_pending != (page_observations == 1)) return false;
	if (view.has_pending && memcmp(&view.pending, &declared.staged.pending, sizeof(view.pending)))
		return false;
	++page_observations;
	return true;
}

static ClusterColdReplayDetailV1
cold_map_run(void)
{
	const ClusterColdReplayOpsV1 ops = {cold_map_next, cold_map_unscheduled, cold_map_scheduled};
	ClusterColdReplayResultV1 result;
	return cluster_cold_replay_run_v1(replay.plan, replay.participants, 2, 0, &ops, NULL, &result);
}

static void
cold_map_end(void)
{
	rf_side_online_plan_destroy_v1(&replay.side_plans[0]);
	rf_side_online_plan_destroy_v1(&detached_side);
	cluster_cold_plan_destroy_v1(&replay.plan);
	cleanup();
}

#include "test_cluster_relmap_create_declaration.h"

UT_TEST(test_relmap_runs_between_other_source_pages_and_duplicate_does_not_write)
{
	ClusterColdStepV1 step;
	unsigned staged_writes;
	cold_map_setup();
	UT_ASSERT_EQ(cold_map_seal(true, true), CLUSTER_COLD_OK);
	UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
	UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_OK);
	UT_ASSERT_EQ(page_observations, 2);
	UT_ASSERT(cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
	UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 1, &step));
	staged_writes = writes;
	UT_ASSERT(cluster_cold_typed_relmap_record_v1(&replay,
		(ClusterRecoveryFencePlan *)&replay, &step, &map_reader));
	UT_ASSERT_EQ(writes, staged_writes);
	UT_ASSERT(writer_retention.pins[0].may_be_staged);
	cold_map_end();
}

UT_TEST(test_relmap_without_declared_participant_keeps_structural_refusal)
{
	cold_map_setup();
	UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_STRUCTURAL_UNSUPPORTED);
	UT_ASSERT_EQ(writes, 0);
	cold_map_end();
}

UT_TEST(test_relmap_missing_capture_never_seals_or_writes)
{
	cold_map_setup();
	/* Cover the complete source cut with another record: the missing
	 * declaration must refuse even when cursor/tail completeness passes. */
	records[0][0].rmid = RM_XLOG_ID;
	records[0][0].record_flags = CLUSTER_COLD_RECORD_FOREIGN_CONTROL;
	records[0][0].relmap_image = NULL;
	UT_ASSERT_EQ(cold_map_seal(true, true), CLUSTER_COLD_STRUCTURAL_UNSUPPORTED);
	UT_ASSERT_EQ(writes, 0);
	cold_map_end();
}

UT_TEST(test_relmap_wrong_generation_or_source_declaration_refuses_before_io)
{
	for (unsigned fault = 0; fault < 3; ++fault) {
		cold_map_setup();
		if (fault == 0) ++declared.cut.owner_incarnation;
		if (fault == 1) ++declared.staged.pending_generation;
		if (fault == 2) ++declared.source.claim.identity.origin_owner_incarnation;
		UT_ASSERT(cold_map_seal(true, true) != CLUSTER_COLD_OK);
		UT_ASSERT_EQ(writes, 0);
		cold_map_end();
	}
}

UT_TEST(test_relmap_partial_pair_write_retains_pin_and_refuses_retry)
{
	ClusterColdStepV1 step;
	unsigned failed_writes;
	cold_map_setup();
	UT_ASSERT_EQ(cold_map_seal(true, true), CLUSTER_COLD_OK);
	fail_rename = 2;
	UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_CALLBACK);
	UT_ASSERT(writer_retention.pins[0].occupied && writer_retention.pins[0].may_be_staged);
	failed_writes = writes;
	fail_rename = 0;
	UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 1, &step));
	UT_ASSERT(!cluster_cold_typed_relmap_record_v1(&replay,
		(ClusterRecoveryFencePlan *)&replay, &step, &map_reader));
	UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
	UT_ASSERT_EQ(writes, failed_writes);
	cold_map_end();
}

UT_TEST(test_relmap_source_drift_or_missing_original_pin_cannot_stage)
{
	for (unsigned fault = 0; fault < 4; ++fault) {
		cold_map_setup();
		UT_ASSERT_EQ(cold_map_seal(true, true), CLUSTER_COLD_OK);
		if (fault == 0) ++replay.sources[0].claim.max_config_generation;
		if (fault == 1) writer_retention.pins[0].occupied = false;
		if (fault == 2) original_source_current = false;
		if (fault == 3) relmap_x_held = false;
		UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_CALLBACK);
		UT_ASSERT_EQ(writes, 0);
		UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
		cold_map_end();
	}
}

UT_TEST(test_relmap_complete_native_image_is_compared_before_stage)
{
	for (unsigned fault = 0; fault < 4; ++fault) {
		cold_map_setup();
		UT_ASSERT_EQ(cold_map_seal(true, true), CLUSTER_COLD_OK);
		if (fault == 0) map_payload[MinSizeOfRelmapUpdate + 500] ^= 1;
		if (fault == 1) ++map_decoded.header.xl_crc;
		if (fault == 2) ++map_decoded.header.xl_xid;
		if (fault == 3) ++map_reader.EndRecPtr;
		UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_CALLBACK);
		UT_ASSERT_EQ(writes, 0);
		cold_map_end();
	}
}

UT_TEST(test_relmap_late_pair_drift_blocks_completion_without_rewrite)
{
	unsigned staged_writes;
	unsigned char saved[CLUSTER_RELMAP_V2_FILE_SIZE], changed[CLUSTER_RELMAP_V2_FILE_SIZE];
	cold_map_setup();
	UT_ASSERT_EQ(cold_map_seal(true, true), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_OK);
	staged_writes = writes;
	read_copy(1, saved);
	memcpy(changed, saved, sizeof(changed));
	changed[CLUSTER_RELMAP_V2_PENDING_OFFSET + 500] ^= 1;
	write_copy(1, changed, sizeof(changed));
	UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
	write_copy(1, saved, sizeof(saved));
	UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
	UT_ASSERT_EQ(writes, staged_writes);
	cold_map_end();
}

UT_TEST(test_relmap_first_and_late_owner_errors_are_sticky)
{
	for (unsigned fault = 1; fault <= 3; fault += 2) {
		volatile bool caught = false;
		unsigned failed_writes;
		ClusterColdStepV1 step;
		cold_map_setup();
		UT_ASSERT_EQ(cold_map_seal(true, true), CLUSTER_COLD_OK);
		source_error_at = fault;
		PG_TRY(); { (void)cold_map_run(); }
		PG_CATCH(); { caught = true; }
		PG_END_TRY();
		UT_ASSERT(caught && writer_retention.pins[0].occupied);
		UT_ASSERT_EQ(InterruptHoldoffCount, 0);
		UT_ASSERT_EQ(retention_acquires, retention_releases);
		failed_writes = writes;
		source_error_at = 0;
		UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 1, &step));
		UT_ASSERT(!cluster_cold_typed_relmap_record_v1(&replay,
			(ClusterRecoveryFencePlan *)&replay, &step, &map_reader));
		UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
		UT_ASSERT_EQ(writes, failed_writes);
		if (fault == 3) UT_ASSERT(writer_retention.pins[0].may_be_staged && writes == 2);
		cold_map_end();
	}
}

UT_TEST(test_relmap_declaration_is_before_feed_once_and_budgeted)
{
	ClusterColdPlanV1 *small = NULL;
	Size bytes;
	cold_map_setup();
	bytes = replay.plan->memory_used;
	UT_ASSERT_EQ(cluster_cold_plan_create_v1(replay.participants, 2, bytes, &small), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cluster_cold_plan_relmap_declare_v1(small, &declared, 1), CLUSTER_COLD_CAPACITY);
	cluster_cold_plan_destroy_v1(&small);
	UT_ASSERT_EQ(cluster_cold_plan_relmap_declare_v1(replay.plan, &declared, 1), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cluster_cold_plan_relmap_declare_v1(replay.plan, &declared, 1), CLUSTER_COLD_STATE);
	UT_ASSERT_EQ(cluster_cold_plan_feed_v1(replay.plan, 1, &records[1][0]), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cluster_cold_plan_relmap_declare_v1(replay.plan, &declared, 1), CLUSTER_COLD_STATE);
	cold_map_end();
}

static void
cold_map_late_side(bool directory)
{
	if (directory || late_side_fault == 0) return;
	if (late_side_fault == 1) {
		detached_side = replay.side_plans[0];
		replay.side_plans[0] = NULL;
	} else
		map_decoded.header.xl_prev++;
	late_side_fault = 0;
}

UT_TEST(test_relmap_requires_original_sealed_side_before_first_write)
{
	for (unsigned fault = 0; fault < 2; ++fault) {
		cold_map_setup();
		UT_ASSERT_EQ(cold_map_seal(true, true), CLUSTER_COLD_OK);
		rf_side_online_plan_destroy_v1(&replay.side_plans[0]);
		if (fault == 1) replay.side_plans[0] = cold_map_side(&declared, false);
		UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_CALLBACK);
		UT_ASSERT_EQ(writes, 0);
		UT_ASSERT(writer_retention.pins[0].occupied && !writer_retention.pins[0].may_be_staged);
		UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
		cold_map_end();
	}
}

UT_TEST(test_relmap_cannot_borrow_same_frame_with_foreign_saved_custody)
{
	for (unsigned fault = 0; fault < 5; ++fault) {
		ClusterColdRelmapInputV1 other;
		cold_map_setup();
		UT_ASSERT_EQ(cold_map_seal(true, true), CLUSTER_COLD_OK);
		rf_side_online_plan_destroy_v1(&replay.side_plans[0]);
		other = declared;
		if (fault == 0) other.staged.pending_owner.boot_incarnation++;
		if (fault == 1) { other.staged.committed_generation++; other.staged.pending_generation++; }
		if (fault == 2) other.retention = (struct ClusterRelmapRetentionDirectory *)&other;
		if (fault == 3) other.retention_lock = (struct LWLock *)&other;
		if (fault == 4) side_source_limit = 1;
		replay.side_plans[0] = cold_map_side(&other, true);
		UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_CALLBACK);
		UT_ASSERT_EQ(writes, 0);
		UT_ASSERT(writer_retention.pins[0].occupied);
		cold_map_end();
	}
}

UT_TEST(test_relmap_complete_sealed_native_header_is_required_before_stage)
{
	for (unsigned fault = 0; fault < 2; ++fault) {
		cold_map_setup();
		UT_ASSERT_EQ(cold_map_seal(true, true), CLUSTER_COLD_OK);
		if (fault == 0) map_decoded.header.xl_prev++;
		if (fault == 1) map_decoded.header.xl_tot_len++;
		UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_CALLBACK);
		UT_ASSERT_EQ(writes, 0);
		cold_map_end();
	}
}

UT_TEST(test_relmap_side_or_header_late_loss_cannot_retry_durable_pair)
{
	for (unsigned fault = 1; fault <= 2; ++fault) {
		ClusterColdStepV1 step;
		unsigned after;
		cold_map_setup();
		UT_ASSERT_EQ(cold_map_seal(true, true), CLUSTER_COLD_OK);
		late_side_fault = fault;
		post_sync_hook = cold_map_late_side;
		UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_CALLBACK);
		post_sync_hook = NULL;
		UT_ASSERT(writer_retention.pins[0].occupied && writer_retention.pins[0].may_be_staged);
		UT_ASSERT_EQ(writes, 2);
		after = writes;
		if (detached_side != NULL) { replay.side_plans[0] = detached_side; detached_side = NULL; }
		map_decoded.header.xl_prev = 0;
		UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 1, &step));
		UT_ASSERT(!cluster_cold_typed_relmap_record_v1(&replay,
			(ClusterRecoveryFencePlan *)&replay, &step, &map_reader));
		UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
		UT_ASSERT_EQ(writes, after);
		cold_map_end();
	}
}

UT_TEST(test_relmap_final_receipt_refuses_missing_or_substituted_side)
{
	for (unsigned fault = 0; fault < 2; ++fault) {
		ClusterColdRelmapInputV1 other;
		unsigned after;
		cold_map_setup();
		UT_ASSERT_EQ(cold_map_seal(true, true), CLUSTER_COLD_OK);
		UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_OK);
		after = writes;
		detached_side = replay.side_plans[0];
		replay.side_plans[0] = NULL;
		if (fault == 1) {
			other = declared;
			other.staged.pending_owner.boot_incarnation++;
			replay.side_plans[0] = cold_map_side(&other, true);
		}
		UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
		rf_side_online_plan_destroy_v1(&replay.side_plans[0]);
		replay.side_plans[0] = detached_side;
		detached_side = NULL;
		UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
		UT_ASSERT_EQ(writes, after);
		UT_ASSERT(writer_retention.pins[0].occupied && writer_retention.pins[0].may_be_staged);
		cold_map_end();
	}
}

/* A planned creation cannot become an empty pending batch or invoke the
 * legacy stage executor while its independent one-shot receipt is missing. */
UT_TEST(test_creation_plan_cannot_borrow_pending_execution_or_completion)
{
	ClusterColdRelmapCreateInputV1 create = {0};
	ClusterColdRecordV1 record;
	ClusterColdStepV1 step;
	const ClusterColdRelmapCreateInputV1 *saved;
	unsigned before;
	cold_map_setup();
	cluster_cold_plan_destroy_v1(&replay.plan);
	replay.participant_count = replay.replay_count = 1;
	create.cut = replay.participants[0];
	create.source = replay.sources[0];
	create.frame = declared.frame;
	create.frame.info = XLOG_RELMAP_CREATE_V1;
	create.creation.identity = (ClusterRecoveryFileIdentityV2){0};
	create.creation.identity.kind = CLUSTER_RECOVERY_FILE_RELMAP_V2;
	create.creation.identity.format_id = CLUSTER_RECOVERY_FORMAT_ID_V2;
	create.creation.identity.format_version = CLUSTER_RECOVERY_FORMAT_VERSION_V2;
	create.creation.identity.system_identifier = identity.system_identifier;
	create.creation.identity.database_incarnation = identity.database_incarnation;
	memcpy(create.creation.identity.storage_uuid, create.source.claim.identity.storage_uuid, 16);
	create.creation.identity.redo_branch_uuid[0] = 9;
	create.creation.identity.redo_branch_generation = 1;
	create.creation.identity.redo_timeline = 1;
	create.creation.identity.database_oid = 2000;
	create.creation.identity.tablespace_oid = DEFAULTTABLESPACE_OID;
	create.creation.identity.origin = 3;
	create.creation.identity.creation_generation = 101;
	create.creation.identity.registration_generation = 1;
	create.creation.batch_uuid[0] = 7;
	create.creation.committed = declared.staged.pending;
	record = records[0][0];
	record.info = XLOG_RELMAP_CREATE_V1;
	record.relmap_image = NULL;
	record.relmap_create = &create.creation;
	record.relmap_dbid = 2000;
	record.relmap_tsid = DEFAULTTABLESPACE_OID;
	UT_ASSERT_EQ(cluster_cold_plan_create_v1(&create.cut, 1, 4194304, &replay.plan), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(test_create_predeclare(replay.plan, &create, 1), CLUSTER_COLD_OK);
	{
		ClusterColdRelmapInputV1 pending = declared;
		pending.staged.identity.shared = false;
		pending.staged.identity.dbid = 2000;
		UT_ASSERT_EQ(cluster_cold_plan_relmap_declare_v1(replay.plan, &pending, 1),
			CLUSTER_COLD_STRUCTURAL_UNSUPPORTED);
	}
	UT_ASSERT_EQ(cluster_cold_plan_relmap_create_bind_v1(replay.plan, 0, &create.source, &record), 0);
	UT_ASSERT_EQ(cluster_cold_plan_feed_v1(replay.plan, 0, &record), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cluster_cold_plan_seal_v1(replay.plan, cold_map_observe, NULL, NULL), CLUSTER_COLD_OK);
	UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 0, &step));
	saved = cluster_cold_plan_relmap_create_step_v1(replay.plan, &step);
	UT_ASSERT_NOT_NULL(saved);
	UT_ASSERT(!cold_relmap_output_distinct(&replay, saved, sizeof(*saved)));
	before = writes;
	UT_ASSERT(!cluster_cold_typed_relmap_record_v1(&replay,
		(ClusterRecoveryFencePlan *)&replay, &step, &map_reader));
	UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
	UT_ASSERT_EQ(cluster_cold_typed_relmap_replay_count_v1(&replay), UINT32_MAX);
	UT_ASSERT_EQ(writes, before);
	cold_map_end();
}

#include "test_cluster_cold_relmap_pending.inc"
UT_TEST(test_relmap_large_declaration_is_whole_and_budgeted)
{
	for (unsigned count = 64; count <= 128; count += count == 64 ? 1 : 63) {
		ClusterColdRelmapInputV1 *batch = calloc(count, sizeof(*batch));
		cold_map_setup();
		for (uint32 i = 0; i < count; ++i) {
			batch[i] = declared;
			batch[i].staged.identity.shared = false;
			batch[i].staged.identity.dbid = 1000 + i;
		}
		UT_ASSERT_EQ(cluster_cold_plan_relmap_declare_v1(replay.plan, batch, count), CLUSTER_COLD_OK);
		UT_ASSERT_EQ(replay.plan->relmap_count, count);
		if (replay.plan->relmap_count == count)
			UT_ASSERT_EQ(replay.plan->relmap_inputs[count - 1].input.staged.identity.dbid, 999 + count);
		free(batch);
		cold_map_end();
	}
}

UT_TEST(test_relmap_large_batch_rejects_whole_tail_and_budget_before_copy)
{
	const uint32 count = 65;
	ClusterColdRelmapInputV1 *batch = calloc(count, sizeof(*batch));
	Size used;
	cold_map_setup();
	used = replay.plan->memory_used;
	for (uint32 i = 0; i < count; ++i) {
		batch[i] = declared;
		batch[i].staged.identity.shared = false;
		batch[i].staged.identity.dbid = 1000 + i;
	}
	batch[count - 1].staged.pending_owner.boot_incarnation = 0;
	UT_ASSERT_EQ(cluster_cold_plan_relmap_declare_v1(replay.plan, batch, count), CLUSTER_COLD_STRUCTURAL_UNSUPPORTED);
	UT_ASSERT(replay.plan->relmap_inputs == NULL && replay.plan->relmap_count == 0);
	UT_ASSERT_EQ(replay.plan->memory_used, used);
	batch[count - 1].staged.pending_owner = declared.staged.pending_owner;
	replay.plan->memory_budget = used + count * sizeof(ColdRelmapInput) - 1;
	UT_ASSERT_EQ(cluster_cold_plan_relmap_declare_v1(replay.plan, batch, count), CLUSTER_COLD_CAPACITY);
	UT_ASSERT(replay.plan->relmap_inputs == NULL && replay.plan->relmap_count == 0);
	UT_ASSERT_EQ(replay.plan->memory_used, used);
	free(batch); cold_map_end();
}


/* The original control selection is a controlled value here; every pair
 * write/read and both original planner passes execute their product bodies. */
static void
cold_managed_input(unsigned fault, ClusterColdRelmapWalV1 *out)
{
	ClusterColdRelmapWalV1 wal = {0};
	ClusterRelmapV2Image clean, intent;
	unsigned char bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
	cold_map_setup();
	declared.retention = NULL; declared.retention_lock = NULL;
	declared.file_identity = (ClusterRecoveryFileIdentityV2){0};
	declared.file_identity.kind = CLUSTER_RECOVERY_FILE_RELMAP_V2;
	declared.file_identity.format_id = CLUSTER_RECOVERY_FORMAT_ID_V2;
	declared.file_identity.format_version = CLUSTER_RECOVERY_FORMAT_VERSION_V2;
	declared.file_identity.system_identifier = identity.system_identifier;
	declared.file_identity.database_incarnation = identity.database_incarnation;
	memcpy(declared.file_identity.storage_uuid, replay.sources[0].claim.identity.storage_uuid, 16);
	declared.file_identity.redo_branch_uuid[0] = 7;
	declared.file_identity.redo_branch_generation = 2;
	declared.file_identity.redo_timeline = 1;
	declared.file_identity.tablespace_oid = GLOBALTABLESPACE_OID;
	declared.file_identity.origin = 0; /* creator differs from replay writer */
	declared.file_identity.creation_generation = 91;
	declared.file_identity.registration_generation = 6;
	clean = declared.staged; clean.pending_generation = 0;
	memset(&clean.pending_owner, 0, sizeof(clean.pending_owner));
	memset(&clean.pending, 0, sizeof(clean.pending));
	UT_ASSERT(cluster_relmap_file_encode_v2(&declared.file_identity, &clean, bytes, sizeof(bytes)));
	write_copy(0, bytes, sizeof(bytes)); write_copy(1, bytes, sizeof(bytes));
	reset_io(); mapping_held = true; relmap_x_held = true;
	declared.frame.info = map_decoded.header.xl_info = XLOG_RELMAP_UPDATE_V2;
	declared.cut.tail_end = replay.participants[0].tail_end = 4096;
	declared.frame.end_rec_ptr = declared.staged.pending_owner.wal_end = 4096;
	map_reader.EndRecPtr = map_decoded.next_lsn = 4096;
	map_decoded.main_data_len = sizeof(map_payload);
	map_decoded.header.xl_tot_len = SizeOfXLogRecord + 5 + sizeof(map_payload);
	intent = declared.staged; intent.pending_owner.wal_end = 0;
	UT_ASSERT(cluster_relmap_wal_encode_intent_v2(&declared.file_identity, &intent, map_payload, sizeof(map_payload)));
	records[0][0].info = XLOG_RELMAP_UPDATE_V2; records[0][0].end_rec_ptr = 4096;
	records[0][0].relmap_file_identity = &declared.file_identity;
	records[0][0].relmap_staged = &declared.staged;
	/* Replace the empty original plan to use the actual changed cut. */
	cluster_cold_plan_destroy_v1(&replay.plan);
	UT_ASSERT_EQ(cluster_cold_plan_create_v1(replay.participants, 2, 4194304, &replay.plan), CLUSTER_COLD_OK);
	wal.participant = 0; wal.identity = identity; wal.generation = 8;
	wal.owner = intent.pending_owner; wal.file_identity = declared.file_identity; wal.reader = &map_reader;
	if (fault == 1) ++wal.file_identity.creation_generation;
	if (fault == 2) ++wal.owner.boot_incarnation;
	if (fault == 3) map_payload[127] ^= 1;
	*out = wal;
}

static ClusterColdDetailV1
cold_managed_setup(unsigned fault)
{
	ClusterColdRelmapWalV1 wal;
	cold_managed_input(fault, &wal);
	return cluster_cold_plan_relmap_from_recovery_wal_v1(replay.plan, replay.sources, 2, 2, &wal, 1);
}

/* Controlled registry and serial authority; the real scanner input binding,
 * SIDE seal, managed file reader, merged executor and duplicate all run. */
bool
cold_relmap_registry_current(ClusterColdTypedV1 *typed, ClusterRecoveryFencePlan *fence)
{
	return typed == &replay && !mapping_held && cluster_cold_typed_sources_current_v1(typed, fence);
}

UT_TEST(test_ordinary_serial_batch_precedes_read_only_merged_cut)
{
	BackendType saved = MyBackendType;
	for (int variant = 0; variant < 5; ++variant) {
		ClusterColdNativeRegistryV2 registry = {0};
		ClusterControlNativeInventoryV2 inventory = {0};
		ClusterRecoveryFileIdentityV2 files[2];
		ClusterColdRelmapWalV1 wal;
		ClusterColdStepV1 step;
		ClusterRecoveryFencePlan *fence = (ClusterRecoveryFencePlan *)&replay;
		ClusterRelmapRecoveryPins *pins;
		uint8 bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
		bool ok;
		ColdRelmapInput *entry;
		cold_managed_input(0, &wal);
		files[0] = declared.file_identity;
		files[1] = files[0]; files[1].database_oid = 501; files[1].tablespace_oid = DEFAULTTABLESPACE_OID;
		registry.inventory = &inventory; inventory.files = files;
		inventory.info.mode = CLUSTER_NATIVE_FILES_MANAGED_V2;
		inventory.info.capacity = inventory.info.count = variant == 2 ? 2 : 1;
		replay.native_registry = &registry;
		replay.plan->relmap_scan_owner = &replay;
		UT_ASSERT_EQ(cold_relmap_bind_scanned_update(replay.plan, 0, &replay.sources[0],
			&map_reader, &records[0][0]), CLUSTER_COLD_OK);
		UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
		UT_ASSERT_EQ(cold_relmap_retain_scanned_batch(&replay), CLUSTER_COLD_OK);
		replay.plan->relmap_scan_owner = NULL;
		pins = replay.plan->relmap_recovery;
		entry = replay.plan->relmap_inputs;
		UT_ASSERT(pins && !pins->restored && entry && !entry->applied);
		if (!pins || !entry) { cold_map_end(); break; }
		UT_ASSERT(cluster_relmap_file_encode_v2(&files[0], &entry->input.staged, bytes, sizeof(bytes)));
		if (variant == 1) {
			write_copy(0, bytes, sizeof(bytes)); write_copy(1, bytes, sizeof(bytes));
		}
		mapping_held = false; MyBackendType = B_STARTUP;
		if (variant == 3) relmap_x_held = false;
		ok = cold_relmap_disk_preflight(&replay, fence);
		UT_ASSERT_EQ(ok, variant != 2 && variant != 3);
		UT_ASSERT_EQ(pins->restored, ok);
		UT_ASSERT_EQ(writes, 0);
		if (ok) {
			UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 1, &step));
			if (variant == 4) write_copy(0, bytes, sizeof(bytes));
			ok = cluster_cold_typed_relmap_record_v1(&replay, fence, &step, &map_reader);
			UT_ASSERT_EQ(ok, variant != 4);
			if (ok) {
				UT_ASSERT(cluster_cold_typed_relmap_record_v1(&replay, fence, &step, &map_reader));
				UT_ASSERT(cluster_cold_typed_relmap_ready_v1(&replay, fence));
				UT_ASSERT_EQ(pins->staged[0], variant == 1);
				UT_ASSERT_EQ(entry->cut, variant == 1 ? RELMAP_CUT_STAGE_STAGE : RELMAP_CUT_OLD_OLD);
			}
		}
		UT_ASSERT_EQ(writes, 0);
		UT_ASSERT(!mapping_held && !pins->transferred);
		MyBackendType = saved;
		cold_map_end();
	}
}

UT_TEST(test_startup_reads_clean_managed_baseline_under_a_short_shared_lock)
{
	ClusterColdRelmapWalV1 wal;
	BackendType saved = MyBackendType;
	ClusterColdDetailV1 detail;

	cold_managed_input(0, &wal);
	mapping_held = false;
	shared_acquires = shared_releases = 0;
	MyBackendType = B_STARTUP;
	detail = cluster_cold_plan_relmap_from_recovery_wal_v1(replay.plan, replay.sources, 2, 2, &wal, 1);
	MyBackendType = saved;
	UT_ASSERT_EQ(detail, CLUSTER_COLD_OK);
	UT_ASSERT_EQ(shared_acquires, 1);
	UT_ASSERT_EQ(shared_releases, 1);
	UT_ASSERT(!mapping_held && !InterruptHoldoffCount && !writes);
	UT_ASSERT(replay.plan->relmap_recovery->restored);
	cold_map_end();
}

UT_TEST(test_startup_locks_managed_replay_once_and_only_reads_the_duplicate)
{
	ClusterColdStepV1 step;
	BackendType saved = MyBackendType;
	bool applied, repeated;
	unsigned after;

	UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
	UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 1, &step));
	mapping_held = false;
	exclusive_acquires = exclusive_releases = shared_acquires = shared_releases = 0;
	MyBackendType = B_STARTUP;
	physical_checks_under_x = 0;
	applied = cluster_cold_typed_relmap_record_v1(&replay, (ClusterRecoveryFencePlan *)&replay, &step, &map_reader);
	after = writes;
	repeated = cluster_cold_typed_relmap_record_v1(&replay, (ClusterRecoveryFencePlan *)&replay, &step, &map_reader);
	MyBackendType = saved;
	UT_ASSERT(applied && repeated && after > 0);
	UT_ASSERT_EQ(physical_checks_under_x, 0);
	UT_ASSERT_EQ(writes, after);
	UT_ASSERT_EQ(exclusive_acquires, 1);
	UT_ASSERT_EQ(exclusive_releases, 1);
	UT_ASSERT_EQ(shared_acquires, 1);
	UT_ASSERT_EQ(shared_releases, 1);
	UT_ASSERT(!mapping_held && !InterruptHoldoffCount);
	UT_ASSERT(replay.plan->relmap_recovery->staged[0]);
	cold_map_end();
}

static bool
managed_stage_finished(void)
{
	return replay.plan->relmap_recovery->staged[0];
}

UT_TEST(test_first_stage_rechecks_original_source_after_lock_wait)
{
	ClusterColdStepV1 step;
	BackendType saved = MyBackendType;
	bool ok;

	UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
	UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 1, &step));
	mapping_held = false;
	MyBackendType = B_STARTUP;
	revoke_on_mapping_grant = true;
	ok = cluster_cold_typed_relmap_record_v1(&replay, (ClusterRecoveryFencePlan *)&replay, &step, &map_reader);
	revoke_on_mapping_grant = false;
	MyBackendType = saved;
	UT_ASSERT(!ok && !mapping_held && !InterruptHoldoffCount && relmap_x_held);
	UT_ASSERT_EQ(writes, 0);
	UT_ASSERT(!replay.plan->relmap_recovery->staged[0] && !replay.plan->relmap_recovery->transferred);
	UT_ASSERT(replay.plan->relmap_failed && replay.plan->relmap_recovery->count == 1);
	cold_map_end();
}

UT_TEST(test_managed_baseline_and_stage_unlock_after_error_and_keep_recovery_pins)
{
	BackendType saved = MyBackendType;
	for (unsigned stage = 0; stage <= 1; stage++) {
		ClusterColdRelmapWalV1 wal;
		ClusterColdStepV1 step;
		volatile bool caught = false;
		cold_managed_input(0, &wal);
		if (stage) {
			UT_ASSERT_EQ(cluster_cold_plan_relmap_from_recovery_wal_v1(
				replay.plan, replay.sources, 2, 2, &wal, 1), CLUSTER_COLD_OK);
			UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
			UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 1, &step));
		}
		mapping_held = false;
		shared_x_checks_to_error = stage ? 0 : 1;
		exclusive_x_read_error = stage != 0;
		MyBackendType = B_STARTUP;
		PG_TRY();
		{
			if (stage)
				(void) cluster_cold_typed_relmap_record_v1(&replay,
					(ClusterRecoveryFencePlan *)&replay, &step, &map_reader);
			else
				(void) cluster_cold_plan_relmap_from_recovery_wal_v1(
					replay.plan, replay.sources, 2, 2, &wal, 1);
		}
		PG_CATCH(); { caught = true; }
		PG_END_TRY();
		MyBackendType = saved;
		UT_ASSERT(caught && !mapping_held && !InterruptHoldoffCount && relmap_x_held);
		UT_ASSERT(replay.plan->relmap_failed && replay.plan->relmap_recovery->count == 1);
		UT_ASSERT(!replay.plan->relmap_recovery->transferred);
		if (stage) {
			UT_ASSERT(writes > 0 && replay.plan->relmap_recovery->staged[0]);
			UT_ASSERT(!cluster_cold_typed_relmap_record_v1(&replay,
				(ClusterRecoveryFencePlan *)&replay, &step, &map_reader));
		} else
			UT_ASSERT(!writes && !replay.plan->relmap_recovery->restored);
		cold_map_end();
	}
}

UT_TEST(test_managed_first_replay_refuses_lock_upgrade_and_missing_namespace_x)
{
	BackendType saved = MyBackendType;
	for (unsigned fault = 0; fault < 3; fault++) {
		ClusterColdStepV1 step;
		bool ok;
		UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
		UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
		UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 1, &step));
		mapping_held = false;
		MyBackendType = B_STARTUP;
		if (fault == 0) LWLockAcquire(RelationMappingLock, LW_SHARED);
		if (fault == 1) LWLockAcquire(&retention_lock, LW_EXCLUSIVE);
		if (fault == 2) relmap_x_held = false;
		ok = cluster_cold_typed_relmap_record_v1(&replay,
			(ClusterRecoveryFencePlan *)&replay, &step, &map_reader);
		if (fault == 0) LWLockRelease(RelationMappingLock);
		if (fault == 1) LWLockRelease(&retention_lock);
		relmap_x_held = true;
		MyBackendType = saved;
		UT_ASSERT(!ok && !writes && replay.plan->relmap_failed);
		UT_ASSERT(!replay.plan->relmap_recovery->attempted[0]
			&& !replay.plan->relmap_recovery->transferred);
		cold_map_end();
	}
}

UT_TEST(test_startup_baseline_refuses_pending_copies_from_another_wal_end)
{
	ClusterColdRelmapWalV1 wal;
	unsigned char bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
	ClusterColdDetailV1 detail;
	cold_managed_input(0, &wal);
	/* Same namespace, generation and writer, but from a different WAL record. */
	declared.staged.pending_owner.wal_end += 8;
	UT_ASSERT(cluster_relmap_file_encode_v2(&wal.file_identity, &declared.staged, bytes, sizeof(bytes)));
	write_copy(0, bytes, sizeof(bytes));
	write_copy(1, bytes, sizeof(bytes));
	reset_io();
	detail = cluster_cold_plan_relmap_from_recovery_wal_v1(replay.plan, replay.sources, 2, 2, &wal, 1);
	UT_ASSERT(detail != CLUSTER_COLD_OK && !writes);
	UT_ASSERT(replay.plan->relmap_failed && !replay.plan->relmap_recovery->restored);
	cold_map_end();
}

UT_TEST(test_managed_original_merge_stages_between_pages_and_rechecks_duplicate)
{
	ClusterColdStepV1 step;
	unsigned after;
	UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_OK);
	UT_ASSERT_EQ(page_observations, 2);
	UT_ASSERT(cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
	UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 1, &step));
	after = writes;
	UT_ASSERT(cluster_cold_typed_relmap_record_v1(&replay, (ClusterRecoveryFencePlan *)&replay, &step, &map_reader));
	UT_ASSERT_EQ(writes, after);
	UT_ASSERT(replay.plan->relmap_recovery->attempted[0] && replay.plan->relmap_recovery->staged[0]);
	UT_ASSERT(!replay.plan->relmap_recovery->transferred);
	cold_map_end();
}

UT_TEST(test_managed_declaration_independent_binding_and_complete_intent_refuse_before_io)
{
	for (unsigned fault = 1; fault <= 3; ++fault) {
		UT_ASSERT_NE(cold_managed_setup(fault), CLUSTER_COLD_OK);
		UT_ASSERT_EQ(writes, 0); UT_ASSERT_EQ(reads, 0);
		UT_ASSERT(replay.plan->relmap_failed);
		cold_map_end();
	}
}

UT_TEST(test_managed_missing_declaration_and_changed_full_image_cannot_capture)
{
	UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
	++declared.staged.committed.mappings[0].mapfilenumber;
	UT_ASSERT_EQ(cluster_cold_plan_feed_v1(replay.plan, 0, &records[0][0]), CLUSTER_COLD_STRUCTURAL_UNSUPPORTED);
	UT_ASSERT_EQ(writes, 0); cold_map_end();
}

UT_TEST(test_managed_partial_pair_failure_and_owner_error_keep_custody_no_retry)
{
	for (unsigned fault = 0; fault < 2; ++fault) {
		ClusterColdStepV1 step;
		unsigned after;
		UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
		UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
		if (fault == 0) fail_rename = 2;
		else source_error_at = source_checks + 1;
		if (fault == 0) UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_CALLBACK);
		else {
			bool caught = false;
			PG_TRY(); { (void)cold_map_run(); } PG_CATCH(); { caught = true; } PG_END_TRY();
			UT_ASSERT(caught);
		}
		after = writes; fail_rename = 0; source_error_at = 0;
		UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 1, &step));
		UT_ASSERT(!cluster_cold_typed_relmap_record_v1(&replay, (ClusterRecoveryFencePlan *)&replay, &step, &map_reader));
		UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
		UT_ASSERT_EQ(writes, after);
		UT_ASSERT_EQ(replay.plan->relmap_recovery->count, 1);
		UT_ASSERT(!replay.plan->relmap_recovery->transferred);
		cold_map_end();
	}
}

UT_TEST(test_managed_full_binding_and_wal_tail_remain_required_after_seal)
{
	for (unsigned fault = 0; fault < 3; ++fault) {
		UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
		UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
		if (fault == 0) map_payload[sizeof(map_payload) - 1] ^= 1;
		if (fault == 1) ++map_decoded.header.xl_tot_len;
		if (fault == 2) ++replay.plan->relmap_inputs[0].input.file_identity.creation_generation;
		UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_CALLBACK);
		UT_ASSERT_EQ(writes, 0);
		UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
		UT_ASSERT(replay.plan->relmap_recovery->count == 1 && !replay.plan->relmap_recovery->transferred);
		cold_map_end();
	}
}

UT_TEST(test_managed_observation_cannot_supply_a_missing_declaration_or_registration)
{
	cold_map_setup(); records[0][0].info = XLOG_RELMAP_UPDATE_V2;
	UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_STRUCTURAL_UNSUPPORTED);
	UT_ASSERT_EQ(writes, 0); cold_map_end();
	UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
	++declared.file_identity.creation_generation;
	UT_ASSERT_EQ(cluster_cold_plan_feed_v1(replay.plan, 0, &records[0][0]), CLUSTER_COLD_STRUCTURAL_UNSUPPORTED);
	UT_ASSERT_EQ(writes, 0); cold_map_end();
}

UT_TEST(test_managed_ready_rechecks_both_complete_original_files_and_never_rewrites)
{
	unsigned after;
	char path[MAXPGPATH];
	UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_OK);
	after = writes;
	snprintf(path, sizeof(path), "%s/%s", directory, names[1]);
	UT_ASSERT_EQ(unlink(path), 0);
	UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
	UT_ASSERT_EQ(writes, after);
	UT_ASSERT(replay.plan->relmap_recovery->staged[0] && !replay.plan->relmap_recovery->transferred);
	cold_map_end();
}

UT_TEST(test_managed_repeat_and_ready_retain_original_sync_and_namespace_x_guards)
{
	for (unsigned mode = 0; mode < 2; ++mode) {
		for (unsigned fault = 0; fault < 3; ++fault) {
			ClusterColdStepV1 step;
			unsigned after;
			bool ok;
			UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
			UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
			UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_OK);
			UT_ASSERT(cluster_cold_plan_step_v1(replay.plan, 1, &step));
			after = writes;
			if (fault == 0) relmap_x_held = false;
			if (fault == 1) enableFsync = false;
			if (fault == 2) namespace_x_checks_until_loss = 2;
			ok = mode == 0
				? cluster_cold_typed_relmap_record_v1(&replay, (ClusterRecoveryFencePlan *)&replay, &step, &map_reader)
				: cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay);
			enableFsync = true; relmap_x_held = true; namespace_x_checks_until_loss = 0;
			UT_ASSERT(!ok);
			UT_ASSERT(replay.plan->relmap_failed);
			UT_ASSERT(!cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay));
			UT_ASSERT_EQ(writes, after);
			UT_ASSERT(replay.plan->relmap_recovery->staged[0] && !replay.plan->relmap_recovery->transferred);
			cold_map_end();
		}
	}
}

/* Controlled Start owner; replay, pin checks and both disk files are real. */
static int start_marker;
static bool start_failed;
BackendType MyBackendType;
volatile uint32 CritSectionCount;

bool
ClusterColdRecoveryRelmapCurrent(const struct ClusterRecoveryStartV1 *start)
{
	return !shared_mapping && !start_failed && start == (const struct ClusterRecoveryStartV1 *)&start_marker;
}

void
ClusterColdRecoveryRelmapFail(const struct ClusterRecoveryStartV1 *start)
{
	UT_ASSERT(start == (const struct ClusterRecoveryStartV1 *)&start_marker);
	start_failed = true;
}

const ClusterColdTypedV1 *
ClusterColdRecoveryTxInputs(const struct ClusterRecoveryStartV1 *start)
{
	return ClusterColdRecoveryRelmapCurrent(start) ? &replay : NULL;
}

void
ForEachLWLockHeldByMe(void (*visit)(LWLock *, LWLockMode, void *), void *arg)
{
	if (mapping_held)
		visit(RelationMappingLock, shared_mapping ? LW_SHARED : LW_EXCLUSIVE, arg);
	if (retention_held)
		visit(held_retention_lock, LW_EXCLUSIVE, arg);
}

UT_TEST(test_managed_staged_pair_rechecked_from_unlocked_replay_and_start)
{
	const struct ClusterRecoveryStartV1 *start = (const struct ClusterRecoveryStartV1 *)&start_marker;
	BackendType saved_type = MyBackendType;
	unsigned before;
	bool ready, first, repeat;

	UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_OK);
	before = writes;
	mapping_held = start_failed = false;
	shared_acquires = shared_releases = 0;
	MyBackendType = B_STARTUP;
	ready = cluster_cold_typed_relmap_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay);
	first = cluster_cold_relmap_replay_recheck_v1(start);
	repeat = cluster_cold_relmap_pending_replay_recheck_v1(start);
	MyBackendType = saved_type;
	UT_ASSERT(ready && first && repeat);
	UT_ASSERT_EQ(shared_acquires, 3);
	UT_ASSERT_EQ(shared_releases, 3);
	UT_ASSERT(!mapping_held && !start_failed && !replay.plan->relmap_failed);
	UT_ASSERT_EQ(writes, before);
	UT_ASSERT(replay.plan->relmap_recovery->staged[0] && !replay.plan->relmap_recovery->transferred);
	cold_map_end();
}

UT_TEST(test_managed_stage_read_error_unlocks_and_retains_original_debt)
{
	const struct ClusterRecoveryStartV1 *start = (const struct ClusterRecoveryStartV1 *)&start_marker;
	BackendType saved_type = MyBackendType;
	volatile bool caught = false;
	unsigned before;

	UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_OK);
	mapping_held = start_failed = false;
	shared_acquires = shared_releases = 0;
	before = writes;
	MyBackendType = B_STARTUP;
	/* Raise at the final X check after the physical reads. */
	shared_x_checks_to_error = 2;
	PG_TRY(); { (void)cluster_cold_relmap_pending_replay_recheck_v1(start); }
	PG_CATCH(); { caught = true; }
	PG_END_TRY();
	shared_x_checks_to_error = 0;
	MyBackendType = saved_type;
	UT_ASSERT(caught && start_failed && replay.plan->relmap_failed);
	UT_ASSERT_EQ(shared_acquires, 1);
	UT_ASSERT_EQ(shared_releases, 1);
	UT_ASSERT(!mapping_held && !InterruptHoldoffCount);
	UT_ASSERT_EQ(writes, before);
	UT_ASSERT(replay.plan->relmap_recovery->staged[0] && !replay.plan->relmap_recovery->transferred);
	cold_map_end();
}

UT_TEST(test_unlocked_managed_ready_requires_original_startup_read_context)
{
	BackendType saved_type = MyBackendType;
	for (unsigned fault = 0; fault < 5; ++fault) {
		unsigned before;
		bool ok;
		UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
		UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
		UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_OK);
		mapping_held = false;
		shared_acquires = shared_releases = 0;
		before = writes;
		MyBackendType = fault == 0 ? B_BACKEND : B_STARTUP;
		if (fault == 1) CritSectionCount++;
		if (fault == 2) LWLockAcquire(&retention_lock, LW_EXCLUSIVE);
		if (fault == 3) relmap_x_held = false;
		if (fault == 4) enableFsync = false;
		ok = cluster_cold_typed_relmap_pending_ready_v1(&replay, (ClusterRecoveryFencePlan *)&replay);
		if (fault == 1) CritSectionCount--;
		if (fault == 2) LWLockRelease(&retention_lock);
		enableFsync = relmap_x_held = true;
		MyBackendType = saved_type;
		UT_ASSERT(!ok && replay.plan->relmap_failed);
		UT_ASSERT_EQ(shared_acquires, 0);
		UT_ASSERT_EQ(writes, before);
		UT_ASSERT(replay.plan->relmap_recovery->staged[0] && !replay.plan->relmap_recovery->transferred);
		cold_map_end();
	}
}

UT_TEST(test_start_recheck_refuses_raw_substitution_for_managed_stage)
{
	const struct ClusterRecoveryStartV1 *start = (const struct ClusterRecoveryStartV1 *)&start_marker;
	unsigned char raw[CLUSTER_RELMAP_V2_FILE_SIZE];
	unsigned writes_before;
	BackendType saved_type = MyBackendType;

	UT_ASSERT_EQ(cold_managed_setup(0), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_seal(false, true), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cold_map_run(), CLUSTER_COLD_REPLAY_OK);
	UT_ASSERT_EQ(cluster_relmap_v2_encode(&declared.staged, raw, sizeof(raw)), CLUSTER_RELMAP_V2_VALID);
	write_copy(0, raw, sizeof(raw));
	write_copy(1, raw, sizeof(raw));
	shared_acquires = shared_releases = 0;
	mapping_held = false;
	start_failed = false;
	MyBackendType = B_STARTUP;
	writes_before = writes;
	UT_ASSERT(!cluster_cold_relmap_pending_replay_recheck_v1(start));
	UT_ASSERT_EQ(shared_acquires, 1);
	UT_ASSERT_EQ(shared_releases, 1);
	UT_ASSERT(start_failed && replay.plan->relmap_failed);
	UT_ASSERT(replay.plan->relmap_recovery->staged[0] && !replay.plan->relmap_recovery->transferred);
	UT_ASSERT_EQ(writes, writes_before);
	MyBackendType = saved_type;
	cold_map_end();
}

int
main(void)
{
	UT_PLAN(45);
	UT_RUN(test_ordinary_serial_batch_precedes_read_only_merged_cut);
	UT_RUN(test_first_stage_rechecks_original_source_after_lock_wait);
	UT_RUN(test_managed_baseline_and_stage_unlock_after_error_and_keep_recovery_pins);
	UT_RUN(test_managed_first_replay_refuses_lock_upgrade_and_missing_namespace_x);
	UT_RUN(test_startup_reads_clean_managed_baseline_under_a_short_shared_lock);
	UT_RUN(test_startup_locks_managed_replay_once_and_only_reads_the_duplicate);
	UT_RUN(test_startup_baseline_refuses_pending_copies_from_another_wal_end);
	UT_RUN(test_unlocked_managed_ready_requires_original_startup_read_context);
	UT_RUN(test_managed_staged_pair_rechecked_from_unlocked_replay_and_start);
	UT_RUN(test_managed_stage_read_error_unlocks_and_retains_original_debt);
	UT_RUN(test_start_recheck_refuses_raw_substitution_for_managed_stage);
	UT_RUN(test_managed_repeat_and_ready_retain_original_sync_and_namespace_x_guards);
	UT_RUN(test_managed_full_binding_and_wal_tail_remain_required_after_seal);
	UT_RUN(test_managed_observation_cannot_supply_a_missing_declaration_or_registration);
	UT_RUN(test_managed_ready_rechecks_both_complete_original_files_and_never_rewrites);
	UT_RUN(test_managed_original_merge_stages_between_pages_and_rechecks_duplicate);
	UT_RUN(test_managed_declaration_independent_binding_and_complete_intent_refuse_before_io);
	UT_RUN(test_managed_missing_declaration_and_changed_full_image_cannot_capture);
	UT_RUN(test_managed_partial_pair_failure_and_owner_error_keep_custody_no_retry);
	UT_RUN(test_relmap_runs_between_other_source_pages_and_duplicate_does_not_write);
	UT_RUN(test_relmap_without_declared_participant_keeps_structural_refusal);
	UT_RUN(test_relmap_missing_capture_never_seals_or_writes);
	UT_RUN(test_relmap_wrong_generation_or_source_declaration_refuses_before_io);
	UT_RUN(test_relmap_partial_pair_write_retains_pin_and_refuses_retry);
	UT_RUN(test_relmap_source_drift_or_missing_original_pin_cannot_stage);
	UT_RUN(test_relmap_complete_native_image_is_compared_before_stage);
	UT_RUN(test_relmap_late_pair_drift_blocks_completion_without_rewrite);
	UT_RUN(test_relmap_first_and_late_owner_errors_are_sticky);
	UT_RUN(test_relmap_declaration_is_before_feed_once_and_budgeted);
	UT_RUN(test_relmap_requires_original_sealed_side_before_first_write);
	UT_RUN(test_relmap_cannot_borrow_same_frame_with_foreign_saved_custody);
	UT_RUN(test_relmap_complete_sealed_native_header_is_required_before_stage);
	UT_RUN(test_relmap_side_or_header_late_loss_cannot_retry_durable_pair);
	UT_RUN(test_relmap_final_receipt_refuses_missing_or_substituted_side);
	UT_RUN(test_creation_plan_cannot_borrow_pending_execution_or_completion);
	UT_RUN(test_pending_conjunct_does_not_complete_unconsumed_creation);
	UT_RUN(test_creation_only_has_empty_pending_component_and_old_gates_refuse);
	UT_RUN(test_pending_count_requires_complete_original_receipts_and_metadata);
	UT_RUN(test_pending_readiness_rejects_late_source_side_pin_or_pair_change);
	UT_RUN(test_pending_readiness_owner_errors_are_sticky_without_rewrite);
	UT_RUN(test_pending_only_plan_keeps_original_completion_behavior);
	UT_RUN(test_pending_input_preserves_original_receipt_without_consuming_creation);
	UT_RUN(test_pending_input_refuses_empty_or_changed_complete_source);
	UT_RUN(test_relmap_large_declaration_is_whole_and_budgeted);
	UT_RUN(test_relmap_large_batch_rejects_whole_tail_and_budget_before_copy);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

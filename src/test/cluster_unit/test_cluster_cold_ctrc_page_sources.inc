/*-------------------------------------------------------------------------
 * test_cluster_cold_ctrc_page_sources.inc
 *   Original Startup PAGE plan-to-native-generation composition.
 *
 * Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * Original Start, observation, budget and cleanup execute. Physical census,
 * sealed graph and native generation/holder leaves remain controlled here;
 * native generation custody has its separate real ROOT/input suite.
 *-------------------------------------------------------------------------
 */
static unsigned page_source_fault, page_source_factories;
static uint32 page_source_input_count;
static bool page_source_error, page_source_native_current, page_source_current_error;
static void (*page_source_current_step)(void);
static void (*page_source_step)(void);
static void (*page_source_shape)(ClusterRecoveryCtrcReplaySetSourceV1 *);
static uint64 page_source_request_delta[CLUSTER_WAL_INPUTS_MAX];
static uint64 page_source_scope_delta, page_source_retention_delta;

/* The native guard and the continuous pin refer to different ROOT records.
 * The original merge/retention tests exercise their real storage. */
static uint32 page_pin_crc_delta;
static uint64 page_pin_sequence_delta;
static uint64 page_selected_sequence_delta;
static ClusterControlRootFileToken page_selected_file;
static uint8 page_record_authority[16] = {7};
static uint64 page_request_sequence = 20, page_pin_sequence = 21;

static ClusterControlRootReadToken
page_request_root(uint16 thread)
{
	ClusterControlRootReadToken token = {0};

	memcpy(token.authority_uuid, page_record_authority, sizeof(token.authority_uuid));
	token.origin_thread_id = thread;
	token.lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED;
	token.file_txn_seq = page_request_sequence;
	token.root_publish_seq = 10;
	token.record_crc32c = 97;
	return token;
}

ClusterControlRootReadToken
cluster_wal_retention_pin_root_read_v1(ClusterWalRetentionPin *pin, uint16 thread)
{
	ClusterControlRootReadToken token = {0};

	UT_ASSERT(pin == (ClusterWalRetentionPin *)&tx_fence_object);
	memcpy(token.authority_uuid, page_record_authority, sizeof(token.authority_uuid));
	token.origin_thread_id = thread;
	token.lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE;
	token.root_publish_seq = 11;
	token.file_txn_seq = page_pin_sequence + page_pin_sequence_delta;
	token.record_crc32c = 101 + page_pin_crc_delta;
	return token;
}

static void
page_source_fixture_reset(void)
{
	page_source_fault = page_source_factories = 0;
	page_source_input_count = 1;
	page_pin_crc_delta = 0;
	page_pin_sequence_delta = 0;
	page_selected_sequence_delta = 0;
	memset(&page_selected_file, 0, sizeof(page_selected_file));
	memset(page_record_authority, 0, sizeof(page_record_authority));
	page_record_authority[0] = 7;
	page_request_sequence = 20;
	page_pin_sequence = 21;
	page_source_error = page_source_current_error = false; page_source_native_current = true;
	merge_request_crc_delta = 0;
	page_source_shape = NULL;
	page_source_current_step = NULL;
	page_source_step = NULL;
	memset(page_source_request_delta, 0, sizeof(page_source_request_delta));
	page_source_scope_delta = page_source_retention_delta = 0;
}

uint32
cluster_wal_inputs_count_v1(ClusterWalInputsV1 *inputs)
{
	UT_ASSERT(inputs == (ClusterWalInputsV1 *)&observation_scope_object);
	UT_ASSERT(observation_scope_live && observation_cursor_live);
	return page_source_input_count;
}

static ClusterRecoveryCtrcReplaySetSourceV1
page_source_value(ClusterWalInputsV1 *scope, uint32 index)
{
	ClusterRecoveryCtrcReplaySetSourceV1 value = {0};
	uint32 ordinal = page_source_input_count == 3 ? (index + 1) % 3 : index;
	const ClusterRecoveryWalSourceObservationV1 *observed;
	if (index >= page_source_input_count || ordinal >= lengthof(observation_wal_sources))
		return value;
	observed = &observation_wal_sources[ordinal];
	value.scope = scope; value.ir_request_id = 817;
	value.ir_request_id += page_source_request_delta[index];
	value.scope_generation = 19 + page_source_scope_delta;
	value.root.authority_uuid[0] = 7;
	value.root.file_txn_seq = 24;
	value.root.image_sha256[0] = 37;
	if (page_selected_file.file_txn_seq)
		value.root = page_selected_file;
	value.root.file_txn_seq += page_selected_sequence_delta;
	value.input_owner.recovery_pin = (ClusterWalRetentionPin *)&tx_fence_object;
	value.replay_token = page_request_root(observed->source.claim.identity.origin_thread_id);
	value.input_owner.recovery_generation = 11 + page_source_retention_delta;
	value.work_generation = native_ctrc_work.generation;
	value.replay_count = 1; value.generation_count = page_source_input_count;
	value.generation_index = index;
	value.selected.kind = CLUSTER_WAL_INPUT_CHECKPOINT;
	value.selected.source = typed.sources[0];
	value.selected.checkpoint.identity = typed.sources[0].claim.identity;
	value.selected.checkpoint.lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE;
	value.generation.source = observed->source;
	value.generation_begin = observed->cut.scan_begin_inclusive;
	value.generation_end = observed->cut.scan_end_exclusive;
	value.generation_flags = observed->cut.flags;
	if (page_source_shape != NULL)
		page_source_shape(&value);
	return value;
}

ClusterRecoveryCtrcReplaySetSourceV1
cluster_wal_inputs_ctrc_generation_v1(ClusterWalInputsV1 *inputs, uint32 index)
{
	ClusterRecoveryCtrcReplaySetSourceV1 value;
	UT_ASSERT(inputs == (ClusterWalInputsV1 *)&observation_scope_object);
	UT_ASSERT(observation_scope_live && observation_cursor_live);
	UT_ASSERT_EQ(ctrc_driver_lwlocks, 0);
	page_source_factories++;
	if (page_source_error) pg_re_throw();
	value = page_source_value(inputs, index);
	if (page_source_fault == 1) memset(&value, 0, sizeof(value));
	if (page_source_fault == 2) value.generation.source.claim.claim_sha256[31]++;
	if (page_source_fault == 3) value.generation_end++;
	if (page_source_fault == 4) value.generation_index = 0;
	if (page_source_fault == 5) value.generation_flags ^= RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY;
	if (page_source_step != NULL) page_source_step();
	return value;
}

bool
cluster_wal_inputs_ctrc_replays_source_current_v1(const ClusterRecoveryCtrcReplaySetSourceV1 *source)
{
	ClusterRecoveryCtrcReplaySetSourceV1 expected;
	UT_ASSERT(observation_scope_live && observation_cursor_live);
	UT_ASSERT_EQ(ctrc_driver_lwlocks, 0);
	expected = page_source_value((ClusterWalInputsV1 *)&observation_scope_object,
		source->generation_index);
	if (page_source_current_error) pg_re_throw();
	if (page_source_current_step != NULL) page_source_current_step();
	return page_source_native_current && memcmp(source, &expected, sizeof(expected)) == 0;
}

bool
rf_page_online_plan_source_v1(const RfPageOnlinePlanV1 *plan, uint32 index,
	ClusterWalSourceRef *out)
{
	UT_ASSERT(plan == (RfPageOnlinePlanV1 *)&page_graph_token && page_graph_live);
	if (index >= observation_wal_source_count || index >= lengthof(observation_wal_sources))
		return false;
	*out = observation_wal_sources[index].source;
	return true;
}

static void
page_sources_three_ready(void)
{
	observation_two_ready();
	page_source_input_count = observation_wal_source_count = observation_manifest.source_count = 3;
	for (unsigned i = 1; i < 3; i++) {
		observation_wal_sources[i] = observation_wal_sources[0];
		observation_wal_sources[i].source.claim.identity.origin_owner_incarnation = 29 + i;
		observation_wal_sources[i].source.claim.claim_sha256[31] = i;
		observation_wal_sources[i].source_index = i;
		observation_wal_sources[i].cut.origin_owner_incarnation = 29 + i;
	}
	if (typed.replay_count == 2) {
		observation_wal_sources[2].source = typed.sources[1];
		observation_wal_sources[2].cut.failed_thread = typed.participants[1].thread_id;
		observation_wal_sources[2].cut.origin_owner_incarnation = typed.participants[1].owner_incarnation;
	}
	UT_ASSERT(ClusterColdRecoveryCtrcObserve(info.cluster_tx_start, 2 * 1024 * 1024));
	UT_ASSERT(ClusterColdRecoveryCtrcReplaysAcquire(info.cluster_tx_start));
}

UT_TEST(test_startup_page_sources_refuse_missing_or_changed_binding)
{
	for (unsigned fault = 1; fault <= 5; fault++) {
		page_sources_three_ready(); page_source_fault = fault;
		UT_ASSERT(!ClusterColdRecoveryCtrcPagePlanPrepare(info.cluster_tx_start, 1024 * 1024));
		UT_ASSERT(!ClusterColdRecoveryTxCurrent(info.cluster_tx_start));
		UT_ASSERT_EQ(observation_scope_releases + observation_census_destroys, 0);
		UT_ASSERT_EQ(window_region.checkpoint_owner.ctrc_accepted_generation, 0);
	}
}

UT_TEST(test_startup_page_sources_reserve_vector_budget_before_graph)
{
	ctrc_replay_request_fixture();
	UT_ASSERT(ClusterColdRecoveryCtrcReplaysAcquire(info.cluster_tx_start));
	UT_ASSERT(!ClusterColdRecoveryCtrcPagePlanPrepare(info.cluster_tx_start, 1));
	UT_ASSERT_EQ(page_graph_builds, 0);
	UT_ASSERT_EQ(observation_scope_releases + observation_census_destroys, 0);
}

UT_TEST(test_startup_page_sources_error_revokes_original_episode)
{
	volatile bool caught = false;
	ctrc_replay_request_fixture();
	UT_ASSERT(ClusterColdRecoveryCtrcReplaysAcquire(info.cluster_tx_start));
	page_source_error = true;
	PG_TRY(); { (void)ClusterColdRecoveryCtrcPagePlanPrepare(info.cluster_tx_start, 1024 * 1024); }
	PG_CATCH(); { caught = true; }
	PG_END_TRY();
	UT_ASSERT(caught); UT_ASSERT(!ClusterColdRecoveryTxCurrent(info.cluster_tx_start));
	UT_ASSERT_EQ(observation_scope_releases + observation_census_destroys, 0);
	ClusterReleaseColdRecoveryInputs(&info);
	UT_ASSERT_EQ(observation_scope_releases, 1); UT_ASSERT_EQ(observation_census_destroys, 1);
}

UT_TEST(test_startup_page_sources_revalidate_native_owner_on_repeat)
{
	ctrc_replay_request_fixture();
	UT_ASSERT(ClusterColdRecoveryCtrcReplaysAcquire(info.cluster_tx_start));
	UT_ASSERT(ClusterColdRecoveryCtrcPagePlanPrepare(info.cluster_tx_start, 1024 * 1024));
	page_source_native_current = false;
	UT_ASSERT(!ClusterColdRecoveryCtrcPagePlanPrepare(info.cluster_tx_start, 0));
	UT_ASSERT(!ClusterColdRecoveryTxCurrent(info.cluster_tx_start));
	UT_ASSERT_EQ(page_graph_builds, 1); UT_ASSERT_EQ(observation_scope_releases, 0);
}

UT_TEST(test_startup_page_sources_bind_three_original_indexes_in_graph_order)
{
	const ClusterRecoveryCtrcReplaySetSourceV1 *sources, *again;
	unsigned builds, factories, mutations;
	page_sources_three_ready(); builds = page_graph_builds;
	mutations = wal_inserts + stamp_writes;
	UT_ASSERT(ClusterColdRecoveryCtrcPageSources(info.cluster_tx_start, &native_ctrc_work, 3) == NULL);
	UT_ASSERT(ClusterColdRecoveryCtrcPagePlanPrepare(info.cluster_tx_start, 1024 * 1024));
	sources = ClusterColdRecoveryCtrcPageSources(info.cluster_tx_start, &native_ctrc_work, 3);
	UT_ASSERT(sources != NULL);
	if (sources == NULL) return;
	UT_ASSERT_EQ(sources[0].generation_index, 2);
	UT_ASSERT_EQ(sources[1].generation_index, 0);
	UT_ASSERT_EQ(sources[2].generation_index, 1);
	for (unsigned i = 0; i < 3; i++) {
		UT_ASSERT_EQ(sources[i].generation_count, 3);
		UT_ASSERT_EQ(sources[i].ir_request_id, 817);
		UT_ASSERT(memcmp(&sources[i].generation.source, &observation_wal_sources[i].source,
			sizeof(sources[i].generation.source)) == 0);
	}
	UT_ASSERT_EQ(page_graph_budget, 1024 * 1024 - 3 * sizeof(*sources));
	factories = page_source_factories;
	again = ClusterColdRecoveryCtrcPageSources(info.cluster_tx_start, &native_ctrc_work, 3);
	UT_ASSERT(again == sources); UT_ASSERT_EQ(page_source_factories, factories);
	UT_ASSERT_EQ(page_graph_builds, builds + 1);
	UT_ASSERT_EQ(wal_inserts + stamp_writes, mutations);
	UT_ASSERT_EQ(window_region.checkpoint_owner.ctrc_accepted_generation, 0);
	UT_ASSERT(ClusterColdRecoveryCtrcPageSources(info.cluster_tx_start, &native_ctrc_work, 2) == NULL);
	UT_ASSERT(ClusterColdRecoveryCtrcPageSources(info.cluster_tx_start, (const ClusterColdCtrcWorkV1 *)&typed, 3) == NULL);
	UT_ASSERT(ClusterColdRecoveryCtrcPageSources((const struct ClusterRecoveryStartV1 *)&info, &native_ctrc_work, 3) == NULL);
	UT_ASSERT_EQ(observation_scope_begins, 1); UT_ASSERT_EQ(observation_census_begins, 1);
	ClusterReleaseColdRecoveryInputs(&info);
	UT_ASSERT(strstr(observation_events, "PDR") != NULL);
	UT_ASSERT(ClusterColdRecoveryCtrcPageSources(NULL, &native_ctrc_work, 3) == NULL);
}

UT_TEST(test_startup_page_sources_reject_changed_full_value_and_original_cut)
{
	for (unsigned fault = 0; fault < 8; fault++) {
		const ClusterRecoveryCtrcReplaySetSourceV1 *saved;
		ClusterRecoveryCtrcReplaySetSourceV1 *changed;
		page_sources_three_ready();
		UT_ASSERT(ClusterColdRecoveryCtrcPagePlanPrepare(info.cluster_tx_start, 1024 * 1024));
		saved = ClusterColdRecoveryCtrcPageSources(info.cluster_tx_start, &native_ctrc_work, 3);
		UT_ASSERT(saved != NULL); if (saved == NULL) return;
		changed = (ClusterRecoveryCtrcReplaySetSourceV1 *)saved;
		if (fault == 0) changed[0].generation.checkpoint.checkpoint_lower_lsn++;
		if (fault == 1) changed[1].replay_token.file_txn_seq++;
		if (fault == 2) changed[2].ir_request_id++;
		if (fault == 3) changed[1].generation_index = changed[0].generation_index;
		if (fault == 4) changed[2].generation_count--;
		if (fault == 5) observation_wal_sources[1].cut.scan_end_exclusive++;
		if (fault == 6) observation_wal_sources[1].source.claim.claim_sha256[31]++;
		if (fault == 7) observation_wal_sources[2].source_index = 1;
		UT_ASSERT(ClusterColdRecoveryCtrcPageSources(info.cluster_tx_start, &native_ctrc_work, 3) == NULL);
		UT_ASSERT(!ClusterColdRecoveryTxCurrent(info.cluster_tx_start));
		UT_ASSERT(page_graph_live); UT_ASSERT_EQ(page_graph_builds, 1);
		UT_ASSERT_EQ(observation_scope_releases + observation_census_destroys, 0);
	}
}

static void
page_source_retire(void)
{
	page_source_current_step = page_source_step = NULL;
	cluster_recovery_cold_observation_close(cluster_recovery_cold_start);
}

UT_TEST(test_startup_page_sources_callback_retirement_preserves_pointer_lifetime)
{
	for (unsigned published = 0; published < 2; published++) {
		page_sources_three_ready();
		if (published) {
			UT_ASSERT(ClusterColdRecoveryCtrcPagePlanPrepare(info.cluster_tx_start, 1024 * 1024));
			page_source_current_step = page_source_retire;
			UT_ASSERT(ClusterColdRecoveryCtrcPageSources(info.cluster_tx_start, &native_ctrc_work, 3) == NULL);
		} else {
			page_source_step = page_source_retire;
			UT_ASSERT(!ClusterColdRecoveryCtrcPagePlanPrepare(info.cluster_tx_start, 1024 * 1024));
		}
		UT_ASSERT_EQ(page_graph_builds, 1); UT_ASSERT_EQ(page_graph_destroys, 1);
		UT_ASSERT(!page_graph_live); UT_ASSERT_EQ(observation_scope_releases, 1);
		UT_ASSERT_EQ(observation_census_destroys, 1);
		UT_ASSERT(!ClusterColdRecoveryTxCurrent(info.cluster_tx_start));
		ClusterReleaseColdRecoveryInputs(&info);
		UT_ASSERT_EQ(observation_scope_releases, 1); UT_ASSERT_EQ(observation_census_destroys, 1);
	}
}

UT_TEST(test_startup_page_sources_failure_before_allocation_keeps_original_debt)
{
	for (unsigned fault = 0; fault < 3; fault++) {
		page_sources_three_ready();
		if (fault == 0) page_source_input_count = 2;
		if (fault == 1) allocation_ok = false;
		UT_ASSERT(!ClusterColdRecoveryCtrcPagePlanPrepare(info.cluster_tx_start,
			fault == 2 ? 3 * sizeof(ClusterRecoveryCtrcReplaySetSourceV1) : 1024 * 1024));
		UT_ASSERT_EQ(page_graph_builds, 0);
		UT_ASSERT_EQ(page_source_factories, 0);
		UT_ASSERT_EQ(observation_scope_releases + observation_census_destroys, 0);
		allocation_ok = true;
		ClusterReleaseColdRecoveryInputs(&info);
		UT_ASSERT_EQ(observation_scope_releases, 1); UT_ASSERT_EQ(observation_census_destroys, 1);
	}
}

UT_TEST(test_startup_page_sources_repeat_error_revokes_without_early_release)
{
	volatile bool caught = false;
	page_sources_three_ready();
	UT_ASSERT(ClusterColdRecoveryCtrcPagePlanPrepare(info.cluster_tx_start, 1024 * 1024));
	page_source_current_error = true;
	PG_TRY(); { (void)ClusterColdRecoveryCtrcPageSources(info.cluster_tx_start, &native_ctrc_work, 3); }
	PG_CATCH(); { caught = true; }
	PG_END_TRY();
	UT_ASSERT(caught); UT_ASSERT(!ClusterColdRecoveryTxCurrent(info.cluster_tx_start));
	UT_ASSERT_EQ(observation_scope_releases + observation_census_destroys, 0);
	UT_ASSERT(page_graph_live);
	ClusterReleaseColdRecoveryInputs(&info);
	UT_ASSERT_EQ(page_graph_destroys, 1); UT_ASSERT_EQ(observation_scope_releases, 1);
	UT_ASSERT_EQ(observation_census_destroys, 1);
}

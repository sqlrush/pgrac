/*-------------------------------------------------------------------------
 *
 * test_cluster_start_real_debt_readback.c
 *    Original Start observes a real published protective debt file set.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_start_real_debt_readback.c
 *
 * NOTES
 *    Original Start and control implementations share one actor and CF leaf.
 *    Source and native-holder leaves are controlled. The original Start
 *    accepts the transition only after the original publisher readback.
 *
 *-------------------------------------------------------------------------
 */
#define cluster_control_root_open_lending_v4 test_service_open_lending
#define cluster_control_root_peer_open_lending_v4 test_service_peer_open_lending
#define main start_real_debt_original_main
int start_real_debt_original_main(void);
#include "test_cluster_cold_tx_start.c"
#undef main
#include "test_cluster_start_debt_files.h"
#include <fcntl.h>

static ClusterRecoveryDebtStartV2 *files_credential;
static ClusterControlDebtTransitionV2 *files_transition;
static int files_directory;
static unsigned files_fault, after_publication_fault;
static unsigned invalidate_after_root, invalidate_after_basis;
static bool holder_invalidated, second_ir_lost, change_merge_request, holder_check_error;

static int lose_holder_at_rename = -1;
static bool lose_walr, second_walr_lost;

void
start_debt_files_last_owner_step(unsigned renames)
{
	if (lose_holder_at_rename < 0 || renames != (unsigned)lose_holder_at_rename)
		return;
	lose_holder_at_rename = -1;
	holder_invalidated = true;
	if (lose_walr)
		second_walr_lost = true;
	else
		second_ir_lost = true;
}

void
start_debt_files_root_step(void)
{
	if (invalidate_after_root && --invalidate_after_root == 0) {
		if (change_merge_request)
			++merge_request_crc_delta;
		else
			second_ir_lost = true;
		holder_invalidated = true;
	}
}

static uint8 files_before[2 * CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES];

/* Only forward: the original control implementation owns the entire read. */
bool
cluster_control_root_debt_transition_readback_v2(const ClusterControlDebtTransitionV2 *t,
	int fd, Size budget)
{
	if (after_publication_fault) {
		files_fault = after_publication_fault;
		after_publication_fault = 0;
	}
	return start_debt_files_readback_v2(t, fd, budget);
}

void
start_debt_files_read_step(void)
{
	unsigned fault = files_fault;
	if (invalidate_after_basis && --invalidate_after_basis == 0) {
		if (holder_check_error)
			page_source_current_error = true;
		else
			++page_pin_crc_delta;
		holder_invalidated = true;
	}
	files_fault = 0;
	if (fault == 8) start_debt_files_move_directory();
	if (fault == 1) page_source_request_delta[2]++;
	if (fault == 2) pg_re_throw();
	if (fault == 3) page_pin_crc_delta++;
	if (fault == 4) {
		typed.census_root.record_count++;
		info.cluster_tx_start->ctrc_observation_root.record_count++;
	}
	if (fault == 5) {
		start_table_view.table_generation++;
		info.cluster_tx_start->relmap_table.table_generation++;
	}
	if (fault == 6) merge_request_crc_delta++;
	if (fault == 7)
		UT_ASSERT(!ClusterColdRecoveryDebtAcceptPreparedV2(info.cluster_tx_start, files_credential,
			files_transition, files_directory, START_DEBT_FILES_BUDGET));
}

static bool files_readback(void)
{
	return ClusterColdRecoveryDebtReadbackV2(info.cluster_tx_start, files_credential,
		files_transition, files_directory, START_DEBT_FILES_BUDGET);
}

static void two_debt_origins(void);
static void debt_origin_source(ClusterRecoveryCtrcReplaySetSourceV1 *);
static bool omit_second_origin;

static void files_setup(unsigned binding_fault, bool publish)
{
	pg_cryptohash_ctx *hash;
	uint8 digest[32];
	ClusterSharedConfigIdentity *identity;

	ClusterControlRootFileToken selected, history;
	uint8 storage[16];

	files_fault = 0;
	second_walr_lost = second_ir_lost = change_merge_request = false;
	files_directory = start_debt_files_before(files_before, sizeof(files_before), &selected, storage);
	history = selected;
	history.file_txn_seq -= 3;
	history.image_sha256[0] ^= 1;
	/* Supply the original cut before the Start creates any sealed receipt. */
	if (binding_fault == 7) history.authority_uuid[15] ^= 1;
	if (binding_fault == 8) history.file_txn_seq = selected.file_txn_seq + 1;
	if (binding_fault == 9) history.file_txn_seq = selected.file_txn_seq;
	fixture_census_root = &history;
	if (binding_fault == 10) configure_c0_sources = two_debt_origins;
	start_debt_many_ready();
	if (binding_fault == 10) {
		omit_second_origin = false;
		page_source_shape = debt_origin_source;
	}
	fixture_census_root = NULL;
	page_selected_file = selected;
	identity = &info.cluster_tx_start->relmap_table.control.config.identity;
	memcpy(identity->storage_uuid, storage, sizeof(storage));
	identity->system_identifier = page_selected_file.system_identifier;
	memcpy(identity->authority_uuid, page_selected_file.authority_uuid, 16);
	memcpy(page_record_authority, page_selected_file.authority_uuid, 16);
	page_request_sequence = page_selected_file.file_txn_seq - 2;
	page_pin_sequence = page_selected_file.file_txn_seq - 1;
	switch (binding_fault) {
		case 1: page_selected_file.header_crc32c++; break;
		case 2: page_selected_file.image_sha256[31]++; break;
		case 3: page_selected_file.file_txn_seq++; break;
		case 4: page_record_authority[15]++; break;
		case 5: page_request_sequence = page_selected_file.file_txn_seq + 1; break;
		case 6: page_pin_sequence = page_selected_file.file_txn_seq + 1; break;
	}
	debt_test_scope = debt_test_census = NULL;
	debt_target_fault = 0;
	hash = pg_cryptohash_create(PG_SHA256);
	UT_ASSERT(hash && pg_cryptohash_init(hash) == 0
		&& pg_cryptohash_update(hash, files_before, sizeof(files_before)) == 0
		&& pg_cryptohash_final(hash, digest, sizeof(digest)) == 0);
	pg_cryptohash_free(hash);
	memcpy(info.cluster_tx_start->relmap_table.control.root_pair_sha256, digest, sizeof(digest));
	memcpy(info.cluster_tx_start->relmap_table.control.registry_reference, files_before + 512, 128);
	start_table_view.control = info.cluster_tx_start->relmap_table.control;
	debt_selection_reference = start_table_view.control;
	files_credential = NULL;
	UT_ASSERT(ClusterColdRecoveryDebtBeginV2(info.cluster_tx_start,
		(ClusterControlRelmapSelectionV2 *)&debt_selection_object, &files_credential));
	files_transition = start_debt_files_build(info.cluster_tx_start,
		(ClusterControlRelmapSelectionV2 *)&debt_selection_object);
	UT_ASSERT(files_transition != NULL);
	if (publish)
		UT_ASSERT(start_debt_files_publish(files_transition));
	start_debt_files_reset();
}

static void files_begin_with_fault(unsigned fault) { files_setup(fault, true); }

static void files_begin(void) { files_begin_with_fault(0); }

static void files_end(void)
{
	UT_ASSERT(observation_scope_live && observation_cursor_live);
	UT_ASSERT_EQ(observation_scope_releases + observation_census_destroys, 0);
	UT_ASSERT(fcntl(files_directory, F_GETFD) >= 0);
	if (files_credential->failed) {
		UT_ASSERT(info.cluster_tx_start->revoked);
		UT_ASSERT(!window_region.checkpoint_owner.valid);
	}
	/* Only explicit test teardown destroys the fixture and its files. */
	start_debt_files_end(&files_transition);
	start_table_cf_held = false;
	ClusterReleaseColdRecoveryInputs(&info);
}

UT_TEST(original_start_reads_all_real_batches_without_mutation_or_token_changes)
{
	uint8 before[32], after[32];
	unsigned r, w, s;
	ClusterControlNativeTableInfoV2 table;
	ClusterControlRootFileToken token;
	uint64 count;

	files_begin();
	table = start_table_view;
	token = typed.census_root;
	count = start_debt_files_digest(before);
	start_debt_files_reset();
	UT_ASSERT(files_readback() && files_readback());
	start_debt_files_counts(&r, &w, &s);
	UT_ASSERT(r > 0 && w == 0 && s == 0);
	UT_ASSERT_EQ(start_debt_files_digest(after), count);
	UT_ASSERT(!memcmp(before, after, 32));
	UT_ASSERT(!memcmp(&table, &start_table_view, sizeof(table)));
	UT_ASSERT(!memcmp(&token, &typed.census_root, sizeof(token)));
	UT_ASSERT(!files_credential->failed);
	UT_ASSERT(files_credential->input_count == page_source_input_count);
	UT_ASSERT(files_credential->selected_root.file_txn_seq == 14);
	UT_ASSERT_EQ(files_credential->replay_count, 1);
	for (uint32 i = 0; i < files_credential->replay_count; i++) {
		const ClusterRecoveryDebtRecordRootsV2 *roots = &files_credential->records[i];
		UT_ASSERT(roots->request.file_txn_seq == 12 && roots->retained.file_txn_seq == 13);
		UT_ASSERT(roots->request.record_crc32c == 97 && roots->retained.record_crc32c == 101);
		UT_ASSERT(!ClusterColdRecoveryStartOutputDistinct(info.cluster_tx_start,
			&roots->retained.record_crc32c, sizeof(roots->retained.record_crc32c)));
	}
	files_end();
}

UT_TEST(original_start_real_root_damage_revokes_without_repair_or_retry)
{
	for (unsigned fault = 0; fault < 2; fault++) {
		uint8 before[32], after[32];
		unsigned r, w, s;
		uint64 count;

		files_begin();
		start_debt_files_damage(fault);
		count = start_debt_files_digest(before);
		start_debt_files_reset();
		UT_ASSERT(!files_readback() && files_credential->failed);
		UT_ASSERT(!files_readback());
		start_debt_files_counts(&r, &w, &s);
		UT_ASSERT(w == 0 && s == 0);
		UT_ASSERT_EQ(start_debt_files_digest(after), count);
		UT_ASSERT(!memcmp(before, after, 32));
		files_end();
	}
}

UT_TEST(original_start_missing_final_page_registry_or_basis_keeps_all_protections)
{
	for (unsigned fault = 2; fault <= 4; fault++) {
		uint8 before[32], after[32];
		unsigned r, w, s;
		uint64 count;

		files_begin();
		start_debt_files_damage(fault);
		count = start_debt_files_digest(before);
		start_debt_files_reset();
		UT_ASSERT(!files_readback() && files_credential->failed);
		start_debt_files_counts(&r, &w, &s);
		/* A missing selected registry refuses at open, before immutable pread. */
		UT_ASSERT(fault == 3 ? r == 0 : r > 0);
		UT_ASSERT(w == 0 && s == 0);
		UT_ASSERT_EQ(start_debt_files_digest(after), count);
		UT_ASSERT(!memcmp(before, after, 32));
		files_end();
	}
}

UT_TEST(original_start_real_file_late_holder_change_and_error_are_sticky)
{
	for (unsigned fault = 1; fault <= 2; fault++) {
		volatile bool caught = false, accepted = false;
		unsigned r, w, s;
		files_begin(); files_fault = fault;
		PG_TRY(); { accepted = files_readback(); }
		PG_CATCH(); { caught = true; }
		PG_END_TRY();
		UT_ASSERT(!accepted && caught == (fault == 2) && files_credential->failed);
		UT_ASSERT(files_fault == 0 && !files_readback());
		start_debt_files_counts(&r, &w, &s);
		UT_ASSERT(r > 0 && w == 0 && s == 0);
		files_end();
	}
}

UT_TEST(original_debt_current_rejects_matching_holder_drift_since_begin)
{
	for (unsigned fault = 0; fault < 5; fault++) {
		ClusterRecoveryDebtStartV2 *credential = NULL;

		start_debt_many_ready();
		UT_ASSERT(ClusterColdRecoveryDebtBeginV2(info.cluster_tx_start,
			(ClusterControlRelmapSelectionV2 *)&debt_selection_object, &credential));
		UT_ASSERT(ClusterColdRecoveryDebtCurrentV2(info.cluster_tx_start, credential));
		if (fault == 0) {
			typed.census_root.file_txn_seq++;
			info.cluster_tx_start->ctrc_observation_root.file_txn_seq++;
		} else if (fault == 1) {
			start_table_view.table_generation++;
			info.cluster_tx_start->relmap_table.table_generation++;
		} else if (fault == 2)
			page_pin_sequence_delta++;
		else if (fault == 3)
			page_pin_crc_delta++;
		else
			page_selected_sequence_delta++;
		UT_ASSERT(!ClusterColdRecoveryDebtCurrentV2(info.cluster_tx_start, credential));
		UT_ASSERT(credential->failed && observation_scope_live && observation_cursor_live);
		start_table_cf_held = false;
		ClusterReleaseColdRecoveryInputs(&info);
	}
}

UT_TEST(original_start_after_readback_rechecks_original_file_table_and_pin)
{
	for (unsigned fault = 3; fault <= 5; fault++) {
		unsigned r, w, s;

		files_begin();
		files_fault = fault;
		UT_ASSERT(!files_readback() && files_credential->failed);
		UT_ASSERT(files_fault == 0 && !files_readback());
		start_debt_files_counts(&r, &w, &s);
		UT_ASSERT(r > 0 && w == 0 && s == 0);
		files_end();
	}
}

static void change_both_census_roots(void)
{
	page_source_step = NULL;
	typed.census_root.image_sha256[31]++;
	info.cluster_tx_start->ctrc_observation_root.image_sha256[31]++;
}

UT_TEST(original_start_begin_failure_preserves_holders_and_refuses_retry)
{
	for (unsigned fault = 0; fault < 2; fault++) {
		ClusterRecoveryDebtStartV2 *credential = NULL;
		ClusterControlRelmapSelectionV2 *selection =
			(ClusterControlRelmapSelectionV2 *)&debt_selection_object;

		start_debt_many_ready();
		if (fault == 0)
			allocation_ok = false;
		else
			page_source_step = change_both_census_roots;
		UT_ASSERT(!ClusterColdRecoveryDebtBeginV2(info.cluster_tx_start, selection, &credential));
		allocation_ok = true;
		UT_ASSERT(credential == NULL && info.cluster_tx_start->debt_start.failed);
		UT_ASSERT(page_source_step == NULL && observation_scope_live && observation_cursor_live);
		UT_ASSERT_EQ(observation_scope_releases + observation_census_destroys, 0);
		UT_ASSERT(!ClusterColdRecoveryDebtBeginV2(info.cluster_tx_start, selection, &credential));
		start_table_cf_held = false;
		ClusterReleaseColdRecoveryInputs(&info);
	}
}

UT_TEST(original_start_binds_primary_and_both_record_owners_before_readback)
{
	for (unsigned fault = 1; fault <= 6; fault++) {
		unsigned reads, writes, syncs;

		files_begin_with_fault(fault);
		UT_ASSERT(!files_readback() && files_credential->failed);
		UT_ASSERT(!files_readback());
		start_debt_files_counts(&reads, &writes, &syncs);
		UT_ASSERT(reads == 0 && writes == 0 && syncs == 0);
		files_end();
	}
}

UT_TEST(physical_root_token_refuses_wrong_identity_damage_and_overlapping_output)
{
	const Size length = CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES;
	ClusterControlRootFileToken token, saved;
	ClusterSharedConfigIdentity identity;

	files_begin();
	identity = files_credential->original_table.control.config.identity;
	UT_ASSERT(cluster_control_root_registry_file_token_v4(files_before, length,
		identity.storage_uuid, identity.system_identifier, &token));
	UT_ASSERT(memcmp(&token, &page_selected_file, sizeof(token)) == 0);
	saved = token;
	identity.storage_uuid[15] ^= 1;
	UT_ASSERT(!cluster_control_root_registry_file_token_v4(files_before, length,
		identity.storage_uuid, identity.system_identifier, &token));
	identity.storage_uuid[15] ^= 1;
	UT_ASSERT(!cluster_control_root_registry_file_token_v4(files_before, length,
		identity.storage_uuid, identity.system_identifier + 1, &token));
	UT_ASSERT(!cluster_control_root_registry_file_token_v4(files_before, length - 1,
		identity.storage_uuid, identity.system_identifier, &token));
	files_before[length - 1] ^= 1;
	UT_ASSERT(!cluster_control_root_registry_file_token_v4(files_before, length,
		identity.storage_uuid, identity.system_identifier, &token));
	files_before[length - 1] ^= 1;
	UT_ASSERT(!cluster_control_root_registry_file_token_v4(files_before, length,
		identity.storage_uuid, identity.system_identifier, (ClusterControlRootFileToken *)files_before));
	UT_ASSERT(!memcmp(&saved, &token, sizeof(token)));
	UT_ASSERT(files_readback());
	files_end();
}

UT_TEST(original_merge_change_during_physical_readback_preserves_prepared_files)
{
	ClusterRecoveryDebtRecordRootsV2 original;
	uint8 before[32], after[32];
	uint64 files;
	unsigned reads, writes, syncs;

	files_begin();
	original = files_credential->records[0];
	files = start_debt_files_digest(before);
	start_debt_files_reset();
	files_fault = 6;
	UT_ASSERT(!files_readback() && files_fault == 0 && files_credential->failed);
	UT_ASSERT(!files_readback());
	start_debt_files_counts(&reads, &writes, &syncs);
	UT_ASSERT(reads > 0 && writes == 0 && syncs == 0);
	UT_ASSERT_EQ(start_debt_files_digest(after), files);
	UT_ASSERT(!memcmp(before, after, sizeof(before)));
	UT_ASSERT(!memcmp(&original, &files_credential->records[0], sizeof(original)));
	files_end();
}

/* Both native lookups report the same value. Only the Start's original
 * replay origins and recovery pin can distinguish these substitutions. */
static unsigned holder_fault;

static void
change_debt_holder(ClusterRecoveryCtrcReplaySetSourceV1 *source)
{
	if (holder_fault < 6 && source->generation_index + 1 != source->generation_count)
		return;
	switch (holder_fault) {
		case 0: source->ir_request_id++; break;
		case 1: source->source_index = source->replay_count; break;
		case 2: source->replay_count++; break;
		case 3: source->selected.checkpoint.identity.origin_thread_id++; break;
		case 4: source->input_owner.recovery_generation++; break;
		case 5: case 6: source->replay_token.record_crc32c++; break;
		case 7: source->input_owner.recovery_generation++; break;
	}
}

UT_TEST(original_start_rejects_inconsistent_last_holder_before_freezing_the_batch)
{
	for (holder_fault = 0; holder_fault < 8; holder_fault++) {
		ClusterRecoveryDebtStartV2 *credential = NULL;
		ClusterControlRelmapSelectionV2 *selection =
			(ClusterControlRelmapSelectionV2 *)&debt_selection_object;
		start_debt_many_ready();
		page_source_shape = change_debt_holder;
		UT_ASSERT(!ClusterColdRecoveryDebtBeginV2(info.cluster_tx_start, selection, &credential));
		UT_ASSERT(!credential && info.cluster_tx_start->debt_start.failed);
		UT_ASSERT(!ClusterColdRecoveryDebtBeginV2(info.cluster_tx_start, selection, &credential));
		UT_ASSERT(observation_scope_live && observation_cursor_live && start_table_cf_held);
		UT_ASSERT_EQ(observation_scope_releases + observation_census_destroys, 0);
		start_table_cf_held = false;
		ClusterReleaseColdRecoveryInputs(&info);
	}
}

static void
two_debt_origins(void)
{
	configure_c0_sources = NULL;
	typed.replay_count = 2;
	typed.sources[0].timeline = typed.participants[0].timeline = 1;
	typed.sources[1] = typed.sources[0];
	typed.sources[1].claim.identity.origin_node_id = 2;
	typed.sources[1].claim.identity.origin_thread_id = typed.participants[1].thread_id;
	typed.sources[1].claim.identity.origin_owner_incarnation = typed.participants[1].owner_incarnation;
	typed.participants[1].timeline = typed.sources[1].timeline;
}

static void
debt_origin_source(ClusterRecoveryCtrcReplaySetSourceV1 *source)
{
	uint32 origin = source->generation.source.claim.identity.origin_thread_id
		== typed.sources[1].claim.identity.origin_thread_id;
	if (omit_second_origin && origin) {
		origin = 0;
		source->generation.source = typed.sources[0];
	}
	source->replay_count = typed.replay_count;
	source->source_index = origin;
	source->selected.source = typed.sources[origin];
	source->selected.checkpoint.identity = source->selected.source.claim.identity;
	source->replay_token = page_request_root(source->selected.checkpoint.identity.origin_thread_id);
	source->ir_request_id = origin && second_ir_lost ? 0 : 817 + origin;
	if (origin && second_walr_lost)
		++source->input_owner.recovery_generation;
}

UT_TEST(original_start_keeps_one_record_pair_per_origin_in_interleaved_history)
{
	for (unsigned missing = 0; missing < 2; missing++) {
		ClusterRecoveryDebtStartV2 *credential = NULL;
		ClusterControlRelmapSelectionV2 *selection =
			(ClusterControlRelmapSelectionV2 *)&debt_selection_object;
		configure_c0_sources = two_debt_origins;
		start_debt_many_ready();
		omit_second_origin = missing;
		page_source_shape = debt_origin_source;
		UT_ASSERT(ClusterColdRecoveryDebtBeginV2(info.cluster_tx_start, selection, &credential)
			== !missing);
		if (!missing && credential) {
			UT_ASSERT_EQ(credential->input_count, 3);
			UT_ASSERT_EQ(credential->replay_count, 2);
			for (uint32 i = 0; i < credential->replay_count; i++) {
				UT_ASSERT_EQ(credential->records[i].ir_request_id, 817 + i);
				UT_ASSERT_EQ(credential->records[i].request.origin_thread_id, typed.participants[i].thread_id);
				UT_ASSERT_EQ(credential->records[i].retained.origin_thread_id, typed.participants[i].thread_id);
			}
			UT_ASSERT(ClusterColdRecoveryDebtCurrentV2(info.cluster_tx_start, credential));
		} else {
			UT_ASSERT(credential == NULL && info.cluster_tx_start->debt_start.failed);
		}
		UT_ASSERT(observation_scope_live && observation_cursor_live && start_table_cf_held);
		UT_ASSERT_EQ(observation_scope_releases + observation_census_destroys, 0);
		start_table_cf_held = false;
		ClusterReleaseColdRecoveryInputs(&info);
	}
}

static void prepare_test_slots(void)
{
	for (uint32 i = 0; i < files_credential->replay_count; i++) {
		for (uint32 k = 0; k < 3; k++) debt_test_targets[i][k] = files_credential->records[i].request;
		debt_test_targets[i][3] = files_credential->records[i].retained;
	}
}

static bool files_accept(void)
{
	return ClusterColdRecoveryDebtAcceptPreparedV2(info.cluster_tx_start, files_credential,
		files_transition, files_directory, START_DEBT_FILES_BUDGET);
}

UT_TEST(accept_prepared_advances_current_owners_and_preserves_historical_census)
{
	ClusterControlRootFileToken history;
	ClusterControlNativeTableInfoV2 table;
	ClusterRecoveryDebtRecordRootsV2 records[2];
	ClusterControlDebtTransitionViewV2 prepared;
	unsigned reads, writes, syncs;

	files_begin_with_fault(10);
	UT_ASSERT_EQ(files_credential->replay_count, 2);
	UT_ASSERT(cluster_control_root_debt_transition_get_v2(files_transition, &prepared));
	history = typed.census_root;
	table = start_table_view;
	memcpy(records, files_credential->records, sizeof(records));
	prepare_test_slots();
	UT_ASSERT(files_accept());
	UT_ASSERT(!ClusterColdRecoveryServiceInputsCurrent(&info));
	UT_ASSERT_EQ(page_selected_file.file_txn_seq, 15);
	for (uint32 i = 0; i < 2; i++) {
		for (uint32 k = 0; k < 4; k++) {
			ClusterControlRootReadToken expected = k == 3 ? records[i].retained : records[i].request;
			expected.file_txn_seq = 15;
			UT_ASSERT(!memcmp(&expected, &debt_test_targets[i][k], sizeof(expected)));
		}
	}
	UT_ASSERT_EQ(start_table_view.table_generation, table.table_generation + 1);
	UT_ASSERT(!memcmp(table.control.registry_reference, prepared.basis_reference, 128));
	UT_ASSERT(!memcmp(start_table_view.control.registry_reference, prepared.prepared_reference, 128));
	UT_ASSERT(memcmp(prepared.basis_reference, prepared.prepared_reference, 128));
	UT_ASSERT(debt_test_census == debt_test_scope && debt_test_scope == &files_credential->adopted);
	UT_ASSERT(!files_accept() && !files_credential->failed);
	UT_ASSERT(memcmp(&history, &typed.census_root, sizeof(history)) == 0);
	UT_ASSERT(memcmp(&history, &info.cluster_tx_start->ctrc_observation_root, sizeof(history)) == 0);
	UT_ASSERT(memcmp(table.control.root_pair_sha256, start_table_view.control.root_pair_sha256, 32) != 0);
	UT_ASSERT(memcmp(&start_table_view.control, &info.cluster_tx_start->relmap_table.control,
		sizeof(start_table_view.control)) == 0);
	UT_ASSERT_EQ(records[0].request.lifecycle, CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED);
	UT_ASSERT_EQ(records[0].retained.lifecycle, CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE);
	start_debt_files_counts(&reads, &writes, &syncs);
	UT_ASSERT(reads > 0 && writes == 0 && syncs == 0);
	files_end();
}

UT_TEST(accept_failure_keeps_all_current_owners_and_persisted_prepared)
{
	for (unsigned fault = 0; fault < 15; fault++) {
		ClusterControlRootReadToken slots[2][4];
		ClusterControlRootFileToken file, history;
		ClusterControlNativeTableInfoV2 table, start_table;
		uint8 before[32], after[32];
		uint64 count;
		unsigned reads, writes, syncs;
		volatile bool accepted = false, threw = false;

		files_begin_with_fault(10);
		prepare_test_slots();
		if (fault < 6) debt_target_fault = fault + 1;
		else if (fault < 10) debt_test_targets[1][fault - 6].record_crc32c++;
		else if (fault == 10) start_table_view.borrowed++;
		else if (fault == 11) files_fault = 2;  /* real readback ERROR */
		else if (fault == 12) files_fault = 7;  /* same-attempt reentry */
		else if (fault == 13) debt_target_fault = 7; /* last collector ERROR */
		else files_fault = 6;                   /* original merge request drift */
		memcpy(slots, debt_test_targets, sizeof(slots));
		file = page_selected_file;
		history = typed.census_root;
		table = start_table_view;
		start_table = info.cluster_tx_start->relmap_table;
		count = start_debt_files_digest(before);
		start_debt_files_reset();
		PG_TRY();
		{
			accepted = files_accept();
		}
		PG_CATCH();
		{
			threw = true;
		}
		PG_END_TRY();
		UT_ASSERT(!accepted && threw == (fault == 11 || fault == 13));
		UT_ASSERT(files_credential->failed && !files_credential->adopted.count && !files_accept());
		UT_ASSERT(!debt_test_scope && !debt_test_census);
		UT_ASSERT(!memcmp(slots, debt_test_targets, sizeof(slots)));
		UT_ASSERT(!memcmp(&file, &page_selected_file, sizeof(file)));
		UT_ASSERT(!memcmp(&history, &typed.census_root, sizeof(history)));
		UT_ASSERT(!memcmp(&table, &start_table_view, sizeof(table)));
		UT_ASSERT(!memcmp(&start_table, &info.cluster_tx_start->relmap_table, sizeof(start_table)));
		start_debt_files_counts(&reads, &writes, &syncs);
		UT_ASSERT(writes == 0 && syncs == 0);
		UT_ASSERT_EQ(start_debt_files_digest(after), count);
		UT_ASSERT(!memcmp(before, after, sizeof(before)));
		files_end();
	}
}

UT_TEST(accept_rejects_incompatible_original_census_and_selected_primary)
{
	for (unsigned fault = 7; fault <= 9; fault++) {
		files_begin_with_fault(fault);
		prepare_test_slots();
		UT_ASSERT(!files_accept() && files_credential->failed);
		UT_ASSERT(!debt_test_scope && !debt_test_census && page_selected_file.file_txn_seq == 14);
		files_end();
	}
}

UT_TEST(accepted_directory_current_requires_both_roots_and_every_immutable_dependency)
{
	for (unsigned damage = 0; damage <= 4; damage++) {
		files_begin();
		prepare_test_slots();
		UT_ASSERT(files_accept());
		UT_ASSERT(start_debt_files_selected(debt_test_scope));
		start_debt_files_damage(damage);
		UT_ASSERT(!start_debt_files_selected(debt_test_scope));
		files_end();
	}
}

/* Same Startup tail with the control owner's actual disk references. A new
 * Start has no process-local credential for an inherited PREPARED root. */
UT_TEST(service_handoff_distinguishes_basis_from_inherited_prepared)
{
	ClusterControlDebtTransitionViewV2 view;
	ClusterRecoveryCtrcResultObservationV1 receipt;
	uint8 refs[2][128];

	files_begin();
	UT_ASSERT(cluster_control_root_debt_transition_get_v2(files_transition, &view));
	memcpy(refs[0], view.basis_reference, sizeof(refs[0]));
	memcpy(refs[1], view.prepared_reference, sizeof(refs[1]));
	files_end();
	for (unsigned prepared = 0; prepared < 2; prepared++) {
		start_table_managed_fixture = true;
		start_table_registry_fixture = refs[prepared];
		ctrc_handoff_fixture(false, true);
		start_table_registry_fixture = NULL;
		start_table_managed_fixture = false;
		fatal_armed = true;
		if (setjmp(fatal_jump) == 0) {
			actual_startup_finish_tx(&info);
			UT_ASSERT(!prepared);
		} else
			UT_ASSERT(prepared);
		fatal_armed = false;
		UT_ASSERT_EQ(claim_releases, prepared ? 0 : 1);
		serving_actor();
		UT_ASSERT(cluster_recovery_ctrc_result_observe_accepted_v1(&receipt));
		UT_ASSERT_EQ(receipt.service_generation, prepared ? 0 : receipt.result.result_generation);
		startup_actor();
		if (prepared) ClusterReleaseColdRecoveryInputs(&info);
	}
}

static uint8 service_prepared_ref[128];

static void
service_replace_basis(void)
{
	memcpy(start_table_view.control.registry_reference, service_prepared_ref, sizeof(service_prepared_ref));
	start_table_view.table_generation++;
}

static void
service_other_borrow(void)
{
	start_table_view.borrowed++;
}

static void
managed_service_fixture(bool emit)
{
	ClusterControlDebtTransitionViewV2 view;
	uint8 basis[128];

	files_begin();
	UT_ASSERT(cluster_control_root_debt_transition_get_v2(files_transition, &view));
	memcpy(basis, view.basis_reference, sizeof(basis));
	memcpy(service_prepared_ref, view.prepared_reference, sizeof(service_prepared_ref));
	files_end();
	serving_handoff_fixture = emit;
	start_table_managed_fixture = true;
	start_table_registry_fixture = basis;
	ctrc_handoff_fixture(false, true);
	start_table_registry_fixture = NULL;
	start_table_managed_fixture = false;
}

static int
run_managed_service_handoff(unsigned fault, bool emit)
{
	ClusterRecoveryCtrcResultObservationV1 receipt;
	ClusterWalWriterToken writer;
	uint8 operation[16];

	managed_service_fixture(emit);
	if (ut_current_failed) return 1;
	UT_ASSERT(ClusterStartupInstalledWriterV1(&writer, operation));
	claim_release_step = fault == 0 ? service_replace_basis : service_other_borrow;
	fatal_armed = true;
	if (setjmp(fatal_jump) == 0) {
		actual_startup_finish_tx(&info);
		UT_ASSERT(fault != 0);
	} else
		UT_ASSERT_EQ(fault, 0);
	fatal_armed = false;
	UT_ASSERT_EQ(claim_releases, 1);
	UT_ASSERT(info.cluster_tx_start == NULL);
	serving_actor();
	UT_ASSERT(cluster_recovery_ctrc_result_observe_accepted_v1(&receipt));
	UT_ASSERT_EQ(receipt.service_generation, fault == 0 ? 0 : receipt.result.result_generation);
	if (fault == 1) {
		service_replace_basis();
		UT_ASSERT(cluster_recovery_ctrc_result_observe_accepted_v1(&receipt));
		UT_ASSERT_EQ(receipt.service_generation, 0);
	}
	startup_actor();
	return emit ? emit_startup_service_observations(&writer) : ut_current_failed != 0;
}

UT_TEST(service_receipt_requires_original_managed_table_through_release_and_observation)
{
	for (unsigned fault = 0; fault < 3; fault++)
		UT_ASSERT_EQ(run_managed_service_handoff(fault, false), 0);
}

static void
open_owner_setup(struct ClusterRecoveryCheckpointScopeV1 **scope)
{
	UT_ASSERT_EQ(run_managed_service_handoff(2, false), 0);
	checkpoint_actor();
	UT_ASSERT(cluster_recovery_checkpoint_begin_v1(scope));
	start_table_cf_held = true;
	start_table_acquires++;
	debt_selection_reference = start_table_view.control;
	debt_selection_fault = 0;
}

static uint64
read_open_service(struct ClusterRecoveryCheckpointScopeV1 *scope, uint64 sequence, uint64 generation)
{
	return cluster_recovery_checkpoint_open_service_v4(scope,
			(ClusterControlRelmapSelectionV2 *)&debt_selection_object, sequence, generation);
}

static const ClusterRecoveredOpenDeltaV4 *lent_service_delta;

bool
test_service_open_lending(const ClusterRecoveredOpenDeltaV4 *delta)
{
	return delta && delta == lent_service_delta;
}

static const ClusterPeerRecoveredOpenV4 *lent_peer_service;
bool
test_service_peer_open_lending(const ClusterPeerRecoveredOpenV4 *peer)
{
	return peer && peer == lent_peer_service;
}

UT_TEST(peer_open_can_only_carry_its_own_completed_slot)
{
	ClusterRecoveryCheckpointObservationV1 obs;
	ClusterPeerRecoveredOpenV4 peer = {0}, copy;
	ClusterRecoveryCheckpointSlotV1 *slot = &window_region.checkpoint_owner;
	uint64 service;

	UT_ASSERT_EQ(run_managed_service_handoff(2, false), 0);
	serving_actor();
	UT_ASSERT(cluster_recovery_checkpoint_observe_v1(&obs));
	peer.owner = &obs;
	peer.boot = obs.owner.owner_boot;
	peer.table = start_table_view.table_generation;
	UT_ASSERT(cluster_recovery_checkpoint_open_before_current_locked_v4(&obs, peer.table));
	UT_ASSERT_EQ(slot->service_table_generation, peer.table);
	lent_peer_service = &peer;
	copy = peer;
	UT_ASSERT(!cluster_recovery_checkpoint_accept_peer_open_locked_v4(&copy));
	obs.slot_generation++;
	UT_ASSERT(!cluster_recovery_checkpoint_open_before_current_locked_v4(&obs, peer.table));
	UT_ASSERT(!cluster_recovery_checkpoint_accept_peer_open_locked_v4(&peer));
	obs.slot_generation--;
	service = slot->ctrc_service_generation;
	slot->ctrc_service_generation = 0;
	UT_ASSERT(!cluster_recovery_checkpoint_open_before_current_locked_v4(&obs, peer.table));
	UT_ASSERT(!cluster_recovery_checkpoint_accept_peer_open_locked_v4(&peer));
	UT_ASSERT_EQ(slot->service_table_generation, peer.table);
	slot->ctrc_service_generation = service;
	UT_ASSERT(cluster_recovery_checkpoint_accept_peer_open_locked_v4(&peer));
	UT_ASSERT(!cluster_recovery_checkpoint_accept_peer_open_locked_v4(&peer));
	UT_ASSERT_EQ(slot->service_table_generation, peer.table + 1);
	lent_peer_service = NULL;
	startup_actor();
}

UT_TEST(open_carry_requires_original_slot_service_and_exact_lent_delta)
{
	struct ClusterRecoveryCheckpointScopeV1 *scope = NULL;
	ClusterRecoveredOpenDeltaV4 delta = {0}, copy;
	uint64 sequence;

	open_owner_setup(&scope);
	if (ut_current_failed) return;
	sequence = cluster_cf_attempt_sequence();
	delta.service = window_region.checkpoint_owner.ctrc_result.result_generation;
	delta.table = start_table_view.table_generation;
	delta.slot = cluster_recovery_checkpoint_open_slot_v4(scope, sequence, delta.service, delta.table);
	UT_ASSERT_NE(delta.slot, 0);
	delta.boot = scope->owner.owner_boot;

	/* A polling retry owns a new scope and CF grant. It still has to find
	 * the original live slot and its service at the predecessor table. */
	cluster_recovery_checkpoint_end_v1(&scope);
	start_table_cf_held = false;
	UT_ASSERT(cluster_recovery_checkpoint_begin_v1(&scope));
	start_table_cf_held = true;
	start_table_acquires++;
	UT_ASSERT_EQ(cluster_recovery_checkpoint_open_slot_v4(scope, sequence, delta.service, delta.table), 0);
	UT_ASSERT_EQ(cluster_recovery_checkpoint_open_slot_v4(scope, cluster_cf_attempt_sequence(),
		delta.service, delta.table), delta.slot);
	lent_service_delta = &delta;
	copy = delta;
	UT_ASSERT(!cluster_recovery_checkpoint_accept_open_locked_v4(scope, &copy));
	++delta.service;
	UT_ASSERT(!cluster_recovery_checkpoint_accept_open_locked_v4(scope, &delta));
	--delta.service;
	++delta.slot;
	UT_ASSERT(!cluster_recovery_checkpoint_accept_open_locked_v4(scope, &delta));
	--delta.slot;
	UT_ASSERT_EQ(window_region.checkpoint_owner.service_table_generation, delta.table);
	UT_ASSERT(cluster_recovery_checkpoint_accept_open_locked_v4(scope, &delta));
	UT_ASSERT(!cluster_recovery_checkpoint_accept_open_locked_v4(scope, &delta));
	UT_ASSERT_EQ(window_region.checkpoint_owner.service_table_generation, delta.table + 1);
	UT_ASSERT_EQ(window_region.checkpoint_owner.ctrc_service_generation, delta.service);
	lent_service_delta = NULL;
	cluster_recovery_checkpoint_end_v1(&scope);
	start_table_cf_held = false;
}

UT_TEST(open_owner_reads_original_released_service_under_its_cf)
{
	struct ClusterRecoveryCheckpointScopeV1 *scope = NULL;
	uint64 generation, sequence, service;

	open_owner_setup(&scope);
	if (ut_current_failed) return;
	generation = start_table_view.table_generation;
	sequence = cluster_cf_attempt_sequence();
	service = window_region.checkpoint_owner.ctrc_result.result_generation;
	UT_ASSERT_NE(service, 0);
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), service);
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), service);
	UT_ASSERT_EQ(claim_releases, 1);
	cluster_recovery_checkpoint_end_v1(&scope);
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), 0);
	start_table_cf_held = false;
}

UT_TEST(open_owner_rejects_wrong_actor_grant_table_or_incomplete_service)
{
	struct ClusterRecoveryCheckpointScopeV1 *scope = NULL;
	ClusterRecoveryCheckpointSlotV1 *slot = &window_region.checkpoint_owner;
	uint64 sequence, generation, accepted;
	unsigned reads;

	open_owner_setup(&scope);
	if (ut_current_failed) return;
	generation = start_table_view.table_generation;
	sequence = cluster_cf_attempt_sequence();
	reads = debt_selection_rechecks;
	serving_actor();
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), 0);
	checkpoint_actor();
	cluster_node_id = 1;
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), 0);
	cluster_node_id = 0;
	start_table_cf_held = false;
	start_table_cf_share = true;
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), 0);
	start_table_cf_share = false;
	start_table_cf_held = true;
	UT_ASSERT_EQ(read_open_service(scope, sequence - 1, generation), 0);
	UT_ASSERT_EQ(debt_selection_rechecks, reads);
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation + 1), 0);
	accepted = slot->tx_accepted_generation;
	slot->tx_accepted_generation = 0;
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), 0);
	slot->tx_accepted_generation = accepted;
	slot->ctrc_service_generation = 0;
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), 0);
	UT_ASSERT_EQ(slot->ctrc_service_generation, 0);
	start_table_cf_held = false;
	cluster_recovery_checkpoint_end_v1(&scope);
}

UT_TEST(open_owner_rejects_independent_root_or_table_drift_during_readback)
{
	struct ClusterRecoveryCheckpointScopeV1 *scope = NULL;
	uint64 sequence, generation;

	open_owner_setup(&scope);
	if (ut_current_failed) return;
	generation = start_table_view.table_generation;
	sequence = cluster_cf_attempt_sequence();
	debt_selection_reference.root_pair_sha256[31] ^= 1;
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), 0);
	debt_selection_reference = start_table_view.control;
	debt_selection_fault = 1;
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), 0);
	debt_selection_fault = 4;
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), 0);
	UT_ASSERT_EQ(start_table_view.table_generation, generation + 1);
	UT_ASSERT_EQ(window_region.checkpoint_owner.service_table_generation, generation);
	UT_ASSERT_EQ(claim_releases, 1);
	start_table_cf_held = false;
	cluster_recovery_checkpoint_end_v1(&scope);
}

UT_TEST(open_owner_waits_for_startup_release_after_both_components_are_accepted)
{
	struct ClusterRecoveryCheckpointScopeV1 *scope = NULL;
	uint64 sequence, generation;

	managed_service_fixture(false);
	if (ut_current_failed) return;
	checkpoint_actor();
	UT_ASSERT(cluster_recovery_checkpoint_begin_v1(&scope));
	start_table_cf_held = true;
	sequence = ++start_table_acquires;
	generation = start_table_view.table_generation;
	debt_selection_reference = start_table_view.control;
	UT_ASSERT_NE(window_region.checkpoint_owner.tx_accepted_generation, 0);
	UT_ASSERT_NE(window_region.checkpoint_owner.ctrc_accepted_generation, 0);
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), 0);
	UT_ASSERT_EQ(claim_releases, 0);
	start_table_cf_held = false;
	startup_actor();
	actual_startup_finish_tx(&info);
	checkpoint_actor();
	start_table_cf_held = true;
	sequence = ++start_table_acquires;
	UT_ASSERT_NE(read_open_service(scope, sequence, generation), 0);
	UT_ASSERT_EQ(claim_releases, 1);
	start_table_cf_held = false;
	cluster_recovery_checkpoint_end_v1(&scope);
}

static unsigned open_owner_reads_before;
static void
open_owner_change_grant_after_io(void)
{
	if (debt_selection_rechecks > open_owner_reads_before) {
		relmap_owner_check_step = NULL;
		start_table_acquires++;
	}
}

UT_TEST(open_owner_preserves_receipt_on_control_error_or_late_grant_change)
{
	struct ClusterRecoveryCheckpointScopeV1 *scope = NULL;
	uint64 sequence, generation, service;
	volatile bool caught = false;

	open_owner_setup(&scope);
	if (ut_current_failed) return;
	sequence = cluster_cf_attempt_sequence();
	generation = start_table_view.table_generation;
	service = window_region.checkpoint_owner.ctrc_service_generation;
	ctrc_driver_lwlocks = 1;
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), 0);
	ctrc_driver_lwlocks = 0;
	debt_selection_fault = 3;
	PG_TRY();
	{
		(void)read_open_service(scope, sequence, generation);
	}
	PG_CATCH(); { caught = true; }
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT(start_table_cf_held);
	UT_ASSERT_EQ(window_region.checkpoint_owner.ctrc_service_generation, service);
	debt_selection_fault = 0;
	open_owner_reads_before = debt_selection_rechecks;
	relmap_owner_check_step = open_owner_change_grant_after_io;
	UT_ASSERT_EQ(read_open_service(scope, sequence, generation), 0);
	UT_ASSERT_EQ(cluster_cf_attempt_sequence(), sequence + 1);
	relmap_owner_check_step = NULL;
	checkpoint_release_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	UT_ASSERT_EQ(read_open_service(scope, sequence + 1, generation), 0);
	UT_ASSERT_EQ(window_region.checkpoint_owner.service_table_generation, generation);
	start_table_cf_held = false;
	cluster_recovery_checkpoint_end_v1(&scope);
}


UT_TEST(prepare_publishes_then_adopts_under_the_original_grant)
{
	unsigned reads, writes, syncs;

	files_setup(10, false);
	prepare_test_slots();
	UT_ASSERT(ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start, files_credential,
		files_transition, files_directory, START_DEBT_FILES_BUDGET));
	start_debt_files_counts(&reads, &writes, &syncs);
	UT_ASSERT(reads > 0 && writes > 0 && syncs > 0);
	UT_ASSERT_EQ(page_selected_file.file_txn_seq, 15);
	UT_ASSERT(debt_test_scope && start_debt_files_selected(debt_test_scope));
	start_debt_files_reset();
	UT_ASSERT(!ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start, files_credential,
		files_transition, files_directory, START_DEBT_FILES_BUDGET));
	start_debt_files_counts(&reads, &writes, &syncs);
	UT_ASSERT_EQ(writes + syncs, 0);
	files_end();
}

UT_TEST(prepare_refuses_stale_holder_before_writing_and_late_drift_keeps_debt)
{
	for (unsigned late = 0; late < 2; late++) {
		unsigned reads, writes, syncs;

		files_setup(10, false);
		prepare_test_slots();
		if (late)
			after_publication_fault = 6;
		else
			merge_request_crc_delta++;
		UT_ASSERT(!ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start, files_credential,
			files_transition, files_directory, START_DEBT_FILES_BUDGET));
		start_debt_files_counts(&reads, &writes, &syncs);
		UT_ASSERT(late ? writes > 0 && syncs > 0 && files_fault == 0 && after_publication_fault == 0 : writes + syncs == 0);
		UT_ASSERT(files_credential->failed && !debt_test_scope && !debt_test_census);
		UT_ASSERT_EQ(page_selected_file.file_txn_seq, 14);
		UT_ASSERT(observation_scope_live && observation_cursor_live);
		files_end();
	}
}

UT_TEST(prepare_rechecks_original_holders_after_both_roots_and_last_basis_read)
{
	for (unsigned basis = 0; basis < 2; ++basis) {
		uint8 before[32], after[32];
		unsigned reads, writes, syncs;
		uint64 count;

		files_setup(10, false);
		prepare_test_slots();
		count = start_debt_files_digest(before);
		start_debt_files_reset();
		holder_invalidated = false;
		if (basis)
			invalidate_after_basis = 4; /* two original bases, each read twice */
		else
			invalidate_after_root = 1;
		UT_ASSERT(!ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start,
			files_credential, files_transition, files_directory, START_DEBT_FILES_BUDGET));
		start_debt_files_counts(&reads, &writes, &syncs);
		UT_ASSERT(holder_invalidated && files_credential->failed && info.cluster_tx_start->revoked);
		UT_ASSERT(writes == 0 && syncs == 0);
		UT_ASSERT_EQ(start_debt_files_digest(after), count);
		UT_ASSERT(!memcmp(before, after, sizeof(before)));
		UT_ASSERT(!ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start,
			files_credential, files_transition, files_directory, START_DEBT_FILES_BUDGET));
		files_end();
	}
}

UT_TEST(prepare_holder_error_after_basis_closes_directory_and_preserves_debt)
{
	volatile bool caught = false;
	unsigned reads, writes, syncs;
	int before, after;

	files_setup(10, false);
	prepare_test_slots();
	before = dup(files_directory);
	UT_ASSERT(before >= 0 && close(before) == 0);
	holder_invalidated = false;
	holder_check_error = true;
	invalidate_after_basis = 4;
	PG_TRY();
	{
		(void) ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start,
			files_credential, files_transition, files_directory, START_DEBT_FILES_BUDGET);
	}
	PG_CATCH(); { caught = true; }
	PG_END_TRY();
	holder_check_error = page_source_current_error = false;
	after = dup(files_directory);
	UT_ASSERT(after == before && after >= 0);
	if (after >= 0) close(after);
	start_debt_files_counts(&reads, &writes, &syncs);
	UT_ASSERT(caught && holder_invalidated && writes == 0 && syncs == 0);
	UT_ASSERT(files_credential->failed && !files_credential->publishing && info.cluster_tx_start->revoked);
	UT_ASSERT(!ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start,
		files_credential, files_transition, files_directory, START_DEBT_FILES_BUDGET));
	files_end();
}

UT_TEST(prepare_rechecks_other_origin_after_last_owner_lookup)
{
	for (int cut = 0; cut <= 1; ++cut) {
		for (int walr = 0; walr <= 1; ++walr) {
			uint8 before[32], after[32];
			unsigned reads, writes, syncs;
			uint64 count;

			files_setup(10, false);
			prepare_test_slots();
			count = start_debt_files_digest(before);
			start_debt_files_reset();
			holder_invalidated = false;
			lose_holder_at_rename = cut;
			lose_walr = walr;
			UT_ASSERT(!ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start,
				files_credential, files_transition, files_directory, START_DEBT_FILES_BUDGET));
			start_debt_files_counts(&reads, &writes, &syncs);
			UT_ASSERT(holder_invalidated && files_credential->failed && info.cluster_tx_start->revoked);
			if (cut == 0) {
				UT_ASSERT(writes == 0 && syncs == 0);
				UT_ASSERT_EQ(start_debt_files_digest(after), count);
				UT_ASSERT(memcmp(before, after, sizeof(before)) == 0);
			} else {
				UT_ASSERT(writes > 0 && syncs > 0 && start_debt_files_immutable_current());
			}
			UT_ASSERT(start_debt_files_old_primary() && !debt_test_scope && !debt_test_census);
			start_debt_files_reset();
			UT_ASSERT(!ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start,
				files_credential, files_transition, files_directory, START_DEBT_FILES_BUDGET));
			start_debt_files_counts(&reads, &writes, &syncs);
			UT_ASSERT(writes == 0 && syncs == 0);
			files_end();
		}
	}
}

UT_TEST(prepare_rechecks_original_holders_after_backup_before_primary)
{
	for (unsigned fault = 0; fault < 2; ++fault) {
		unsigned reads, writes, syncs;

		files_setup(10, false);
		prepare_test_slots();
		holder_invalidated = false;
		change_merge_request = fault != 0;
		/* Old pair, old pair after immutable sync, then normalized backup. */
		invalidate_after_root = 3;
		UT_ASSERT(!ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start,
			files_credential, files_transition, files_directory, START_DEBT_FILES_BUDGET));
		start_debt_files_counts(&reads, &writes, &syncs);
		UT_ASSERT(holder_invalidated && files_credential->failed && info.cluster_tx_start->revoked);
		UT_ASSERT(writes > 0 && syncs > 0 && start_debt_files_immutable_current());
		UT_ASSERT(start_debt_files_old_primary());
		UT_ASSERT(!debt_test_scope && !debt_test_census);
		start_debt_files_reset();
		UT_ASSERT(!ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start,
			files_credential, files_transition, files_directory, START_DEBT_FILES_BUDGET));
		start_debt_files_counts(&reads, &writes, &syncs);
		UT_ASSERT(writes == 0 && syncs == 0 && start_debt_files_old_primary());
		files_end();
	}
}

UT_TEST(prepare_rejects_reacquired_cf_and_propagates_after_read_error)
{
	for (unsigned error = 0; error <= 1; error++) {
		unsigned reads, writes, syncs;
		volatile bool caught = false;
		volatile bool accepted = false;

		files_setup(10, false);
		prepare_test_slots();
		if (error)
			after_publication_fault = 2;
		else
			++start_table_acquires;
		PG_TRY();
		{
			accepted = ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start,
				files_credential, files_transition, files_directory, START_DEBT_FILES_BUDGET);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		start_debt_files_counts(&reads, &writes, &syncs);
		UT_ASSERT(!accepted && caught == (error != 0) && files_credential->failed);
		UT_ASSERT(error ? writes > 0 && syncs > 0 : writes + syncs == 0);
		UT_ASSERT(!files_credential->publishing && !files_credential->readback_active);
		UT_ASSERT(!debt_test_scope && observation_scope_live && observation_cursor_live);
		UT_ASSERT(!ClusterColdRecoveryDebtPrepareV2(info.cluster_tx_start,
			files_credential, files_transition, files_directory, START_DEBT_FILES_BUDGET));
		files_end();
	}
}

UT_TEST(original_start_refuses_if_selected_name_changes_during_readback)
{
	uint8 before[32], after[32];
	unsigned reads, writes, syncs;
	uint64 count;

	files_begin();
	count = start_debt_files_digest(before);
	start_debt_files_reset();
	files_fault = 8;
	UT_ASSERT(!files_readback());
	UT_ASSERT_EQ(files_fault, 0);
	start_debt_files_restore_directory();
	start_debt_files_counts(&reads, &writes, &syncs);
	UT_ASSERT(reads > 0 && writes == 0 && syncs == 0);
	UT_ASSERT_EQ(count, start_debt_files_digest(after));
	UT_ASSERT(!memcmp(before, after, sizeof(before)));
	UT_ASSERT(files_credential->failed && info.cluster_tx_start->revoked);
	UT_ASSERT(!files_readback());
	files_end();
}

UT_TEST(original_startup_releases_only_its_own_namespace)
{
	BackendType saved = MyBackendType;
	reset();
	MyBackendType = B_STARTUP;
	start_fixture_relmap_x = true;
	UT_ASSERT(cluster_recovery_relmap_namespace_enter());
	cluster_recovery_relmap_release(0, (Datum)0);
	UT_ASSERT(start_fixture_relmap_x && !startup_owned_relmap_x);
	start_fixture_relmap_x = false;
	UT_ASSERT(cluster_recovery_relmap_namespace_enter());
	UT_ASSERT(start_fixture_relmap_x && startup_owned_relmap_x);
	UT_ASSERT(!cluster_recovery_relmap_namespace_enter());
	UT_ASSERT(exit_callback == cluster_recovery_relmap_release);
	if (exit_callback) exit_callback(1, (Datum)0);
	UT_ASSERT(!start_fixture_relmap_x && !startup_owned_relmap_x);
	cluster_recovery_relmap_release(0, (Datum)0);
	exit_callback = NULL;
	startup_relmap_exit_registered = false;
	MyBackendType = saved;
}

int main(void)
{
	const char *phase = getenv("PGRAC_TEST_STARTUP_SERVICE");

	if (phase != NULL) {
		if (strcmp(phase, "managed-replaced-at-release") == 0) return run_managed_service_handoff(0, true);
		if (strcmp(phase, "managed-replaced-before-observation") == 0) return run_managed_service_handoff(1, true);
		if (strcmp(phase, "managed-borrow") == 0) return run_managed_service_handoff(2, true);
		return 1;
	}
	UT_PLAN(34);
	UT_RUN(open_carry_requires_original_slot_service_and_exact_lent_delta);
	UT_RUN(peer_open_can_only_carry_its_own_completed_slot);
	UT_RUN(open_owner_waits_for_startup_release_after_both_components_are_accepted);
	UT_RUN(open_owner_preserves_receipt_on_control_error_or_late_grant_change);
	UT_RUN(open_owner_reads_original_released_service_under_its_cf);
	UT_RUN(open_owner_rejects_wrong_actor_grant_table_or_incomplete_service);
	UT_RUN(open_owner_rejects_independent_root_or_table_drift_during_readback);
	UT_RUN(service_receipt_requires_original_managed_table_through_release_and_observation);
	UT_RUN(service_handoff_distinguishes_basis_from_inherited_prepared);
	UT_RUN(prepare_rechecks_other_origin_after_last_owner_lookup);
	UT_RUN(original_startup_releases_only_its_own_namespace);
	UT_RUN(prepare_holder_error_after_basis_closes_directory_and_preserves_debt);
	UT_RUN(prepare_rechecks_original_holders_after_both_roots_and_last_basis_read);
	UT_RUN(prepare_rechecks_original_holders_after_backup_before_primary);
	UT_RUN(original_start_refuses_if_selected_name_changes_during_readback);
	UT_RUN(prepare_rejects_reacquired_cf_and_propagates_after_read_error);
	UT_RUN(prepare_publishes_then_adopts_under_the_original_grant);
	UT_RUN(prepare_refuses_stale_holder_before_writing_and_late_drift_keeps_debt);
	UT_RUN(original_start_reads_all_real_batches_without_mutation_or_token_changes);
	UT_RUN(original_start_real_root_damage_revokes_without_repair_or_retry);
	UT_RUN(original_start_missing_final_page_registry_or_basis_keeps_all_protections);
	UT_RUN(original_start_real_file_late_holder_change_and_error_are_sticky);
	UT_RUN(original_debt_current_rejects_matching_holder_drift_since_begin);
	UT_RUN(original_start_after_readback_rechecks_original_file_table_and_pin);
	UT_RUN(original_start_begin_failure_preserves_holders_and_refuses_retry);
	UT_RUN(original_start_binds_primary_and_both_record_owners_before_readback);
	UT_RUN(physical_root_token_refuses_wrong_identity_damage_and_overlapping_output);
	UT_RUN(original_start_rejects_inconsistent_last_holder_before_freezing_the_batch);
	UT_RUN(original_start_keeps_one_record_pair_per_origin_in_interleaved_history);
	UT_RUN(original_merge_change_during_physical_readback_preserves_prepared_files);
	UT_RUN(accept_prepared_advances_current_owners_and_preserves_historical_census);
	UT_RUN(accept_failure_keeps_all_current_owners_and_persisted_prepared);
	UT_RUN(accepted_directory_current_requires_both_roots_and_every_immutable_dependency);
	UT_RUN(accept_rejects_incompatible_original_census_and_selected_primary);
	UT_DONE(); return ut_failed_count != 0;
}

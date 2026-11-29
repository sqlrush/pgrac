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
 *    Source/selection services remain controlled. No AcceptPrepared or live
 *    producer is installed; a readback does not complete or retire recovery.
 *
 *-------------------------------------------------------------------------
 */
#define main start_real_debt_original_main
int start_real_debt_original_main(void);
#include "test_cluster_cold_tx_start.c"
#undef main
#include "test_cluster_start_debt_files.h"
#include <fcntl.h>

static ClusterRecoveryDebtStartV2 *files_credential;
static ClusterControlDebtTransitionV2 *files_transition;
static int files_directory;
static unsigned files_fault;
static uint8 files_before[2 * CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES];

/* Only forward: the original control implementation owns the entire read. */
bool
cluster_control_root_debt_transition_readback_v2(const ClusterControlDebtTransitionV2 *t,
	int fd, Size budget)
{
	return start_debt_files_readback_v2(t, fd, budget);
}

void
start_debt_files_read_step(void)
{
	unsigned fault = files_fault;
	files_fault = 0;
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
}

static bool files_readback(void)
{
	return ClusterColdRecoveryDebtReadbackV2(info.cluster_tx_start, files_credential,
		files_transition, files_directory, START_DEBT_FILES_BUDGET);
}

static void files_begin_with_fault(unsigned binding_fault)
{
	pg_cryptohash_ctx *hash;
	uint8 digest[32];
	ClusterSharedConfigIdentity *identity;

	files_fault = 0;
	start_debt_many_ready();
	identity = &info.cluster_tx_start->relmap_table.control.config.identity;
	files_directory = start_debt_files_before(files_before, sizeof(files_before),
		&page_selected_file, identity->storage_uuid);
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
	hash = pg_cryptohash_create(PG_SHA256);
	UT_ASSERT(hash && pg_cryptohash_init(hash) == 0
		&& pg_cryptohash_update(hash, files_before, sizeof(files_before)) == 0
		&& pg_cryptohash_final(hash, digest, sizeof(digest)) == 0);
	pg_cryptohash_free(hash);
	memcpy(info.cluster_tx_start->relmap_table.control.root_pair_sha256, digest, sizeof(digest));
	start_table_view.control = info.cluster_tx_start->relmap_table.control;
	debt_selection_reference = start_table_view.control;
	files_credential = NULL;
	UT_ASSERT(ClusterColdRecoveryDebtBeginV2(info.cluster_tx_start,
		(ClusterControlRelmapSelectionV2 *)&debt_selection_object, &files_credential));
	files_transition = start_debt_files_build(info.cluster_tx_start,
		(ClusterControlRelmapSelectionV2 *)&debt_selection_object);
	UT_ASSERT(files_transition && start_debt_files_publish(files_transition));
	start_debt_files_reset();
}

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
	files_begin();
	ClusterControlNativeTableInfoV2 table = start_table_view;
	ClusterControlRootFileToken token = typed.census_root;
	uint64 count = start_debt_files_digest(before);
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
		uint8 before[32], after[32]; unsigned r, w, s;
		files_begin(); start_debt_files_damage(fault);
		uint64 count = start_debt_files_digest(before);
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
		uint8 before[32], after[32]; unsigned r, w, s;
		files_begin(); start_debt_files_damage(fault);
		uint64 count = start_debt_files_digest(before);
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

static bool omit_second_origin;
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
	source->ir_request_id = 817 + origin;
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

int main(void)
{
	UT_PLAN(12);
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
	UT_DONE(); return ut_failed_count != 0;
}

/*-------------------------------------------------------------------------
 * test_cluster_control_debt_selected.c
 *     Complete debt bytes selected by the original physical ROOT pair.
 * Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *     src/test/cluster_unit/test_cluster_control_debt_selected.c
 *-------------------------------------------------------------------------
 */
#define DEBT_WIRE_ROOT_FIXTURE 1
#define DEBT_STORE_TEST_MAIN debt_selected_old_store_main
static void selected_read_hook(void);
#define CONTROL_DEBT_STORE_TEST_READ_HOOK selected_read_hook
#include "test_cluster_control_debt_store.c"

static uint8 selected_pair[133120];
static uint64 selected_cf_sequence = 1;
static unsigned selected_hook_kind;
uint64 cluster_cf_attempt_sequence(void) { return selected_cf_sequence; }

static void selected_write_pair(void)
{
	write_root(store_global, "pgrac_control_root", selected_pair);
	write_root(store_global, "pgrac_control_root.bak", selected_pair + 66560);
}
static void selected_read_hook(void)
{
	unsigned kind = selected_hook_kind;
	selected_hook_kind = 0;
	if (kind == 1 || kind == 4) {
		uint8 *backup = malloc(66560);
		if (!backup) abort();
		memcpy(backup, selected_pair, 66560);
		write_root(store_global, "pgrac_control_root.bak", backup);
		if (kind == 4) memcpy(selected_pair + 66560, backup, 66560);
		free(backup);
	} else if (kind == 2) cf_held = false;
	else if (kind == 3) selected_cf_sequence++;
}
static void selected_begin_batches(unsigned batches)
{
	ControlDebtStoreAttemptV1 attempt = {0};
	uint8 ref[128], *bytes;
	Size n;
	cf_held = true; selected_cf_sequence = 1; selected_hook_kind = 0;
	store_begin(batches * 65);
	if (batches == 2) {
		control_debt_wire_destroy_v1(&image);
		debt_batches[0].entry_count = 65;
		debt_batches[1] = debt_batches[0];
		debt_batches[1].episode++;
		debt_batches[1].entries += 65;
		for (unsigned i = 65; i < 130; ++i)
			debt_entries[i].entry.ordinal -= 65;
		if (!debt_encode(&image, batches)) abort();
	}
	if (!control_debt_store_create_v1(store_global, image, debt_batches, batches,
		DEBT_TEST_BUDGET, &attempt, ref) || !cluster_recovery_registry_size_v2(&reg,
		DEBT_TEST_BUDGET, &n)) abort();
	bytes = malloc(n);
	if (!bytes || !cluster_recovery_registry_encode_v2(&reg, bytes, n, ref)
		|| !cluster_control_root_registry_encode_v4(&root, &reg, ref, selected_pair, 66560)) abort();
	free(bytes);
	/* Exact independent slot/CRC construction. The backup may retain the old
	 * normal selection; debt is loaded only from the primary's own reference. */
	memcpy(selected_pair + 66560, selected_pair, 66560);
	fixture_put_le(selected_pair, 16, 16, 8);
	memcpy(selected_pair + 512, image->reference, 128);
	fixture_put_le(selected_pair, 1020, fixture_crc(selected_pair, 1020), 4);
	selected_write_pair();
}
static void selected_begin(void) { selected_begin_batches(1); }
static void selected_end(void)
{
	cf_held = true;
	if (unlinkat(store_global, "pgrac_control_root", 0)
		|| unlinkat(store_global, "pgrac_control_root.bak", 0)) abort();
	store_end();
}
static bool selected_load(ControlDebtWireImageV1 **out)
{
	return control_debt_store_load_selected_v4(store_global, selected_pair, sizeof(selected_pair),
		reg.storage_uuid, reg.system_identifier, DEBT_TEST_BUDGET, out);
}
UT_TEST(selected_debt_root_decodes_without_available_admission)
{
	ControlRootImage *metadata = calloc(1, sizeof(*metadata));
	selected_begin();
	UT_ASSERT(cluster_control_root_registry_decode_v4(selected_pair, 66560,
		reg.storage_uuid, reg.system_identifier, metadata));
	UT_ASSERT_EQ(metadata->header.format_version, 4);
	UT_ASSERT_EQ(metadata->header.file_txn_seq, 16);
	UT_ASSERT(!cluster_recovery_registry_reference_valid_v2(selected_pair + 512));
	UT_ASSERT(!cluster_recovery_registry_reference_valid_v3(selected_pair + 512, CATALOG_VERSION_NO));
	UT_ASSERT(!cluster_control_root_registry_matches_v4(selected_pair, 66560, &reg));
	free(metadata); selected_end();
}
UT_TEST(selected_whole_debt_reload_without_input_vectors)
{
	for (unsigned v4 = 0; v4 < 2; v4++) {
		ControlDebtWireImageV1 *loaded = NULL;
		ClusterRecoveryRegistryDecodedV3 *old = NULL;
		debt_fixture_v4 = v4; selected_begin();
		memset(debt_entries, 0, sizeof(debt_entries));
		memset(debt_batches, 0, sizeof(debt_batches));
		UT_ASSERT(selected_load(&loaded));
		if (loaded) {
			UT_ASSERT(!memcmp(loaded->registry, image->registry, image->registry_bytes));
			UT_ASSERT(!memcmp(loaded->pages, image->pages, image->page_bytes));
			UT_ASSERT(debt_old_open(loaded->registry + 256, debt_original_bytes,
				debt_original_ref, DEBT_TEST_BUDGET, &old));
			if (old) {
				const ClusterRecoveryRegistryV3 *r = cluster_recovery_registry_view_v3(old);
				UT_ASSERT_EQ(r->available.coverage_format_version, v4 ? 4 : 2);
				UT_ASSERT_EQ(r->reservation_count, 2);
				UT_ASSERT(!memcmp(r->available.coverage.files[0].creation_batch_uuid,
					files[0].creation_batch_uuid, 16));
			}
		}
		cluster_recovery_registry_destroy_v3(&old);
		control_debt_wire_destroy_v1(&loaded); selected_end();
	}
	debt_fixture_v4 = false;
}
UT_TEST(selected_shape_and_root_generation_cannot_be_resealed_into_admission)
{
	static const Size offsets[] = {0, 4, 8, 12, 16, 24, 32, 40, 48, 56, 64, 96};
	for (unsigned i = 0; i < lengthof(offsets); i++) {
		ControlRootImage *metadata = malloc(sizeof(*metadata));
		ControlDebtWireImageV1 *loaded = NULL;
		uint8 *ref;
		selected_begin(); ref = selected_pair + 512;
		if (offsets[i] == 16) debt_put(ref, 16, 17, 8);
		else if (offsets[i] == 64) memset(ref + 64, 0, 32);
		else ref[offsets[i]] ^= 0x40;
		debt_put(ref, 124, debt_crc(ref, 124), 4);
		fixture_put_le(selected_pair, 1020, fixture_crc(selected_pair, 1020), 4);
		UT_ASSERT(!cluster_control_root_registry_decode_v4(selected_pair, 66560,
			reg.storage_uuid, reg.system_identifier, metadata));
		selected_write_pair(); UT_ASSERT(!selected_load(&loaded));
		UT_ASSERT(loaded == NULL); free(metadata); selected_end();
	}
}
UT_TEST(selected_root_or_cf_change_and_mutable_baseline_refuse)
{
	for (unsigned kind = 1; kind <= 4; kind++) {
		ControlDebtWireImageV1 *loaded = NULL;
		selected_begin(); selected_hook_kind = kind;
		UT_ASSERT(!selected_load(&loaded));
		UT_ASSERT(selected_hook_kind == 0 && loaded == NULL);
		control_debt_wire_destroy_v1(&loaded);
		selected_end();
	}
}
UT_TEST(selected_missing_whole_page_or_basis_has_no_backup_fallback)
{
	for (unsigned kind = 0; kind < 3; kind++) {
		ControlDebtWireImageV1 *loaded = NULL;
		char name[96];
		int dir;
		selected_begin();
		dir = openat(store_global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY);
		if (!kind) debt_store_name(image->registry + debt_get(image->registry, 136, 8) + 128 + 64,
			false, name);
		else if (kind == 1) debt_store_name(image->reference + 64, true, name);
		else snprintf(name, sizeof(name), "%016llx-%016llx-%016llx.v3", 15LL, 16LL, 17LL);
		UT_ASSERT(unlinkat(dir, name, 0) == 0); close(dir);
		UT_ASSERT(!selected_load(&loaded)); UT_ASSERT(loaded == NULL);
		selected_end();
	}
}
UT_TEST(selected_alias_budget_and_original_lock_refuse_before_debt_reads)
{
	ControlDebtWireImageV1 *loaded = NULL;
	uint8 before[128];
	selected_begin(); reset_faults(); memcpy(before, selected_pair + 512, 128);
	UT_ASSERT(!control_debt_store_load_selected_v4(store_global, selected_pair, sizeof(selected_pair),
		reg.storage_uuid, 11, DEBT_TEST_BUDGET, (ControlDebtWireImageV1 **)(selected_pair + 512)));
	UT_ASSERT(!control_debt_store_load_selected_v4(store_global, selected_pair, sizeof(selected_pair),
		reg.storage_uuid, 11, 1024, &loaded));
	UT_ASSERT_EQ(reads, 0); UT_ASSERT(!memcmp(before, selected_pair + 512, 128));
	cf_held = false; UT_ASSERT(!selected_load(&loaded)); UT_ASSERT_EQ(reads, 0);
	cf_held = true; selected_cf_sequence = 0;
	UT_ASSERT(!selected_load(&loaded)); UT_ASSERT_EQ(reads, 0);
	UT_ASSERT(loaded == NULL); selected_end();
}
UT_TEST(selected_backup_pair_rules_and_missing_primary_remain_exact)
{
	for (unsigned kind = 0; kind < 4; kind++) {
		ControlDebtWireImageV1 *loaded = NULL;
		selected_begin();
		if (!kind) { /* Identical current pair is allowed, as is the old backup above. */
			memcpy(selected_pair + 66560, selected_pair, 66560); selected_write_pair();
			UT_ASSERT(selected_load(&loaded));
		} else {
			if (kind == 1) {
				memcpy(selected_pair + 66560, selected_pair, 66560);
				selected_pair[66560 + 512 + 64] ^= 1;
				debt_put(selected_pair + 66560 + 512, 124,
					debt_crc(selected_pair + 66560 + 512, 124), 4);
				fixture_put_le(selected_pair + 66560, 1020,
					fixture_crc(selected_pair + 66560, 1020), 4);
				selected_write_pair();
			} else if (kind == 2) {
				UT_ASSERT(unlinkat(store_global, "pgrac_control_root.bak", 0) == 0);
				UT_ASSERT(linkat(store_global, "pgrac_control_root", store_global,
					"pgrac_control_root.bak", 0) == 0);
			} else {
				UT_ASSERT(unlinkat(store_global, "pgrac_control_root", 0) == 0);
			}
			UT_ASSERT(!selected_load(&loaded)); UT_ASSERT(loaded == NULL);
			if (kind == 3) write_root(store_global, "pgrac_control_root", selected_pair);
		}
		control_debt_wire_destroy_v1(&loaded); selected_end();
	}
}
/* Install independently sealed test observations. Production COMMITTED has to
 * originate at the joint recovery owner. Keep all four retained pages and
 * both original batches; only the terminal fields and their digests change. */
static void selected_install_terminal_at(uint64 control, uint32 state, uint64 commit, uint64 retire)
{
	char name[96];
	int dir, fd;

	memcpy(selected_pair + 66560, selected_pair, 66560);
	debt_put(image->registry, 72, control, 8);
	for (uint64 i = 0; i < image->batch_count; ++i) {
		uint8 *batch = image->registry + debt_get(image->registry, 112, 8) + i * 384;
		bool last = i + 1 == image->batch_count;

		debt_put(batch, 12, last ? state : CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 4);
		debt_put(batch, 40, last ? commit : 17, 8);
		debt_put(batch, 48, last ? retire : 0, 8);
	}
	debt_test_reseal(image);
	debt_store_name(image->reference + 64, true, name);
	dir = openat(store_global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY);
	fd = openat(dir, name, O_WRONLY | O_CREAT | O_EXCL, 0600);
	if (fd < 0 || !debt_store_io(fd, image->registry, image->registry_bytes, true)
		|| fsync(fd) || close(fd) || fsync(dir) || close(dir)) abort();
	fixture_put_le(selected_pair, 16, control, 8);
	memcpy(selected_pair + 512, image->reference, 128);
	fixture_put_le(selected_pair, 1020, fixture_crc(selected_pair, 1020), 4);
	selected_write_pair();
}

static void selected_install_terminal(uint32 state, uint64 commit, uint64 retire)
{
	selected_install_terminal_at(18, state, commit, retire);
}

static bool selected_terminal_inventory(ClusterRecoveryRegistryDecodedV3 **inventory)
{
	return control_debt_store_read_selected_v4(store_global, selected_pair, sizeof(selected_pair),
		reg.storage_uuid, reg.system_identifier, DEBT_TEST_BUDGET, NULL, inventory);
}

UT_TEST(selected_committed_reload_authenticates_every_batch_and_preserves_inventory)
{
	static const struct {
		uint32 state;
		uint64 commit, retire;
		bool valid;
	} cases[] = {
		{CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 16, 0, false},
		{CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 17, 0, true},
		{CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 18, 0, true},
		{CLUSTER_RECOVERY_DEBT_PREPARED_WIRE_V1, 0, 0, false},
		{CLUSTER_RECOVERY_DEBT_RETIRED_WIRE_V1, 17, 18, false},
		{CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 0, 0, false},
		{CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 15, 0, false},
		{CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 19, 0, false},
		{CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 17, 18, false}
	};
	for (unsigned i = 0; i < lengthof(cases); ++i) {
		ClusterRecoveryRegistryDecodedV3 *inventory = NULL;
		ControlDebtWireImageV1 *prepared = NULL;
		selected_begin_batches(2);
		selected_install_terminal(cases[i].state, cases[i].commit, cases[i].retire);
		reset_faults();
		UT_ASSERT_EQ(selected_terminal_inventory(&inventory), cases[i].valid);
		if (cases[i].valid)
			UT_ASSERT(cluster_recovery_registry_matches_v3(debt_original, debt_original_bytes,
				cluster_recovery_registry_view_v3(inventory), debt_original_ref));
		else
			UT_ASSERT(!inventory);
		UT_ASSERT(!selected_load(&prepared));
		UT_ASSERT(!prepared && !writes && !syncs);
		cluster_recovery_registry_destroy_v3(&inventory);
		selected_end();
	}
}

UT_TEST(selected_committed_reload_checks_history_from_the_physical_backup)
{
	/* The second batch was prepared at 16. Compare its commit with the
	 * independently stored backup at 18, even when that backup is mixed. */
	static const struct {
		uint32 prior_state;
		uint64 prior_commit, prior_retire, commit;
		bool missing, valid;
	} cases[] = {
		{CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 17, 0, 17, false, true},
		{CLUSTER_RECOVERY_DEBT_PREPARED_WIRE_V1, 0, 0, 18, false, false},
		{CLUSTER_RECOVERY_DEBT_PREPARED_WIRE_V1, 0, 0, 19, false, true},
		{CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 17, 0, 18, false, false},
		{CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 17, 0, 17, true, false},
		{CLUSTER_RECOVERY_DEBT_RETIRED_WIRE_V1, 17, 18, 17, false, false}
	};
	for (unsigned i = 0; i < lengthof(cases); ++i) {
		ClusterRecoveryRegistryDecodedV3 *inventory = NULL;

		selected_begin_batches(2);
		selected_install_terminal(cases[i].prior_state, cases[i].prior_commit, cases[i].prior_retire);
		selected_install_terminal_at(19, CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, cases[i].commit, 0);
		if (cases[i].missing) {
			char name[96];
			int dir = openat(store_global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY);
			debt_store_name(selected_pair + 66560 + 512 + 64, true, name);
			UT_ASSERT(dir >= 0 && unlinkat(dir, name, 0) == 0 && close(dir) == 0);
		}
		reset_faults();
		UT_ASSERT_EQ(selected_terminal_inventory(&inventory), cases[i].valid);
		UT_ASSERT_EQ(inventory != NULL, cases[i].valid);
		UT_ASSERT(!writes && !syncs);
		cluster_recovery_registry_destroy_v3(&inventory);
		selected_end();
	}
}

UT_TEST(selected_terminal_rejects_prepared_or_changed_custody_without_writes)
{
	for (unsigned i = 0; i < 8; ++i) {
		ClusterRecoveryRegistryDecodedV3 *inventory = NULL;
		selected_begin_batches(2);
		if (i) selected_install_terminal(CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 18, 0);
		if (i == 1) mutate_page();
		if (i >= 2 && i <= 5) selected_hook_kind = i - 1;
		if (i >= 6) {
			char name[96];
			int dir = openat(store_global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY);
			if (i == 6) {
				const uint8 *last = image->pages + image->page_bytes - 33024;
				uint8 digest[32];
				debt_sha(last, 33024, digest);
				debt_store_name(digest, false, name);
			} else
				debt_store_basis_name(debt_original_ref, name);
			UT_ASSERT(dir >= 0 && !unlinkat(dir, name, 0) && !close(dir));
		}
		reset_faults();
		UT_ASSERT(!selected_terminal_inventory(&inventory));
		UT_ASSERT(!inventory && !writes && !syncs);
		selected_end();
	}
}
#include "test_cluster_control_debt_prepared.inc"
#include "test_cluster_control_debt_transition.inc"

UT_TEST(selected_first_commit_needs_a_distinct_prepared_generation)
{
	ClusterRecoveryRegistryDecodedV3 *inventory = NULL;
	ControlDebtWireImageV1 *loaded = NULL;
	ControlDebtStoreAttemptV1 attempt = {0};
	uint8 ref[128];

	prepared_begin(65);
	UT_ASSERT(prepared_candidate(DEBT_TEST_BUDGET, prepared_after));
	UT_ASSERT(store_create(&attempt, ref));
	UT_ASSERT_EQ(prepared_before[16], 14);
	UT_ASSERT_EQ(prepared_after[16], 15);

	/* The immutable pages exist, but the ordinary g14 ROOT never selected
	 * PREPARED. A first COMMITTED at g15 cannot also have prepared at g15. */
	memcpy(selected_pair, prepared_before, sizeof(selected_pair));
	selected_install_terminal_at(15, CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 15, 0);
	reset_faults();
	UT_ASSERT(control_debt_store_load_state_v1(store_global, selected_pair + 512,
		DEBT_TEST_BUDGET, &loaded, DEBT_READ_COMMITTED_V1));
	control_debt_wire_destroy_v1(&loaded);
	UT_ASSERT(!selected_terminal_inventory(&inventory));
	UT_ASSERT(!inventory && !writes && !syncs);
	cluster_recovery_registry_destroy_v3(&inventory);

	/* Matching copies cannot give that same impossible batch a history. */
	memcpy(selected_pair + 66560, selected_pair, 66560);
	selected_write_pair();
	reset_faults();
	UT_ASSERT(!selected_terminal_inventory(&inventory));
	UT_ASSERT(!inventory && !writes && !syncs);
	cluster_recovery_registry_destroy_v3(&inventory);

	/* Select and read back PREPARED at g15, then commit the same batch
	 * at g16. The terminal observation must return the original inventory. */
	memcpy(selected_pair, prepared_after, sizeof(selected_pair));
	selected_write_pair();
	UT_ASSERT(selected_load(&loaded));
	control_debt_wire_destroy_v1(&loaded);
	selected_install_terminal_at(16, CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 16, 0);
	reset_faults();
	UT_ASSERT(selected_terminal_inventory(&inventory));
	UT_ASSERT(inventory && cluster_recovery_registry_matches_v3(debt_original,
		debt_original_bytes, cluster_recovery_registry_view_v3(inventory), debt_original_ref));
	UT_ASSERT(!writes && !syncs);
	cluster_recovery_registry_destroy_v3(&inventory);

	/* A lagging ordinary backup is also consistent with the g15 prepare
	 * and g16 commit. Replacing just the backup preserves that history. */
	memcpy(selected_pair + 66560, prepared_before, 66560);
	write_root(store_global, "pgrac_control_root.bak", selected_pair + 66560);
	reset_faults();
	UT_ASSERT(selected_terminal_inventory(&inventory));
	UT_ASSERT(inventory && !writes && !syncs);
	cluster_recovery_registry_destroy_v3(&inventory);
	selected_end();
}

int main(void)
{
	UT_PLAN(26);
	UT_RUN(selected_first_commit_needs_a_distinct_prepared_generation);
	UT_RUN(selected_committed_reload_authenticates_every_batch_and_preserves_inventory);
	UT_RUN(selected_committed_reload_checks_history_from_the_physical_backup);
	UT_RUN(selected_terminal_rejects_prepared_or_changed_custody_without_writes);
	UT_RUN(test_original_codec_v4_extent_and_exact_reference);
	UT_RUN(test_v4_refuses_forged_reference_and_record);
	UT_RUN(test_selected_root_registry_real_files_and_late_change);
	UT_RUN(selected_debt_root_decodes_without_available_admission);
	UT_RUN(selected_whole_debt_reload_without_input_vectors);
	UT_RUN(selected_shape_and_root_generation_cannot_be_resealed_into_admission);
	UT_RUN(selected_root_or_cf_change_and_mutable_baseline_refuse);
	UT_RUN(selected_missing_whole_page_or_basis_has_no_backup_fallback);
	UT_RUN(selected_alias_budget_and_original_lock_refuse_before_debt_reads);
	UT_RUN(selected_backup_pair_rules_and_missing_primary_remain_exact);
	UT_RUN(prepared_candidate_keeps_entire_original_pair_and_coverage);
	UT_RUN(prepared_candidate_reloads_only_after_test_owned_install);
	UT_RUN(prepared_candidate_refuses_wrong_basis_and_nonadjacent_generation);
	UT_RUN(prepared_candidate_refuses_bad_backup_and_debt_pages);
	UT_RUN(prepared_candidate_aliases_and_budget_preserve_all_inputs);
	UT_RUN(prepared_candidate_does_not_treat_selected_debt_as_empty);
	UT_RUN(transition_gets_complete_original_and_prepared_bytes_without_io);
	UT_RUN(transition_owns_snapshots_after_original_scratch_changes);
	UT_RUN(transition_wrong_owner_process_or_cf_preserves_output);
	UT_RUN(transition_copy_and_output_alias_cannot_modify_custody);
	UT_RUN(transition_build_refuses_invalid_candidate_lock_or_budget);
	UT_RUN(transition_gets_every_batch_and_rejects_empty_images);
	UT_DONE(); return ut_failed_count != 0;
}

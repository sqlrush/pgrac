/* Exercise LMON's original decision and pending credential together with
 * the real control-file poll, guarded rename and checkpointer duty.
 * The mailbox, membership, service slot and process scheduling are local
 * leaves. None supplies the LMON poll result or a publication sequence. */
#include "cluster/cluster_pcm_lock.h"

typedef struct SemanticServingCut SemanticServingCut;
static bool semantic_serving_cut_read(SemanticServingCut *cut);
static ClusterNormalStopPollResult semantic_serving_match(const ClusterSemanticActivationRecord *open,
														 const uint8 *descriptor);
static bool semantic_activation_record_read_mailbox_poll_completion(uint64 seq,
																	ClusterSemanticActivationReadCompletion *out);
static bool semantic_activation_pgrd_snapshot_copy(uint8 *out);
static bool semantic_activation_record_read_mailbox_submit(uint64 *seq);
static int semantic_activation_authority_mailbox_owner(bool include_stop);
static void semantic_control_rebind_capture_baseline(const SemanticServingCut *cut);
static void serving_lmon_acquire(LWLock *lock, LWLockMode mode);
static void serving_lmon_release(LWLock *lock);

#define LWLockAcquire serving_lmon_acquire
#define LWLockRelease serving_lmon_release
#define cluster_semantic_recovery_open_input_v1 serving_lmon_input
#define cluster_semantic_recovery_open_lock_v1 serving_lmon_lock
#define cluster_semantic_recovery_open_unlock_v1 serving_lmon_unlock
#include "test_control_serving_lmon_owner.inc"
#undef cluster_semantic_recovery_open_unlock_v1
#undef cluster_semantic_recovery_open_lock_v1
#undef cluster_semantic_recovery_open_input_v1
#undef LWLockRelease
#undef LWLockAcquire

static SemanticServingCompletion serving_completion;
static ClusterSemanticActivationUtilityMailboxShmem serving_mailbox;

static void
serving_lmon_acquire(LWLock *lock, LWLockMode mode)
{
	UT_ASSERT(lock == &serving_completion.open_publication_lock && mode == LW_EXCLUSIVE);
	UT_ASSERT(!serving_lmon_locked);
	serving_lmon_locked = true;
}

static void
serving_lmon_release(LWLock *lock)
{
	UT_ASSERT(lock == &serving_completion.open_publication_lock && serving_lmon_locked);
	serving_lmon_locked = false;
}

static bool
semantic_serving_cut_read(SemanticServingCut *cut)
{
	memset(cut, 0, sizeof(*cut));
	cut->admission_seq = 2;
	cut->system_identifier = TEST_SYSID;
	cut->formation = test_reserve_formation.startup_formation_generation;
	cut->epoch = test_epoch;
	cut->members[0] = test_reserve_cut.observer[0];
	cut->members[3] = test_reserve_cut.observer[3];
	return true;
}

static ClusterNormalStopPollResult
semantic_serving_match(const ClusterSemanticActivationRecord *open, const uint8 *descriptor)
{
	uint64 members[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT];

	return cluster_semantic_normal_stop_match(open, descriptor, members, NULL);
}

static int semantic_activation_authority_mailbox_owner(bool include_stop) { return -1; }
static bool semantic_activation_record_read_mailbox_submit(uint64 *seq) { *seq = 1; return true; }
static bool
semantic_activation_record_read_mailbox_poll_completion(uint64 seq, ClusterSemanticActivationReadCompletion *out)
{
	memset(out, 0, sizeof(*out));
	out->result = CLUSTER_SEMANTIC_ACTIVATION_OK;
	return seq == 1;
}
static bool
semantic_activation_pgrd_snapshot_copy(uint8 *out)
{
	memcpy(out, serving_descriptor, sizeof(serving_descriptor));
	return true;
}
static void semantic_control_rebind_capture_baseline(const SemanticServingCut *cut) { (void)cut; }

static void
serving_lifecycle_begin(ControlRootImage *root, bool committed)
{
	char path[MAXPGPATH];
	uint8 primary[CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES];

	serving_managed_files_fixture(root, false, true);
	serving_install_observed_debt(committed);
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	read_all_or_abort(path, primary, sizeof(primary));
	debt_sha(primary, sizeof(primary), serving_peer_primary_sha256);
	memset(&semantic_serving, 0, sizeof(semantic_serving));
	memset(&serving_completion, 0, sizeof(serving_completion));
	SemanticServingReady = &serving_completion;
	SemanticActivationUtilityMailbox = &serving_mailbox;
	pg_atomic_init_u64(&SemanticServingReady->publication_seq, 0);
	pg_atomic_init_u32(&serving_mailbox.utility_mailbox_state, SEMANTIC_ACTIVATION_UTILITY_MAILBOX_IDLE);
	test_decoded_open = serving_open;
	test_recovery_checkpoint_current = true;
	test_recovery_checkpoint_writer = serving_recovery_owner.owner.writer;
	test_recovery_checkpoint_reads = test_recovery_checkpoint_revoke_at = 0;
	recovered_stage_service = 5;
	recovered_stage_service_reads = recovered_stage_service_drift = 0;
	serving_lmon_connected = true;
}

static void
serving_lifecycle_tick(void)
{
	bool under = IsUnderPostmaster;
	AuxProcType aux = MyAuxProcType;

	MyBackendType = B_LMON;
	IsUnderPostmaster = true;
	MyAuxProcType = LmonProcess;
	(void)semantic_serving_lmon_tick();
	MyAuxProcType = aux;
	IsUnderPostmaster = under;
}

static void
serving_lifecycle_checkpoint(void)
{
	MyBackendType = B_CHECKPOINTER;
	test_recovered_open_duty = true;
	cluster_control_root_recovered_open_poll_v4();
	test_recovered_open_duty = false;
	UT_ASSERT_EQ(test_actual_cf, NoLock);
}

static void
serving_lifecycle_end(void)
{
	test_checkpoint_published_hook = NULL;
	serving_lmon_connected = false;
	UT_ASSERT(!serving_lmon_locked);
}

static void
serving_corrupt_selected_page(void)
{
	ControlDebtWireImageV1 *wire = NULL;
	const Size budget = CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2;
	char global_path[MAXPGPATH], name[96];
	uint8 byte;
	int global, dir, fd;

	path_for(global_path, sizeof(global_path), "global");
	global = open(global_path, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(global >= 0 && control_debt_store_load_state_v1(global,
		serving_table_reference.registry_reference, budget, &wire, DEBT_READ_COMMITTED_V1));
	if (!wire)
		return;
	debt_store_name(wire->registry + debt_get(wire->registry, 136, 8) + 64, false, name);
	dir = openat(global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY);
	fd = openat(dir, name, O_RDWR);
	UT_ASSERT(fd >= 0 && pread(fd, &byte, 1, 256) == 1);
	if (fd >= 0) {
		byte ^= 1;
		UT_ASSERT(pwrite(fd, &byte, 1, 256) == 1 && !close(fd));
	}
	UT_ASSERT(!close(dir) && !close(global));
	control_debt_wire_destroy_v1(&wire);
}

static void
serving_withdraw_at_middle(void)
{
	test_old_primary_sync_hook = NULL;
	semantic_serving_publish(NULL, NULL);
}

UT_TEST(test_lmon_first_debt_open_from_empty_pending)
{
	enum { PREPARED, CORRUPT_PAGE, CHANGED_MEMBER, INTERRUPTED_BACKUP, VALID };
	for (unsigned pass = PREPARED; pass <= VALID; pass++) {
		ControlRootImage root;
		ClusterSemanticRecoveryOpenV1 input;
		ClusterControlRelmapSelectionV2 *ordinary = NULL;
		bool valid = pass >= INTERRUPTED_BACKUP;
		int writes;

		serving_lifecycle_begin(&root, pass != PREPARED);
		if (pass == CORRUPT_PAGE)
			serving_corrupt_selected_page();
		MyBackendType = B_BACKEND;
		test_cf_mode = test_actual_cf = ExclusiveLock;
		UT_ASSERT_NE(cluster_control_root_relmap_selection_read_locked_v4(
			&serving_table_reference.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &ordinary), 0);
		UT_ASSERT(!ordinary);
		test_cf_mode = test_actual_cf = NoLock;
		writes = test_durable_rename_calls;
		UT_ASSERT(!cluster_semantic_recovery_open_input_v1(&input));
		serving_lifecycle_checkpoint();
		UT_ASSERT_EQ(test_durable_rename_calls, writes);
		serving_lifecycle_tick(); /* request the durable semantic record */
		if (pass == CHANGED_MEMBER)
			test_reserve_formation.membership.last_admitted_incarnation[3]++;
		serving_lifecycle_tick(); /* read it and poll the physical ROOT */
		UT_ASSERT_EQ(cluster_semantic_recovery_open_input_v1(&input), valid);
		UT_ASSERT(!serving_completion.token.file_txn_seq);
		UT_ASSERT_EQ(test_durable_rename_calls, writes);
		if (pass == INTERRUPTED_BACKUP) {
			test_old_primary_sync_hook = serving_withdraw_at_middle;
			serving_lifecycle_checkpoint();
			UT_ASSERT(!test_old_primary_sync_hook && serving_table_generation == 1);
			test_old_primary_sync_hook = NULL;
			UT_ASSERT(!cluster_semantic_recovery_open_input_v1(&input));
			serving_lifecycle_tick();
			UT_ASSERT(cluster_semantic_recovery_open_input_v1(&input));
		}
		serving_lifecycle_checkpoint();
		UT_ASSERT_EQ(serving_table_generation, valid ? 2 : 1);
		serving_lifecycle_tick();
		UT_ASSERT_EQ(semantic_serving_ready(&semantic_serving.cut), valid);
		serving_lifecycle_end();
	}
}

static void
serving_withdraw_after_open_rename(void)
{
	test_checkpoint_published_hook = NULL;
	semantic_serving_publish(NULL, NULL);
}

UT_TEST(test_lmon_recovers_original_slot_after_landed_withdrawal)
{
	ControlRootImage root;
	ClusterSemanticRecoveryOpenV1 original, renewed;
	uint8 landed[CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES], final[sizeof(landed)], backup[sizeof(landed)], state[4];
	char path[MAXPGPATH];
	int writes;

	serving_lifecycle_begin(&root, true);
	UT_ASSERT(!cluster_semantic_recovery_open_input_v1(&original));
	serving_lifecycle_tick();
	serving_lifecycle_tick();
	UT_ASSERT(cluster_semantic_recovery_open_input_v1(&original));
	test_checkpoint_published_hook = serving_withdraw_after_open_rename;
	serving_lifecycle_checkpoint();
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	read_all_or_abort(path, landed, sizeof(landed));
	put_u32_le(state, CLUSTER_CONTROL_ROOT_DATABASE_OPEN);
	UT_ASSERT(!memcmp(landed + 196, state, sizeof(state)));
	UT_ASSERT_EQ(serving_table_generation, 1);
	UT_ASSERT(!cluster_semantic_recovery_open_input_v1(&renewed));
	writes = test_durable_rename_calls;
	serving_peer_primary_sha256[0] ^= 1;
	serving_lifecycle_tick();
	UT_ASSERT(!cluster_semantic_recovery_open_input_v1(&renewed));
	serving_peer_primary_sha256[0] ^= 1;
	recovered_stage_service = 0;
	serving_lifecycle_tick();
	UT_ASSERT(!cluster_semantic_recovery_open_input_v1(&renewed));
	recovered_stage_service = 5;
	serving_lifecycle_tick();
	UT_ASSERT(cluster_semantic_recovery_open_input_v1(&renewed));
	UT_ASSERT(!serving_completion.token.file_txn_seq);
	if (serving_completion.pending_open.record_generation) {
		UT_ASSERT(renewed.publication_seq > original.publication_seq);
		original.publication_seq = renewed.publication_seq;
		UT_ASSERT(!memcmp(&original, &renewed, sizeof(original)));
	}
	/* The renewed credential alone cannot release a different slot, accept
	 * a new member incarnation or authorize a changed backup. */
	serving_registry_generation++;
	serving_lifecycle_checkpoint();
	UT_ASSERT_EQ(serving_table_generation, 1);
	serving_registry_generation--;
	test_reserve_formation.membership.last_admitted_incarnation[3]++;
	serving_lifecycle_checkpoint();
	UT_ASSERT_EQ(serving_table_generation, 1);
	test_reserve_formation.membership.last_admitted_incarnation[3]--;
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_BAK_REL_PATH);
	read_all_or_abort(path, backup, sizeof(backup));
	memcpy(final, backup, sizeof(final));
	final[1020] ^= 1;
	write_all_or_abort(path, final, sizeof(final));
	serving_lifecycle_checkpoint();
	UT_ASSERT_EQ(serving_table_generation, 1);
	write_all_or_abort(path, backup, sizeof(backup));
	serving_lifecycle_checkpoint();
	UT_ASSERT_EQ(serving_table_generation, 2);
	serving_lifecycle_tick();
	UT_ASSERT(semantic_serving_ready(&semantic_serving.cut));
	serving_lifecycle_checkpoint();
	UT_ASSERT_EQ(serving_table_generation, 2);
	UT_ASSERT_EQ(test_durable_rename_calls, writes);
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	read_all_or_abort(path, final, sizeof(final));
	UT_ASSERT(!memcmp(final, landed, sizeof(final)));
	serving_lifecycle_end();
}

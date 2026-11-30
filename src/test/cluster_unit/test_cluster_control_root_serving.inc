/* Fixed-cohort INSTALL -> serving -> normal-stop proof. All immutable files,
 * WAL, CF publication and readback use production code. Only the live semantic
 * owner is a fixture: it accepts the exact supplied carrier, never arbitrary
 * registered/OPEN-shaped inputs. Author: SqlRush <sqlrush@gmail.com> */
static ClusterSemanticActivationRecord serving_open;
static uint8 serving_descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
static ClusterNormalStopPollResult serving_match = CLUSTER_NORMAL_STOP_READY;
static unsigned serving_match_calls;
static uint64 serving_current_epoch;
static ClusterNormalStopPollResult serving_epoch_result;
static void (*serving_match_hook)(void);
static bool serving_recovery_observed;
#include "cluster/cluster_control_recovered_open.h"
#include "cluster/cluster_control_native_files.h"
static ClusterControlNativeModeV2 serving_table_mode;
static ClusterRecoveryCheckpointObservationV1 serving_recovery_owner;
static unsigned serving_recovery_reads, serving_recovery_change_at, serving_recovery_fault;
static ClusterNormalStartState serving_normal_start_state = CLUSTER_NORMAL_START_UNCLASSIFIED;

static void
test_recovered_checkpoint_owner_fixture(const ClusterWalSourceRef *ref, uint64 epoch)
{
	memset(&serving_recovery_owner, 0, sizeof(serving_recovery_owner));
	serving_recovery_owner.slot_generation = 4;
	serving_recovery_owner.owner.writer.ref = *ref;
	serving_recovery_owner.owner.writer.epoch = epoch;
	serving_recovery_owner.owner.owner_boot = cluster_qvotec_get_self_incarnation();
	serving_recovery_observed = true;
}

static void
test_recovered_checkpoint_owner_system_identifier(uint64 system_identifier)
{
	serving_recovery_owner.owner.writer.ref.claim.identity.system_identifier = system_identifier;
}

static void
test_recovered_checkpoint_owner_unpublish(void)
{
	serving_recovery_observed = false;
}

ClusterNormalStartState
cluster_semantic_normal_start_state(void)
{
	return test_normal_start_state_override ? test_normal_start_state : serving_normal_start_state;
}

/* Only this shared-owner leaf is doubled here. The original owner's shared
 * publication, role/currentness and withdrawal are covered by cold_tx_start. */
bool
cluster_recovery_checkpoint_observe_v1(ClusterRecoveryCheckpointObservationV1 *out)
{
	memset(out, 0, sizeof(*out));
	if (++serving_recovery_reads == serving_recovery_change_at) {
		switch (serving_recovery_fault) {
		case 0: serving_recovery_observed = false; break;
		case 1: serving_recovery_owner.slot_generation++; break;
		case 2: serving_recovery_owner.owner.operation_uuid[0]++; break;
		case 3: serving_recovery_owner.owner.install_generation++; break;
		case 4: serving_recovery_owner.owner.start_generation++; break;
		case 5: serving_recovery_owner.owner.start_serial++; break;
		case 6: serving_recovery_owner.owner.owner_pid++; break;
		case 7: serving_recovery_owner.owner.writer.ref.claim.identity.origin_node_id++; break;
		}
	}
	if (!serving_recovery_observed)
		return false;
	*out = serving_recovery_owner;
	return true;
}

ClusterNormalStopPollResult
cluster_semantic_normal_stop_match(const ClusterSemanticActivationRecord *open,
								   const uint8 descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES],
								   uint64 members[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT],
								   const char **reason)
{
	memset(members, 0, sizeof(uint64) * CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT);
	if (reason != NULL)
		*reason = "FIXTURE_EXACT_OPEN_CARRIER";
	serving_match_calls++;
	if (serving_match_hook != NULL)
		serving_match_hook();
	if (open == NULL || descriptor == NULL || memcmp(open, &serving_open, sizeof(*open))
		|| memcmp(descriptor, serving_descriptor, sizeof(serving_descriptor)))
		return CLUSTER_NORMAL_STOP_INVALID;
	if (serving_match != CLUSTER_NORMAL_STOP_READY)
		return serving_match;
	for (unsigned node = 0; node < CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT; node++)
		if ((open->admitted_members_lo & (UINT64_C(1) << node)) != 0)
			members[node] = test_reserve_cut.observer[node];
	return CLUSTER_NORMAL_STOP_READY;
}

ClusterNormalStopPollResult
cluster_semantic_normal_stop_current_epoch(
	const ClusterSemanticActivationRecord *open,
	const uint8 descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES], uint64 *epoch)
{
	*epoch = 0;
	if (memcmp(open, &serving_open, sizeof(*open)) != 0
		|| memcmp(descriptor, serving_descriptor, sizeof(serving_descriptor)) != 0)
		return CLUSTER_NORMAL_STOP_INVALID;
	if (serving_epoch_result == CLUSTER_NORMAL_STOP_READY)
		*epoch = serving_current_epoch;
	return serving_epoch_result;
}

static void
serving_fixture_installed(uint8 before[66048], ControlRootImage *root, bool all)
{
	ClusterWalSourceRef restart, writer;
	ClusterWalStartupImage op, durable;
	ControlFileData candidate;
	ClusterControlRootFileToken token;
	char path[MAXPGPATH];
	serving_recovery_observed = false;
	serving_table_mode = CLUSTER_NATIVE_FILES_UNKNOWN_V2;
	memset(&serving_recovery_owner, 0, sizeof(serving_recovery_owner));
	serving_recovery_reads = serving_recovery_change_at = serving_recovery_fault = 0;
	serving_normal_start_state = CLUSTER_NORMAL_START_UNCLASSIFIED;

	first_start_fixture(before, root);
	if (ut_current_failed)
		return;
	restart = v3_driver_restart(root, 0);
	UT_ASSERT_EQ(cluster_control_root_v3_startup_advance_clean(&restart, &op),
				 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	UT_ASSERT_EQ(cluster_control_root_v3_startup_advance_clean(&restart, &op),
				 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	restart = v3_driver_restart(root, 3);
	UT_ASSERT_EQ(cluster_control_root_v3_startup_advance_clean(&restart, &op),
				 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	restart = v3_driver_restart(root, 0);
	UT_ASSERT_EQ(cluster_control_root_v3_startup_advance_clean(&restart, &op),
				 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	for (unsigned node = 0; node <= 3; node += 3) {
		ControlRootImage observed;
		restart = v3_driver_restart(root, node);
		UT_ASSERT_EQ(cluster_control_root_v3_startup_advance_clean(&restart, &op), 0);
		test_cf_mode = test_actual_cf = ShareLock;
		UT_ASSERT_EQ(cluster_control_root_v3_read_thread_locked(&op.predecessor.snapshot.identity,
																&observed, &candidate, &token),
					 0);
		test_cf_mode = test_actual_cf = NoLock;
		v3_startup_native_record(&op, &candidate);
		history_stage_dirs(node);
		UT_ASSERT_EQ(cluster_control_root_v3_startup_checkpoint(&op.claim.identity,
																op.operation_uuid, &candidate,
																test_checkpoint_end, &durable),
					 0);
		if (all || node == 0)
			UT_ASSERT_EQ(cluster_control_root_v3_startup_install_writer(&durable, &writer), 0);
		if (ut_current_failed)
			return;
	}
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	read_all_or_abort(path, before, 66048);
	UT_ASSERT_EQ(cluster_control_root_v3_decode(before, 66048, v2_storage, TEST_SYSID, root), 0);
	cluster_node_id = 0;
	test_self_incarnation = test_membership_incarnation = test_reserve_cut.observer[0];
	MyBackendType = B_LMON;
	test_reserve_formation.self_join_admitted = 1;
	memset(&serving_open, 0, sizeof(serving_open));
	serving_open.phase = CLUSTER_SEMANTIC_PHASE_OPEN;
	serving_open.record_generation = 6;
	serving_open.transition_epoch = test_epoch;
	serving_open.admitted_members_lo = 9;
	serving_open.coordinator_incarnation = test_self_incarnation;
	serving_open.capability_sample_digest = 41;
	serving_open.source_feature_bitmap = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1;
	serving_open.target_feature_bitmap = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
										 | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1;
	memset(serving_descriptor, 0x71, sizeof(serving_descriptor));
	serving_match = CLUSTER_NORMAL_STOP_READY;
	serving_match_calls = 0;
	serving_current_epoch = test_epoch;
	serving_epoch_result = CLUSTER_NORMAL_STOP_READY;
	serving_match_hook = NULL;
	UT_ASSERT_EQ(root->header.v2.database_state, CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED);
	UT_ASSERT_EQ(root->header.v2.serving[0], 0);
}

static void
serving_fixture(uint8 before[66048], ControlRootImage *root)
{
	serving_fixture_installed(before, root, true);
}

/* Physical installed ROOT/anchor fixture plus a local original-owner leaf.
 * The fixture starts through CLEAN; this doubled recovery input does not
 * prove CLEAN is eligible for production recovered-owner registration. */
static void
serving_recovery_fixture(uint8 before[66048], ControlRootImage *root, uint32 state)
{
	ClusterRecoveryCheckpointOwnerV1 *owner = &serving_recovery_owner.owner;
	serving_fixture(before, root);
	if (ut_current_failed)
		return;
	root->header.v2.database_state = state;
	root->records[0].lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_CHECKPOINT_ADVANCE;
	UT_ASSERT_EQ(cluster_control_root_v3_encode(root), 0);
	v2_write_roots(root->bytes);
	memcpy(before, root->bytes, 66048);
	serving_recovery_owner.slot_generation = 4;
	owner->writer.ref.claim.identity = root->records[0].identity;
	owner->writer.ref.claim.database_incarnation = root->header.v2.database_incarnation;
	owner->writer.ref.claim.max_config_generation = root->header.v2.config_generation;
	memcpy(owner->writer.ref.claim.claim_sha256, root->refs[0].claim_sha256, 32);
	owner->writer.ref.timeline = root->records[0].checkpoint_tli;
	owner->writer.epoch = test_epoch;
	owner->writer.startup_first_lsn = root->records[0].checkpoint_lower_lsn;
	test_checkpoint_prefix_ref = owner->writer.ref;
	test_wal_validated = true;
	memset(owner->operation_uuid, 0x72, sizeof(owner->operation_uuid));
	owner->install_generation = 8;
	owner->start_generation = 9;
	owner->start_serial = 10;
	owner->owner_boot = test_self_incarnation;
	test_recovered_writer_epoch = test_epoch;
	owner->owner_pid = 81;
	serving_recovery_observed = true;
}

static ClusterControlRelmapReferenceV2 serving_table_reference;
static uint64 serving_table_boot, serving_table_generation;
static uint64 serving_registry_generation = 100;

#ifdef TEST_CONTROL_ROOT_SERVING_TABLE
uint64
cluster_control_native_files_serving_generation_v2(uint64 boot,
												  const ClusterControlRelmapReferenceV2 *reference)
{
	if (!reference)
		return serving_table_mode == CLUSTER_NATIVE_FILES_UNKNOWN_V2 ? 0 : UINT64_MAX;
	return serving_table_mode == CLUSTER_NATIVE_FILES_MANAGED_V2 && boot == serving_table_boot
		&& !memcmp(reference, &serving_table_reference, sizeof(*reference))
		? serving_table_generation : UINT64_MAX;
}
#endif

/* Keep both installed generations and their real checkpoint/claim files. */
static void
serving_managed_files_fixture(ControlRootImage *root, bool opened, bool older_backup)
{
	uint8 before[66048];
	ClusterRecoveryAnchorV2 anchors[2] = {0};
	uint8 predecessor[CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES];
	char backup[MAXPGPATH];

	serving_recovery_fixture(before, root, CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING);
	if (ut_current_failed)
		return;
	for (unsigned i = 0; i < lengthof(anchors); i++) {
		unsigned node = i * 3;
		ControlRootImage selected;
		ControlFileData view;
		ClusterControlRootFileToken token;
		test_cf_mode = test_actual_cf = ShareLock;
		UT_ASSERT_EQ(cluster_control_root_v3_read_thread_locked(&root->records[node].identity,
																&selected, &view, &token), 0);
		test_cf_mode = test_actual_cf = NoLock;
		anchors[i].identity = root->records[node].identity;
		anchors[i].checkpoint = view.checkPoint;
		anchors[i].checkpoint_copy = view.checkPointCopy;
		memcpy(anchors[i].claim_sha256, root->refs[node].claim_sha256, 32);
	}
	root->header.lineage_kind = PGRAC_CONTROL_LINEAGE_CREATION_V1;
	root->header.migration_prepare_generation = 1;
	root->header.migration_transition_epoch = 0;
	root->header.source_feature_bitmap = 0;
	if (opened) {
		root->header.v2.database_state = CLUSTER_CONTROL_ROOT_DATABASE_OPEN;
		root->header.v2.formation_seq = test_reserve_formation.startup_formation_generation;
		root->header.v2.serving[0] = serving_open.admitted_members_lo;
	}
	if (older_backup) {
		root->header.file_txn_seq--;
		UT_ASSERT(inputs_write_managed_roots(root, anchors, ++serving_registry_generation));
		path_for(backup, sizeof(backup), CLUSTER_CONTROL_ROOT_BAK_REL_PATH);
		read_all_or_abort(backup, predecessor, sizeof(predecessor));
		root->header.file_txn_seq++;
	}
	UT_ASSERT(inputs_write_managed_roots(root, anchors, ++serving_registry_generation));
	if (older_backup)
		write_all_or_abort(backup, predecessor, sizeof(predecessor));
	if (!ut_current_failed) {
		ClusterControlRelmapFormatV2 format = {0};
		ClusterControlRelmapSelectionV2 *selection = NULL;
		test_cf_mode = test_actual_cf = ExclusiveLock;
		UT_ASSERT_EQ(cluster_control_root_relmap_format_locked_v2(65536, &format), 0);
		UT_ASSERT_EQ(cluster_control_root_relmap_selection_read_locked_v4(&format.config, 65536, &selection), 0);
		UT_ASSERT(cluster_control_root_relmap_selection_reference_v4(selection, &serving_table_reference));
		cluster_control_root_relmap_selection_destroy_v4(&selection);
		test_cf_mode = test_actual_cf = NoLock;
		serving_table_mode = CLUSTER_NATIVE_FILES_MANAGED_V2;
		serving_table_generation = 1;
		serving_table_boot = test_self_incarnation;
	}
}

static void
serving_managed_fixture(ControlRootImage *root, bool opened)
{
	serving_managed_files_fixture(root, opened, false);
}

static uint64 recovered_stage_service;
static unsigned recovered_stage_reads, recovered_stage_drift;
static unsigned recovered_stage_service_reads, recovered_stage_service_drift;
static ClusterSemanticRecoveryOpenV1 recovered_stage_semantic;

#ifdef TEST_CONTROL_ROOT_SERVING_TABLE
static bool serving_lmon_connected;
static bool serving_lmon_locked;
static bool serving_lmon_input(ClusterSemanticRecoveryOpenV1 *out);
static bool serving_lmon_lock(const ClusterSemanticRecoveryOpenV1 *expected);
static void serving_lmon_unlock(void);
#endif

bool
cluster_semantic_recovery_open_input_v1(ClusterSemanticRecoveryOpenV1 *out)
{
#ifdef TEST_CONTROL_ROOT_SERVING_TABLE
	if (serving_lmon_connected)
		return serving_lmon_input(out);
#endif
	if (!recovered_stage_semantic.publication_seq)
		return false;
	*out = recovered_stage_semantic;
	if (++recovered_stage_reads == recovered_stage_drift)
		out->publication_seq += 2;
	return true;
}

uint64
cluster_recovery_checkpoint_open_service_v4(const struct ClusterRecoveryCheckpointScopeV1 *scope,
	ClusterControlRelmapSelectionV2 *s, uint64 sequence, uint64 table_generation)
{
	if (++recovered_stage_service_reads == recovered_stage_service_drift)
		return 0;
	return scope == (const struct ClusterRecoveryCheckpointScopeV1 *)&test_recovery_checkpoint_scope_key
		&& s && sequence == cluster_cf_attempt_sequence() && table_generation == serving_table_generation
		? recovered_stage_service : 0;
}

uint64
cluster_recovery_checkpoint_open_slot_v4(const struct ClusterRecoveryCheckpointScopeV1 *scope,
	uint64 sequence, uint64 service, uint64 table)
{
	return scope == (const struct ClusterRecoveryCheckpointScopeV1 *)&test_recovery_checkpoint_scope_key
		&& sequence == cluster_cf_attempt_sequence() && recovered_stage_service && service == recovered_stage_service
		&& table == serving_table_generation ? serving_registry_generation : 0;
}

#ifdef TEST_CONTROL_ROOT_SERVING_TABLE
static uint8 serving_peer_primary_sha256[32];
bool
cluster_control_native_files_open_before_current_v4(const ClusterControlRelmapReferenceV2 *before,
	const uint8 primary_sha256[32], uint64 table, const ClusterRecoveryCheckpointObservationV1 *owner)
{
	return cluster_node_id == 0 && MyBackendType == B_LMON && recovered_stage_service
		&& table == serving_table_generation && !memcmp(before, &serving_table_reference, sizeof(*before))
		&& !memcmp(primary_sha256, serving_peer_primary_sha256, 32)
		&& !memcmp(owner, &serving_recovery_owner, sizeof(*owner));
}

bool
cluster_control_native_files_accept_peer_open_v4(const ClusterPeerRecoveredOpenV4 *peer)
{
	if (!cluster_control_root_peer_open_lending_v4(peer) || cluster_node_id != 3
		|| serving_table_boot != peer->boot || serving_table_generation != peer->table
		|| memcmp(&serving_table_reference, &peer->before, sizeof(peer->before))
		|| memcmp(serving_peer_primary_sha256, peer->previous.primary_sha256, 32)
		|| !peer->owner || memcmp(peer->owner, &serving_recovery_owner, sizeof(*peer->owner)))
		return false;
	serving_table_reference = peer->after;
	serving_table_generation++;
	return true;
}

bool
cluster_control_native_files_accept_open_v4(const struct ClusterRecoveryCheckpointScopeV1 *scope,
										  const ClusterRecoveredOpenDeltaV4 *d)
{
	if (serving_lmon_connected)
		UT_ASSERT(serving_lmon_locked);
	if (!cluster_control_root_open_lending_v4(d) || d->table != serving_table_generation
		|| memcmp(&serving_table_reference, &d->before, sizeof(d->before)))
		return false;
	serving_table_reference = d->after;
	serving_table_generation++;
	return true;
}
#endif

#ifdef TEST_CONTROL_ROOT_SERVING_TABLE
bool
cluster_control_native_files_info_v2(ClusterControlNativeTableInfoV2 *table)
{
	memset(table, 0, sizeof(*table));
	table->mode = serving_table_mode;
	table->startup_generation = serving_table_boot;
	table->table_generation = serving_table_generation;
	table->registry_byte_budget = CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2;
	table->control = serving_table_reference;
	return true;
}
bool
cluster_recovery_checkpoint_begin_v1(struct ClusterRecoveryCheckpointScopeV1 **out)
{
	if (*out || !test_recovery_checkpoint_current)
		return false;
	*out = (struct ClusterRecoveryCheckpointScopeV1 *)&test_recovery_checkpoint_scope_key;
	return true;
}
void
cluster_recovery_checkpoint_end_v1(struct ClusterRecoveryCheckpointScopeV1 **scope)
{
	*scope = NULL;
}
#endif

static void
recovered_open_setup(const ControlRootImage *root, ClusterControlRelmapSelectionV2 **s)
{
	MyBackendType = B_CHECKPOINTER;
	test_cf_mode = test_actual_cf = ExclusiveLock;
	test_cf_observation.sequence++;
	test_recovery_checkpoint_current = true;
	test_recovery_checkpoint_writer = serving_recovery_owner.owner.writer;
	test_recovery_checkpoint_reads = test_recovery_checkpoint_revoke_at = 0;
	UT_ASSERT_EQ(cluster_control_root_relmap_selection_read_locked_v4(
		&serving_table_reference.config, 65536, s), 0);
	memset(&recovered_stage_semantic, 0, sizeof(recovered_stage_semantic));
	recovered_stage_semantic.publication_seq = 12;
	recovered_stage_semantic.system_identifier = TEST_SYSID;
	recovered_stage_semantic.epoch = test_epoch;
	recovered_stage_semantic.formation = test_reserve_formation.startup_formation_generation;
	recovered_stage_semantic.open = serving_open;
	recovered_stage_semantic.members[0] = root->publisher_incarnation[0];
	recovered_stage_semantic.members[3] = root->publisher_incarnation[3];
	recovered_stage_service = 5;
	recovered_stage_reads = recovered_stage_drift = 0;
	recovered_stage_service_reads = recovered_stage_service_drift = 0;
}

bool
cluster_semantic_recovery_open_lock_v1(const ClusterSemanticRecoveryOpenV1 *expected)
{
#ifdef TEST_CONTROL_ROOT_SERVING_TABLE
	if (serving_lmon_connected)
		return serving_lmon_lock(expected);
#endif
	return recovered_stage_semantic.publication_seq
		&& !memcmp(expected, &recovered_stage_semantic, sizeof(*expected));
}

void cluster_semantic_recovery_open_unlock_v1(void)
{
#ifdef TEST_CONTROL_ROOT_SERVING_TABLE
	if (serving_lmon_connected)
		serving_lmon_unlock();
#endif
}

static bool serving_withdrawn_at_sync;

static void
serving_withdraw_at_primary_sync(void)
{
	test_old_primary_sync_hook = NULL;
	serving_withdrawn_at_sync = true;
	recovered_stage_semantic.publication_seq = 0;
}

UT_TEST(test_open_withdrawn_at_old_primary_sync_keeps_recovering)
{
	const struct ClusterRecoveryCheckpointScopeV1 *scope =
		(const struct ClusterRecoveryCheckpointScopeV1 *)&test_recovery_checkpoint_scope_key;
	ControlRootImage root;
	ClusterControlRelmapSelectionV2 *selection = NULL;
	uint8 before[CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES], after[sizeof(before)];
	char path[MAXPGPATH];

	serving_managed_files_fixture(&root, false, true);
	recovered_open_setup(&root, &selection);
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	read_all_or_abort(path, before, sizeof(before));
	serving_withdrawn_at_sync = false;
	test_old_primary_sync_hook = serving_withdraw_at_primary_sync;
	UT_ASSERT_NE(cluster_control_root_publish_recovered_open_locked_v4(scope, selection), 0);
	test_old_primary_sync_hook = NULL;
	read_all_or_abort(path, after, sizeof(after));
	UT_ASSERT(serving_withdrawn_at_sync);
	UT_ASSERT(!memcmp(before, after, sizeof(before)));
	UT_ASSERT_EQ(serving_table_generation, 1);
	cluster_control_root_relmap_selection_destroy_v4(&selection);
}

UT_TEST(test_open_same_slot_recovers_at_new_semantic_sequence_before_backup)
{
	const struct ClusterRecoveryCheckpointScopeV1 *scope =
		(const struct ClusterRecoveryCheckpointScopeV1 *)&test_recovery_checkpoint_scope_key;
	ControlRootImage root;
	ClusterControlRelmapSelectionV2 *selection = NULL;
	char path[MAXPGPATH];
	uint8 before[CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES], after[sizeof(before)];

	serving_managed_files_fixture(&root, false, true);
	recovered_open_setup(&root, &selection);
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_BAK_REL_PATH);
	read_all_or_abort(path, before, sizeof(before));
	test_fail_before_backup_rename = true;
	UT_ASSERT_NE(cluster_control_root_publish_recovered_open_locked_v4(scope, selection), 0);
	test_fail_before_backup_rename = false;
	read_all_or_abort(path, after, sizeof(after));
	UT_ASSERT(!memcmp(before, after, sizeof(before)));
	UT_ASSERT_EQ(serving_table_generation, 1);
	cluster_control_root_relmap_selection_destroy_v4(&selection);
	++test_cf_observation.sequence;
	recovered_stage_semantic.publication_seq += 2;
	UT_ASSERT_EQ(cluster_control_root_relmap_selection_read_locked_v4(
		&serving_table_reference.config, 65536, &selection), 0);
	UT_ASSERT_EQ(cluster_control_root_publish_recovered_open_locked_v4(scope, selection), 0);
	UT_ASSERT_EQ(serving_table_generation, 2);
	cluster_control_root_relmap_selection_destroy_v4(&selection);
}

UT_TEST(test_checkpointer_publishes_first_managed_open_and_resumes_exact_pair)
{
	const struct ClusterRecoveryCheckpointScopeV1 *scope =
		(const struct ClusterRecoveryCheckpointScopeV1 *)&test_recovery_checkpoint_scope_key;

	for (unsigned fault = 0; fault < 7; fault++) {
		ControlRootImage root, selected;
		ClusterControlRelmapSelectionV2 *s = NULL;
		ControlFileData common;
		ClusterControlRootFileToken token;
		char path[MAXPGPATH];
		uint8 old[CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES], backup[sizeof(old)];
		uint64 seq;
		int writes;

		serving_managed_files_fixture(&root, false, fault != 0);
		recovered_open_setup(&root, &s);
		if (ut_current_failed)
			return;
		seq = root.header.file_txn_seq;
		path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
		read_all_or_abort(path, old, sizeof(old));
		test_fail_primary_rename = fault == 1;
		test_fail_after_primary_rename = fault == 2 || fault >= 5;
		test_fail_global_sync = fault == 3;
		if (fault == 4)
			recovered_stage_service = 0;
		if (fault) {
			UT_ASSERT_NE(cluster_control_root_publish_recovered_open_locked_v4(scope, s), 0);
			UT_ASSERT_EQ(serving_table_generation, 1);
			read_all_or_abort(path, backup, sizeof(backup));
			UT_ASSERT_EQ(!memcmp(old, backup, sizeof(old)), fault != 2 && fault < 5);
			test_fail_primary_rename = test_fail_after_primary_rename = test_fail_global_sync = false;
			recovered_stage_service = 5;
			cluster_control_root_relmap_selection_destroy_v4(&s);
			++test_cf_observation.sequence;
			UT_ASSERT_EQ(cluster_control_root_relmap_selection_read_locked_v4(
				&serving_table_reference.config, 65536, &s), 0);
		}
		if (fault >= 5) {
			writes = test_durable_rename_calls;
			if (fault == 5)
				serving_table_reference.root_pair_sha256[0] ^= 1;
			else {
				recovered_stage_semantic.publication_seq += 2;
				serving_registry_generation++;
			}
			UT_ASSERT_NE(cluster_control_root_publish_recovered_open_locked_v4(scope, s), 0);
			UT_ASSERT_EQ(serving_table_generation, 1);
			UT_ASSERT_EQ(test_durable_rename_calls, writes);
			if (fault == 5)
				serving_table_reference.root_pair_sha256[0] ^= 1;
			else
				/* Only the original slot can finish under the renewed cut. */
				serving_registry_generation--;
		}
		UT_ASSERT_EQ(cluster_control_root_publish_recovered_open_locked_v4(scope, s), 0);
		cluster_control_root_relmap_selection_destroy_v4(&s);
		path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_BAK_REL_PATH);
		read_all_or_abort(path, backup, sizeof(backup));
		UT_ASSERT(!memcmp(backup, old, sizeof(old)));
		UT_ASSERT_EQ(cluster_control_root_read_wal_inputs_locked(v2_storage, TEST_SYSID, &selected,
			&common, &token), 0);
		UT_ASSERT_EQ(token.file_txn_seq, seq + 1);
		UT_ASSERT_EQ(selected.header.v2.database_state, CLUSTER_CONTROL_ROOT_DATABASE_OPEN);
		UT_ASSERT_EQ(selected.header.v2.serving[0], serving_open.admitted_members_lo);
		UT_ASSERT_EQ(serving_table_generation, 2);
		writes = test_durable_rename_calls;
		UT_ASSERT_EQ(cluster_control_root_relmap_selection_read_locked_v4(
			&serving_table_reference.config, 65536, &s), 0);
		UT_ASSERT_EQ(cluster_control_root_publish_recovered_open_locked_v4(scope, s), 0);
		UT_ASSERT_EQ(test_durable_rename_calls, writes);
		UT_ASSERT_EQ(serving_table_generation, 2);
		cluster_control_root_relmap_selection_destroy_v4(&s);
	}
}

#ifdef TEST_CONTROL_ROOT_SERVING_TABLE
/* Build the original two-member inventory and retained pages, then install
 * a previously committed observation as test input. The caller still has to
 * supply the real service cut before the checkpointer may publish OPEN. */
#include "../../backend/cluster/cluster_control_debt_v2.inc"
static void
serving_install_observed_debt(bool committed)
{
	const Size budget = CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2;
	const Size n = CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES;
	uint8 pair[2 * CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES], basis_ref[128];
	ControlDebtWireImageV1 *wire = NULL;
	ClusterRecoveryRegistryDecodedV2 *available = NULL;
	ClusterRecoveryRegistryV3 basis = {0};
	ClusterRecoveryFileReservationV1 reservation = {0};
	ControlDebtWireEntryV1 entry = {0};
	ControlDebtWireBatchV1 batch = {0};
	ControlDebtStoreAttemptV1 attempt = {0};
	const ClusterRecoveryCheckpointSourceV2 *source;
	Size width;
	uint8 *bytes, *b;
	char path[MAXPGPATH], name[96];
	int global, dir, fd;

	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	read_all_or_abort(path, pair + n, n);
	memcpy(pair, pair + n, n);
	path_for(path, sizeof(path), "global");
	global = open(path, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(global >= 0 && cluster_recovery_registry_load_selected_v2(global, pair + 512, budget, &available));
	basis.available = *cluster_recovery_registry_view_v2(available);
	basis.catalog_version = CATALOG_VERSION_NO;
	/* V3 contains an actual reservation in addition to the registered copies. */
	reservation.expected = basis.available.coverage.files[0].identity;
	reservation.expected.kind = CLUSTER_RECOVERY_FILE_CLOG_V2;
	reservation.expected.tablespace_oid = InvalidOid;
	reservation.expected.object_id = 7;
	memset(reservation.batch_uuid, 0x71, sizeof(reservation.batch_uuid));
	reservation.creation_owner = basis.available.coverage.sources[0].source.claim.identity;
	reservation.owner_generation = 1;
	reservation.state = CLUSTER_RECOVERY_FILE_RESERVED_V1;
	basis.reservations = &reservation;
	basis.reservation_count = 1;
	UT_ASSERT(cluster_recovery_registry_size_v3(&basis, budget, &width));
	bytes = malloc(width);
	UT_ASSERT(bytes && cluster_recovery_registry_encode_v3(&basis, bytes, width, batch.basis_ref));
	UT_ASSERT(cluster_recovery_registry_create_v3(global, &basis, budget, basis_ref));
	UT_ASSERT(!memcmp(basis_ref, batch.basis_ref, 128));
	source = &basis.available.coverage.sources[0];
	entry.entry.file = basis.available.coverage.files[0].identity;
	entry.entry.source = source->source;
	entry.entry.top_full_xid = FullTransactionIdFromU64(100);
	entry.entry.object_generation = 2;
	entry.entry.page_count = 1;
	entry.entry.retain_start = source->redo_start;
	entry.entry.retain_end = source->replay_end;
	entry.entry.owner = CLUSTER_RECOVERY_DEBT_OWNER_RELMAP_V2;
	entry.entry.owner_generation = 1;
	entry.pin.occupied = true;
	entry.pin.may_be_staged = true;
	entry.pin.key.identity.system_identifier = basis.available.system_identifier;
	entry.pin.key.identity.database_incarnation = basis.available.database_incarnation;
	entry.pin.key.identity.shared = true;
	entry.pin.key.generation = entry.entry.object_generation;
	entry.pin.key.top_full_xid = U64FromFullTransactionId(entry.entry.top_full_xid);
	entry.pin.key.admitted_incarnation = source->source.claim.identity.origin_owner_incarnation;
	entry.pin.key.boot_incarnation = entry.pin.key.admitted_incarnation;
	entry.pin.wal_end = source->replay_end;
	batch.episode = 1;
	batch.prepare = basis.available.coverage.control_generation + 1;
	batch.entry_count = 1; batch.entries = &entry;
	batch.basis = bytes; batch.basis_bytes = width;
	UT_ASSERT(control_debt_wire_encode_v1(bytes, width, basis_ref, batch.prepare,
		basis.available.coverage.registration_generation, &batch, 1, budget, &wire));
	UT_ASSERT(control_debt_store_create_v1(global, wire, &batch, 1, budget, &attempt, pair + 512));
	if (committed) {
		b = wire->registry + debt_get(wire->registry, 112, 8);
		debt_put(wire->registry, 72, batch.prepare + 1, 8);
		debt_put(b, 12, CLUSTER_RECOVERY_DEBT_COMMITTED_WIRE_V1, 4);
		debt_put(b, 40, batch.prepare + 1, 8);
		debt_put(b, 380, debt_crc(b, 380), 4);
		debt_sha(b, wire->registry_bytes - (b - wire->registry), wire->registry + 200);
		debt_put(wire->registry, 232, debt_crc(wire->registry + 256, wire->registry_bytes - 256), 4);
		debt_put(wire->registry, 236, debt_header_crc(wire->registry, 256, 236), 4);
		debt_root_reference(wire->registry, wire->registry_bytes, pair + 512);
		debt_store_name(pair + 512 + 64, true, name);
		dir = openat(global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY);
		fd = openat(dir, name, O_WRONLY | O_CREAT | O_EXCL, 0600);
		UT_ASSERT(fd >= 0 && debt_store_io(fd, wire->registry, wire->registry_bytes, true));
		UT_ASSERT(!fsync(fd) && !close(fd) && !fsync(dir) && !close(dir));
	}
	put_u64_le(pair + 16, batch.prepare + (committed ? 1 : 0));
	put_u32_le(pair + 1020, debt_crc(pair, 1020));
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	write_all_or_abort(path, pair, n);
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_BAK_REL_PATH);
	write_all_or_abort(path, pair + n, n);
	memcpy(serving_table_reference.registry_reference, pair + 512, 128);
	debt_sha(pair, 2 * n, serving_table_reference.root_pair_sha256);
	free(bytes);
	cluster_recovery_registry_destroy_v2(&available);
	control_debt_wire_destroy_v1(&wire);
	UT_ASSERT(close(global) == 0);
}

UT_TEST(test_checkpointer_observes_only_terminal_debt_before_service)
{
	for (unsigned committed = 0; committed <= 1; ++committed) {
		ControlRootImage root;
		ClusterControlRelmapSelectionV2 *s = NULL;
		serving_managed_files_fixture(&root, false, false);
		recovered_open_setup(&root, &s);
		cluster_control_root_relmap_selection_destroy_v4(&s);
		serving_install_observed_debt(committed);
		if (ut_current_failed)
			return;
		UT_ASSERT_NE(cluster_control_root_relmap_selection_read_locked_v4(
			&serving_table_reference.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &s), 0);
		UT_ASSERT(!s);
		recovered_stage_service = 0;
		test_cf_mode = test_actual_cf = NoLock;
		test_recovered_open_duty = true;
		cluster_control_root_recovered_open_poll_v4();
		test_recovered_open_duty = false;
		UT_ASSERT_EQ(recovered_stage_service_reads != 0, committed != 0);
		UT_ASSERT_EQ(serving_table_generation, 1);
		UT_ASSERT_EQ(test_actual_cf, NoLock);
	}
}

UT_TEST(test_checkpointer_checks_committed_debt_member_anchors_before_open)
{
	const char *const paths[] = {CLUSTER_CONTROL_ROOT_REL_PATH, CLUSTER_CONTROL_ROOT_BAK_REL_PATH};

	/* Both admitted claims and anchors must be usable before the final
	 * semantic sample. Force that sample to change even on valid storage. */
	for (unsigned fault = 0; fault < 3; fault++) {
		ControlRootImage root;
		ClusterControlRelmapSelectionV2 *s = NULL;
		ClusterControlRelmapReferenceV2 before_table;
		uint8 before[2][CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES], after[sizeof(before[0])];
		char path[MAXPGPATH];
		int writes;

		serving_managed_files_fixture(&root, false, false);
		recovered_open_setup(&root, &s);
		cluster_control_root_relmap_selection_destroy_v4(&s);
		serving_install_observed_debt(true);
		if (ut_current_failed)
			return;
		before_table = serving_table_reference;
		writes = test_durable_rename_calls;
		for (unsigned i = 0; i < lengthof(paths); i++) {
			path_for(path, sizeof(path), paths[i]);
			read_all_or_abort(path, before[i], sizeof(before[i]));
		}
		if (fault) {
			unsigned node = fault == 1 ? 0 : 3;
			char hex[65];

			bootstrap_hex(root.refs[node].anchor_sha256, hex);
			snprintf(path, sizeof(path), "%s/global/anchor_images/thread_%u/generation_"
					 UINT64_FORMAT "/anchor_" UINT64_FORMAT "-%s.bin", test_root,
					 root.records[node].identity.origin_thread_id,
					 root.records[node].identity.origin_owner_incarnation,
					 root.refs[node].anchor_generation, hex);
			UT_ASSERT_EQ(unlink(path), 0);
		}
		recovered_stage_drift = 3;
		test_cf_mode = test_actual_cf = NoLock;
		test_recovered_open_duty = true;
		cluster_control_root_recovered_open_poll_v4();
		test_recovered_open_duty = false;
		UT_ASSERT_EQ(recovered_stage_reads, fault ? 2 : 3);
		UT_ASSERT_EQ(test_actual_cf, NoLock);
		UT_ASSERT_EQ(serving_table_generation, 1);
		UT_ASSERT(!memcmp(&before_table, &serving_table_reference, sizeof(before_table)));
		UT_ASSERT_EQ(test_durable_rename_calls, writes);
		for (unsigned i = 0; i < lengthof(paths); i++) {
			path_for(path, sizeof(path), paths[i]);
			read_all_or_abort(path, after, sizeof(after));
			UT_ASSERT(!memcmp(before[i], after, sizeof(after)));
		}
		if (ut_current_failed)
			return;
	}
}

UT_TEST(test_checkpointer_opens_committed_debt_with_exact_registry_successor)
{
	const Size budget = CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2;
	for (unsigned fault = 0; fault < 5; fault++) {
		ControlRootImage root;
		ClusterControlRelmapSelectionV2 *s = NULL;
		ControlDebtWireImageV1 *old = NULL, *next = NULL;
		uint8 primary[CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES], backup[sizeof(primary)];
		uint8 old_root[sizeof(primary)], ref[128], staged[128], state[4];
		char path[MAXPGPATH], name[96];
		int global, writes;
		uint64 seq;
		ClusterControlRelmapReferenceV2 peer_before;

		serving_managed_files_fixture(&root, false, false);
		recovered_open_setup(&root, &s);
		cluster_control_root_relmap_selection_destroy_v4(&s);
		serving_install_observed_debt(true);
		if (ut_current_failed)
			return;
		path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
		read_all_or_abort(path, old_root, sizeof(old_root));
		peer_before = serving_table_reference;
		debt_sha(old_root, sizeof(old_root), serving_peer_primary_sha256);
		memcpy(ref, old_root + 512, sizeof(ref));
		seq = debt_get(ref, 16, 8);
		path_for(path, sizeof(path), "global");
		global = open(path, O_RDONLY | O_DIRECTORY);
		UT_ASSERT(global >= 0 && control_debt_store_load_state_v1(global, ref, budget, &old, DEBT_READ_COMMITTED_V1));
		if (!old)
			return;
		/* Compute the only acceptable successor from the original physical
		 * registry. Membership, historical batches and page references stay exact. */
		debt_put(old->registry, 72, seq + 1, 8);
		debt_put(old->registry, 236, debt_header_crc(old->registry, 256, 236), 4);
		debt_root_reference(old->registry, old->registry_bytes, staged);
		debt_store_name(staged + 64, true, name);
		snprintf(path, sizeof(path), "%s/global/pgrac_recovery_registry/%s", test_root, name);
		if (fault == 1)
			write_all_or_abort(path, old->registry, old->registry_bytes);
		if (fault == 2)
			write_all_or_abort(path, old->registry, 19);
		writes = test_durable_rename_calls;
		test_cf_mode = test_actual_cf = NoLock;
		test_recovered_open_duty = true;
		test_fail_primary_rename = fault == 3;
		test_fail_after_primary_rename = fault == 4;
		cluster_control_root_recovered_open_poll_v4();
		test_fail_primary_rename = test_fail_after_primary_rename = false;
		if (fault >= 3) {
			UT_ASSERT_EQ(serving_table_generation, 1);
			UT_ASSERT_EQ(test_actual_cf, NoLock);
			cluster_control_root_recovered_open_poll_v4();
		}
		test_recovered_open_duty = false;
		UT_ASSERT_EQ(test_actual_cf, NoLock);
		UT_ASSERT_EQ(serving_table_generation, fault == 2 ? 1 : 2);
		path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
		read_all_or_abort(path, primary, sizeof(primary));
		if (fault == 2) {
			UT_ASSERT(!memcmp(primary, old_root, sizeof(primary)));
			UT_ASSERT_EQ(test_durable_rename_calls, writes);
		} else {
			path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_BAK_REL_PATH);
			read_all_or_abort(path, backup, sizeof(backup));
			UT_ASSERT(!memcmp(backup, old_root, sizeof(backup)));
			UT_ASSERT_EQ(get_u64_le(primary + 16), seq + 1);
			put_u32_le(state, CLUSTER_CONTROL_ROOT_DATABASE_OPEN);
			UT_ASSERT(!memcmp(primary + 196, state, sizeof(state)));
			UT_ASSERT(!memcmp(staged, primary + 512, sizeof(staged)));
			UT_ASSERT(!memcmp(serving_table_reference.registry_reference, staged, sizeof(staged)));
			UT_ASSERT(control_debt_store_load_state_v1(global, primary + 512, budget, &next, DEBT_READ_COMMITTED_V1));
			if (next) {
				UT_ASSERT_EQ(next->registry_bytes, old->registry_bytes);
				UT_ASSERT_EQ(next->page_bytes, old->page_bytes);
				UT_ASSERT(next->registry_bytes == old->registry_bytes &&
						  !memcmp(next->registry, old->registry, old->registry_bytes));
				UT_ASSERT(next->page_bytes == old->page_bytes &&
						  !memcmp(next->pages, old->pages, old->page_bytes));
				control_debt_wire_destroy_v1(&next);
			}
			writes = test_durable_rename_calls;
			test_recovered_open_duty = true;
			cluster_control_root_recovered_open_poll_v4();
			test_recovered_open_duty = false;
			UT_ASSERT_EQ(test_durable_rename_calls, writes);
			UT_ASSERT_EQ(serving_table_generation, 2);
			if (!ut_current_failed) {
				ClusterControlRootFileToken token;
				MyBackendType = B_LMON;
				UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token), 0);
				UT_ASSERT_EQ(token.file_txn_seq, seq + 1);
				cluster_node_id = 3;
				test_self_incarnation = test_membership_incarnation = test_reserve_cut.observer[3];
				/* The peer's local bank still names the independently captured old pair. */
				serving_table_generation = 1;
				serving_table_reference = peer_before;
				serving_table_boot = test_self_incarnation;
				serving_recovery_owner.owner.owner_boot = test_self_incarnation;
				serving_recovery_owner.owner.writer.ref.claim.identity = root.records[3].identity;
				memcpy(serving_recovery_owner.owner.writer.ref.claim.claim_sha256, root.refs[3].claim_sha256, 32);
				serving_recovery_owner.owner.writer.ref.timeline = root.records[3].checkpoint_tli;
				test_checkpoint_prefix_ref = serving_recovery_owner.owner.writer.ref;
				if (fault == 0) {
					test_fail_global_sync = true;
					UT_ASSERT_NE(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token), 0);
					test_fail_global_sync = false;
					UT_ASSERT_EQ(serving_table_generation, 1);
					serving_peer_primary_sha256[0] ^= 1;
					UT_ASSERT_NE(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token), 0);
					serving_peer_primary_sha256[0] ^= 1;
					UT_ASSERT_EQ(serving_table_generation, 1);
					UT_ASSERT_EQ(test_durable_rename_calls, writes);
				}
				UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token), 0);
				UT_ASSERT_EQ(token.file_txn_seq, seq + 1);
				UT_ASSERT_EQ(serving_table_generation, 2);
				UT_ASSERT_EQ(test_actual_cf, NoLock);
				UT_ASSERT_EQ(test_durable_rename_calls, writes);
				cluster_node_id = 0;
			}
		}
		UT_ASSERT(close(global) == 0);
		control_debt_wire_destroy_v1(&old);
		if (ut_current_failed)
			return;
	}
}

UT_TEST(test_checkpointer_idle_duty_uses_ordinary_cf_and_releases_it_before_return)
{
	ControlRootImage root;
	ClusterControlRelmapSelectionV2 *s = NULL;
	ClusterControlRootFileToken token;

	serving_managed_files_fixture(&root, false, true);
	recovered_open_setup(&root, &s);
	if (ut_current_failed)
		return;
	cluster_control_root_relmap_selection_destroy_v4(&s);
	test_cf_mode = test_actual_cf = NoLock;
	test_recovered_open_duty = true;
	cluster_control_root_recovered_open_poll_v4();
	test_recovered_open_duty = false;
	UT_ASSERT_EQ(test_actual_cf, NoLock);
	UT_ASSERT_EQ(serving_table_generation, 2);
	MyBackendType = B_LMON;
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token), 0);
	UT_ASSERT_EQ(token.file_txn_seq, root.header.file_txn_seq + 1);
}
#endif

UT_TEST(test_recovered_open_stage_requires_the_complete_before_cut)
{
	const struct ClusterRecoveryCheckpointScopeV1 *scope =
		(const struct ClusterRecoveryCheckpointScopeV1 *)&test_recovery_checkpoint_scope_key;

	for (unsigned fault = 0; fault < 11; fault++) {
		ControlRootImage root;
		ClusterControlRelmapSelectionV2 *s = NULL;
		char path[MAXPGPATH], successor[MAXPGPATH];
		struct stat first, repeated;
		uint8 before[CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES], after[sizeof(before)];
		int renames;

		serving_managed_fixture(&root, false);
		if (ut_current_failed)
			return;
		recovered_open_setup(&root, &s);
		if (ut_current_failed)
			return;
		snprintf(successor, sizeof(successor), "%s/global/pgrac_recovery_registry/"
				 "%016llx-0000000000000010-0000000000000012.v2", test_root,
				 (unsigned long long)serving_registry_generation);
		UT_ASSERT(stat(successor, &first) < 0 && errno == ENOENT);
		switch (fault) {
			case 1: recovered_stage_service = 0; break;
			case 2: recovered_stage_semantic.publication_seq = 0; break;
			case 3: recovered_stage_semantic.members[3]++; break;
			case 4: recovered_stage_drift = 2; break;
			case 5: test_cf_mode = test_actual_cf = ShareLock; break;
			case 6: test_cf_observation.sequence++; break;
			case 8: recovered_stage_drift = 4; break;
			case 9: recovered_stage_service_drift = 3; break;
			case 10: test_recovery_checkpoint_writer.ref.claim.claim_sha256[0] ^= 1; break;
			case 7: {
				char hex[65];
				bootstrap_hex(root.refs[3].anchor_sha256, hex);
				snprintf(path, sizeof(path), "%s/global/anchor_images/thread_4/generation_"
						 UINT64_FORMAT "/anchor_" UINT64_FORMAT "-%s.bin", test_root,
						 root.records[3].identity.origin_owner_incarnation,
						 root.refs[3].anchor_generation, hex);
				UT_ASSERT_EQ(unlink(path), 0);
				break;
			}
		}
		path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
		read_all_or_abort(path, before, sizeof(before));
		renames = test_durable_rename_calls;
		UT_ASSERT_EQ(cluster_control_root_stage_recovered_open_locked_v4(scope, s), fault == 0);
		if (!fault || fault == 8 || fault == 9) {
			UT_ASSERT_EQ(stat(successor, &first), 0);
			UT_ASSERT(first.st_size > 0);
		} else {
			UT_ASSERT(stat(successor, &first) < 0 && errno == ENOENT);
		}
		if (!fault) {
			UT_ASSERT(cluster_control_root_stage_recovered_open_locked_v4(scope, s));
			UT_ASSERT_EQ(stat(successor, &repeated), 0);
			UT_ASSERT_EQ(first.st_ino, repeated.st_ino);
		}
		read_all_or_abort(path, after, sizeof(after));
		UT_ASSERT(!memcmp(before, after, sizeof(before)));
		UT_ASSERT_EQ(renames, test_durable_rename_calls);
		cluster_control_root_relmap_selection_destroy_v4(&s);
	}
}

UT_TEST(test_serving_staged_registry_leaves_recovering_root_selected)
{
	ControlRootImage root, observed;
	ControlFileData common;
	ClusterControlRootFileToken before, same, out;
	ClusterRecoveryRegistryDecodedV2 *decoded = NULL;
	uint8 staged[128];
	char path[MAXPGPATH];
	int dir;
	int renames;

	serving_managed_fixture(&root, false);
	if (ut_current_failed)
		return;
	test_cf_mode = test_actual_cf = ExclusiveLock;
	UT_ASSERT_EQ(cluster_control_root_read_wal_inputs_locked(v2_storage, TEST_SYSID, &observed,
															&common, &before), 0);
	UT_ASSERT_EQ(observed.header.v2.database_state, CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING);
	snprintf(path, sizeof(path), "%s/global", test_root);
	dir = open(path, O_RDONLY | O_NOFOLLOW | O_DIRECTORY);
	UT_ASSERT(dir >= 0);
	renames = test_durable_rename_calls;
	UT_ASSERT(cluster_recovery_registry_stage_open_v4(dir, serving_table_reference.registry_reference,
													  before.file_txn_seq, common.catalog_version_no,
													  65536, staged));
	UT_ASSERT(cluster_recovery_registry_load_selected_v2(dir, staged, 65536, &decoded));
	if (decoded)
		UT_ASSERT_EQ(cluster_recovery_registry_view_v2(decoded)->coverage.control_generation,
					 before.file_txn_seq + 1);
	cluster_recovery_registry_destroy_v2(&decoded);
	UT_ASSERT_EQ(close(dir), 0);
	UT_ASSERT_EQ(cluster_control_root_read_wal_inputs_locked(v2_storage, TEST_SYSID, &observed,
															&common, &same), 0);
	UT_ASSERT(memcmp(&before, &same, sizeof(before)) == 0);
	test_cf_mode = test_actual_cf = NoLock;
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out),
				 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	UT_ASSERT_EQ(out.file_txn_seq, 0);
	UT_ASSERT_EQ(test_durable_rename_calls, renames);
	UT_ASSERT_EQ(test_actual_cf, NoLock);
}

static void
serving_check_landed_open(uint64 sequence, bool refuse)
{
	ClusterControlRelmapFormatV2 format = {0};
	ClusterControlRelmapSelectionV2 *selection = NULL;
	ClusterControlRootFileToken token;
	int writes;

	UT_ASSERT_EQ(cluster_control_root_relmap_format_locked_v2(65536, &format), 0);
	UT_ASSERT_EQ(cluster_control_root_relmap_selection_read_locked_v4(&format.config, 65536, &selection), 0);
	UT_ASSERT(cluster_control_root_relmap_selection_reference_v4(selection, &serving_table_reference));
	cluster_control_root_relmap_selection_destroy_v4(&selection);
	serving_table_generation++;
	test_cf_mode = test_actual_cf = NoLock;
	writes = test_durable_rename_calls;
	if (refuse) {
		UT_ASSERT_NE(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token), 0);
		UT_ASSERT(v2_zero(&token, sizeof(token)));
	} else {
		UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token), 0);
		UT_ASSERT_EQ(token.file_txn_seq, sequence);
	}
	UT_ASSERT_EQ(test_durable_rename_calls, writes);
}

/* Exercise the landed primary with the actual predecessor still in backup.
 * The ordinary encoder deliberately permits other valid control updates. */
static void
serving_managed_first_open(bool change_scn, bool change_registration)
{
	ControlRootImage root;
	ClusterRecoveryRegistryDecodedV2 *registry = NULL;
	uint8 reference[128], image[CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES];
	char path[MAXPGPATH];
	int directory;

	serving_managed_fixture(&root, false);
	if (ut_current_failed)
		return;
	test_cf_mode = test_actual_cf = ExclusiveLock;
	path_for(path, sizeof(path), "global");
	directory = open(path, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(directory >= 0);
	UT_ASSERT(cluster_recovery_registry_stage_open_v4(directory,
				serving_table_reference.registry_reference, root.header.file_txn_seq,
				CATALOG_VERSION_NO, 65536, reference));
	UT_ASSERT(cluster_recovery_registry_load_selected_v2(directory, reference, 65536, &registry));
	if (change_registration) {
		ClusterRecoveryRegistryV2 other = *cluster_recovery_registry_view_v2(registry);
		other.coverage.registration_generation++;
		UT_ASSERT(cluster_recovery_registry_create_v2(directory, &other, 65536, reference));
		cluster_recovery_registry_destroy_v2(&registry);
		UT_ASSERT(cluster_recovery_registry_load_selected_v2(directory, reference, 65536, &registry));
	}
	root.header.file_txn_seq++;
	root.header.v2.database_state = CLUSTER_CONTROL_ROOT_DATABASE_OPEN;
	root.header.v2.formation_seq = test_reserve_formation.startup_formation_generation;
	root.header.v2.serving[0] = serving_open.admitted_members_lo;
	if (change_scn)
		root.header.v2.global_scn_high_water++;
	UT_ASSERT(cluster_control_root_registry_encode_v4(&root, cluster_recovery_registry_view_v2(registry),
				reference, image, sizeof(image)));
	cluster_recovery_registry_destroy_v2(&registry);
	UT_ASSERT_EQ(close(directory), 0);
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	write_all_or_abort(path, image, sizeof(image));
	serving_check_landed_open(root.header.file_txn_seq, change_scn || change_registration);
}
UT_TEST(test_serving_exact_first_managed_open) { serving_managed_first_open(false, false); }
UT_TEST(test_serving_first_open_rejects_unrelated_root_update) { serving_managed_first_open(true, false); }
UT_TEST(test_serving_first_open_rejects_unrelated_inventory) { serving_managed_first_open(false, true); }

/* Make two independently valid V3 registries with identical generation
 * advances and test whether the original reservation batch survived. */
static void
serving_open_with_reservation(bool replace_batch)
{
	ControlRootImage root;
	ClusterRecoveryRegistryDecodedV2 *decoded = NULL;
	ClusterRecoveryRegistryV3 registry = {0};
	ClusterRecoveryFileReservationV1 row = {0};
	uint8 ref[128], image[CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES];
	char path[MAXPGPATH];
	int directory;

	serving_managed_fixture(&root, false);
	if (ut_current_failed)
		return;
	test_cf_mode = test_actual_cf = ExclusiveLock;
	path_for(path, sizeof(path), "global");
	directory = open(path, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(directory >= 0);
	UT_ASSERT(cluster_recovery_registry_load_selected_v2(directory,
				serving_table_reference.registry_reference, 65536, &decoded));
	registry.available = *cluster_recovery_registry_view_v2(decoded);
	registry.available.coverage.registration_generation += 10000;
	registry.catalog_version = CATALOG_VERSION_NO;
	registry.reservations = &row;
	registry.reservation_count = 1;
	row.expected = registry.available.coverage.files[0].identity;
	row.expected.kind = CLUSTER_RECOVERY_FILE_CLOG_V2;
	row.expected.object_id = 7;
	row.expected.tablespace_oid = 0;
	row.creation_owner = registry.available.coverage.sources[0].source.claim.identity;
	row.owner_generation = 19;
	row.batch_uuid[0] = 4;
	row.state = CLUSTER_RECOVERY_FILE_RESERVED_V1;

	UT_ASSERT(cluster_recovery_registry_create_v3(directory, &registry, 65536, ref));
	UT_ASSERT(cluster_control_root_reservations_encode_v4(&root, &registry, ref, image, sizeof(image)));
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_BAK_REL_PATH);
	write_all_or_abort(path, image, sizeof(image));
	if (replace_batch)
		row.batch_uuid[0]++;
	registry.available.coverage.control_generation++;
	registry.available.coverage.commit_generation++;
	root.header.file_txn_seq++;
	root.header.v2.database_state = CLUSTER_CONTROL_ROOT_DATABASE_OPEN;
	root.header.v2.formation_seq = test_reserve_formation.startup_formation_generation;
	root.header.v2.serving[0] = serving_open.admitted_members_lo;
	UT_ASSERT(cluster_recovery_registry_create_v3(directory, &registry, 65536, ref));
	UT_ASSERT(cluster_control_root_reservations_encode_v4(&root, &registry, ref, image, sizeof(image)));
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	write_all_or_abort(path, image, sizeof(image));
	cluster_recovery_registry_destroy_v2(&decoded);
	UT_ASSERT_EQ(close(directory), 0);
	serving_check_landed_open(root.header.file_txn_seq, replace_batch);
}
UT_TEST(test_serving_first_open_preserves_reserved_batch) { serving_open_with_reservation(false); }
UT_TEST(test_serving_first_open_rejects_replaced_batch) { serving_open_with_reservation(true); }

UT_TEST(test_serving_managed_open_returns_the_physical_token)
{
	ControlRootImage root;
	ClusterControlRootFileToken expected, token;
	uint8 bytes[CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES];
	char path[MAXPGPATH];
	int writes;

	serving_managed_fixture(&root, true);
	if (ut_current_failed)
		return;
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	read_all_or_abort(path, bytes, sizeof(bytes));
	UT_ASSERT(cluster_control_root_registry_file_token_v4(bytes, sizeof(bytes), v2_storage,
														  TEST_SYSID, &expected));
	writes = test_durable_rename_calls;
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token), 0);
	UT_ASSERT_EQ(token.format_version, 4);
	UT_ASSERT(memcmp(&token, &expected, sizeof(token)) == 0);
	UT_ASSERT_EQ(test_durable_rename_calls, writes);
	UT_ASSERT_EQ(test_actual_cf, NoLock);
}

UT_TEST(test_serving_managed_open_requires_both_roots_registry_peer_checkpoint_and_sync)
{
	for (unsigned fault = 0; fault < 9; fault++) {
		ControlRootImage root;
		ClusterControlRootFileToken token;
		uint8 before[CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES], after[sizeof(before)];
		char path[MAXPGPATH];
		Size size = sizeof(before);
		int writes;

		serving_managed_fixture(&root, fault != 4);
		if (ut_current_failed)
			return;
		path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
		read_all_or_abort(path, before, sizeof(before));
		writes = test_durable_rename_calls;
		switch (fault) {
			case 0:
				path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_BAK_REL_PATH);
				UT_ASSERT_EQ(truncate(path, sizeof(before) - 1), 0);
				break;
			case 1:
				snprintf(path, sizeof(path), "%s/global/pgrac_recovery_registry/"
						 "%016llx-0000000000000010-0000000000000011.v2", test_root,
						 (unsigned long long)serving_registry_generation);
				UT_ASSERT_EQ(unlink(path), 0);
				break;
			case 2: {
				char hex[65];
				bootstrap_hex(root.refs[3].anchor_sha256, hex);
				snprintf(path, sizeof(path), "%s/global/anchor_images/thread_4/generation_"
						 UINT64_FORMAT "/anchor_" UINT64_FORMAT "-%s.bin", test_root,
						 root.records[3].identity.origin_owner_incarnation,
						 root.refs[3].anchor_generation, hex);
				UT_ASSERT_EQ(unlink(path), 0);
				break;
			}
			case 3:
				test_fail_global_sync = true;
				break;
			case 4:
				/* The registry still selects RECOVERING. */
				break;
			case 5:
				serving_table_reference.root_pair_sha256[0] ^= 1;
				break;
			case 6:
				serving_table_boot++;
				break;
			case 7:
				test_cf_release_confirmed = false;
				UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor,
																 &token), CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE);
				UT_ASSERT(v2_zero(&token, sizeof(token)));
				serving_table_generation++;
				test_cf_release_confirmed = true;
				break;
			case 8:
				/* Both legacy copies decode, but the installed table is managed. */
				UT_ASSERT_EQ(cluster_control_root_v3_encode(&root), 0);
				v2_write_roots(root.bytes);
				size = sizeof(root.bytes);
				memcpy(before, root.bytes, size);
				break;
		}
		{
			ClusterControlRootResult result =
				cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token);
			UT_ASSERT_NE(result, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
			if (fault == 4)
				UT_ASSERT_EQ(result, CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
		}
		test_fail_global_sync = false;
		UT_ASSERT(v2_zero(&token, sizeof(token)));
		UT_ASSERT_EQ(test_actual_cf, NoLock);
		UT_ASSERT_EQ(test_durable_rename_calls, writes);
		path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
		read_all_or_abort(path, after, size);
		UT_ASSERT(memcmp(before, after, size) == 0);
	}
}

UT_TEST(test_serving_local_advanced_checkpoint_requires_original_recovered_owner)
{
	for (uint32 state = CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED;
		 state <= CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING; state++) {
		uint8 before[66048], after[66048];
		ControlRootImage root, published;
		ClusterControlRootFileToken token;
		char path[MAXPGPATH];
		serving_recovery_fixture(before, &root, state);
		if (ut_current_failed)
			return;
		/* This publisher creates the serving proof consumed by recovered OPEN. */
		test_normal_start_state = CLUSTER_NORMAL_START_EXISTING_OTHER;
		test_normal_start_state_override = true;
		test_recovered_open = false;
		UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token),
					 0);
		test_recovered_open = true;
		test_normal_start_state_override = false;
		path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
		read_all_or_abort(path, after, sizeof(after));
		UT_ASSERT_EQ(cluster_control_root_v3_decode(after, sizeof(after), v2_storage, TEST_SYSID,
													 &published), 0);
		UT_ASSERT_EQ(published.header.v2.database_state, CLUSTER_CONTROL_ROOT_DATABASE_OPEN);
		UT_ASSERT_EQ(published.header.v2.serving[0], 9);
		UT_ASSERT(memcmp(published.bytes + 1024, before + 1024, 66048 - 1024) == 0);
		UT_ASSERT(serving_recovery_reads >= 3);
	}
}

UT_TEST(test_serving_advanced_checkpoint_cannot_borrow_missing_foreign_or_wrong_local_owner)
{
	for (unsigned fault = 0; fault < 13; fault++) {
		uint8 before[66048];
		ControlRootImage root;
		ClusterControlRootFileToken token;
		serving_recovery_fixture(before, &root, CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED);
		if (ut_current_failed)
			return;
		switch (fault) {
		case 0: serving_recovery_observed = false; break;
		case 1: serving_recovery_owner.owner.writer.epoch++; break;
		case 2: serving_recovery_owner.owner.owner_boot++; break;
		case 3: serving_recovery_owner.owner.writer.ref.claim.identity.origin_node_id = 3; break;
		case 4: serving_recovery_owner.owner.writer.ref.claim.identity.origin_thread_id = 4; break;
		case 5: serving_recovery_owner.owner.writer.ref.claim.identity.origin_owner_incarnation++;
			break;
		case 6: serving_recovery_owner.owner.writer.ref.claim.claim_sha256[0]++; break;
		case 7: serving_recovery_owner.owner.writer.ref.claim.database_incarnation++; break;
		case 8: serving_recovery_owner.owner.writer.ref.claim.max_config_generation++; break;
		case 9: serving_recovery_owner.owner.writer.ref.timeline++; break;
		case 10: serving_recovery_owner.owner.writer.startup_first_lsn++; break;
		case 11:
			/* A local witness cannot qualify the other member's latest ROOT. */
			root.records[3].lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_CHECKPOINT_ADVANCE;
			UT_ASSERT_EQ(cluster_control_root_v3_encode(&root), 0);
			v2_write_roots(root.bytes); memcpy(before, root.bytes, 66048); break;
		case 12:
			root.header.v2.database_state = CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING;
			UT_ASSERT_EQ(cluster_control_root_v3_encode(&root), 0);
			v2_write_roots(root.bytes); memcpy(before, root.bytes, 66048);
			serving_recovery_observed = false; break;
		}
		UT_ASSERT(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token)
				  != 0);
		UT_ASSERT(v2_zero(&token, sizeof(token)));
		v2_assert_primary_unchanged(before);
	}
}

UT_TEST(test_serving_recovered_state_requires_owner_observation)
{
	uint8 before[66048];
	ControlRootImage root;
	ClusterControlRootFileToken token;
	serving_recovery_fixture(before, &root, CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED);
	if (ut_current_failed)
		return;
	serving_normal_start_state = CLUSTER_NORMAL_START_EXISTING_OTHER;
	serving_recovery_observed = false;
	UT_ASSERT(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token)
			  != 0);
	UT_ASSERT(v2_zero(&token, sizeof(token)));
	v2_assert_primary_unchanged(before);
	serving_normal_start_state = CLUSTER_NORMAL_START_UNCLASSIFIED;
}

UT_TEST(test_serving_recovered_state_requires_published_writer_match)
{
	uint8 before[66048];
	ControlRootImage root;
	ClusterControlRootFileToken token;
	serving_recovery_fixture(before, &root, CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED);
	if (ut_current_failed)
		return;
	serving_normal_start_state = CLUSTER_NORMAL_START_EXISTING_OTHER;
	test_recovered_writer_epoch = 0;
	UT_ASSERT(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token)
			  != 0);
	UT_ASSERT(v2_zero(&token, sizeof(token)));
	v2_assert_primary_unchanged(before);
	test_recovered_writer_epoch = test_epoch;
	serving_normal_start_state = CLUSTER_NORMAL_START_UNCLASSIFIED;
}

UT_TEST(test_serving_recovered_state_rejects_foreign_owner_system)
{
	uint8 before[66048];
	ControlRootImage root;
	ClusterControlRootFileToken token;
	serving_recovery_fixture(before, &root, CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED);
	if (ut_current_failed)
		return;
	serving_normal_start_state = CLUSTER_NORMAL_START_EXISTING_OTHER;
	test_recovered_checkpoint_owner_system_identifier(root.header.system_identifier ^ UINT64_C(1));
	UT_ASSERT(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token)
			  != 0);
	UT_ASSERT(v2_zero(&token, sizeof(token)));
	v2_assert_primary_unchanged(before);
	serving_normal_start_state = CLUSTER_NORMAL_START_UNCLASSIFIED;
}

UT_TEST(test_serving_recovery_owner_drift_across_root_io_never_publishes_open)
{
	for (unsigned fault = 0; fault < 7; fault++) {
		uint8 before[66048];
		ControlRootImage root;
		ClusterControlRootFileToken token;
		serving_recovery_fixture(before, &root, CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED);
		if (ut_current_failed)
			return;
		serving_recovery_fault = fault;
		serving_recovery_change_at = 3; /* After the first physical ROOT/anchor read. */
		UT_ASSERT(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token)
				  != 0);
		UT_ASSERT(v2_zero(&token, sizeof(token)));
		v2_assert_primary_unchanged(before);
	}
}

UT_TEST(test_serving_requires_coordinator_publish_then_startup_is_active)
{
	uint8 before[66048], after[66048];
	ControlRootImage root, published;
	ClusterControlRootFileToken token, peer;
	ClusterControlRootStopObservation stop;
	char path[MAXPGPATH];
	int writes;
	serving_fixture(before, &root);
	if (ut_current_failed)
		return;
	cluster_node_id = 3;
	test_self_incarnation = test_membership_incarnation = test_reserve_cut.observer[3];
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &peer),
				 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	UT_ASSERT(v2_zero(&peer, sizeof(peer)));
	v2_assert_primary_unchanged(before);
	cluster_node_id = 0;
	test_self_incarnation = test_membership_incarnation = test_reserve_cut.observer[0];
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token),
				 0);
	UT_ASSERT_EQ(test_actual_cf, NoLock);
	UT_ASSERT_EQ(token.file_txn_seq, root.header.file_txn_seq + 1);
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	read_all_or_abort(path, after, sizeof(after));
	UT_ASSERT_EQ(
		cluster_control_root_v3_decode(after, sizeof(after), v2_storage, TEST_SYSID, &published),
		0);
	UT_ASSERT_EQ(published.header.v2.database_state, CLUSTER_CONTROL_ROOT_DATABASE_OPEN);
	UT_ASSERT_EQ(published.header.v2.serving[0], 9);
	UT_ASSERT(memcmp(root.bytes + 512, published.bytes + 512, 65536) == 0);
	UT_ASSERT_EQ(published.header.lineage_kind, root.header.lineage_kind);
	UT_ASSERT(
		memcmp(published.header.migration_round_sha256, root.header.migration_round_sha256, 32)
		== 0);
	writes = test_durable_rename_calls;
	for (unsigned node = 0; node <= 3; node += 3) {
		cluster_node_id = node;
		test_self_incarnation = test_membership_incarnation = test_reserve_cut.observer[node];
		UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &peer),
					 0);
		UT_ASSERT(memcmp(&token, &peer, sizeof(token)) == 0);
		UT_ASSERT_EQ(test_durable_rename_calls, writes);
		UT_ASSERT_EQ(
			cluster_control_root_v3_stop_phase_read(node + 1, test_self_incarnation, &stop), 0);
		UT_ASSERT_EQ(stop.phase, CLUSTER_CONTROL_ROOT_STOP_ACTIVE);
		UT_ASSERT_EQ(stop.members[0].phase, CLUSTER_CONTROL_ROOT_STOP_ACTIVE);
		UT_ASSERT_EQ(stop.members[3].phase, CLUSTER_CONTROL_ROOT_STOP_ACTIVE);
	}
	test_reserve_mode = false;
	cluster_node_id = 0;
}

UT_TEST(test_serving_refuses_changed_or_unqualified_live_cut)
{
	for (unsigned fault = 0; fault < 14; fault++) {
		uint8 before[66048], descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
		ControlRootImage root;
		ClusterControlRootFileToken out;
		ClusterSemanticActivationRecord open;
		serving_fixture(before, &root);
		if (ut_current_failed)
			return;
		open = serving_open;
		memcpy(descriptor, serving_descriptor, sizeof(descriptor));
		switch (fault) {
		case 0:
			serving_match = CLUSTER_NORMAL_STOP_PENDING;
			break;
		case 1:
			serving_match = CLUSTER_NORMAL_STOP_INVALID;
			break;
		case 2:
			open.record_generation++;
			break;
		case 3:
			descriptor[100] ^= 1;
			break;
		case 4:
			test_reserve_formation.startup_formation_generation = 0;
			break;
		case 5:
			test_reserve_formation.self_join_admitted = 0;
			break;
		case 6:
			test_reserve_formation.local_epoch++;
			break;
		case 7:
			test_reserve_formation.pending_join_bitmap[0] = 2;
			break;
		case 8:
			test_reserve_formation.excluded_bitmap[0] = 8;
			break;
		case 9:
			test_reserve_formation.membership.last_admitted_incarnation[3]++;
			break;
		case 10:
			test_reserve_formation.membership.membership_state[1] = CLUSTER_MEMBER_MEMBER;
			break;
		case 11:
			test_reserve_quorum = false;
			break;
		case 12:
			test_fence = false;
			break;
		case 13:
			MyBackendType = B_STARTUP;
			break;
		}
		memset(&out, 0xff, sizeof(out));
		UT_ASSERT(cluster_control_root_v3_serving_poll(&open, descriptor, &out) != 0);
		UT_ASSERT(v2_zero(&out, sizeof(out)));
		UT_ASSERT_EQ(test_actual_cf, NoLock);
		v2_assert_primary_unchanged(before);
	}
	test_reserve_mode = false;
}

UT_TEST(test_serving_missing_inputs_never_publish)
{
	for (unsigned fault = 0; fault < 4; fault++) {
		uint8 before[66048];
		ControlRootImage root;
		ClusterControlRootFileToken out;
		char path[MAXPGPATH], moved[MAXPGPATH], hex[65];
		serving_fixture_installed(before, &root, fault != 3);
		if (ut_current_failed)
			return;
		if (fault == 0)
			v2_claim_path(&root.records[3].identity, path);
		if (fault == 1) {
			for (unsigned i = 0; i < 32; i++)
				snprintf(hex + i * 2, 3, "%02x", root.refs[3].anchor_sha256[i]);
			snprintf(path, sizeof(path),
					 "%s/global/anchor_images/thread_4/generation_" UINT64_FORMAT
					 "/anchor_" UINT64_FORMAT "-%s.bin",
					 test_root, root.records[3].identity.origin_owner_incarnation,
					 root.refs[3].anchor_generation, hex);
		}
		if (fault == 2) {
			for (unsigned i = 0; i < 32; i++)
				snprintf(hex + i * 2, 3, "%02x", root.header.v2.config_sha256[i]);
			snprintf(path, sizeof(path), "%s/global/config_images/1-%s.conf", test_root, hex);
		}
		if (fault < 3) {
			snprintf(moved, sizeof(moved), "%s.serving-test", path);
			UT_ASSERT_EQ(rename(path, moved), 0);
		}
		UT_ASSERT(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out)
				  != 0);
		UT_ASSERT(v2_zero(&out, sizeof(out)));
		UT_ASSERT_EQ(test_actual_cf, NoLock);
		v2_assert_primary_unchanged(before);
		if (fault < 3)
			UT_ASSERT_EQ(rename(moved, path), 0);
	}
	test_reserve_mode = false;
}

UT_TEST(test_serving_pending_peer_installs_before_same_cut_publication)
{
	uint8 before[66048], after[66048];
	ControlRootImage root;
	ClusterControlRootFileToken out;
	ClusterWalStartupImage pending;
	ClusterWalSourceRef writer;
	char path[MAXPGPATH];

	serving_fixture_installed(before, &root, false);
	if (ut_current_failed)
		return;
	UT_ASSERT(root.startup[3].generation != 0);
	UT_ASSERT(root.records[3].identity.origin_owner_incarnation
			  != test_reserve_cut.observer[3]);
	memset(&out, 0xff, sizeof(out));
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out),
				 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	UT_ASSERT(v2_zero(&out, sizeof(out)));
	UT_ASSERT_EQ(test_actual_cf, NoLock);
	v2_assert_primary_unchanged(before);

	/* Consume the actual pending checkpoint through its original INSTALL
	 * owner. Do not fabricate an installed ROOT to complete the test. */
	(void)v3_driver_restart(&root, 3);
	MyBackendType = B_STARTUP;
	test_cf_mode = test_actual_cf = ShareLock;
	UT_ASSERT_EQ(cluster_wal_startup_read_locked(&root, 3, &pending), 0);
	test_cf_mode = test_actual_cf = NoLock;
	UT_ASSERT_EQ(pending.phase, CLUSTER_WAL_STARTUP_DURABLE);
	UT_ASSERT_EQ(cluster_control_root_v3_startup_install_writer(&pending, &writer), 0);
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	read_all_or_abort(path, after, sizeof(after));
	UT_ASSERT_EQ(cluster_control_root_v3_decode(after, sizeof(after), v2_storage, TEST_SYSID,
											  &root), 0);
	UT_ASSERT_EQ(root.startup[3].generation, 0);
	UT_ASSERT_EQ(root.records[3].identity.origin_owner_incarnation,
				 test_reserve_cut.observer[3]);
	cluster_node_id = 0;
	test_self_incarnation = test_membership_incarnation = test_reserve_cut.observer[0];
	MyBackendType = B_LMON;
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out), 0);
	UT_ASSERT(!v2_zero(&out, sizeof(out)));
	UT_ASSERT_EQ(test_actual_cf, NoLock);

	/* A current formation with a different boot and no pending INSTALL is
	 * a contradiction, not another lawful installation wait. */
	test_reserve_cut.observer[3]++;
	test_reserve_formation.membership.last_admitted_incarnation[3]++;
	read_all_or_abort(path, before, sizeof(before));
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out),
				 CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH);
	UT_ASSERT(v2_zero(&out, sizeof(out)));
	UT_ASSERT_EQ(test_actual_cf, NoLock);
	v2_assert_primary_unchanged(before);
	test_reserve_mode = false;
}

UT_TEST(test_serving_waits_for_own_release_and_revalidates_cut)
{
	for (unsigned fault = 0; fault < 4; fault++) {
		uint8 before[66048];
		ControlRootImage root;
		ClusterControlRootFileToken out;
		int writes;
		serving_fixture(before, &root);
		if (ut_current_failed)
			return;
		test_cf_release_confirmed = false;
		UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out),
					 CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE);
		UT_ASSERT(v2_zero(&out, sizeof(out)));
		UT_ASSERT_EQ(test_actual_cf, ExclusiveLock);
		writes = test_durable_rename_calls;
		UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out),
					 CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE);
		UT_ASSERT(v2_zero(&out, sizeof(out)));
		if (fault == 1)
			serving_open.record_generation++;
		if (fault == 2)
			test_reserve_formation.startup_formation_generation++;
		if (fault == 3)
			test_control_generation++;
		test_cf_release_confirmed = true;
		if (fault == 0) {
			UT_ASSERT_EQ(
				cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out), 0);
			UT_ASSERT_EQ(out.file_txn_seq, root.header.file_txn_seq + 1);
		} else {
			UT_ASSERT(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out)
					  != 0);
			UT_ASSERT(v2_zero(&out, sizeof(out)));
		}
		UT_ASSERT_EQ(test_actual_cf, NoLock);
		UT_ASSERT_EQ(test_durable_rename_calls, writes);
	}
	test_reserve_mode = false;
}

static void
serving_corrupt_postread(void)
{
	char path[MAXPGPATH];
	uint8 byte = 0xff;
	int fd;
	test_checkpoint_published_hook = NULL;
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(pwrite(fd, &byte, 1, 512), 1);
	UT_ASSERT_EQ(fsync(fd), 0);
	UT_ASSERT_EQ(close(fd), 0);
}

UT_TEST(test_serving_io_failure_and_visible_rename_are_not_durability)
{
	for (unsigned fault = 0; fault < 4; fault++) {
		uint8 before[66048];
		ControlRootImage root;
		ClusterControlRootFileToken out;
		serving_fixture(before, &root);
		if (ut_current_failed)
			return;
		if (fault == 0)
			test_fail_primary_rename = true;
		if (fault == 1)
			test_fail_after_primary_rename = true;
		if (fault == 2)
			test_fail_global_sync = true;
		if (fault == 3)
			test_checkpoint_published_hook = serving_corrupt_postread;
		UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out),
					 CLUSTER_CONTROL_ROOT_IO_ERROR);
		UT_ASSERT(v2_zero(&out, sizeof(out)));
		UT_ASSERT_EQ(test_actual_cf, NoLock);
		if (fault == 0 || fault == 2)
			v2_assert_primary_unchanged(before);
		test_fail_primary_rename = test_fail_after_primary_rename = test_fail_global_sync = false;
		if (fault == 3) {
			/* No valid primary remains: retry must not choose .bak as OPEN. */
			UT_ASSERT(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out)
					  != 0);
			UT_ASSERT(v2_zero(&out, sizeof(out)));
			continue;
		}
		if (fault == 1) {
			/* Primary rename is visible, but neither coordinator nor peer may
			 * turn it into an ACK while its directory still cannot be synced. */
			test_fail_global_sync = true;
			for (unsigned node = 0; node <= 3; node += 3) {
				cluster_node_id = node;
				test_self_incarnation = test_membership_incarnation
					= test_reserve_cut.observer[node];
				UT_ASSERT_EQ(
					cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out),
					CLUSTER_CONTROL_ROOT_IO_ERROR);
				UT_ASSERT(v2_zero(&out, sizeof(out)));
			}
			test_fail_global_sync = false;
		}
		cluster_node_id = 0;
		test_self_incarnation = test_membership_incarnation = test_reserve_cut.observer[0];
		UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out),
					 0);
		UT_ASSERT_EQ(out.file_txn_seq, root.header.file_txn_seq + 1);
	}
	test_reserve_mode = false;
}

static void
serving_change_during_io(void)
{
	if (serving_match_calls == 2)
		test_reserve_formation.startup_formation_generation++;
}

UT_TEST(test_serving_fresh_cut_and_original_owner_error_cleanup)
{
	for (unsigned fault = 0; fault < 4; fault++) {
		uint8 before[66048];
		ControlRootImage root;
		ClusterControlRootFileToken out;
		bool caught = false;
		static const char different_duty;
		serving_fixture(before, &root);
		if (ut_current_failed)
			return;
		if (fault == 0)
			serving_match_hook = serving_change_during_io;
		if (fault == 1)
			test_checkpoint_x_hook = v2_checkpoint_throw_on_x;
		if (fault == 2) {
			UT_ASSERT(cluster_cf_lock_poll_owned(ExclusiveLock, &different_duty));
		}
		if (fault == 3)
			test_config_release_throw = true;
		PG_TRY();
		{
			UT_ASSERT(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out)
					  != 0);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught == (fault == 1 || fault == 3));
		UT_ASSERT(v2_zero(&out, sizeof(out)));
		if (fault == 2) {
			cluster_control_root_v3_serving_cancel();
			UT_ASSERT(cluster_cf_held_by(ExclusiveLock, &different_duty));
			UT_ASSERT_EQ(cluster_cf_unlock_owned(ExclusiveLock, &different_duty),
						 CLUSTER_CF_RELEASE_CONFIRMED);
		}
		UT_ASSERT_EQ(test_actual_cf, NoLock);
		if (fault != 3)
			v2_assert_primary_unchanged(before);
		else {
			/* Publication survived, but ERROR returned no ACK. The original
			 * owner was retired and an exact later observation can finish. */
			UT_ASSERT_EQ(
				cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &out), 0);
			UT_ASSERT_EQ(out.file_txn_seq, root.header.file_txn_seq + 1);
		}
		serving_match_hook = NULL;
		test_checkpoint_x_hook = NULL;
	}
	test_reserve_mode = false;
}

static void
serving_shutdown_owner(const ControlRootImage *root, unsigned node)
{
	const ClusterControlRootSnapshot *record = &root->records[node];
	cluster_node_id = node;
	test_own_thread = node + 1;
	test_self_incarnation = test_membership_incarnation = record->identity.origin_owner_incarnation;
	MyBackendType = B_CHECKPOINTER;
	MyAuxProcType = CheckpointerProcess;
	ShutdownRequestPending = true;
	test_checkpoint_prefix_ref.claim.identity = record->identity;
	test_checkpoint_prefix_ref.claim.database_incarnation = root->header.v2.database_incarnation;
	test_checkpoint_prefix_ref.claim.max_config_generation = root->header.v2.config_generation;
	memcpy(test_checkpoint_prefix_ref.claim.claim_sha256, root->refs[node].claim_sha256, 32);
	test_checkpoint_prefix_ref.timeline = record->checkpoint_tli;
	snprintf(test_checkpoint_prefix_path, sizeof(test_checkpoint_prefix_path),
			 "%s/thread_%u/generation_" UINT64_FORMAT "/durable_prefix/current",
			 cluster_wal_threads_dir, node + 1, record->identity.origin_owner_incarnation);
	test_flush_tli = record->checkpoint_tli;
	test_flush = test_insert = record->validated_tail_lsn_exclusive;
	test_checkpoint_end = test_flush;
	test_checkpoint_crc = record->checkpoint_record_crc32c;
	test_checkpoint_prefix = (WalTestRecord){ 11, test_flush, record->tail_last_record_lsn,
											  record->tail_last_record_crc32c };
	v2_checkpoint_prefix_write();
}

/* Append a real shutdown record after the real startup record without
 * truncating its full-sized segment or replacing the earlier WAL bytes. */
static void
serving_append_shutdown(const ControlRootImage *root, unsigned node, ControlFileData *candidate)
{
	const ClusterControlRootSnapshot *prior = &root->records[node];
	uint8 bytes[SizeOfXLogRecord + 2 + sizeof(CheckPoint)] = { 0 };
	XLogRecord record = { 0 };
	char path[MAXPGPATH];
	int fd;
	candidate->state = DB_SHUTDOWNED;
	candidate->checkPoint = prior->validated_tail_lsn_exclusive;
	candidate->checkPointCopy.redo = candidate->checkPoint;
	candidate->checkPointCopy.time++;
	candidate->time++;
	INIT_CRC32C(candidate->crc);
	COMP_CRC32C(candidate->crc, candidate, offsetof(ControlFileData, crc));
	FIN_CRC32C(candidate->crc);
	record.xl_tot_len = sizeof(bytes);
	record.xl_prev = prior->tail_last_record_lsn;
	record.xl_rmid = RM_XLOG_ID;
	record.xl_info = XLOG_CHECKPOINT_SHUTDOWN;
	bytes[SizeOfXLogRecord] = XLR_BLOCK_ID_DATA_SHORT;
	bytes[SizeOfXLogRecord + 1] = sizeof(CheckPoint);
	memcpy(bytes + SizeOfXLogRecord + 2, &candidate->checkPointCopy, sizeof(CheckPoint));
	INIT_CRC32C(record.xl_crc);
	COMP_CRC32C(record.xl_crc, bytes + SizeOfXLogRecord, sizeof(bytes) - SizeOfXLogRecord);
	COMP_CRC32C(record.xl_crc, &record, offsetof(XLogRecord, xl_crc));
	FIN_CRC32C(record.xl_crc);
	memcpy(bytes, &record, SizeOfXLogRecord);
	UT_ASSERT(candidate->checkPoint % XLOG_BLCKSZ + sizeof(bytes) < XLOG_BLCKSZ);
	v2_checkpoint_wal_path(&prior->identity, candidate->checkPoint, prior->checkpoint_tli, path);
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(pwrite(fd, bytes, sizeof(bytes), candidate->checkPoint % wal_segment_size),
				 sizeof(bytes));
	UT_ASSERT_EQ(fsync(fd), 0);
	UT_ASSERT_EQ(close(fd), 0);
	test_checkpoint_end = test_flush = test_insert
		= MAXALIGN(candidate->checkPoint + sizeof(bytes));
	test_checkpoint_crc = record.xl_crc;
	test_checkpoint_prefix
		= (WalTestRecord){ 12, test_flush, candidate->checkPoint, record.xl_crc };
	v2_checkpoint_prefix_write();
}

static void
serving_append_live_record(const ControlRootImage *root, unsigned node)
{
	const ClusterControlRootSnapshot *prior = &root->records[node];
	XLogRecord record = { 0 };
	char path[MAXPGPATH];
	int fd;

	record.xl_tot_len = SizeOfXLogRecord;
	record.xl_prev = prior->tail_last_record_lsn;
	record.xl_rmid = RM_XLOG_ID;
	record.xl_info = XLOG_NOOP;
	INIT_CRC32C(record.xl_crc);
	COMP_CRC32C(record.xl_crc, &record, offsetof(XLogRecord, xl_crc));
	FIN_CRC32C(record.xl_crc);
	UT_ASSERT(prior->validated_tail_lsn_exclusive % XLOG_BLCKSZ + sizeof(record) < XLOG_BLCKSZ);
	v2_checkpoint_wal_path(&prior->identity, prior->validated_tail_lsn_exclusive,
						   prior->checkpoint_tli, path);
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(
		pwrite(fd, &record, sizeof(record), prior->validated_tail_lsn_exclusive % wal_segment_size),
		sizeof(record));
	UT_ASSERT_EQ(fsync(fd), 0);
	UT_ASSERT_EQ(close(fd), 0);
}

UT_TEST(test_serving_startup_checkpoint_remains_active_after_live_wal)
{
	uint8 before[66048], original, corrupt;
	ControlRootImage root;
	ClusterControlRootFileToken token;
	ClusterControlRootStopObservation stop;
	char path[MAXPGPATH];
	int fd;

	serving_fixture(before, &root);
	if (ut_current_failed)
		return;
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token),
				 0);
	/* An actual full-sized live stream has grown since the installed startup
	 * checkpoint. A peer's stop observation must still classify it ACTIVE. */
	serving_append_live_record(&root, 0);
	if (ut_current_failed)
		return;
	for (unsigned node = 0; node <= 3; node += 3) {
		cluster_node_id = node;
		test_self_incarnation = test_membership_incarnation = test_reserve_cut.observer[node];
		UT_ASSERT_EQ(
			cluster_control_root_v3_stop_phase_read(node + 1, test_self_incarnation, &stop), 0);
		UT_ASSERT_EQ(stop.phase, CLUSTER_CONTROL_ROOT_STOP_ACTIVE);
		UT_ASSERT_EQ(stop.members[0].phase, CLUSTER_CONTROL_ROOT_STOP_ACTIVE);
		UT_ASSERT_EQ(stop.members[3].phase, CLUSTER_CONTROL_ROOT_STOP_ACTIVE);
	}
	/* Prefix qualification must still decode the selected checkpoint and CRC. */
	v2_checkpoint_wal_path(&root.records[0].identity, root.records[0].tail_last_record_lsn,
						   root.records[0].checkpoint_tli, path);
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(pread(fd, &original, 1, root.records[0].tail_last_record_lsn % wal_segment_size),
				 1);
	corrupt = original ^ 1;
	UT_ASSERT_EQ(pwrite(fd, &corrupt, 1, root.records[0].tail_last_record_lsn % wal_segment_size),
				 1);
	UT_ASSERT_EQ(fsync(fd), 0);
	memset(&stop, 0x71, sizeof(stop));
	UT_ASSERT(cluster_control_root_v3_stop_phase_read(4, test_self_incarnation, &stop) != 0);
	UT_ASSERT(v2_zero(&stop, sizeof(stop)));
	UT_ASSERT_EQ(pwrite(fd, &original, 1, root.records[0].tail_last_record_lsn % wal_segment_size),
				 1);
	UT_ASSERT_EQ(fsync(fd), 0);
	UT_ASSERT_EQ(close(fd), 0);
	test_reserve_mode = false;
	cluster_node_id = 0;
}

UT_TEST(test_serving_shutdown_checkpoint_still_requires_terminal_wal)
{
	uint8 before[66048];
	ControlRootImage root, observed;
	ClusterControlRootFileToken token;
	ClusterControlRootSnapshot snapshot;
	ClusterControlRootStopObservation stop;
	ControlFileData candidate, view;

	serving_fixture(before, &root);
	if (ut_current_failed)
		return;
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token),
				 0);
	serving_shutdown_owner(&root, 0);
	test_cf_mode = test_actual_cf = ShareLock;
	UT_ASSERT_EQ(cluster_control_root_v3_read_thread_locked(&root.records[0].identity, &observed,
															&candidate, &token),
				 0);
	test_cf_mode = test_actual_cf = NoLock;
	serving_append_shutdown(&root, 0, &candidate);
	UT_ASSERT_EQ(
		cluster_control_root_v3_shutdown_checkpoint_publish(
			&root.records[0].identity, &candidate, test_checkpoint_end, &snapshot, &token, &view),
		0);
	UT_ASSERT_EQ(cluster_control_root_v3_stop_phase_read(1, test_self_incarnation, &stop), 0);
	UT_ASSERT_EQ(stop.phase, CLUSTER_CONTROL_ROOT_STOP_CHECKPOINT);
	root.records[0] = snapshot;
	serving_append_live_record(&root, 0);
	if (ut_current_failed)
		return;
	memset(&stop, 0x71, sizeof(stop));
	UT_ASSERT(cluster_control_root_v3_stop_phase_read(1, test_self_incarnation, &stop) != 0);
	UT_ASSERT(v2_zero(&stop, sizeof(stop)));
	test_reserve_mode = false;
}

UT_TEST(test_serving_startup_anchor_cannot_close_the_new_writer)
{
	uint8 before[66048];
	ControlRootImage root;
	ClusterControlRootFileToken token;
	ClusterControlRootSnapshot snapshot;
	ClusterPhase1FullStopPlan plan = { 0 };
	bool complete = true;
	char path[MAXPGPATH];
	serving_fixture(before, &root);
	if (ut_current_failed)
		return;
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token),
				 0);
	serving_shutdown_owner(&root, 0);
	plan.valid = plan.pre2_root_observed = test_close_owned = true;
	plan.epoch = test_epoch;
	plan.member_incarnations[0] = test_reserve_cut.observer[0];
	plan.member_incarnations[3] = test_reserve_cut.observer[3];
	plan.own_wal_started_at = root.records[0].identity.thread_claim_created_at;
	path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
	read_all_or_abort(path, before, sizeof(before));
	UT_ASSERT_EQ(
		cluster_control_root_v3_shutdown_observe(&test_checkpoint_prefix_ref, &snapshot, &token),
		CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID);
	UT_ASSERT(v2_zero(&snapshot, sizeof(snapshot)) && v2_zero(&token, sizeof(token)));
	UT_ASSERT_EQ(cluster_control_root_v3_normal_stop_close(&plan, &complete),
				 CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID);
	UT_ASSERT(!complete);
	v2_assert_primary_unchanged(before);
	UT_ASSERT_EQ(test_actual_cf, NoLock);
	test_reserve_mode = false;
}

UT_TEST(test_serving_real_shutdown_checkpoints_close_installed_cohort)
{
	uint8 before[66048];
	ControlRootImage root, observed;
	ClusterControlRootFileToken token;
	ClusterControlRootSnapshot snapshot;
	ClusterControlRootStopObservation stop;
	ClusterPhase1FullStopPlan plan = { 0 };
	ControlFileData candidate, view;
	bool complete = false;
	serving_fixture(before, &root);
	if (ut_current_failed)
		return;
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token),
				 0);
	plan.valid = plan.pre2_root_observed = test_close_owned = true;
	plan.epoch = test_epoch;
	plan.member_incarnations[0] = test_reserve_cut.observer[0];
	plan.member_incarnations[3] = test_reserve_cut.observer[3];
	for (unsigned node = 0; node <= 3; node += 3) {
		serving_shutdown_owner(&root, node);
		test_cf_mode = test_actual_cf = ShareLock;
		UT_ASSERT_EQ(cluster_control_root_v3_read_thread_locked(&root.records[node].identity,
																&observed, &candidate, &token),
					 0);
		test_cf_mode = test_actual_cf = NoLock;
		serving_append_shutdown(&root, node, &candidate);
		UT_ASSERT_EQ(cluster_control_root_v3_shutdown_checkpoint_publish(
						 &root.records[node].identity, &candidate, test_checkpoint_end, &snapshot,
						 &token, &view),
					 0);
		if (ut_current_failed)
			return;
		UT_ASSERT_EQ(
			cluster_control_root_v3_stop_phase_read(node + 1, test_self_incarnation, &stop), 0);
		UT_ASSERT_EQ(stop.phase, CLUSTER_CONTROL_ROOT_STOP_CHECKPOINT);
		UT_ASSERT_EQ(stop.snapshot.lifecycle_reason,
					 CLUSTER_CONTROL_ROOT_PUBLISH_CHECKPOINT_ADVANCE);
		UT_ASSERT_EQ(stop.snapshot.checkpoint_lower_lsn, root.records[node].checkpoint_lower_lsn);
		UT_ASSERT_EQ(stop.snapshot.tail_last_record_lsn, candidate.checkPoint);
		UT_ASSERT_EQ(cluster_control_root_v3_shutdown_observe(&test_checkpoint_prefix_ref,
															  &snapshot, &token),
					 0);
		plan.own_wal_started_at = root.records[node].identity.thread_claim_created_at;
		plan.pre2_member_phase[node] = CLUSTER_CONTROL_ROOT_STOP_CHECKPOINT;
		UT_ASSERT_EQ(cluster_control_root_v3_normal_stop_close(&plan, &complete), 0);
		UT_ASSERT(complete == (node == 3));
		UT_ASSERT_EQ(test_actual_cf, NoLock);
		UT_ASSERT_EQ(test_walr_begin_calls, test_walr_end_calls);
	}
	UT_ASSERT_EQ(cluster_control_root_v3_stop_phase_read(4, test_self_incarnation, &stop), 0);
	UT_ASSERT_EQ(stop.members[0].phase, CLUSTER_CONTROL_ROOT_STOP_CLOSED);
	UT_ASSERT_EQ(stop.members[3].phase, CLUSTER_CONTROL_ROOT_STOP_CLOSED);
	cluster_node_id = 0;
	/* Native clean restart consumes that exact closed cohort and the exit
	 * owner's matching proof. It must not reuse the earlier OPEN generation. */
	{
		ClusterWalSourceRef restart, writer;
		ClusterWalStartupImage op, durable;
		char path[MAXPGPATH];
		uint64 previous_formation = root.header.v2.formation_seq;
		path_for(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH);
		read_all_or_abort(path, before, sizeof(before));
		UT_ASSERT_EQ(
			cluster_control_root_v3_decode(before, sizeof(before), v2_storage, TEST_SYSID, &root),
			0);
		UT_ASSERT_EQ(root.header.v2.database_state, CLUSTER_CONTROL_ROOT_DATABASE_CLOSED);
		test_reserve_formation.local_epoch = ++test_epoch;
		test_reserve_formation.startup_formation_generation++;
		for (unsigned node = 0; node <= 3; node += 3)
			test_reserve_formation.membership.last_admitted_incarnation[node] += 1000;
		UT_ASSERT_EQ(cluster_control_root_v3_clean_exit_cut(before, sizeof(before), v2_storage,
															TEST_SYSID, &test_reserve_formation,
															&test_reserve_cut),
					 0);
		test_reserve_provider = true;
		test_reserve_evidence = CLUSTER_STARTUP_EXIT_READY;
		MyBackendType = B_STARTUP;
		ShutdownRequestPending = false;
		restart = v3_driver_restart(&root, 0);
		UT_ASSERT_EQ(cluster_control_root_v3_startup_advance_clean(&restart, &op),
					 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
		UT_ASSERT_EQ(cluster_control_root_v3_startup_advance_clean(&restart, &op),
					 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
		restart = v3_driver_restart(&root, 3);
		UT_ASSERT_EQ(cluster_control_root_v3_startup_advance_clean(&restart, &op),
					 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
		restart = v3_driver_restart(&root, 0);
		UT_ASSERT_EQ(cluster_control_root_v3_startup_advance_clean(&restart, &op),
					 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
		for (unsigned node = 0; node <= 3; node += 3) {
			restart = v3_driver_restart(&root, node);
			UT_ASSERT_EQ(cluster_control_root_v3_startup_advance_clean(&restart, &op), 0);
			if (ut_current_failed)
				return;
			test_cf_mode = test_actual_cf = ShareLock;
			UT_ASSERT_EQ(cluster_control_root_v3_read_thread_locked(
							 &op.predecessor.snapshot.identity, &observed, &candidate, &token),
						 0);
			test_cf_mode = test_actual_cf = NoLock;
			v3_startup_native_record(&op, &candidate);
			history_stage_dirs(node);
			UT_ASSERT_EQ(cluster_control_root_v3_startup_checkpoint(&op.claim.identity,
																	op.operation_uuid, &candidate,
																	test_checkpoint_end, &durable),
						 0);
			UT_ASSERT_EQ(cluster_control_root_v3_startup_install_writer(&durable, &writer), 0);
		}
		cluster_node_id = 0;
		test_self_incarnation = test_membership_incarnation = test_reserve_cut.observer[0];
		MyBackendType = B_LMON;
		/* The live semantic owner completed OPEN_APPLIED for the new boots;
		 * the durable OPEN record still belongs to the original generation. */
		serving_current_epoch = test_epoch;
		UT_ASSERT_EQ(serving_open.transition_epoch, test_epoch - 1);
		UT_ASSERT_EQ(serving_open.coordinator_incarnation, test_self_incarnation - 1000);
		UT_ASSERT_EQ(
			cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token), 0);
		test_cf_mode = test_actual_cf = ShareLock;
		UT_ASSERT_EQ(cluster_control_root_v3_read_control_locked(v2_storage, TEST_SYSID, &observed,
																 &view, &token),
					 0);
		test_cf_mode = test_actual_cf = NoLock;
		UT_ASSERT_EQ(observed.header.v2.database_state, CLUSTER_CONTROL_ROOT_DATABASE_OPEN);
		UT_ASSERT_EQ(observed.header.v2.formation_seq, previous_formation + 1);
		UT_ASSERT_EQ(observed.header.v2.serving[0], 9);
		UT_ASSERT_EQ(cluster_control_root_v3_stop_phase_read(1, test_self_incarnation, &stop), 0);
		UT_ASSERT_EQ(stop.phase, CLUSTER_CONTROL_ROOT_STOP_ACTIVE);
	}
	test_reserve_mode = false;
}

UT_TEST(test_serving_clean_restart_keeps_old_open_with_current_epoch)
{
	uint8 before[66048];
	ControlRootImage root;
	ClusterControlRootFileToken token;
	ClusterSemanticActivationRecord immutable;
	serving_fixture(before, &root);
	if (ut_current_failed)
		return;
	serving_open.transition_epoch = test_epoch - 1;
	immutable = serving_open;
	UT_ASSERT_EQ(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token),
				 0);
	UT_ASSERT(memcmp(&immutable, &serving_open, sizeof(immutable)) == 0);
	UT_ASSERT_EQ(token.file_txn_seq, root.header.file_txn_seq + 1);
	UT_ASSERT_EQ(test_actual_cf, NoLock);
	test_reserve_mode = false;
}

UT_TEST(test_serving_current_epoch_is_required_before_any_publication)
{
	for (unsigned bad = 0; bad < 4; bad++) {
		uint8 before[66048];
		ControlRootImage root;
		ClusterControlRootFileToken token;
		int writes;
		serving_fixture(before, &root);
		if (ut_current_failed)
			return;
		writes = test_durable_rename_calls;
		if (bad == 0)
			serving_epoch_result = CLUSTER_NORMAL_STOP_PENDING;
		if (bad == 1)
			serving_epoch_result = CLUSTER_NORMAL_STOP_INVALID;
		if (bad == 2)
			serving_current_epoch--;
		if (bad == 3)
			serving_current_epoch++;
		UT_ASSERT(cluster_control_root_v3_serving_poll(&serving_open, serving_descriptor, &token)
				  != 0);
		UT_ASSERT_EQ(test_durable_rename_calls, writes);
		UT_ASSERT(v2_zero(&token, sizeof(token)));
		v2_assert_primary_unchanged(before);
	}
	test_reserve_mode = false;
}

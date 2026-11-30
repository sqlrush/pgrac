/* Exercise final SQL admission independently of the original semantic gates.
 * Author: SqlRush <sqlrush@gmail.com> */
static void
test_serving_semantic_open(bool restart)
{
	test_first_open_reset();
	if (restart)
		pg_atomic_write_u32(&NormalStartCompletion->state, CLUSTER_NORMAL_START_TARGET_READY);
	test_gate_publish(4,
					  CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
						  | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1,
					  6, test_current_epoch, false);
	test_resource_x_gate_snapshot_valid = true;
	test_resource_x_gate_snapshot.phase = RESOURCE_X_GATE_OPEN;
	test_resource_x_gate_snapshot.formation = 2;
	test_resource_x_gate_snapshot.freeze_generation = 1;
}

UT_TEST(test_first_start_sql_waits_for_root_serving)
{
	ClusterSemanticActivationRefusal refusal;
	test_serving_semantic_open(false);
	UT_ASSERT(!cluster_semantic_activation_startup_poll(&refusal));
	UT_ASSERT(refusal.result != CLUSTER_SEMANTIC_ACTIVATION_OK);
	test_first_open_finish();
}

UT_TEST(test_clean_restart_sql_waits_for_root_serving)
{
	ClusterSemanticActivationRefusal refusal;
	test_serving_semantic_open(true);
	UT_ASSERT(!cluster_semantic_activation_startup_poll(&refusal));
	UT_ASSERT(refusal.result != CLUSTER_SEMANTIC_ACTIVATION_OK);
	test_first_open_finish();
}

static ClusterSemanticActivationRecord test_serving_expected_open;
static uint8 test_serving_expected_root[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];

static void
test_serving_setup(bool restart)
{
	ut_a148_stop_identity(&test_serving_expected_open, test_serving_expected_root, 7);
	cluster_shared_config = true;
	test_route_node_count = 4;
	test_serving_formation_valid = true;
	test_first_writer_installed = test_first_writer_initialized = true;
	test_first_writer_epoch = test_current_epoch;
	test_first_live_checks = 0;
	memset(&test_first_writer, 0, sizeof(test_first_writer));
	test_first_writer.timeline = 1;
	test_first_writer.claim.identity.origin_node_id = cluster_node_id;
	test_first_writer.claim.identity.origin_owner_incarnation = test_qvotec_self_incarnation;
	test_resource_x_gate_snapshot_valid = true;
	test_resource_x_gate_snapshot.phase = RESOURCE_X_GATE_OPEN;
	test_resource_x_gate_snapshot.formation = 2;
	test_resource_x_gate_snapshot.freeze_generation = 1;
	pg_atomic_write_u32(&NormalStartCompletion->state, restart ? CLUSTER_NORMAL_START_TARGET_READY
															   : CLUSTER_NORMAL_START_SOURCE_ZERO);
	IsUnderPostmaster = false;
	test_serving_token.file_txn_seq = 10;
	test_serving_token.format_version = 3;
	test_serving_token.activation_state = CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE;
	test_serving_token.record_count = 4;
	test_serving_token.system_identifier = test_system_identifier;
	memset(test_serving_token.authority_uuid, 0x37, sizeof(test_serving_token.authority_uuid));
	memset(test_serving_token.image_sha256, 0x71, sizeof(test_serving_token.image_sha256));
}

static void
test_serving_tick(void)
{
	IsUnderPostmaster = true;
	MyAuxProcType = LmonProcess;
	cluster_semantic_activation_lmon_tick();
	MyAuxProcType = NotAnAuxProcess;
	IsUnderPostmaster = false;
}

static void
test_serving_complete_read(void)
{
	uint64 seq = semantic_serving.read_seq;
	UT_ASSERT(seq != 0);
	UT_ASSERT(cluster_semantic_activation_record_encode(
		&test_serving_expected_open, SemanticActivationShmem->record_cas_desired_bytes));
	SemanticActivationShmem->record_cas_expected_source_feature_bitmap = 0;
	UT_ASSERT(semantic_activation_authority_mailbox_complete(
		CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_READ, seq, CLUSTER_SEMANTIC_ACTIVATION_OK));
}

static void
test_serving_finish_root(void)
{
	test_serving_tick();
	test_serving_complete_read();
	test_serving_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	test_serving_tick();
	UT_ASSERT_EQ(test_serving_calls, 1);
	UT_ASSERT_EQ(semantic_serving.read_seq, 0);
}

UT_TEST(test_recovered_open_inputs_require_matched_durable_record_and_current_cut)
{
	ClusterSemanticRecoveryOpenV1 input, saved;
	ClusterSemanticActivationRefusal refusal;

	test_serving_setup(false);
	memset(&input, 0xa5, sizeof(input));
	saved = input;
	UT_ASSERT(!cluster_semantic_recovery_open_input_v1(&input));
	UT_ASSERT(!memcmp(&input, &saved, sizeof(input)));
	test_serving_tick();
	test_serving_complete_read();
	test_serving_result = CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	test_serving_tick();
	UT_ASSERT(cluster_semantic_recovery_open_input_v1(&input));
	UT_ASSERT(!memcmp(&input.open, &test_serving_expected_open, sizeof(input.open)));
	UT_ASSERT_EQ(input.system_identifier, test_system_identifier);
	UT_ASSERT_EQ(input.members[0], test_qvotec_self_incarnation);
	UT_ASSERT(!cluster_semantic_activation_startup_poll(&refusal));
	{
		BackendType previous = MyBackendType;
		AuxProcType previous_aux = MyAuxProcType;
		bool under_postmaster = IsUnderPostmaster;
		ClusterSemanticRecoveryOpenV1 other = input;
		uint32 holds = InterruptHoldoffCount;

		MyBackendType = B_CHECKPOINTER;
		MyAuxProcType = CheckpointerProcess;
		IsUnderPostmaster = true;
		UT_ASSERT(!cluster_semantic_recovery_open_lock_v1(&input));
		test_open_publication_cf = true;
		other.publication_seq += 2;
		UT_ASSERT(!cluster_semantic_recovery_open_lock_v1(&other));
		UT_ASSERT_EQ(InterruptHoldoffCount, holds);
		UT_ASSERT(cluster_semantic_recovery_open_lock_v1(&input));
		UT_ASSERT_EQ(InterruptHoldoffCount, holds + 1);
		cluster_semantic_recovery_open_unlock_v1();
		UT_ASSERT_EQ(InterruptHoldoffCount, holds);
		test_open_publication_cf = false;
		IsUnderPostmaster = under_postmaster;
		MyAuxProcType = previous_aux;
		MyBackendType = previous;
	}
	saved = input;
	test_serving_tick();
	UT_ASSERT(cluster_semantic_recovery_open_input_v1(&input));
	UT_ASSERT(!memcmp(&input, &saved, sizeof(input)));
	test_serving_owner_wait = false;
	test_serving_tick();
	UT_ASSERT(!cluster_semantic_recovery_open_input_v1(&input));
	UT_ASSERT(!memcmp(&input, &saved, sizeof(input)));
	test_serving_tick();
	UT_ASSERT(!cluster_semantic_recovery_open_input_v1(&input));
	test_serving_owner_wait = true;
	test_serving_tick();
	UT_ASSERT(cluster_semantic_recovery_open_input_v1(&input));
	UT_ASSERT(input.publication_seq > saved.publication_seq);
	saved = input;
	test_resource_x_gate_snapshot.freeze_generation++;
	UT_ASSERT(!cluster_semantic_recovery_open_input_v1(&input));
	UT_ASSERT(!memcmp(&input, &saved, sizeof(input)));
	test_first_open_finish();
}

UT_TEST(test_serving_owner_waits_for_exact_root_release_and_frees_mailbox)
{
	for (unsigned restart = 0; restart < 2; restart++) {
		ClusterSemanticActivationRefusal refusal;
		test_serving_setup(restart != 0);
		test_serving_tick();
		UT_ASSERT_EQ(test_serving_calls, 0);
		test_serving_complete_read();
		test_serving_result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		test_serving_tick();
		UT_ASSERT_EQ(test_serving_calls, 1);
		UT_ASSERT_EQ(semantic_serving.read_seq, 0);
		UT_ASSERT_EQ(semantic_activation_authority_mailbox_owner(true), -1);
		UT_ASSERT(!cluster_semantic_activation_startup_poll(&refusal));
		test_serving_result = CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		test_serving_tick();
		UT_ASSERT_EQ(test_serving_calls, 2);
		UT_ASSERT(!cluster_semantic_activation_startup_poll(&refusal));
		test_serving_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
		test_serving_tick();
		UT_ASSERT_EQ(test_serving_calls, 3);
		UT_ASSERT(memcmp(&test_serving_open, &test_serving_expected_open, sizeof(test_serving_open))
				  == 0);
		UT_ASSERT(memcmp(test_serving_root, test_serving_expected_root, sizeof(test_serving_root))
				  == 0);
		UT_ASSERT(cluster_semantic_activation_startup_poll(&refusal));
		UT_ASSERT_EQ(refusal.result, CLUSTER_SEMANTIC_ACTIVATION_OK);
		test_serving_tick();
		UT_ASSERT_EQ(test_serving_calls, 3); /* completed same cut, no repeated disk poll */
		test_first_open_finish();
	}
}

/* Isolate the downstream reader from source selection: the existing LMON
 * producer has already completed the exact ROOT/ACK/native-gate cut. */
static void
test_recovered_serving_reader_setup(bool complete)
{
	test_serving_setup(false);
	if (complete)
		test_serving_finish_root();
	NormalStartCompletion->node_id = cluster_node_id;
	NormalStartCompletion->system_identifier = test_system_identifier;
	NormalStartCompletion->boot_incarnation = cluster_qvotec_get_self_incarnation();
	NormalStartCompletion->epoch = test_current_epoch;
	memcpy(NormalStartCompletion->pgrd, test_serving_expected_root,
		   sizeof(NormalStartCompletion->pgrd));
	pg_atomic_write_u32(&NormalStartCompletion->state, CLUSTER_NORMAL_START_EXISTING_OTHER);
	/* A postmaster/backend must not invoke LMON's original owner observer. */
	test_recovered_checkpoint_observed = false;
	test_recovered_checkpoint_observe_calls = 0;
}

UT_TEST(test_recovered_readers_consume_original_serving_completion)
{
	ClusterSemanticActivationRefusal refusal;
	test_recovered_serving_reader_setup(false);
	UT_ASSERT(!cluster_semantic_activation_recovered_open_current());
	test_first_open_finish();
	test_recovered_serving_reader_setup(true);
	/* Serving completion is consumed from shared memory, without new disk reads. */
	test_r4fsm_bootstrap_read_ok = false;
	IsUnderPostmaster = true;
	UT_ASSERT(cluster_semantic_activation_recovered_open_current());
	IsUnderPostmaster = false;
	UT_ASSERT(cluster_semantic_activation_recovered_open_current());
	UT_ASSERT(cluster_semantic_activation_startup_poll(&refusal));
	UT_ASSERT_EQ(refusal.result, CLUSTER_SEMANTIC_ACTIVATION_OK);
	UT_ASSERT_EQ(test_recovered_checkpoint_observe_calls, 0);
	test_first_open_finish();
}

UT_TEST(test_recovered_readers_reject_changed_serving_cut)
{
	for (unsigned fault = 0; fault < 5; fault++) {
		test_recovered_serving_reader_setup(true);
		switch (fault) {
		case 0: test_current_epoch++; break;
		case 1: test_qvotec_self_incarnation++; break;
		case 2: pg_atomic_fetch_add_u64(&SemanticActivationAckTable->publication_seq, 2); break;
		case 3: test_resource_x_gate_snapshot.freeze_generation++; break;
		case 4: NormalStartCompletion->system_identifier++; break;
		}
		UT_ASSERT(!cluster_semantic_activation_recovered_open_current());
		test_first_open_finish();
	}
}

UT_TEST(test_serving_rejects_failed_or_empty_completion)
{
	for (unsigned fault = 0; fault < 5; fault++) {
		ClusterSemanticActivationRefusal refusal;
		test_serving_setup(false);
		test_serving_tick();
		test_serving_complete_read();
		test_serving_result
			= fault == 0 ? CLUSTER_CONTROL_ROOT_STALE_TOKEN : CLUSTER_CONTROL_ROOT_OK_PRIMARY;
		if (fault == 1)
			memset(&test_serving_token, 0, sizeof(test_serving_token));
		if (fault == 2)
			test_serving_token.system_identifier++;
		if (fault == 3)
			test_serving_token.format_version = 4; /* incomplete record directory */
		if (fault == 4) {
			test_serving_token.format_version = 5;
			test_serving_token.record_count = CLUSTER_CONTROL_ROOT_RECORD_COUNT;
		}
		test_serving_tick();
		UT_ASSERT_EQ(test_serving_calls, 1);
		UT_ASSERT(!cluster_semantic_activation_startup_poll(&refusal));
		UT_ASSERT_EQ(semantic_activation_authority_mailbox_owner(true), -1);
		test_first_open_finish();
	}
}

UT_TEST(test_serving_retries_transient_root_conflict_without_ready)
{
	const ClusterControlRootResult transient[]
		= { CLUSTER_CONTROL_ROOT_STALE_TOKEN, CLUSTER_CONTROL_ROOT_CAS_CONFLICT };
	for (unsigned restart = 0; restart < 2; restart++) {
		for (unsigned fault = 0; fault < lengthof(transient); fault++) {
			ClusterSemanticActivationRefusal refusal;
			test_serving_setup(restart != 0);
			test_serving_tick();
			test_serving_complete_read();
			test_serving_result = transient[fault];
			for (unsigned attempt = 0; attempt < 3; attempt++) {
				test_serving_tick();
				UT_ASSERT_EQ(test_serving_calls, attempt + 1);
				UT_ASSERT(!cluster_semantic_activation_startup_poll(&refusal));
				UT_ASSERT_EQ(semantic_activation_authority_mailbox_owner(true), -1);
			}
			test_serving_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
			test_serving_tick();
			UT_ASSERT_EQ(test_serving_calls, 4);
			UT_ASSERT(cluster_semantic_activation_startup_poll(&refusal));
			test_first_open_finish();
		}
	}
}

UT_TEST(test_serving_transient_retry_still_rejects_changed_epoch)
{
	ClusterSemanticActivationRefusal refusal;
	test_serving_setup(false);
	test_serving_tick();
	test_serving_complete_read();
	test_serving_result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	test_serving_tick();
	test_current_epoch++;
	test_serving_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	test_serving_tick();
	UT_ASSERT_EQ(test_serving_calls, 1);
	UT_ASSERT(!cluster_semantic_activation_startup_poll(&refusal));
	UT_ASSERT_EQ(semantic_activation_authority_mailbox_owner(true), -1);
	test_first_open_finish();
}

UT_TEST(test_serving_identity_mismatch_stays_terminal_for_same_cut)
{
	ClusterSemanticActivationRefusal refusal;
	test_serving_setup(false);
	test_serving_tick();
	test_serving_complete_read();
	test_serving_result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	test_serving_tick();
	test_serving_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	test_serving_tick();
	UT_ASSERT_EQ(test_serving_calls, 1);
	UT_ASSERT(!cluster_semantic_activation_startup_poll(&refusal));
	UT_ASSERT_EQ(semantic_activation_authority_mailbox_owner(true), -1);
	test_first_open_finish();
}

UT_TEST(test_serving_old_result_rejected_after_cut_changes)
{
	for (unsigned fault = 0; fault < 9; fault++) {
		ClusterSemanticActivationRefusal refusal;
		test_serving_setup(false);
		test_serving_finish_root();
		UT_ASSERT(cluster_semantic_activation_startup_poll(&refusal));
		switch (fault) {
		case 0:
			test_current_epoch++;
			break;
		case 1:
			test_serving_formation++;
			break;
		case 2:
			test_terminal_membership_cut += 2;
			break;
		case 3:
			test_remote_admitted_incarnations[2]++;
			break;
		case 4:
			test_gate_publish(4, test_serving_expected_open.target_feature_bitmap, 6, 7, true);
			break;
		case 5:
			pg_atomic_fetch_add_u64(&SemanticActivationAckTable->publication_seq, 2);
			break;
		case 6:
			pg_atomic_fetch_add_u64(&SemanticActivationPgrdSnapshot->publication_seq, 2);
			break;
		case 7:
			test_terminal_stop = true;
			break;
		case 8:
			test_peer_capability_generation++;
			test_serving_tick(); /* original LMON owns live capability observation */
			break;
		}
		UT_ASSERT(!cluster_semantic_activation_startup_poll(&refusal));
		test_serving_tick();
		UT_ASSERT_EQ(SemanticServingReady->cut.admission_seq, 0);
		test_first_open_finish();
	}
}

static void
test_serving_drift_hook(void)
{
	test_serving_formation++;
}

UT_TEST(test_serving_rechecks_identity_after_root_poll)
{
	ClusterSemanticActivationRefusal refusal;
	test_serving_setup(false);
	test_serving_tick();
	test_serving_complete_read();
	test_serving_hook = test_serving_drift_hook;
	test_serving_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	test_serving_tick();
	UT_ASSERT_EQ(test_serving_calls, 1);
	UT_ASSERT(!cluster_semantic_activation_startup_poll(&refusal));
	UT_ASSERT_EQ(SemanticServingReady->cut.admission_seq, 0);
	test_first_open_finish();
}

UT_TEST(test_serving_only_original_lmon_consumes_complete_open)
{
	for (unsigned fault = 0; fault < 5; fault++) {
		test_serving_setup(false);
		switch (fault) {
		case 0:
			cluster_shared_config = false;
			break;
		case 1:
			SemanticActivationAckTable->observed_members_lo &= ~UINT64_C(8);
			break;
		case 2:
			SemanticActivationAckTable->flags &= ~CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
			break;
		case 3:
			test_serving_formation_valid = false;
			break;
		case 4:
			break; /* postmaster, never the ROOT caller */
		}
		if (fault == 4) {
			cluster_semantic_activation_lmon_tick();
		} else
			test_serving_tick();
		UT_ASSERT_EQ(semantic_serving.read_seq, 0);
		UT_ASSERT_EQ(test_serving_calls, 0);
		UT_ASSERT_EQ(SemanticServingReady->cut.admission_seq, 0);
		test_first_open_finish();
	}
}

UT_TEST(test_serving_releases_read_before_rejecting_invalid_durable_input)
{
	for (unsigned fault = 0; fault < 3; fault++) {
		ClusterSemanticActivationRefusal refusal;
		test_serving_setup(false);
		test_serving_tick();
		test_serving_complete_read();
		if (fault == 0)
			SemanticActivationShmem->record_cas_desired_bytes[0] ^= 1;
		if (fault == 1)
			SemanticActivationShmem->record_cas_expected_source_feature_bitmap = 1;
		if (fault == 2)
			pg_atomic_write_u32(&SemanticActivationShmem->record_cas_result,
								CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD);
		test_serving_tick();
		UT_ASSERT_EQ(semantic_serving.read_seq, 0);
		UT_ASSERT_EQ(semantic_activation_authority_mailbox_owner(true), -1);
		UT_ASSERT_EQ(test_serving_calls, 0);
		UT_ASSERT(!cluster_semantic_activation_startup_poll(&refusal));
		test_first_open_finish();
	}
}

UT_TEST(test_serving_respects_other_mailbox_owner_and_cancels_on_stop)
{
	uint64 seq;
	test_serving_setup(false);
	UT_ASSERT(
		semantic_activation_record_read_mailbox_submit(&semantic_activation_lmon_stop_read_seq));
	seq = semantic_activation_lmon_stop_read_seq;
	test_serving_tick();
	UT_ASSERT_EQ(semantic_serving.read_seq, 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq), seq);
	test_first_open_finish();

	test_serving_setup(false);
	test_serving_tick();
	test_serving_complete_read();
	test_serving_tick(); /* ROOT waiting for the coordinator or its CF release */
	UT_ASSERT_EQ(test_serving_calls, 1);
	test_terminal_stop = true;
	test_serving_tick();
	UT_ASSERT_EQ(test_serving_cancels, 1);
	UT_ASSERT(!semantic_serving.polling);
	UT_ASSERT_EQ(semantic_activation_authority_mailbox_owner(true), -1);
	test_first_open_finish();
}

UT_TEST(test_serving_drift_does_not_orphan_inflight_authority_read)
{
	uint64 seq;
	test_serving_setup(false);
	test_serving_tick();
	seq = semantic_serving.read_seq;
	test_current_epoch++;
	test_serving_tick();
	UT_ASSERT_EQ(semantic_serving.read_seq, seq);
	test_serving_complete_read();
	test_serving_tick();
	UT_ASSERT_EQ(semantic_serving.read_seq, 0);
	UT_ASSERT_EQ(test_serving_calls, 0);
	UT_ASSERT_EQ(SemanticServingReady->cut.admission_seq, 0);
	test_first_open_finish();
}

/* Read Startup's two by-value observations from its separate fixture process.
 * The ACK table, formation, installed writer and ROOT I/O are local fixtures. */
static void
test_startup_service_open(const char *phase)
{
	ClusterSemanticActivationRefusal refusal;
	ClusterWalWriterToken writer;
	bool expect_open = strcmp(phase, "released") == 0 || strcmp(phase, "released-tt") == 0
		|| strcmp(phase, "managed-borrow") == 0;

	test_serving_setup(false);
	if (strncmp(phase, "managed-", 8) == 0) {
		test_serving_token.format_version = CLUSTER_RECOVERY_CONTROL_ROOT_HEADER_VERSION;
		test_serving_token.record_count = CLUSTER_CONTROL_ROOT_RECORD_COUNT;
	}
	UT_ASSERT_EQ(fread(&test_recovered_checkpoint, sizeof(test_recovered_checkpoint), 1, stdin), 1);
	UT_ASSERT_EQ(fread(&writer, sizeof(writer), 1, stdin), 1);
	UT_ASSERT_EQ(fread(&test_recovered_tx_result, sizeof(test_recovered_tx_result), 1, stdin), 1);
	UT_ASSERT_EQ(fread(&test_recovered_ctrc_result, sizeof(test_recovered_ctrc_result), 1, stdin), 1);
	UT_ASSERT_EQ(fgetc(stdin), EOF);
	if (strcmp(phase, "released-tt") == 0 || strcmp(phase, "changed-tt") == 0) {
		UT_ASSERT_EQ(test_recovered_ctrc_result.result.subject_count, 1);
		UT_ASSERT_EQ(test_recovered_ctrc_result.result.released_count, 1);
	}
	test_recovered_checkpoint_observed = true;
	test_recovered_tx_available = test_recovered_ctrc_available = test_recovered_ctrc_accepted = true;
	test_first_writer = writer.ref;
	test_first_writer_epoch = writer.epoch;
	if (strcmp(phase, "writer-drift") == 0)
		test_first_writer.claim.claim_sha256[0] ^= 1;
	test_first_writer_recovered = true;
	test_clean_admitted = true;
	test_serving_expected_open.transition_epoch = test_current_epoch - 1;
	NormalStartCompletion->node_id = cluster_node_id;
	NormalStartCompletion->system_identifier = test_system_identifier;
	NormalStartCompletion->boot_incarnation = cluster_qvotec_get_self_incarnation();
	NormalStartCompletion->epoch = test_current_epoch;
	memcpy(NormalStartCompletion->pgrd, test_serving_expected_root, sizeof(NormalStartCompletion->pgrd));
	UT_ASSERT(cluster_semantic_activation_record_encode(&test_serving_expected_open, NormalStartCompletion->pgsa));
	pg_atomic_write_u32(&NormalStartCompletion->state, CLUSTER_NORMAL_START_EXISTING_OTHER);
	test_serving_tick();
	test_serving_complete_read();
	test_serving_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	test_serving_tick();
	UT_ASSERT_EQ(test_serving_calls, expect_open ? 1 : 0);
	UT_ASSERT_EQ(cluster_semantic_activation_recovered_open_current(), expect_open);
	UT_ASSERT_EQ(cluster_semantic_activation_startup_poll(&refusal), expect_open);
	test_first_open_finish();
}

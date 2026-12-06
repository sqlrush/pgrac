/* SAMPLE proof lifetime through the real handler and LMON duty order.
 * External membership and transport observations use the existing unit seams.
 * Author: SqlRush <sqlrush@gmail.com> */
static void
test_sample_barrier_observation_gap(bool second_read)
{
	ClusterSemanticActivationAckWireV1 request;
	ClusterSemanticActivationAckWireV1 ack;
	ClusterSemanticActivationAckTableV1 complete;
	ClusterICEnvelope envelope = { 0 };
	uint8 payload[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES];

	test_first_open_barrier_setup(&request, &complete);
	test_first_open_deliver(&request, 0);
	UT_ASSERT(semantic_activation_ack_local_request_ahead.valid);
	ack = request;
	ack.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK;
	ack.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE;
	ack.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK;
	ack.member_node = 2;
	ack.capability_sample_digest = 0;
	ack.boot_id = complete.observed[2].boot_id;
	ack.admitted_incarnation = complete.observed[2].admitted_incarnation;
	ack.capability_word = complete.observed[2].capability_word;
	UT_ASSERT(cluster_semantic_activation_ack_wire_encode(&ack, payload));
	envelope.msg_type = PGRAC_IC_MSG_SEMANTIC_ACTIVATION_ACK_V1;
	envelope.source_node_id = 2;
	envelope.dest_node_id = 3;
	envelope.epoch = test_current_epoch;
	envelope.payload_length = sizeof(payload);
	cluster_semantic_activation_ack_handler(&envelope, payload);
	if (second_read)
		test_membership_snapshot_fail_at_call = test_membership_snapshot_calls + 2;
	else
		test_membership_snapshot_valid = false;
	cluster_semantic_activation_lmon_tick();
	UT_ASSERT_EQ(semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress),
				 1);
	UT_ASSERT_EQ(SemanticActivationAckTable->stage, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE);
	UT_ASSERT_EQ(SemanticActivationAckTable->observed_members_lo, 11);
	UT_ASSERT(semantic_activation_ack_local_request_ahead.valid);
	UT_ASSERT_EQ(pg_atomic_read_u64(&SemanticActivationShmem->active_bits), 0);
	test_membership_snapshot_valid = true;
	test_membership_snapshot_fail_at_call = 0;
	cluster_semantic_activation_lmon_tick();
	UT_ASSERT_EQ(SemanticActivationAckTable->stage, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER);
	UT_ASSERT(!semantic_activation_ack_local_request_ahead.valid);
	UT_ASSERT_EQ(semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress),
				 0);
	/* A late duplicate of the previous stage cannot erase the new stage. */
	test_first_open_deliver(&ack, 2);
	test_first_open_deliver(&request, 0);
	UT_ASSERT_EQ(SemanticActivationAckTable->stage, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER);
	UT_ASSERT_EQ(pg_atomic_read_u64(&SemanticActivationShmem->active_bits), 0);
	test_first_open_finish();
}

UT_TEST(test_sample_barrier_preserves_partial_proof_during_observation_gap)
{
	test_sample_barrier_observation_gap(false);
}

UT_TEST(test_sample_barrier_preserves_partial_proof_at_second_read_gap)
{
	test_sample_barrier_observation_gap(true);
}

UT_TEST(test_sample_fanout_finishes_before_barrier_replaces_owner)
{
	ClusterSemanticActivationAckWireV1 barrier;
	ClusterSemanticActivationAckWireV1 sample;
	ClusterSemanticActivationAckWireV1 sent;
	ClusterSemanticActivationAckTableV1 complete;

	test_first_open_barrier_setup(&barrier, &complete);
	UT_ASSERT(semantic_activation_ack_table_publish(&complete));
	sample = barrier;
	sample.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE;
	sample.capability_sample_digest = 0;
	UT_ASSERT(semantic_activation_ack_pending_send_begin_positive(
		&semantic_activation_ack_local_pending_send, &sample, cluster_node_id,
		&complete.observed[cluster_node_id]));
	test_send_results[0] = test_send_results[1] = CLUSTER_IC_SEND_DONE;
	test_send_results[2] = CLUSTER_IC_SEND_NOT_ADMITTED;
	semantic_activation_ack_lmon_send_pending();
	UT_ASSERT_EQ(semantic_activation_ack_local_pending_send.pending_members_lo, 4);
	test_first_open_deliver(&barrier, 0);
	UT_ASSERT_EQ(SemanticActivationAckTable->stage, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE);
	UT_ASSERT_EQ(SemanticActivationAckTable->observed_members_lo, 15);
	UT_ASSERT(semantic_activation_ack_local_request_ahead.valid);
	UT_ASSERT(!semantic_activation_ack_local_pending_send.invalidated);
	UT_ASSERT_EQ(semantic_activation_ack_local_pending_send.pending_members_lo, 4);
	UT_ASSERT_EQ(test_send_calls[0], 1);
	UT_ASSERT_EQ(test_send_calls[1], 1);
	test_send_results[2] = CLUSTER_IC_SEND_DONE;
	cluster_semantic_activation_lmon_tick();
	UT_ASSERT(cluster_semantic_activation_ack_wire_decode(test_send_payloads[2], &sent));
	UT_ASSERT_EQ(sent.stage, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE);
	UT_ASSERT_EQ(semantic_activation_ack_local_pending_send.pending_members_lo, 0);
	cluster_semantic_activation_lmon_tick();
	UT_ASSERT_EQ(SemanticActivationAckTable->stage, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER);
	UT_ASSERT(!semantic_activation_ack_local_request_ahead.valid);
	UT_ASSERT(!semantic_activation_ack_local_pending_send.invalidated);
	UT_ASSERT_EQ(pg_atomic_read_u64(&SemanticActivationShmem->active_bits), 0);
	test_first_open_finish();
}

UT_TEST(test_sample_observable_drift_still_invalidates_retained_proof)
{
	int drift;

	for (drift = 0; drift < 8; drift++) {
		ClusterSemanticActivationAckWireV1 request;
		ClusterSemanticActivationAckWireV1 ack;
		ClusterSemanticActivationAckTableV1 complete;
		ClusterICEnvelope envelope = { 0 };
		uint8 payload[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES];

		test_first_open_barrier_setup(&request, &complete);
		test_first_open_deliver(&request, 0);
		ack = request;
		ack.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK;
		ack.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE;
		ack.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK;
		ack.member_node = 2;
		ack.capability_sample_digest = 0;
		ack.boot_id = complete.observed[2].boot_id;
		ack.admitted_incarnation = complete.observed[2].admitted_incarnation;
		ack.capability_word = complete.observed[2].capability_word;
		UT_ASSERT(cluster_semantic_activation_ack_wire_encode(&ack, payload));
		envelope.msg_type = PGRAC_IC_MSG_SEMANTIC_ACTIVATION_ACK_V1;
		envelope.source_node_id = 2;
		envelope.dest_node_id = 3;
		envelope.epoch = test_current_epoch;
		envelope.payload_length = sizeof(payload);
		cluster_semantic_activation_ack_handler(&envelope, payload);
		test_membership_snapshot_valid = false;
		switch (drift) {
		case 0:
			test_current_epoch++;
			break;
		case 1:
			test_remote_admitted_incarnations[1]++;
			break;
		case 2:
			test_peer_capability_generation++;
			break;
		case 3:
			test_last_admitted_incarnation++;
			break;
		case 4:
			test_peer_capability_word ^= PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1;
			break;
		case 5:
			test_terminal_nonmember = 1;
			break;
		case 6:
		case 7:
			test_observed_slot_valid[1] = true;
			test_observed_slot_generation[1] = 1;
			test_observed_slot_incarnation[1] = test_remote_admitted_incarnations[1];
			test_observed_slot_epoch[1] = test_current_epoch;
			if (drift == 6)
				test_observed_slot_incarnation[1]++;
			else
				test_observed_slot_epoch[1]++;
			break;
		}
		semantic_activation_ack_lmon_drain();
		UT_ASSERT_EQ(SemanticActivationAckTable->expected_members_lo, 0);
		UT_ASSERT_EQ(SemanticActivationAckTable->observed_members_lo, 0);
		UT_ASSERT(!semantic_activation_ack_local_request_ahead.valid);
		UT_ASSERT_EQ(pg_atomic_read_u64(&SemanticActivationShmem->active_bits), 0);
		test_first_open_finish();
	}
}

UT_TEST(test_barrier_waits_for_both_late_peer_samples_in_either_order)
{
	int order;

	for (order = 0; order < 2; order++) {
		ClusterSemanticActivationAckWireV1 request;
		ClusterSemanticActivationAckWireV1 ack[2];
		ClusterSemanticActivationAckTableV1 complete;
		int i;

		test_first_open_barrier_setup(&request, &complete);
		SemanticActivationAckTable->observed_members_lo = 9;
		memset(&SemanticActivationAckTable->observed[1], 0,
			   sizeof(SemanticActivationAckTable->observed[1]));
		test_first_open_deliver(&request, 0);
		test_first_open_deliver(&request, 0);
		UT_ASSERT(semantic_activation_ack_local_request_ahead.valid);
		UT_ASSERT_EQ(SemanticActivationAckTable->stage,
					 CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE);
		UT_ASSERT_EQ(SemanticActivationAckTable->observed_members_lo, 9);
		for (i = 0; i < 2; i++) {
			int peer = order == 0 ? i + 1 : 2 - i;

			ack[i] = request;
			ack[i].kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK;
			ack[i].stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE;
			ack[i].result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK;
			ack[i].member_node = peer;
			ack[i].capability_sample_digest = 0;
			ack[i].boot_id = complete.observed[peer].boot_id;
			ack[i].admitted_incarnation = complete.observed[peer].admitted_incarnation;
			ack[i].capability_word = complete.observed[peer].capability_word;
			test_first_open_deliver(&ack[i], peer);
			if (i == 0) {
				UT_ASSERT(semantic_activation_ack_local_request_ahead.valid);
				UT_ASSERT_EQ(SemanticActivationAckTable->stage,
							 CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE);
				test_membership_snapshot_valid = false;
				cluster_semantic_activation_lmon_tick();
				UT_ASSERT_EQ(SemanticActivationAckTable->observed_members_lo,
							 UINT64_C(9) | (UINT64_C(1) << peer));
				test_membership_snapshot_valid = true;
				test_first_open_deliver(&ack[i], peer);
			}
		}
		UT_ASSERT(!semantic_activation_ack_local_request_ahead.valid);
		UT_ASSERT_EQ(SemanticActivationAckTable->stage,
					 CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER);
		UT_ASSERT_EQ(SemanticActivationAckTable->capability_sample_digest,
					 request.capability_sample_digest);
		for (i = 1; i >= 0; i--)
			test_first_open_deliver(&ack[i], ack[i].member_node);
		UT_ASSERT_EQ(SemanticActivationAckTable->stage,
					 CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER);
		UT_ASSERT_EQ(pg_atomic_read_u64(&SemanticActivationShmem->active_bits), 0);
		test_first_open_finish();
	}
}

static void
test_first_open_early_sample_setup(void)
{
	const uint32 caps = CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS;
	ClusterUndoRootDescriptorV1 descriptor = { 0 };
	int node;

	test_first_open_reset();
	IsUnderPostmaster = true;
	cluster_node_id = 3;
	test_first_writer.claim.identity.origin_node_id = cluster_node_id;
	test_first_writer.claim.identity.origin_owner_incarnation = test_qvotec_self_incarnation;
	test_last_admitted_incarnation = test_qvotec_self_incarnation;
	test_initial_clean_snapshot_valid = true;
	test_initial_clean_snapshot.formation_marker_generation = 3;
	test_initial_clean_snapshot.formation_epoch = test_current_epoch;
	test_initial_clean_snapshot.members_lo = UINT64_C(0x0f);
	test_initial_clean_snapshot.arbiter_node = 0;
	cluster_shared_data_dir = "/cluster-share";
	test_local_capability_word = caps;
	test_peer_capability_word_sample_ok = true;
	test_peer_capability_word = caps;
	test_peer_capability_generation = 19;
	test_peer_capability_matches = true;
	for (node = 0; node < 4; node++) {
		test_send_results[node] = CLUSTER_IC_SEND_DONE;
		test_remote_admitted_incarnations[node] = UINT64_C(0x100) + (uint64)node;
		test_initial_clean_snapshot.admitted_incarnation[node]
			= test_remote_admitted_incarnations[node];
	}
	test_initial_clean_snapshot.admitted_incarnation[cluster_node_id]
		= test_qvotec_self_incarnation;
	test_initial_clean_snapshot.arbiter_incarnation
		= test_initial_clean_snapshot.admitted_incarnation[0];
	descriptor.descriptor_incarnation = 1;
	descriptor.root_kind = CLUSTER_UNDO_ROOT_KIND_SHARED;
	descriptor.owner_node = -1;
	memset(descriptor.root_uuid, 0x6b, sizeof(descriptor.root_uuid));
	descriptor.namespace_id = 1;
	descriptor.system_identifier = test_system_identifier;
	UT_ASSERT(cluster_undo_root_descriptor_encode(&descriptor, test_pgrd_candidate));
	test_pgrd_candidate_state = CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT;
	UT_ASSERT(semantic_activation_pgrd_snapshot_publish(test_pgrd_candidate));
}

static void
test_first_open_sample_wire_build(ClusterSemanticActivationAckWireV1 *message, bool is_request,
								  int member, uint64 nonce, uint64 generation, uint64 epoch)
{
	memset(message, 0, sizeof(*message));
	message->kind = is_request ? CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
							   : CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK;
	message->stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE;
	message->result = is_request ? CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
								 : CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK;
	message->reason = CLUSTER_SEMANTIC_ACTIVATION_OK;
	message->coordinator_node = 0;
	message->member_node = (uint32)member;
	message->transition_epoch = epoch;
	message->record_generation = generation;
	message->round_nonce = nonce;
	message->target_feature_bitmap = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1;
	message->admitted_members_lo = UINT64_C(0x0f);
	if (!is_request) {
		message->boot_id = test_remote_admitted_incarnations[member];
		message->admitted_incarnation = message->boot_id;
		message->capability_word = test_peer_capability_word;
	}
}

static void
test_first_open_deliver_epoch(const ClusterSemanticActivationAckWireV1 *message, int source,
							  uint64 env_epoch)
{
	ClusterICEnvelope envelope = { 0 };
	uint8 payload[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES];

	UT_ASSERT(cluster_semantic_activation_ack_wire_encode(message, payload));
	envelope.msg_type = PGRAC_IC_MSG_SEMANTIC_ACTIVATION_ACK_V1;
	envelope.source_node_id = (uint32)source;
	envelope.dest_node_id = (uint32)cluster_node_id;
	envelope.epoch = env_epoch;
	envelope.payload_length = sizeof(payload);
	cluster_semantic_activation_ack_handler(&envelope, payload);
	cluster_semantic_activation_lmon_tick();
}

UT_TEST(test_first_open_early_sample_ack_during_recovery_retains_and_completes)
{
	ClusterSemanticActivationAckWireV1 ack1, req, ack0, ack2, barrier;
	ClusterSemanticActivationAckTableV1 table;
	uint64 digest = 0;

	test_first_open_early_sample_setup();
	test_restart_in_recovery = true;

	test_first_open_sample_wire_build(&ack1, false, 1, 78, 1, test_current_epoch);
	test_first_open_sample_wire_build(&req, true, 3, 78, 1, test_current_epoch);
	test_first_open_sample_wire_build(&ack0, false, 0, 78, 1, test_current_epoch);
	test_first_open_sample_wire_build(&ack2, false, 2, 78, 1, test_current_epoch);

	/* Peer 1 SAMPLE ACK arrives ahead of local EOR completion, followed by
	 * coordinator SAMPLE REQUEST and remaining peer SAMPLE ACKs. */
	test_first_open_deliver_epoch(&ack1, 1, test_current_epoch);
	test_first_open_deliver_epoch(&req, 0, test_current_epoch);
	test_first_open_deliver_epoch(&ack0, 0, test_current_epoch);
	test_first_open_deliver_epoch(&ack2, 2, test_current_epoch);

	UT_ASSERT_EQ(semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress),
				 UINT32_C(4));
	UT_ASSERT(semantic_activation_ack_table_snapshot(&table));
	UT_ASSERT_EQ(table.expected_members_lo, UINT64_C(0));
	UT_ASSERT_EQ(table.observed_members_lo, UINT64_C(0));
	UT_ASSERT_EQ(test_send_calls[0], 0);
	UT_ASSERT_EQ(test_send_calls[1], 0);
	UT_ASSERT_EQ(test_send_calls[2], 0);

	/* Recovery ends and LMON is woken to re-evaluate the retained frames. */
	test_restart_in_recovery = false;
	cluster_semantic_activation_lmon_tick();

	UT_ASSERT_EQ(semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress),
				 UINT32_C(0));
	UT_ASSERT(semantic_activation_ack_table_snapshot(&table));
	UT_ASSERT_EQ(table.stage, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE);
	UT_ASSERT_EQ(table.expected_members_lo, UINT64_C(0x0f));
	UT_ASSERT_EQ(table.observed_members_lo, UINT64_C(0x0f));
	UT_ASSERT_EQ(table.flags, CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
								  | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE);
	UT_ASSERT_EQ(test_send_calls[0], 1);
	UT_ASSERT_EQ(test_send_calls[1], 1);
	UT_ASSERT_EQ(test_send_calls[2], 1);

	/* Subsequent BARRIER REQUEST must now advance cleanly instead of stalling. */
	UT_ASSERT(semantic_activation_ack_sample_digest(&table, &digest));
	barrier = req;
	barrier.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER;
	barrier.capability_sample_digest = digest;
	test_first_open_deliver_epoch(&barrier, 0, test_current_epoch);
	UT_ASSERT(semantic_activation_ack_table_snapshot(&table));
	UT_ASSERT_EQ(table.stage, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER);
	UT_ASSERT_EQ(table.capability_sample_digest, digest);
	test_first_open_finish();
}

UT_TEST(test_first_open_early_sample_ack_during_writer_wait_retains_and_completes)
{
	ClusterSemanticActivationAckWireV1 ack1, req, ack0, ack2;
	ClusterSemanticActivationAckTableV1 table;

	test_first_open_early_sample_setup();
	test_restart_in_recovery = false;
	test_first_live_result = CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;

	test_first_open_sample_wire_build(&ack1, false, 1, 81, 1, test_current_epoch);
	test_first_open_sample_wire_build(&req, true, 3, 81, 1, test_current_epoch);
	test_first_open_sample_wire_build(&ack0, false, 0, 81, 1, test_current_epoch);
	test_first_open_sample_wire_build(&ack2, false, 2, 81, 1, test_current_epoch);

	test_first_open_deliver_epoch(&ack1, 1, test_current_epoch);
	test_first_open_deliver_epoch(&req, 0, test_current_epoch);
	test_first_open_deliver_epoch(&ack0, 0, test_current_epoch);
	test_first_open_deliver_epoch(&ack2, 2, test_current_epoch);

	UT_ASSERT_EQ(semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress),
				 UINT32_C(4));
	UT_ASSERT(semantic_activation_ack_table_snapshot(&table));
	UT_ASSERT_EQ(table.expected_members_lo, UINT64_C(0));
	UT_ASSERT_EQ(test_send_calls[0], 0);

	test_first_live_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	cluster_semantic_activation_lmon_tick();

	UT_ASSERT_EQ(semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress),
				 UINT32_C(0));
	UT_ASSERT(semantic_activation_ack_table_snapshot(&table));
	UT_ASSERT_EQ(table.stage, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE);
	UT_ASSERT_EQ(table.observed_members_lo, UINT64_C(0x0f));
	UT_ASSERT_EQ(table.flags, CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
								  | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE);
	test_first_open_finish();

	/* Non-transient writer failure (STALE_TOKEN) must not retain the early ACK. */
	test_first_open_early_sample_setup();
	test_restart_in_recovery = false;
	test_first_live_result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	test_first_open_sample_wire_build(&ack1, false, 1, 82, 1, test_current_epoch);
	test_first_open_deliver_epoch(&ack1, 1, test_current_epoch);
	UT_ASSERT_EQ(semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress),
				 UINT32_C(0));
	UT_ASSERT_EQ(semantic_activation_ack_local_stage_ahead.count, UINT32_C(0));
	test_first_open_finish();
}

UT_TEST(test_first_open_early_sample_ack_rejects_wrong_epoch_or_token)
{
	ClusterSemanticActivationAckWireV1 msg, req, ack0, ack1, ack2;
	ClusterSemanticActivationAckTableV1 table;

	/* 1. Wrong epoch on ingress is rejected immediately even during recovery. */
	test_first_open_early_sample_setup();
	test_restart_in_recovery = true;
	test_first_open_sample_wire_build(&msg, false, 1, 90, 1, test_current_epoch + 1);
	test_first_open_deliver_epoch(&msg, 1, test_current_epoch + 1);
	UT_ASSERT_EQ(semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress),
				 UINT32_C(0));
	test_first_open_finish();

	/* 2. Epoch changes while retained during recovery: all old-epoch frames reject. */
	test_first_open_early_sample_setup();
	test_restart_in_recovery = true;
	test_first_open_sample_wire_build(&ack1, false, 1, 91, 1, test_current_epoch);
	test_first_open_sample_wire_build(&req, true, 3, 91, 1, test_current_epoch);
	test_first_open_deliver_epoch(&ack1, 1, test_current_epoch);
	test_first_open_deliver_epoch(&req, 0, test_current_epoch);
	UT_ASSERT_EQ(semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress),
				 UINT32_C(2));
	test_current_epoch++;
	test_membership_snapshot_epoch = test_current_epoch;
	test_gate_publish(4, 0, 0, test_current_epoch, false);
	test_restart_in_recovery = false;
	cluster_semantic_activation_lmon_tick();
	UT_ASSERT_EQ(semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress),
				 UINT32_C(0));
	UT_ASSERT_EQ(semantic_activation_ack_local_stage_ahead.count, UINT32_C(0));
	UT_ASSERT(semantic_activation_ack_table_snapshot(&table));
	UT_ASSERT_EQ(table.expected_members_lo, UINT64_C(0));
	UT_ASSERT_EQ(table.observed_members_lo, UINT64_C(0));
	test_first_open_finish();

	/* 3. Wrong generation / wrong target bitmap frames reject on re-evaluation
	 * without blocking the valid same-epoch SAMPLE round behind them. */
	test_first_open_early_sample_setup();
	test_restart_in_recovery = true;
	test_first_open_sample_wire_build(&msg, false, 1, 92, 8, test_current_epoch);
	test_first_open_deliver_epoch(&msg, 1, test_current_epoch);
	test_first_open_sample_wire_build(&msg, false, 2, 92, 1, test_current_epoch);
	msg.target_feature_bitmap = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
								| CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1;
	test_first_open_deliver_epoch(&msg, 2, test_current_epoch);
	test_first_open_sample_wire_build(&ack1, false, 1, 93, 1, test_current_epoch);
	test_first_open_sample_wire_build(&req, true, 3, 93, 1, test_current_epoch);
	test_first_open_sample_wire_build(&ack0, false, 0, 93, 1, test_current_epoch);
	test_first_open_sample_wire_build(&ack2, false, 2, 93, 1, test_current_epoch);
	test_first_open_deliver_epoch(&ack1, 1, test_current_epoch);
	test_first_open_deliver_epoch(&req, 0, test_current_epoch);
	test_first_open_deliver_epoch(&ack0, 0, test_current_epoch);
	test_first_open_deliver_epoch(&ack2, 2, test_current_epoch);
	test_restart_in_recovery = false;
	cluster_semantic_activation_lmon_tick();
	UT_ASSERT(semantic_activation_ack_table_snapshot(&table));
	UT_ASSERT_EQ(table.round_nonce, UINT64_C(93));
	UT_ASSERT_EQ(table.observed_members_lo, UINT64_C(0x0f));
	UT_ASSERT_EQ(table.flags, CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
								  | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE);
	test_first_open_finish();

	/* 4a. Wrong round_nonce ahead of REQUEST invalidates rather than adopting. */
	test_first_open_early_sample_setup();
	test_restart_in_recovery = true;
	test_first_open_sample_wire_build(&ack1, false, 1, 999, 1, test_current_epoch);
	test_first_open_sample_wire_build(&req, true, 3, 94, 1, test_current_epoch);
	test_first_open_deliver_epoch(&ack1, 1, test_current_epoch);
	test_first_open_deliver_epoch(&req, 0, test_current_epoch);
	test_restart_in_recovery = false;
	cluster_semantic_activation_lmon_tick();
	UT_ASSERT_EQ(semantic_activation_ack_local_stage_ahead.count, UINT32_C(0));
	UT_ASSERT(semantic_activation_ack_table_snapshot(&table));
	UT_ASSERT_EQ(table.observed_members_lo, UINT64_C(0));
	UT_ASSERT_EQ(table.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE, 0);
	test_first_open_finish();

	/* 4b. Wrong round_nonce after REQUEST is rejected as stale. */
	test_first_open_early_sample_setup();
	test_restart_in_recovery = true;
	test_first_open_sample_wire_build(&req, true, 3, 95, 1, test_current_epoch);
	test_first_open_sample_wire_build(&ack1, false, 1, 999, 1, test_current_epoch);
	test_first_open_deliver_epoch(&req, 0, test_current_epoch);
	test_first_open_deliver_epoch(&ack1, 1, test_current_epoch);
	test_restart_in_recovery = false;
	cluster_semantic_activation_lmon_tick();
	UT_ASSERT(semantic_activation_ack_table_snapshot(&table));
	UT_ASSERT_EQ(table.round_nonce, UINT64_C(95));
	UT_ASSERT_EQ(table.observed_members_lo & UINT64_C(2), UINT64_C(0));
	UT_ASSERT_EQ(table.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE, 0);
	test_first_open_finish();
}

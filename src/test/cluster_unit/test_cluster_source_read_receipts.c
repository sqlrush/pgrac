/*-------------------------------------------------------------------------
 * test_cluster_source_read_receipts.c
 *    Retain complete source receipts in the original requester owner.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_source_read_receipts.c
 * NOTES
 *    Original requester owners, codec, LMS and authenticated ACK ingress are
 *    real. Native completion/quiet snapshots are explicit adapter inputs;
 *    these cases do not qualify image installation or master/source retirement.
 *-------------------------------------------------------------------------
 */
#include "test_cluster_native_read_settle_fixture.inc"

static ClusterPcmResourceXMasterState *sr_state;
static ResourceXAcquireReadReceipt sr_receipt;
static ClusterPcmOwnSnapshot sr_native;

static bool
sr_wire(ResourceXDecodedFrame *frame)
{
	uint8 bytes[RESOURCE_X_SOURCE_COMPLETE_V11_BYTES];
	uint16 len = 0;
	ResourceXWireReject reject;
	return cluster_resource_x_wire_encode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, frame, bytes,
										  sizeof(bytes), &len, &reject)
		   && cluster_resource_x_wire_decode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, bytes, len,
											 frame, &reject);
}

static bool
sr_start(EvidenceFixture *f, int profile)
{
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	uint16 len = 0;
	ResourceXWireReject reject;
	unsigned char *memory = (unsigned char *)fake_pcm_header.data;
	Size offset = offsetof(ClusterPcmResourceXMasterState, requester_join.grant_payload),
		 matches = 0;
	const ResourceXDecodedImageEnvelope *image;
	if (!disk_start(f, profile))
		return false;
	/* The original REQUEST callback precedes normal receipt settlement. */
	if (!cluster_pcm_lock_resource_x_requester_send_complete_exact(&f->ticket, true,
																   ++fake_pcm_clock_us))
		return false;
	/* The next input comes from M, not the source peer used above. */
	auth_peer_boot = 31;
	BufferBlocks = disk_shared.data;
	if (!cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &input_grant, bytes,
										sizeof(bytes), &len, &reject))
		return false;
	for (Size n = offset % sizeof(uint64); n + len <= fake_pcm_header_requested_size;
		 n += sizeof(uint64))
		if (memcmp(memory + n, bytes, len) == 0) {
			sr_state = (void *)(memory + n - offset);
			matches++;
		}
	UT_ASSERT_EQ(matches, 1);
	if (matches != 1)
		return false;
	image = &input_image.body.acquire_image.original_image;
	memset(&sr_receipt, 0, sizeof(sr_receipt));
	sr_receipt.authority_generation = input_grant.common.authority_generation;
	sr_receipt.decision_crc32c = input_grant.common.semantic_crc32c;
	sr_receipt.page_lsn = PageGetLSN((Page)image->page_bytes);
	sr_receipt.page_scn = ((PageHeader)image->page_bytes)->pd_block_scn;
	sr_receipt.page_crc32c = image->page_checksum;
	sr_native = request_base;
	sr_native.reservation_token = prepared_episode.reservation_token;
	sr_native.flags = PCM_OWN_FLAG_GRANT_PENDING;
	sr_native.semantic_buf_state = BM_TAG_VALID | BM_IO_IN_PROGRESS;
	return true;
}

static bool
sr_arm(void)
{
	ResourceXApplyResult result = cluster_pcm_lock_resource_x_requester_acquire_read_arm_exact(
		&execution_claim, &prepared_episode, &sr_receipt);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	return result == RESOURCE_X_APPLY_APPLIED;
}

static bool
sr_complete(bool handoff)
{
	sr_native.generation++;
	sr_native.flags = 0;
	sr_native.pcm_state = PCM_STATE_S;
	sr_native.buffer_type = BUF_TYPE_SCUR;
	sr_native.semantic_buf_state = BM_TAG_VALID | BM_VALID;
	if (cluster_pcm_lock_resource_x_requester_acquire_read_complete_exact(
			&execution_claim, &prepared_episode, &sr_receipt, &sr_native)
		!= RESOURCE_X_APPLY_APPLIED)
		return false;
	return (handoff ? cluster_pcm_lock_resource_x_requester_acquire_read_handoff_exact
					: cluster_pcm_lock_resource_x_requester_acquire_read_notice_exact)(
			   &execution_claim, &prepared_episode, &sr_receipt, &sr_native)
		   == RESOURCE_X_APPLY_APPLIED;
}

static ResourceXDecodedFrame
sr_frame(void)
{
	ResourceXDecodedFrame frame = { 0 };
	ResourceXIntentSlot *slot = &sr_state->requester_settlement_intent.slot;
	ResourceXWireReject reject;
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE,
											 sr_state->requester_settlement_intent.payload,
											 slot->payload_bytes, &frame, &reject));
	return frame;
}

static ResourceXApplyResult
sr_ack(ResourceXDecodedFrame frame, bool ingress)
{
	ResourceXRequesterJoinSnapshot out;
	ClusterICEnvelope env = { 0 };
	frame.common.action_node = frame.body.acquire_completion.decision.master_node;
	frame.common.outcome = frame.common.outcome == RESOURCE_X_OUTCOME_QUIET
							   ? RESOURCE_X_OUTCOME_QUIET_RETIRED
						   : frame.common.outcome == RESOURCE_X_OUTCOME_QUIET_NO_IMAGE
							   ? RESOURCE_X_OUTCOME_QUIET_NO_IMAGE_RETIRED
							   : RESOURCE_X_OUTCOME_DUPLICATE;
	frame.common.sender_connection_generation = 71;
	if (!sr_wire(&frame))
		return RESOURCE_X_APPLY_INVALID;
	if (!ingress)
		return cluster_pcm_lock_resource_x_requester_acquire_read_consumed_exact(&frame, 0, 61, 0,
																				 61, 77);
	env.msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE;
	env.source_node_id = 0;
	env.dest_node_id = 1;
	env.epoch = 17;
	env.payload_length = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	return gcs_block_resource_x_requester_join_ingress(&env, &frame, 61, &out);
}

static bool
sr_stage(ResourceXIntentSlot *out)
{
	ResourceXIntentResult result = cluster_pcm_lock_resource_x_outbound_intent_stage_capture_exact(
		&sr_state->requester_settlement_intent.slot, ++fake_pcm_clock_us, out);
	UT_ASSERT_EQ(result, RESOURCE_X_INTENT_STAGED);
	return result == RESOURCE_X_INTENT_STAGED;
}

static bool
sr_quiet(bool unarmed)
{
	ResourceXApplyResult result;
	if (unarmed) {
		sr_receipt.page_lsn = sr_receipt.page_scn = sr_receipt.page_crc32c = 0;
		result = cluster_pcm_lock_resource_x_requester_acquire_unarmed_seal_exact(
			&execution_claim, &prepared_episode, &sr_receipt, &sr_native);
	} else
		result = cluster_pcm_lock_resource_x_requester_acquire_read_seal_exact(
			&execution_claim, &prepared_episode, &sr_receipt, &sr_native);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return false;
	sr_native.flags = 0;
	sr_native.semantic_buf_state = BM_TAG_VALID | BM_IO_ERROR;
	result = cluster_pcm_lock_resource_x_requester_acquire_read_quiet_exact(
		&execution_claim, &prepared_episode, &sr_receipt, &sr_native);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result == RESOURCE_X_APPLY_APPLIED) {
		ResourceXIntentSlot slot;
		uint32 cursor = RESOURCE_X_PROTOCOL_NODE_LIMIT + 3;
		result = cluster_pcm_lock_resource_x_ready_intent_probe_exact(
					 &input_grant.common.logical_assertion.resource, &cursor, &slot)
						 == RESOURCE_X_INTENT_PROBE_FOUND
					 ? RESOURCE_X_APPLY_APPLIED
					 : RESOURCE_X_APPLY_BAD_STATE;
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	}
	return result == RESOURCE_X_APPLY_APPLIED;
}

/* A later resident writer can arrive after the original reader released its
 * native GP but before the directory has finished that same read. */
static ResourceXBootstrapRoundAction
sr_observe_writer(ResourceXAcquireRoundWait *wait)
{
	ClusterPcmResourceXBootstrapRound *r = &request_entry()->resource_x_bootstrap_round;
	ClusterPcmOwnSnapshot base = sr_native;
	ResourceXDecodedAcquireIntent episode = prepared_episode;
	ResourceXDecodedFrame dispatch;
	ResourceXAcquisitionRef terminal;

	base.generation = prepared_episode.base_generation + 1;
	base.reservation_token = prepared_episode.reservation_token;
	base.flags = 0;
	base.semantic_buf_state = BM_VALID | BM_TAG_VALID;
	base.pcm_state = PCM_STATE_S;
	base.buffer_type = BUF_TYPE_SCUR;
	episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
	episode.backend_id++;
	episode.backend_generation++;
	episode.base_generation = base.generation;
	episode.reservation_token = base.reservation_token + 1;
	return cluster_pcm_lock_resource_x_acquire_round_step_observe_exact(
		&r->request.logical_assertion, r->current_master_node, r->resource_formation,
		r->master_session_incarnation, r->r4_record_generation,
		r->requester_sender_connection_generation, r->master_ingress_connection_generation, 9000000,
		8900000, ++fake_pcm_clock_us, 10000, &base, &episode, &dispatch, &terminal, wait);
}

static ResourceXDecodedFrame sr_original_notice;
static void
sr_finish_one_phase(ConditionVariable *cv, long timeout, uint32 event)
{
	ClusterPcmResourceXBootstrapRound *r = &request_entry()->resource_x_bootstrap_round;
	unsigned before = fake_cv_watch_broadcasts;

	UT_ASSERT(cv == &request_entry()->wait_cv && cv == fake_cv_prepared_on);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_PRIOR_ROUND);
	UT_ASSERT_EQ(timeout, (9000000 - fake_pcm_clock_us + 999) / 1000);
	switch (r->delivery_executor_purpose) {
	case RESOURCE_X_DELIVERY_ACQUIRE_READ_ARMED:
		sr_native.generation++;
		sr_native.flags = 0;
		sr_native.pcm_state = PCM_STATE_S;
		sr_native.buffer_type = BUF_TYPE_SCUR;
		sr_native.semantic_buf_state = BM_VALID | BM_TAG_VALID;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_read_complete_exact(
						 &execution_claim, &prepared_episode, &sr_receipt, &sr_native),
					 RESOURCE_X_APPLY_APPLIED);
		break;
	case RESOURCE_X_DELIVERY_ACQUIRE_READ_COMPLETE:
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_read_notice_exact(
						 &execution_claim, &prepared_episode, &sr_receipt, &sr_native),
					 RESOURCE_X_APPLY_APPLIED);
		break;
	case RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE:
		UT_ASSERT_EQ(sr_ack(sr_original_notice, false), RESOURCE_X_APPLY_APPLIED);
		break;
	case RESOURCE_X_DELIVERY_ACQUIRE_READ_CONSUMED:
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_read_settle_exact(
						 &execution_claim, &prepared_episode, &sr_receipt, &sr_native),
					 RESOURCE_X_APPLY_APPLIED);
		break;
	default:
		UT_ASSERT(false);
	}
	UT_ASSERT(fake_cv_watch_broadcasts > before);
	/* A missing wake must fail immediately, even in the fake clock. */
	if (fake_cv_watch_broadcasts == before)
		fake_pcm_clock_us = 9000000;
}

UT_TEST(test_1510_resident_writer_wakes_at_each_original_read_completion)
{
	EvidenceFixture f;
	ResourceXIntentSlot staged;

	UT_ASSERT(sr_start(&f, 2));
	if (!sr_arm())
		return;
	fake_cv_watch = &request_entry()->wait_cv;
	for (uint64 phase = RESOURCE_X_DELIVERY_ACQUIRE_READ_ARMED;
		 phase <= RESOURCE_X_DELIVERY_ACQUIRE_READ_CONSUMED; phase++) {
		ResourceXAcquireRoundWait wait;
		unsigned sleeps = fake_cv_sleep_count;

		if (phase == RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE) {
			sr_original_notice = sr_frame();
			if (!sr_stage(&staged))
				return;
			UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
				&staged, true, ++fake_pcm_clock_us));
			UT_ASSERT_EQ(sr_state->requester_settlement_intent.slot.state,
						 RESOURCE_X_INTENT_SLOT_EMPTY);
		}
		UT_ASSERT_EQ(sr_observe_writer(&wait), RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
		UT_ASSERT_EQ(wait.reason.decision, CLUSTER_PCM_DECISION_WAIT);
		if (wait.reason.decision != CLUSTER_PCM_DECISION_WAIT)
			return;
		UT_ASSERT_EQ(wait.reason.id, 2302);
		UT_ASSERT_EQ(wait.purpose, phase);
		UT_ASSERT_EQ(wait.sequence,
					 request_entry()->resource_x_bootstrap_round.request.assertion_sequence);
		fake_cv_sleep_hook = sr_finish_one_phase;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_prior_wait(&sr_native.tag, &wait, 9000000,
																	NULL, NULL),
					 RESOURCE_X_APPLY_REOBSERVE);
		UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
		UT_ASSERT(!fake_cv_timed_sleep_timed_out && fake_cv_sleep_hook == NULL);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 phase + 1);
	}
	fake_cv_watch = NULL;
}

UT_TEST(test_1510_waiter_with_wrong_original_session_cannot_park)
{
	EvidenceFixture f;
	ResourceXAcquireRoundWait wait;
	ClusterPcmResourceXBootstrapRound before;
	unsigned sleeps;

	UT_ASSERT(sr_start(&f, 2));
	if (!sr_arm())
		return;
	UT_ASSERT_EQ(sr_observe_writer(&wait), RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
	before = request_entry()->resource_x_bootstrap_round;
	sleeps = fake_cv_sleep_count;
	wait.master_session++;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_prior_wait(&sr_native.tag, &wait,
																fake_pcm_clock_us, NULL, NULL),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps);
	UT_ASSERT(memcmp(&before, &request_entry()->resource_x_bootstrap_round, sizeof(before)) == 0);
}

UT_TEST(test_1510_sent_notice_with_corrupt_original_payload_refuses_writer)
{
	EvidenceFixture f;
	ResourceXAcquireRoundWait wait;
	ResourceXIntentSlot staged;
	UT_ASSERT(sr_start(&f, 2));
	if (!sr_arm() || !sr_complete(false) || !sr_stage(&staged))
		return;
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			++fake_pcm_clock_us));
	sr_state->requester_settlement_intent.payload[0] ^= 1;
	UT_ASSERT_EQ(sr_observe_writer(&wait), RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT_EQ(wait.reason.decision, CLUSTER_PCM_DECISION_REFUSE);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE);
	UT_ASSERT_EQ(sr_state->requester_settlement_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
}

UT_TEST(test_source_read_arm_binds_S_and_X_original_image)
{
	for (int p = 2; p <= 3; p++) {
		EvidenceFixture f;
		ResourceXDeliveryClaim current;
		ResourceXAcquireReadReceipt receipt;
		UT_ASSERT(sr_start(&f, p));
		if (!sr_arm())
			continue;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_read_owner_exact(
						 &execution_claim, &prepared_episode, &current, &receipt),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(current.purpose, RESOURCE_X_DELIVERY_ACQUIRE_READ_ARMED);
		UT_ASSERT(memcmp(&sr_receipt, &receipt, sizeof(receipt)) == 0);
		UT_ASSERT_EQ(disk_reads, 0);
	}
}
UT_TEST(test_source_read_changed_I_is_refused_before_arming)
{
	for (int n = 0; n < 5; n++) {
		EvidenceFixture f;
		ClusterPcmResourceXBootstrapRound before;
		UT_ASSERT(sr_start(&f, 2));
		before = request_entry()->resource_x_bootstrap_round;
		if (n == 0)
			sr_receipt.page_lsn++;
		else if (n == 1)
			sr_receipt.page_scn++;
		else if (n == 2)
			sr_receipt.page_crc32c++;
		else if (n == 3)
			sr_receipt.decision_crc32c++;
		else
			sr_receipt.authority_generation++;
		UT_ASSERT(cluster_pcm_lock_resource_x_requester_acquire_read_arm_exact(
					  &execution_claim, &prepared_episode, &sr_receipt)
				  != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(memcmp(&before, &request_entry()->resource_x_bootstrap_round, sizeof(before))
				  == 0);
	}
}
UT_TEST(test_source_read_completion_and_notice_keep_all_of_A)
{
	for (int p = 2; p <= 3; p++) {
		EvidenceFixture f;
		ResourceXDecodedFrame notice;
		UT_ASSERT(sr_start(&f, p));
		if (!sr_arm())
			continue;
		UT_ASSERT(sr_complete(true));
		notice = sr_frame();
		UT_ASSERT_EQ(notice.payload_bytes, RESOURCE_X_SOURCE_COMPLETE_V11_BYTES);
		UT_ASSERT_EQ(notice.body.acquire_completion.decision.holders[2].boot_incarnation,
					 input_grant.body.acquire_decision.holders[2].boot_incarnation);
		UT_ASSERT_EQ(notice.body.acquire_completion.decision.source_service_generation, 55);
		UT_ASSERT_EQ(notice.body.acquire_completion.page_crc32c, sr_receipt.page_crc32c);
	}
}
UT_TEST(test_handoff_observes_occupied_settlement_without_changing_it)
{
	EvidenceFixture f;
	ResourceXSettlementSlotObservation observation = { -1, 0, 0 };
	ResourceXDeliveryClaim current;
	ResourceXAcquireReadReceipt receipt;
	ResourceXIntentSlot *slot;

	UT_ASSERT(sr_start(&f, 3));
	if (!sr_arm())
		return;
	sr_native.generation++;
	sr_native.flags = 0;
	sr_native.pcm_state = PCM_STATE_S;
	sr_native.buffer_type = BUF_TYPE_SCUR;
	sr_native.semantic_buf_state = BM_TAG_VALID | BM_VALID;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_read_complete_exact(
					 &execution_claim, &prepared_episode, &sr_receipt, &sr_native),
				 RESOURCE_X_APPLY_APPLIED);
	slot = &sr_state->requester_settlement_intent.slot;
	for (int state = RESOURCE_X_INTENT_SLOT_ARMED; state <= RESOURCE_X_INTENT_SLOT_STAGED;
		 state++) {
		slot->state = state;
		slot->logical_generation = 1628;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_read_close_observe_slot_exact(
						 &execution_claim, &prepared_episode, &current, &receipt, &observation),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(observation.state, state);
		UT_ASSERT_EQ(observation.occupant_request, 1628);
		UT_ASSERT_EQ(observation.new_request,
					 execution_claim.observation.request.assertion_sequence);
		observation.state = -1;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_requester_acquire_read_handoff_observed_exact(
				&execution_claim, &prepared_episode, &sr_receipt, &sr_native, &observation),
			RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT_EQ(observation.state, state);
		UT_ASSERT_EQ(observation.occupant_request, 1628);
		UT_ASSERT_EQ(observation.new_request,
					 execution_claim.observation.request.assertion_sequence);
		UT_ASSERT_EQ(slot->state, state);
		UT_ASSERT_EQ(slot->logical_generation, 1628);
	}
}
UT_TEST(test_source_read_ACK_then_callback_settles_exactly_once)
{
	EvidenceFixture f;
	ResourceXIntentSlot staged;
	ResourceXDecodedFrame notice;
	UT_ASSERT(sr_start(&f, 3));
	if (!sr_arm())
		return;
	UT_ASSERT(sr_complete(true));
	notice = sr_frame();
	if (!sr_stage(&staged))
		return;
	UT_ASSERT_EQ(sr_ack(notice, true), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(sr_state->requester_settlement_intent.slot.state, RESOURCE_X_INTENT_SLOT_STAGED);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_CONSUMED);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
	UT_ASSERT_EQ(sr_ack(notice, true), RESOURCE_X_APPLY_DUPLICATE);
}
UT_TEST(test_source_read_callback_before_ACK_keeps_logical_debt)
{
	EvidenceFixture f;
	ResourceXIntentSlot staged;
	ResourceXDecodedFrame notice;
	UT_ASSERT(sr_start(&f, 2));
	if (!sr_arm())
		return;
	UT_ASSERT(sr_complete(true));
	notice = sr_frame();
	if (!sr_stage(&staged))
		return;
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE);
	UT_ASSERT_EQ(sr_ack(notice, false), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
}

/* A reverse master ACK must keep its original DATA carrier across a PCM
 * heartbeat slot publication and wake an enrolled S-barrier waiter. */
static void
sr_publish_slot_generation(int32 node, unsigned read)
{
	UT_ASSERT_EQ(node, 0);
	if (read == 2)
		auth_slot_generation++;
}

extern int (*cluster_unit_wait_latch_hook)(Latch *, int, long, uint32);
static ResourceXDecodedFrame *sr_waiting_ack;
static ClusterICEnvelope *sr_waiting_env;

static int
sr_deliver_ack_to_waiter(Latch *latch, int events, long timeout, uint32 event)
{
	unsigned wakes = source_drain_latch_wakes;

	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_S_BARRIER);
	UT_ASSERT_EQ(timeout, -1);
	UT_ASSERT((events & WL_LATCH_SET) && !(events & WL_TIMEOUT));
	UT_ASSERT(fake_cv_prepared_on == &request_entry()->wait_cv);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	cluster_unit_wait_latch_hook = NULL;
	prior_test_blocked_latch = latch;
	UT_ASSERT_EQ(settle_gcs(sr_waiting_ack, sr_waiting_env), RESOURCE_X_APPLY_APPLIED);
	prior_test_blocked_latch = NULL;
	UT_ASSERT(source_drain_latch_wakes > wakes && source_drain_woken_latch == latch);
	return WL_LATCH_SET;
}

UT_TEST(test_source_read_reverse_ACK_keeps_original_DATA_across_PCM_slot_publication)
{
	EvidenceFixture f;
	ResourceXIntentSlot staged;
	ResourceXDecodedFrame ack;
	ClusterICEnvelope env = { .msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE,
							  .source_node_id = 0,
							  .dest_node_id = 1,
							  .epoch = 17,
							  .payload_length = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES };
	const BufferTag *tag;
	unsigned broadcasts;

	if (!sr_start(&f, 2) || !sr_arm() || !sr_complete(true)) {
		UT_ASSERT(false);
		return;
	}
	ack = sr_frame();
	ack.common.action_node = env.source_node_id;
	ack.common.outcome = RESOURCE_X_OUTCOME_DUPLICATE;
	ack.common.sender_connection_generation = 71;
	UT_ASSERT(sr_wire(&ack));
	if (!sr_stage(&staged))
		return;
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			++fake_pcm_clock_us));
	tag = &ack.common.logical_assertion.resource;
	UT_ASSERT(cluster_pcm_lock_resource_x_requester_s_barrier_active_exact(tag));
	settle_data_env = &env;
	memset(&settle_data_fence, 0, sizeof(settle_data_fence));
	settle_gap_sample = settle_samples = settle_deferrals = settle_latch_wakes = 0;
	auth_slot_reads = 0;
	auth_observation_hook = sr_publish_slot_generation;
	UT_ASSERT_EQ(settle_gcs(&ack, &env), RESOURCE_X_APPLY_BAD_STATE);
	auth_observation_hook = NULL;
	UT_ASSERT_EQ(settle_deferrals, 1);
	UT_ASSERT_EQ(settle_latch_wakes, 1);
	UT_ASSERT(cluster_pcm_lock_resource_x_requester_s_barrier_active_exact(tag));

	if (settle_deferrals == 1) {
		broadcasts = fake_cv_broadcast_count;
		sr_waiting_ack = &ack;
		sr_waiting_env = &env;
		cluster_unit_wait_latch_hook = sr_deliver_ack_to_waiter;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_wait_s_barrier(tag), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(cluster_unit_wait_latch_hook == NULL && !fake_cv_prepared);
		cluster_unit_wait_latch_hook = NULL;
		sr_waiting_ack = NULL;
		sr_waiting_env = NULL;
		UT_ASSERT(fake_cv_broadcast_count > broadcasts);
		UT_ASSERT(!cluster_pcm_lock_resource_x_requester_s_barrier_active_exact(tag));
		UT_ASSERT_EQ(settle_gcs(&ack, &env), RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT_EQ(settle_deferrals, 1);
	}
	/* A different stable boot is a different sender, even on the same HELLO. */
	auth_peer_boot++;
	UT_ASSERT_EQ(settle_gcs(&ack, &env), RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(settle_deferrals, 1);
	settle_data_env = NULL;
}
UT_TEST(test_source_read_failed_callback_after_ACK_does_not_reoffer)
{
	EvidenceFixture f;
	ResourceXIntentSlot staged;
	ResourceXDecodedFrame notice;
	UT_ASSERT(sr_start(&f, 2));
	if (!sr_arm())
		return;
	UT_ASSERT(sr_complete(true));
	notice = sr_frame();
	if (!sr_stage(&staged))
		return;
	UT_ASSERT_EQ(sr_ack(notice, false), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, false,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(sr_state->requester_settlement_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
}
UT_TEST(test_source_read_NOT_ADMITTED_keeps_exact_original_offer)
{
	EvidenceFixture f;
	ResourceXIntentSlot before;
	UT_ASSERT(sr_start(&f, 2));
	if (!sr_arm())
		return;
	UT_ASSERT(sr_complete(true));
	before = sr_state->requester_settlement_intent.slot;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_outbound_intent_not_admitted_exact(
					 &before, ++fake_pcm_clock_us),
				 RESOURCE_X_INTENT_NOT_ADMITTED);
	UT_ASSERT_EQ(sr_state->requester_settlement_intent.slot.state, RESOURCE_X_INTENT_SLOT_ARMED);
	UT_ASSERT_EQ(sr_state->requester_settlement_intent.slot.logical_generation,
				 before.logical_generation);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.send.episode, 1);
}
UT_TEST(test_source_read_ACK_cannot_change_holder_or_I)
{
	for (int n = 0; n < 5; n++) {
		EvidenceFixture f;
		ResourceXDecodedFrame notice;
		ClusterPcmResourceXBootstrapRound before;
		UT_ASSERT(sr_start(&f, 2));
		if (!sr_arm())
			continue;
		UT_ASSERT(sr_complete(true));
		notice = sr_frame();
		before = request_entry()->resource_x_bootstrap_round;
		if (n == 0)
			notice.body.acquire_completion.decision.holders[2].boot_incarnation++;
		else if (n == 1)
			notice.body.acquire_completion.decision.holders[2].grant_generation++;
		else if (n == 2)
			notice.body.acquire_completion.page_lsn++;
		else if (n == 3)
			notice.body.acquire_completion.decision.episode.reservation_token++;
		else
			notice.body.acquire_completion.decision.source_service_generation++;
		UT_ASSERT(sr_ack(notice, false) != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(memcmp(&before, &request_entry()->resource_x_bootstrap_round, sizeof(before))
				  == 0);
	}
}
UT_TEST(test_source_read_verified_quiet_waits_for_exact_ACK_and_callback)
{
	EvidenceFixture f;
	ResourceXIntentSlot staged;
	ResourceXDecodedFrame notice;
	UT_ASSERT(sr_start(&f, 3));
	if (!sr_arm() || !sr_quiet(false))
		return;
	notice = sr_frame();
	UT_ASSERT_EQ(notice.common.outcome, RESOURCE_X_OUTCOME_QUIET);
	if (!sr_stage(&staged))
		return;
	UT_ASSERT_EQ(sr_ack(notice, true), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.has_acquire_intent, 1);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.has_acquire_intent, 0);
	UT_ASSERT(request_entry()->resource_x_bootstrap_round.highest_attempt_floor > 0);
}
UT_TEST(test_source_read_unarmed_quiet_never_claims_image_or_native_C)
{
	for (int p = 2; p <= 3; p++) {
		EvidenceFixture f;
		ResourceXDecodedFrame notice;
		UT_ASSERT(sr_start(&f, p));
		if (!sr_quiet(true))
			continue;
		notice = sr_frame();
		UT_ASSERT_EQ(notice.common.outcome, RESOURCE_X_OUTCOME_QUIET_NO_IMAGE);
		UT_ASSERT_EQ(notice.body.acquire_completion.native_generation,
					 prepared_episode.base_generation);
		UT_ASSERT_EQ(notice.body.acquire_completion.page_lsn, 0);
		UT_ASSERT_EQ(sr_ack(notice, false), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.has_acquire_intent, 0);
		UT_ASSERT_EQ(disk_reads, 0);
	}
}

/* These are the actual LMS payload and container validators, not a leaf
 * substituted for transport admission. The disk branch protects the existing
 * quiet ABI while the source branch uses the original full receipt owner. */
UT_TEST(test_source_read_actual_LMS_accepts_all_requester_receipt_shapes)
{
	for (int source = 0; source < 2; source++)
		for (int kind = 0; kind < 3; kind++) {
			EvidenceFixture f;
			ResourceXDecodedFrame frame;
			ResourceXIntentSlot slot;
			uint8 bytes[RESOURCE_X_SOURCE_COMPLETE_V11_BYTES];
			uint16 len;
			ResourceXWireReject reject;
			if (source) {
				UT_ASSERT(sr_start(&f, 2));
				if (!sr_arm() || !sr_complete(true)) {
					UT_ASSERT(false);
					continue;
				}
				frame = sr_frame();
				slot = sr_state->requester_settlement_intent.slot;
			} else {
				UT_ASSERT(done_start(&f));
				UT_ASSERT_EQ(done_run(), RESOURCE_X_APPLY_APPLIED);
				frame = done_frame();
				slot = done_intent->slot;
			}
			if (kind) {
				frame.common.outcome
					= kind == 1 ? RESOURCE_X_OUTCOME_QUIET : RESOURCE_X_OUTCOME_QUIET_NO_IMAGE;
				frame.body.acquire_completion.native_generation = prepared_episode.base_generation;
				if (kind == 2)
					frame.body.acquire_completion.page_lsn = frame.body.acquire_completion.page_scn
						= frame.body.acquire_completion.page_crc32c = 0;
			}
			UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &frame,
													 bytes, sizeof(bytes), &len, &reject));
			UT_ASSERT(lms_outbound_resource_x_intent_valid(&slot));
			UT_ASSERT(lms_outbound_resource_x_intent_payload_valid(&slot, bytes));
			frame.common.outcome = kind == 0   ? RESOURCE_X_OUTCOME_DUPLICATE
								   : kind == 1 ? RESOURCE_X_OUTCOME_QUIET_RETIRED
											   : RESOURCE_X_OUTCOME_QUIET_NO_IMAGE_RETIRED;
			frame.common.action_node = frame.body.acquire_completion.decision.master_node;
			UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &frame,
													 bytes, sizeof(bytes), &len, &reject));
			UT_ASSERT(!lms_outbound_resource_x_intent_payload_valid(&slot, bytes));
		}
}
UT_TEST(test_source_read_LMS_preserves_master_disk_and_source_reverse_direction)
{
	for (int kind = 0; kind < 3; kind++) {
		EvidenceFixture f;
		ResourceXDecodedFrame frame;
		ResourceXIntentSlot slot;
		uint8 bytes[RESOURCE_X_SOURCE_COMPLETE_V11_BYTES];
		uint16 len;
		ResourceXWireReject reject;
		UT_ASSERT(done_start(&f));
		UT_ASSERT_EQ(done_run(), RESOURCE_X_APPLY_APPLIED);
		frame = done_frame();
		slot = done_intent->slot;
		frame.common.action_node = 0;
		frame.common.outcome = kind == 0   ? RESOURCE_X_OUTCOME_DUPLICATE
							   : kind == 1 ? RESOURCE_X_OUTCOME_QUIET_RETIRED
										   : RESOURCE_X_OUTCOME_QUIET_NO_IMAGE_RETIRED;
		if (kind)
			frame.body.acquire_completion.native_generation = prepared_episode.base_generation;
		if (kind == 2)
			frame.body.acquire_completion.page_lsn = frame.body.acquire_completion.page_scn
				= frame.body.acquire_completion.page_crc32c = 0;
		UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &frame,
												 bytes, sizeof(bytes), &len, &reject));
		slot.destination_node = 1;
		slot.body.owner_node = 0;
		slot.body.owner_kind = RESOURCE_X_INTENT_OWNER_MASTER_GRANT;
		slot.body.owner_generation = slot.authority_generation;
		cluster_node_id = 0;
		UT_ASSERT(lms_outbound_resource_x_intent_valid(&slot));
		UT_ASSERT(lms_outbound_resource_x_intent_payload_valid(&slot, bytes));
		slot.payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
		UT_ASSERT(lms_outbound_resource_x_intent_valid(&slot));
		slot.payload_bytes--;
		UT_ASSERT(!lms_outbound_resource_x_intent_valid(&slot));
		cluster_node_id = 1;
	}
}
UT_TEST(test_source_read_ACK_domain_changes_leave_exact_debt)
{
	for (int n = 0; n < 8; n++) {
		EvidenceFixture f;
		ResourceXDecodedFrame ack;
		ClusterPcmResourceXReadIntent before;
		int source = 0, master = 0;
		uint32 ingress = 61, master_ingress = 61;
		uint64 r4 = 77;
		UT_ASSERT(sr_start(&f, 3));
		if (!sr_arm() || !sr_complete(true)) {
			UT_ASSERT(false);
			continue;
		}
		ack = sr_frame();
		before = sr_state->requester_settlement_intent;
		ack.common.action_node = 0;
		ack.common.outcome = RESOURCE_X_OUTCOME_DUPLICATE;
		if (n == 0)
			source = 2;
		else if (n == 1)
			master = 2;
		else if (n == 2)
			ingress++;
		else if (n == 3)
			master_ingress++;
		else if (n == 4)
			r4++;
		else if (n == 5)
			ack.common.resource_formation++;
		else if (n == 6)
			ack.common.master_session_incarnation++;
		else
			ack.body.acquire_completion.decision.episode.reservation_token++;
		UT_ASSERT(sr_wire(&ack));
		UT_ASSERT(cluster_pcm_lock_resource_x_requester_acquire_read_consumed_exact(
					  &ack, source, ingress, master, master_ingress, r4)
				  != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(memcmp(&before, &sr_state->requester_settlement_intent, sizeof(before)) == 0);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE);
	}
}
UT_TEST(test_source_read_snapshot_capacity_is_exact_and_no_other_owner_grows)
{
	EvidenceFixture f;
	ResourceXIntentSlot slot, before;
	uint8 bytes[RESOURCE_X_SOURCE_COMPLETE_V11_BYTES];
	UT_ASSERT(sr_start(&f, 2));
	if (!sr_arm() || !sr_complete(true)) {
		UT_ASSERT(false);
		return;
	}
	before = sr_state->requester_settlement_intent.slot;
	memset(&slot, 0x3B, sizeof(slot));
	memset(bytes, 0x3B, sizeof(bytes));
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_intent_snapshot_exact(&before, &slot, bytes,
																		 sizeof(bytes) - 1)
			  != RESOURCE_X_APPLY_APPLIED);
	for (unsigned n = 0; n < sizeof(bytes); n++)
		UT_ASSERT_EQ(bytes[n], 0x3B);
	UT_ASSERT(memcmp(&before, &sr_state->requester_settlement_intent.slot, sizeof(before)) == 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_outbound_intent_snapshot_exact(&before, &slot, bytes,
																			sizeof(bytes)),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(bytes, sr_state->requester_settlement_intent.payload, sizeof(bytes)) == 0);
	UT_ASSERT_EQ(sizeof(ClusterPcmResourceXControlIntent), 408);
	UT_ASSERT_EQ(sizeof(sr_state->deferred_settlement.payload),
				 RESOURCE_X_SOURCE_COMPLETE_V11_BYTES);
}

UT_TEST(test_source_read_global_probe_and_real_LMS_handoff_keep_full_receipt)
{
	EvidenceFixture f;
	ResourceXIntentSlot offered = { 0 }, staged;
	ResourceXAcquisitionRef delivery;
	ResourceXIntentProbeResult found = RESOURCE_X_INTENT_PROBE_IDLE;
	uint32 examined;
	uint8 bytes[RESOURCE_X_SOURCE_COMPLETE_V11_BYTES];
	UT_ASSERT(sr_start(&f, 3));
	if (!sr_arm() || !sr_complete(true)) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT(gcs_block_resource_x_payload_candidate(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE,
													 sizeof(bytes)));
	for (int n = 0; n < 8 && found != RESOURCE_X_INTENT_PROBE_FOUND; n++) {
		found = cluster_pcm_lock_resource_x_outbound_work_probe_exact(
			4, &offered, bytes, sizeof(bytes), &examined, &delivery);
		if (found == RESOURCE_X_INTENT_PROBE_CORRUPT)
			break;
	}
	UT_ASSERT_EQ(found, RESOURCE_X_INTENT_PROBE_FOUND);
	if (found != RESOURCE_X_INTENT_PROBE_FOUND)
		return;
	UT_ASSERT_EQ(offered.payload_bytes, sizeof(bytes));
	UT_ASSERT(memcmp(bytes, sr_state->requester_settlement_intent.payload, sizeof(bytes)) == 0);
	UT_ASSERT_EQ(done_actual_lms_enqueue(0, &offered, 51, 9999), CLUSTER_LMS_ENQUEUE_ADMITTED);
	UT_ASSERT_EQ(request_shared.rings[0].count, 1);
	memcpy(&staged, request_shared.rings[0].ring[0].payload, sizeof(staged));
	UT_ASSERT_EQ(staged.state, RESOURCE_X_INTENT_SLOT_STAGED);
	UT_ASSERT_EQ(staged.payload_bytes, sizeof(bytes));
	UT_ASSERT_EQ(sr_ack(sr_frame(), true), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
}


/* These are the two exact entry-record cuts supplied by the holder owner.
 * The native snapshots here are explicit inputs, like sr_start above. */
static void
sr_borrow(ClusterPcmResourceXBootstrapRound *round, bool completed)
{
	round->preempting_block = round->request;
	round->preempting_block.logical_assertion.requester_node = 2;
	round->preempting_block.action_node = cluster_node_id;
	round->preempting_block.authority_generation = 10000;
	round->preempting_binding = 40;
	round->preempting_order = 39;
	round->preempted_base = request_base;
	round->preempted_base.reservation_token = round->acquire_intent.reservation_token;
	round->preempted_base.flags = completed ? 0 : PCM_OWN_FLAG_GRANT_PENDING;
	if (completed) {
		round->preempted_base.generation++;
		round->preempted_base.pcm_state = PCM_STATE_N;
		round->preempted_base.buffer_type = BUF_TYPE_CURRENT;
	}
}

UT_TEST(test_displaced_S_X_wait_seal_requires_exact_resumed_N)
{
	EvidenceFixture f;
	ResourceXDeliveryClaim claim;
	ResourceXAcquireReadReceipt receipt;
	ClusterPcmOwnSnapshot native;
	ClusterPcmResourceXBootstrapRound *round;
	UT_ASSERT(input_begin(&f, 1, 3));
	round = &request_entry()->resource_x_bootstrap_round;
	sr_borrow(round, false);
	native = round->preempted_base;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_wait_seal_exact(
					 &input_observation, &f.request.body.acquire_intent, 0, &native, &claim),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(round->delivery_executor_purpose, 0);
	sr_borrow(round, true);
	native = round->preempted_base;
	native.flags = PCM_OWN_FLAG_GRANT_PENDING;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_wait_seal_exact(
					 &input_observation, &f.request.body.acquire_intent, 0, &native, &claim),
				 RESOURCE_X_APPLY_STALE);
	native.reservation_token++;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_wait_seal_exact(
					 &input_observation, &f.request.body.acquire_intent, 0, &native, &claim),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(claim.target.generation, native.generation);
	UT_ASSERT_EQ(claim.target.reservation_token, native.reservation_token);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_wait_observe_exact(
					 &input_observation, &f.request.body.acquire_intent, &claim, &receipt),
				 RESOURCE_X_APPLY_APPLIED);
	native.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_wait_quiet_exact(
					 &claim, &f.request.body.acquire_intent, &receipt, &native),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(round->send.episode, 1);
}

static void
sr_displaced_settle(ClusterPcmResourceXBootstrapRound *round, const ClusterPcmOwnSnapshot *native)
{
	ResourceXAcquisitionRef cached, delivery;
	ResourceXIntentSlot offered = { 0 }, staged;
	ResourceXIntentProbeResult found = RESOURCE_X_INTENT_PROBE_IDLE;
	ResourceXDecodedFrame done, release;
	ResourceXWireReject reject;
	ResourceXLocalOwnerHandle owner;
	uint8 bytes[RESOURCE_X_SOURCE_COMPLETE_V11_BYTES];
	uint32 examined;

	for (int i = 0; i < 8 && found != RESOURCE_X_INTENT_PROBE_FOUND; i++) {
		found = cluster_pcm_lock_resource_x_outbound_work_probe_exact(
			4, &offered, bytes, sizeof(bytes), &examined, &delivery);
		if (found == RESOURCE_X_INTENT_PROBE_CORRUPT)
			break;
	}
	UT_ASSERT_EQ(found, RESOURCE_X_INTENT_PROBE_FOUND);
	if (found != RESOURCE_X_INTENT_PROBE_FOUND)
		return;
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, bytes,
											 offered.payload_bytes, &done, &reject));
	UT_ASSERT_EQ(done.body.acquire_completion.native_generation, native->generation);
	UT_ASSERT(memcmp(&done.body.acquire_completion.decision.episode, &round->acquire_intent,
					 sizeof(round->acquire_intent))
			  == 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_outbound_intent_stage_capture_exact(
					 &offered, ++fake_pcm_clock_us, &staged),
				 RESOURCE_X_INTENT_STAGED);
	auth_peer_boot = 31; /* Next ingress is the authenticated master. */
	UT_ASSERT_EQ(sr_ack(done, false), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(round->delivery_executor_purpose, RESOURCE_X_DELIVERY_ACQUIRE_READ_CONSUMED);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(round->delivery_executor_purpose, RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
	UT_ASSERT_EQ(sr_ack(done, false), RESOURCE_X_APPLY_DUPLICATE);
	ClusterWriterFailure cause = { 0 };
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &round->request.logical_assertion, 0, 17, 31, 77, native->generation - 1,
					 &cached, &cause),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(cause.predicate && strcmp(cause.predicate, "cached_ownership_generation") == 0);
	UT_ASSERT_EQ(cause.actual, native->generation);
	UT_ASSERT_EQ(cause.expected, native->generation - 1);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
			&round->request.logical_assertion, 0, 17, 31, 77, native->generation, &cached, NULL),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(stop_pcm_poll(false, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_target_evict_prepare_exact(
					 &native->tag, 0, 17, 31, 77, native->generation, native->reservation_token,
					 round->requester_sender_connection_generation, MyProc->pgprocno, &release,
					 &owner),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_target_evict_commit_exact(&release, 0, 77,
																	   native->generation, &owner),
				 RESOURCE_X_APPLY_APPLIED);
}

UT_TEST(test_displaced_S_X_disk_and_remote_use_one_original_E_through_T3_and_DONE)
{
	for (int profile = 1; profile <= 5; profile += 4) {
		EvidenceFixture f;
		ResourceXDeliveryClaim claim, prepared, execution;
		ResourceXDecodedFrame grant, image;
		ResourceXRequesterJoinSnapshot join;
		ResourceXBufferInstallProof installed = { 0 };
		ResourceXBufferActivationProof activated = { 0 };
		ResourceXAcquireReadReceipt receipt = { 0 };
		ResourceXAcquisitionRef ref;
		ClusterPcmOwnSnapshot native;
		ClusterPcmResourceXBootstrapRound *round;
		const ResourceXDecodedAcquireIntent *e = &f.request.body.acquire_intent;
		UT_ASSERT(input_begin(&f, profile, 3));
		UT_ASSERT(cluster_pcm_lock_resource_x_requester_send_complete_exact(&f.ticket, true,
																			++fake_pcm_clock_us));
		input_complete(&f, profile);
		round = &request_entry()->resource_x_bootstrap_round;
		sr_borrow(round, false);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_claim_exact(
						 &input_observation, e, &grant, &image, &join, &claim),
					 RESOURCE_X_APPLY_LOCAL_WAIT);
		if (round->delivery_executor_purpose != 0)
			continue;
		sr_borrow(round, true);
		if (cluster_pcm_lock_resource_x_requester_acquire_claim_exact(&input_observation, e, &grant,
																	  &image, &join, &claim)
			!= RESOURCE_X_APPLY_APPLIED) {
			UT_ASSERT(false);
			continue;
		}
		UT_ASSERT_EQ(claim.target.generation, e->base_generation + 1);
		UT_ASSERT_EQ(claim.target.reservation_token, e->reservation_token + 1);
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_requester_acquire_stage_begin_exact(&claim, e, &prepared),
			RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_execute_begin_exact(
						 &prepared, e, &grant, &image, &join, &execution),
					 RESOURCE_X_APPLY_APPLIED);
		receipt.authority_generation = grant.common.authority_generation;
		receipt.decision_crc32c = grant.common.semantic_crc32c;
		if (profile == 5) {
			const ResourceXDecodedImageEnvelope *i = &image.body.acquire_image.original_image;
			receipt.page_lsn = PageGetLSN((Page)i->page_bytes);
			receipt.page_scn = ((PageHeader)i->page_bytes)->pd_block_scn;
			receipt.page_crc32c = i->page_checksum;
		}
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_requester_acquire_read_arm_exact(&execution, e, &receipt),
			RESOURCE_X_APPLY_APPLIED);
		ref.assertion = round->request.logical_assertion;
		ref.formation = round->resource_formation;
		ref.acquisition_generation = round->request.assertion_sequence;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_t1_grant_delivery_exact(&ref, &execution),
					 RESOURCE_X_APPLY_APPLIED);
		installed.ownership_generation = e->base_generation + 2;
		installed.writer_activation_token = e->reservation_token;
		installed.resource_x_activation_generation = ref.acquisition_generation;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_apply_delivery_exact(&ref, &installed,
																				&execution),
					 RESOURCE_X_APPLY_STALE);
		installed.writer_activation_token++;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_apply_delivery_exact(&ref, &installed,
																				&execution),
					 RESOURCE_X_APPLY_APPLIED);
		activated.ownership_generation = installed.ownership_generation;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_activate_delivery_exact(&ref, &activated,
																				   &execution),
					 RESOURCE_X_APPLY_APPLIED);
		native = round->preempted_base;
		native.generation = activated.ownership_generation;
		native.reservation_token++;
		native.pcm_state = PCM_STATE_X;
		native.buffer_type = BUF_TYPE_XCUR;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_read_complete_exact(
						 &execution, e, &receipt, &native),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_read_handoff_exact(
						 &execution, e, &receipt, &native),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(round->send.episode, 1);
		UT_ASSERT_EQ(round->cached_ownership_generation, native.generation);
		UT_ASSERT(memcmp(&round->acquire_intent, e, sizeof(*e)) == 0);
		sr_displaced_settle(round, &native);
	}
}

int
main(void)
{
	UT_PLAN(22);
	UT_RUN(test_1510_waiter_with_wrong_original_session_cannot_park);
	UT_RUN(test_1510_resident_writer_wakes_at_each_original_read_completion);
	UT_RUN(test_1510_sent_notice_with_corrupt_original_payload_refuses_writer);
	UT_RUN(test_displaced_S_X_wait_seal_requires_exact_resumed_N);
	UT_RUN(test_displaced_S_X_disk_and_remote_use_one_original_E_through_T3_and_DONE);
	UT_RUN(test_source_read_arm_binds_S_and_X_original_image);
	UT_RUN(test_source_read_changed_I_is_refused_before_arming);
	UT_RUN(test_source_read_completion_and_notice_keep_all_of_A);
	UT_RUN(test_handoff_observes_occupied_settlement_without_changing_it);
	UT_RUN(test_source_read_ACK_then_callback_settles_exactly_once);
	UT_RUN(test_source_read_callback_before_ACK_keeps_logical_debt);
	UT_RUN(test_source_read_reverse_ACK_keeps_original_DATA_across_PCM_slot_publication);
	UT_RUN(test_source_read_failed_callback_after_ACK_does_not_reoffer);
	UT_RUN(test_source_read_NOT_ADMITTED_keeps_exact_original_offer);
	UT_RUN(test_source_read_ACK_cannot_change_holder_or_I);
	UT_RUN(test_source_read_verified_quiet_waits_for_exact_ACK_and_callback);
	UT_RUN(test_source_read_unarmed_quiet_never_claims_image_or_native_C);
	UT_RUN(test_source_read_actual_LMS_accepts_all_requester_receipt_shapes);
	UT_RUN(test_source_read_LMS_preserves_master_disk_and_source_reverse_direction);
	UT_RUN(test_source_read_ACK_domain_changes_leave_exact_debt);
	UT_RUN(test_source_read_snapshot_capacity_is_exact_and_no_other_owner_grows);
	UT_RUN(test_source_read_global_probe_and_real_LMS_handoff_keep_full_receipt);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

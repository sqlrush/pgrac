/*-------------------------------------------------------------------------
 * test_cluster_resource_x_x_source_carrier.c
 *    X-to-S native receipts and independent PI/transport owners.
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_resource_x_x_source_carrier.c
 * NOTES
 *    Exact native completion, authenticated peers and typed DATA proofs are
 *    explicit input seams. This does not qualify an ordinary native caller.
 *-------------------------------------------------------------------------
 */
#include "test_cluster_resource_x_pi_fixture.inc"

static bool
xs_publish(PiFixture *f)
{
	CleanFixture *s = &f->source;
	ResourceXApplyResult result = cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
		&s->block, 0, 7, &s->prepared, &s->finished);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	return result == RESOURCE_X_APPLY_APPLIED;
}

static bool
xs_start(PiFixture *f, bool send)
{
	CleanFixture *s = &f->source;
	if (!pi_start_mode(f, false, 0, PCM_STATE_X) || !xs_publish(f))
		return false;
	if (send) {
		clean_send(&s->m.state->holder_status_intent.slot);
		clean_send(&s->m.state->holder_image_intent);
	}
	return true;
}

static bool
xs_master_ready(PiFixture *f, int outcome, ResourceXDecodedFrame *request)
{
	CleanFixture *s = &f->source;
	s->done.common.outcome = outcome;
	if (outcome != RESOURCE_X_OUTCOME_OK)
		s->done.body.acquire_completion.native_generation
			= s->done.body.acquire_completion.decision.episode.base_generation;
	if (outcome == RESOURCE_X_OUTCOME_QUIET_NO_IMAGE) {
		s->done.body.acquire_completion.page_lsn = s->done.body.acquire_completion.page_scn = 0;
		s->done.body.acquire_completion.page_crc32c = 0;
	}
	UT_ASSERT(source_done_encode(&s->done));
	if (!source_done_keep(&s->m, &s->done))
		return false;
	UT_ASSERT_EQ(source_apply(&s->ack, 0), RESOURCE_X_APPLY_APPLIED);
	source_done_callback(&s->m, true);
	return clean_arm(s, request);
}

UT_TEST(test_x_source_publishes_the_original_native_handoff_and_wal_lower)
{
	PiFixture f;
	ClusterPcmResourceXPiCarrier before;
	ClusterPageWalBindingV1 first;
	if (!xs_start(&f, false))
		return;
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&f.source.m.state->pi_carrier.completed,
												   &f.source.finished));
	UT_ASSERT_EQ(f.source.prepared.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(f.source.finished.generation, f.source.prepared.generation + 1);
	UT_ASSERT_EQ(f.source.ack.body.acquire_witness.original_ack.flags,
				 RESOURCE_X_COMMON_FLAG_PI_ESTABLISHED);
	UT_ASSERT(cluster_page_wal_ref_read_v1(
		&f.source.m.state->pi_carrier.first, BufTagGetRelFileLocator(&f.local.resource),
		f.local.resource.forkNum, f.local.resource.blockNum, &first));
	UT_ASSERT(cluster_page_wal_same_mutation_v1(&first, &f.first));
	before = f.source.m.state->pi_carrier;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.source.block, 0, 7, &f.source.prepared, &f.source.finished),
				 RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT(memcmp(&before, &f.source.m.state->pi_carrier, sizeof(before)) == 0);
	pi_end();
}

UT_TEST(test_x_source_only_exact_x_to_s_can_publish)
{
	for (int fault = 0; fault < 5; fault++) {
		PiFixture f;
		ClusterPcmResourceXMasterState before;
		if (!pi_start_mode(&f, false, 0, PCM_STATE_X))
			return;
		before = *f.source.m.state;
		switch (fault) {
		case 0:
			f.source.finished.generation--;
			break;
		case 1:
			f.source.finished.reservation_token++;
			break;
		case 2:
			f.source.finished.pcm_state = PCM_STATE_X;
			break;
		case 3:
			f.source.finished.flags = PCM_OWN_FLAG_REVOKING;
			break;
		case 4:
			f.source.finished.semantic_buf_state |= BM_IO_ERROR;
			break;
		}
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
						 &f.source.block, 0, 7, &f.source.prepared, &f.source.finished),
					 RESOURCE_X_APPLY_STALE);
		UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
		pi_end();
	}
}

UT_TEST(test_x_source_pi_and_transport_retire_in_both_orders)
{
	for (int structural = 0; structural < 2; structural++)
		for (int pi_first = 0; pi_first < 2; pi_first++) {
			PiFixture f;
			ResourceXDecodedFrame request;
			ClusterPcmLocalPiSnapshotV1 after;
			if (!xs_start(&f, true))
				return;
			request = pi_request(&f);
			if (pi_first) {
				local_pi_covered = true;
				UT_ASSERT(pi_retire(&f, structural));
				UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 0);
				UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 1);
			}
			UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
			if (!pi_first) {
				UT_ASSERT_EQ(f.source.m.state->holder_image.valid,
							 RESOURCE_X_HOLDER_PAIR_PUBLISHED);
				UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.local.resource, &after));
				UT_ASSERT(memcmp(&after, &f.local, sizeof(after)) == 0);
				local_pi_covered = true;
				UT_ASSERT(pi_retire(&f, structural));
			}
			UT_ASSERT_EQ(f.source.m.state->holder_image.valid, 0);
			UT_ASSERT_EQ(f.source.m.state->holder_status_intent.slot.kind,
						 RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
			clean_send(&f.source.m.state->holder_status_intent.slot);
			pi_end();
		}
}

UT_TEST(test_x_source_complete_master_chain_records_one_downgrade_for_every_outcome)
{
	for (int result = 0; result < 3; result++) {
		PiFixture f;
		ResourceXDecodedFrame request = { 0 }, ack;
		ResourceXMasterSnapshot out;
		ClusterPcmResourceXPiCarrier carrier;
		ResourceXHolderGrantProvenance source_grant;
		struct StopPcmEntryLayout *entry;
		uint64 transitions;
		int outcome = result == 0	? RESOURCE_X_OUTCOME_OK
					  : result == 1 ? RESOURCE_X_OUTCOME_QUIET
									: RESOURCE_X_OUTCOME_QUIET_NO_IMAGE;
		if (!xs_start(&f, true) || !xs_master_ready(&f, outcome, &request))
			return;
		entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
		source_grant = f.source.m.state->holder_grants[0];
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_X);
		UT_ASSERT_EQ(entry->x_holder_node, 0);
		transitions = pg_atomic_read_u64(&entry->transition_count_local);
		clean_send(&f.source.m.state->source_settlement.intent.slot);
		UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
		carrier = f.source.m.state->pi_carrier;
		ack = clean_decode(f.source.m.state->holder_status_intent.payload,
						   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
					 RESOURCE_X_APPLY_APPLIED);
		clean_send(&f.source.m.state->holder_status_intent.slot);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_S);
		UT_ASSERT_EQ(entry->x_holder_node, -1);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->s_holders_bitmap), result == 0 ? 3 : 1);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pi_holders_bitmap), 1);
		UT_ASSERT_EQ(pg_atomic_read_u64(&entry->transition_count_local),
					 transitions + (result == 0 ? 2 : 1));
		UT_ASSERT(memcmp(&source_grant, &f.source.m.state->holder_grants[0], sizeof(source_grant))
				  == 0);
		UT_ASSERT(memcmp(&carrier, &f.source.m.state->pi_carrier, sizeof(carrier)) == 0);
		UT_ASSERT_EQ(f.source.m.state->acquire_ack_connections[0], 0);
		clean_send(&f.source.m.state->grant_intent.slot);
		UT_ASSERT_EQ(f.source.m.state->deferred_settlement.present, 0);
		UT_ASSERT_EQ(source_done_receive(&f.source.done), RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT_EQ(pg_atomic_read_u64(&entry->transition_count_local),
					 transitions + (result == 0 ? 2 : 1));
		pi_end();
	}
}

UT_TEST(test_x_source_original_sends_and_ack_gate_directory_downgrade)
{
	PiFixture f;
	ResourceXDecodedFrame request = { 0 }, ack;
	ResourceXMasterSnapshot out;
	struct StopPcmEntryLayout *entry;
	if (!xs_start(&f, false) || !xs_master_ready(&f, RESOURCE_X_OUTCOME_OK, &request))
		return;
	entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
	clean_send(&f.source.m.state->source_settlement.intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_LOCAL_WAIT);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(entry->x_holder_node, 0);
	clean_send(&f.source.m.state->holder_image_intent);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(entry->x_holder_node, 0);
	ack = clean_decode(f.source.m.state->holder_status_intent.payload,
					   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(entry->x_holder_node, -1);
	pi_end();
}

UT_TEST(test_x_source_retired_pi_still_requires_an_exact_native_transport_receipt)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	if (!pi_start_mode(&f, false, 0, PCM_STATE_X))
		return;
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f, false));
	if (!xs_publish(&f))
		return;
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 1);
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&f.source.m.state->pi_carrier.completed,
												   &f.source.finished));
	clean_send(&f.source.m.state->holder_status_intent.slot);
	clean_send(&f.source.m.state->holder_image_intent);
	request = pi_request(&f);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.source.m.state->holder_image.valid, 0);
	pi_end();
}

UT_TEST(test_x_source_late_old_publication_cannot_revive_transport)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	ClusterPcmResourceXPiCarrier before;
	if (!xs_start(&f, true))
		return;
	request = pi_request(&f);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	before = f.source.m.state->pi_carrier;
	clean_send(&f.source.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.source.block, 0, 7, &f.source.prepared, &f.source.finished),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(memcmp(&before, &f.source.m.state->pi_carrier, sizeof(before)) == 0);
	pi_end();
}

UT_TEST(test_x_source_pi_only_body_remains_visible_to_membership_and_wal_floor)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	ClusterPcmLocalPiFloorV1 floor;
	ResourceXReconfigToken token;
	ResourceXReconfigBatch batch;
	ResourceXReconfigResult result = RESOURCE_X_RECONFIG_MORE;
	ClusterPcmResourceXPiCarrier before;
	if (!xs_start(&f, true))
		return;
	request = pi_request(&f);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f.first.source, &floor));
	UT_ASSERT_EQ(floor.floor, 80);
	UT_ASSERT_EQ(floor.bounded, 2);
	before = f.source.m.state->pi_carrier;
	UT_ASSERT(cluster_resource_x_reconfig_freeze(17, 18, &token));
	for (int scan = 0;
		 scan < 8 && (result == RESOURCE_X_RECONFIG_MORE || result == RESOURCE_X_RECONFIG_RETRY);
		 scan++)
		result = cluster_resource_x_reconfig_sweep(&token, 4, &batch);
	UT_ASSERT_EQ(result, RESOURCE_X_RECONFIG_ORPHAN);
	UT_ASSERT(memcmp(&before, &f.source.m.state->pi_carrier, sizeof(before)) == 0);
	pi_end();
}

UT_TEST(test_x_source_both_directory_edges_fit_before_either_mutates)
{
	PiFixture f;
	ResourceXDecodedFrame request = { 0 }, ack;
	ResourceXMasterSnapshot out;
	ClusterPcmResourceXMasterState before;
	struct StopPcmEntryLayout *entry;
	if (!xs_start(&f, true) || !xs_master_ready(&f, RESOURCE_X_OUTCOME_OK, &request))
		return;
	clean_send(&f.source.m.state->source_settlement.intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	ack = clean_decode(f.source.m.state->holder_status_intent.payload,
					   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
	/* Exhaustion is an explicit input boundary, matched to the original head. */
	pg_atomic_write_u64(&entry->transition_count_local, UINT64_MAX - 2);
	f.source.m.state->requests[1].head_transition_generation = UINT64_MAX - 2;
	before = *f.source.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(entry->x_holder_node, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->s_holders_bitmap), 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&entry->transition_count_local), UINT64_MAX - 2);
	pg_atomic_write_u64(&entry->transition_count_local, UINT64_MAX - 3);
	f.source.m.state->requests[1].head_transition_generation = UINT64_MAX - 3;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(entry->x_holder_node, -1);
	UT_ASSERT_EQ(pg_atomic_read_u64(&entry->transition_count_local), UINT64_MAX - 1);
	pi_end();
}

UT_TEST(test_clean_x_source_keeps_native_transport_receipt_without_wal_debt)
{
	CleanFixture f;
	ResourceXDecodedFrame request;
	if (!clean_start_mode(&f, RESOURCE_X_OUTCOME_OK, true, true, PCM_STATE_X)
		|| !clean_arm(&f, &request))
		return;
	UT_ASSERT_EQ(f.m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(f.m.state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(f.m.state->pi_carrier.pi_revision, 0);
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&f.m.state->pi_carrier.completed, &f.finished));
	clean_send(&f.m.state->source_settlement.intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.m.state->holder_image.valid, 0);
	UT_ASSERT_EQ(f.m.state->holder_status_intent.slot.kind,
				 RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
}

/* The remote master decision and native source snapshot are fixture inputs.
 * Before accepting the forward, install the old holder via its own
 * direct-init request, authenticated bootstrap ACK and durable grant. */
static void
xs_install_known_new(const ResourceXDecodedFrame *forward)
{
	BufferTag tag = forward->common.logical_assertion.resource;
	const ResourceXDecodedAcquireDecision *a = &forward->body.acquire_decision;
	ResourceXAssertion assertion;
	ResourceXAcquisitionRef terminal, ref;
	ResourceXDecodedFrame request, ack, dispatch, grant, image;
	ResourceXRequesterJoinSnapshot join;
	ResourceXBufferInstallProof installed = { 0 };
	ResourceXBufferActivationProof activated = { 0 };
	uint64 authority = a->holders[cluster_node_id].grant_generation;

	UT_ASSERT(resource_x_assertion_init(&tag, cluster_node_id, &assertion));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_step_direct_init_exact(
					 &assertion, a->master_node, 17, forward->common.master_session_incarnation, 77,
					 51, 61, 9000000, 8900000, 100, 50, 900, 76, false, 0, &request, &terminal),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	ack = make_resource_x_bootstrap_ack_values(&request, authority - 1, 71);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_accept_ack_exact(
					 &ack, a->master_node, 61, 77, 110, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_ASSERT);
	ref = make_resource_x_acquisition_ref(tag, cluster_node_id, 17,
										  dispatch.common.assertion_sequence);
	make_resource_x_remote_join_pair(tag, cluster_node_id, &grant, &image);
	grant.common.base_authority_generation = authority - 1;
	grant.common.authority_generation = authority;
	grant.common.master_session_incarnation = forward->common.master_session_incarnation;
	grant.common.assertion_sequence = ref.acquisition_generation;
	grant.common.ordered_lane = dispatch.common.ordered_lane;
	grant.common.flags = 0;
	grant.body.authority_grant.final_authority_generation = authority;
	grant.body.authority_grant.requester_target_generation = ref.acquisition_generation;
	grant.body.authority_grant.source_carrier_generation = 0;
	grant.body.authority_grant.proof_kind = RESOURCE_X_PROOF_DURABLE_STORAGE;
	grant.body.authority_grant.source_disposition = RESOURCE_X_DISPOSITION_DURABLE_STORAGE;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_join_exact(&grant, a->master_node, &join),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_t1_grant_exact(&ref), RESOURCE_X_APPLY_APPLIED);
	installed.ownership_generation = 901;
	installed.writer_activation_token = 12;
	installed.resource_x_activation_generation = ref.acquisition_generation;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_apply_exact(&ref, &installed),
				 RESOURCE_X_APPLY_APPLIED);
	activated.ownership_generation = 901;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_activate_exact(&ref, &activated),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_lock_resource_x_bootstrap_round_cover_matches_exact(
		&ref, forward->common.master_session_incarnation, 77, 901));
}

static bool
xs_known_new_start(PiFixture *f, ResourceXDecodedFrame *settlement)
{
	bool started;

	pi_before_remote_forward = xs_install_known_new;
	started = pi_start_mode(f, true, 2, PCM_STATE_X);
	pi_before_remote_forward = NULL;
	if (!started)
		return false;
	*settlement = pi_request(f);
	/* Finish the independent physical notification of the original X. */
	if (f->source.m.state->requester_settlement_intent.slot.state == RESOURCE_X_INTENT_SLOT_ARMED)
		clean_send(&f->source.m.state->requester_settlement_intent.slot);
	return f->source.m.state != NULL;
}

UT_TEST(test_known_new_holder_full_forward_downgrade_retires_only_old_cover)
{
	for (unsigned fault = 0; fault < 7; fault++) {
		PiFixture f;
		ResourceXDecodedFrame settlement;
		struct StopPcmEntryLayout *entry;
		ClusterPcmResourceXBootstrapRound saved;
		ResourceXApplyResult result;

		if (!xs_known_new_start(&f, &settlement)) {
			pi_end();
			return;
		}
		entry = (void *)fake_pcm_entries.data[0];
		saved = entry->resource_x_bootstrap_round;
		UT_ASSERT_EQ(saved.cached_ownership_generation, f.source.prepared.generation);
		UT_ASSERT_EQ(saved.terminal_authority_generation,
					 settlement.body.acquire_completion.decision.holders[0].grant_generation);
		switch (fault) {
		case 1:
			entry->resource_x_bootstrap_round.cached_ownership_generation++;
			break;
		case 2:
			entry->resource_x_bootstrap_round.terminal_authority_generation++;
			break;
		case 3:
			entry->resource_x_bootstrap_round.master_session_incarnation++;
			break;
		case 4:
			entry->resource_x_bootstrap_round.r4_record_generation++;
			break;
		case 5:
			entry->resource_x_bootstrap_round.send.pending = 1;
			break;
		case 6:
			entry->resource_x_bootstrap_round.request.logical_assertion.resource.blockNum++;
			entry->resource_x_bootstrap_round.terminal_ref.assertion.resource.blockNum++;
			break;
		}
		result
			= cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&settlement, 2, 61);
		if (fault) {
			UT_ASSERT_EQ(result, fault == 5 ? RESOURCE_X_APPLY_LOCAL_WAIT : RESOURCE_X_APPLY_STALE);
			UT_ASSERT_EQ(f.source.m.state->settlement_retry.pending, fault == 5);
			UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 1);
			UT_ASSERT_EQ(f.source.m.state->holder_status_intent.slot.state,
						 RESOURCE_X_INTENT_SLOT_EMPTY);
			entry->resource_x_bootstrap_round = saved;
			result = cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&settlement,
																					  2, 61);
		}
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(entry->resource_x_bootstrap_round.phase, 0);
		UT_ASSERT_EQ(entry->resource_x_bootstrap_round.highest_attempt_floor,
					 saved.highest_attempt_floor);
		UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
		if (f.source.m.state->holder_status_intent.slot.state == RESOURCE_X_INTENT_SLOT_ARMED)
			clean_send(&f.source.m.state->holder_status_intent.slot);
		local_pi_covered = true;
		UT_ASSERT(pi_retire(&f, false));
		if (fault == 0) {
			UT_ASSERT_EQ(stop_pcm_poll(false, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
			UT_ASSERT_EQ(stop_pcm_poll(true, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
		}
		pi_end();
	}
}

static bool
xs_complete_invalidation(PiFixture *f, const ResourceXDecodedFrame *forward,
						 const ClusterPcmOwnSnapshot *blocked)
{
	ResourceXDecodedFrame block = *forward, grant, settlement = { 0 }, proof;
	ResourceXDecodedAcquireCompletion *c = &settlement.body.acquire_completion;
	ClusterPcmOwnSnapshot quiet;
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	uint16 length;
	ResourceXWireReject reject;

	quiet = *blocked;
	quiet.flags = 0;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(&block, 2, 7, blocked, &quiet),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_holder_status_exact(&block.common.logical_assertion, &proof),
		RESOURCE_X_APPLY_APPLIED);
	clean_send(&f->source.m.state->holder_status_intent.slot);
	clean_send(&f->source.m.state->holder_image_intent);
	grant = block;
	grant.kind = RESOURCE_X_WIRE_AUTHORITY_GRANT;
	grant.common.action_node = block.common.logical_assertion.requester_node;
	grant.common.sender_connection_generation = PGRAC_RESOURCE_X_RETAINED_SENDER_GENERATION;
	if (!cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant, bytes, sizeof(bytes),
										&length, &reject)
		|| !cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, bytes, length, &grant,
										   &reject))
		return false;
	settlement.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
	settlement.has_acquire_decision = true;
	settlement.payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	settlement.common = grant.common;
	settlement.common.action_node = 0;
	settlement.common.outcome = RESOURCE_X_OUTCOME_OK;
	c->decision = grant.body.acquire_decision;
	c->decision_crc32c = grant.common.semantic_crc32c;
	c->native_generation = c->decision.episode.base_generation + 1;
	c->page_lsn = 144;
	c->page_scn = proof.body.acquire_witness.original_proof.page_scn_lsn;
	c->page_crc32c = proof.body.acquire_witness.original_proof.page_checksum;
	if (!clean_encode(&settlement))
		return false;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&settlement, 2, 61),
		RESOURCE_X_APPLY_APPLIED);
	clean_send(&f->source.m.state->holder_status_intent.slot);
	return true;
}

static bool
xs_invalidate_downgraded_s(PiFixture *f)
{
	ResourceXDecodedFrame block = f->source.block;
	ResourceXDecodedAcquireDecision *a = &block.body.acquire_decision;
	ClusterPcmOwnSnapshot revoking = f->source.finished, blocked;
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	uint16 length;
	ResourceXWireReject reject;

	/* The old holder and its reader now both have S. Node 3 requests X
	 * and this same node supplies the page and its invalidation witness. */
	block.common.logical_assertion.requester_node = 3;
	block.common.assertion_sequence++;
	block.common.base_authority_generation = block.common.authority_generation++;
	block.common.target_mode = PCM_STATE_X;
	a->episode.requester_incarnation = 103;
	a->enqueue_order++;
	a->source_service_generation++;
	a->directory_mode = PCM_STATE_S;
	a->holders_bitmap = a->required_holders_bitmap = 3;
	a->holders[1].boot_incarnation
		= f->source.block.body.acquire_decision.episode.requester_incarnation;
	a->holders[1].grant_generation = block.common.base_authority_generation;
	if (!cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &block, bytes, sizeof(bytes),
										&length, &reject)
		|| !cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, length, &block,
										   &reject))
		return false;
	revoking.flags = PCM_OWN_FLAG_REVOKING;
	revoking.reservation_token++;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
					 &block, 2, 7, &revoking, f->source.page.data, NULL, 83, 61),
				 RESOURCE_X_APPLY_APPLIED);
	blocked = revoking;
	blocked.generation++;
	blocked.buffer_type = BUF_TYPE_PI;
	blocked.pcm_state = PCM_STATE_N;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(&block, 2, 7, &revoking,
																			&blocked),
				 RESOURCE_X_APPLY_APPLIED);
	return xs_complete_invalidation(f, &block, &blocked);
}

UT_TEST(test_known_new_downgraded_holder_accepts_resident_upgrade)
{
	PiFixture f;
	ResourceXDecodedFrame settlement, dispatch;
	ClusterPcmOwnSnapshot base;
	ResourceXDecodedAcquireIntent episode = { 0 };
	ResourceXAssertion assertion;
	ResourceXAcquisitionRef terminal;
	ResourceXBootstrapRoundAction action;

	if (!xs_known_new_start(&f, &settlement)) {
		pi_end();
		return;
	}
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&settlement, 2, 61),
		RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	base = f.source.finished;
	base.semantic_buf_state |= BM_TAG_VALID;
	episode.requester_incarnation = cluster_qvotec_get_self_incarnation();
	episode.backend_generation = 44;
	episode.backend_id = 1;
	episode.buffer_id = 7;
	episode.base_generation = base.generation;
	episode.reservation_token = base.reservation_token + 1;
	episode.cluster_epoch = 17;
	episode.r4_generation = 77;
	episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
	UT_ASSERT(resource_x_assertion_init(&base.tag, 0, &assertion));
	action = cluster_pcm_lock_resource_x_acquire_round_step_exact(
		&assertion, 2, 17, 777, 77, 51, 61, 9000000, 8900000, ++fake_pcm_clock_us, 50, &base,
		&episode, &dispatch, &terminal);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT(dispatch.common.assertion_sequence > 1);
	pi_end();
}

UT_TEST(test_known_new_downgraded_holder_invalidates_or_evicts_before_stop)
{
	for (int evict = 0; evict < 2; evict++) {
		PiFixture f;
		ResourceXDecodedFrame settlement;
		struct StopPcmEntryLayout *entry;
		BackendId backend = MyBackendId;

		if (!xs_known_new_start(&f, &settlement)) {
			pi_end();
			return;
		}
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&settlement, 2, 61),
			RESOURCE_X_APPLY_APPLIED);
		clean_send(&f.source.m.state->holder_status_intent.slot);
		local_pi_covered = true;
		UT_ASSERT(pi_retire(&f, false));
		if (evict) {
			/* Mapping removal and the remote master's RELEASE_S precede
			 * this holder-side eviction callback. */
			MyBackendId = 1;
			cluster_pcm_lock_retire_evicted_s(&f.source.finished.tag, 7, PCM_STATE_S,
											  f.source.finished.generation + 1,
											  f.source.finished.reservation_token + 1);
			MyBackendId = backend;
		} else {
			UT_ASSERT(xs_invalidate_downgraded_s(&f));
		}
		entry = (void *)fake_pcm_entries.data[0];
		UT_ASSERT_EQ(entry->resource_x_bootstrap_round.phase, 0);
		UT_ASSERT_EQ(stop_pcm_poll(false, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
		UT_ASSERT_EQ(stop_pcm_poll(true, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
		pi_end();
	}
}


UT_TEST(test_known_new_remote_writer_retires_exact_X_to_N_cover)
{
	PiFixture f;
	struct StopPcmEntryLayout *entry;
	bool started;

	pi_before_remote_forward = xs_install_known_new;
	started = pi_start_target(&f, true, 2, PCM_STATE_X, PCM_STATE_X);
	pi_before_remote_forward = NULL;
	if (!started) {
		pi_end();
		return;
	}
	if (f.source.m.state->requester_settlement_intent.slot.state == RESOURCE_X_INTENT_SLOT_ARMED)
		clean_send(&f.source.m.state->requester_settlement_intent.slot);
	UT_ASSERT(xs_complete_invalidation(&f, &f.source.block, &f.source.finished));
	entry = (void *)fake_pcm_entries.data[0];
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.phase, 0);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.highest_attempt_floor, 1);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f, false));
	UT_ASSERT_EQ(stop_pcm_poll(true, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
	pi_end();
}
int
main(void)
{
	UT_PLAN(14);
	UT_RUN(test_known_new_holder_full_forward_downgrade_retires_only_old_cover);
	UT_RUN(test_known_new_downgraded_holder_accepts_resident_upgrade);
	UT_RUN(test_known_new_downgraded_holder_invalidates_or_evicts_before_stop);
	UT_RUN(test_known_new_remote_writer_retires_exact_X_to_N_cover);
	UT_RUN(test_x_source_publishes_the_original_native_handoff_and_wal_lower);
	UT_RUN(test_x_source_only_exact_x_to_s_can_publish);
	UT_RUN(test_x_source_pi_and_transport_retire_in_both_orders);
	UT_RUN(test_x_source_complete_master_chain_records_one_downgrade_for_every_outcome);
	UT_RUN(test_x_source_original_sends_and_ack_gate_directory_downgrade);
	UT_RUN(test_x_source_retired_pi_still_requires_an_exact_native_transport_receipt);
	UT_RUN(test_x_source_late_old_publication_cannot_revive_transport);
	UT_RUN(test_x_source_pi_only_body_remains_visible_to_membership_and_wal_floor);
	UT_RUN(test_x_source_both_directory_edges_fit_before_either_mutates);
	UT_RUN(test_clean_x_source_keeps_native_transport_receipt_without_wal_debt);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

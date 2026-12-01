/* Requester and master share their actual PCM entry. Only authenticated
 * environment, transport scheduling and storage leaves are controlled.
 * Author: SqlRush <sqlrush@gmail.com> */
#define NATIVE_MASTER_RESIDENT_WRITE_COMPOSITION
#include "test_cluster_native_master_fixture.inc"
#undef NATIVE_MASTER_RESIDENT_WRITE_COMPOSITION

static PublishFixture lm_master;
static int lm_mode;
static ResourceXIntentSlot lm_notice_slot, lm_grant_slot;
static bool (*lm_before_pick)(const ResourceXDecodedFrame *);
static bool lm_admit(const ResourceXDecodedFrame *request)
{
	ClusterICEnvelope env = {0}; ResourceXMasterSnapshot snapshot;
	ClusterPcmResourceXMasterRequest canonical = {0};
	unsigned matches = 0; Size offset;
	unsigned char *memory = (unsigned char *)fake_pcm_header.data;
	memset(&lm_master, 0, sizeof(lm_master)); lm_master.request = *request;
	env.msg_type = RESOURCE_X_MSG_ASSERT_X; env.epoch = 17;
	env.source_node_id = env.dest_node_id = 0; env.payload_length = request->payload_bytes;
	NM_REQUIRE(gcs_block_resource_x_bootstrapped_assert_ingress(&env, request, 1, &snapshot) == RESOURCE_X_APPLY_APPLIED);
	if (lm_before_pick != NULL)
		NM_REQUIRE(lm_before_pick(request));
	lm_master.work = bootstrap_next_work();
	NM_REQUIRE(acquire_canonical_resume(&lm_master.work) == RESOURCE_X_APPLY_APPLIED);
	lm_master.plan = decision_plan_read(&lm_master.work);
	canonical.base_authority_generation = lm_master.plan.input.canonical_base_generation;
	canonical.resource_formation = lm_master.work.request.resource_formation;
	canonical.master_session_incarnation = lm_master.work.request.master_session_incarnation;
	canonical.assertion_sequence = lm_master.work.request.assertion_sequence;
	canonical.enqueue_order = lm_master.work.enqueue_order;
	canonical.sender_connection_generation = lm_master.work.request.sender_connection_generation;
	canonical.source_node = -1; canonical.phase = RESOURCE_X_MASTER_QUEUED;
	offset = offsetof(ClusterPcmResourceXMasterState, requests);
	for (Size n = offset; n + sizeof(canonical) <= fake_pcm_header_requested_size; n += 8)
		if (memcmp(memory + n, &canonical, sizeof(canonical)) == 0) {
			lm_master.state = (void *)(memory + n - offset); matches++;
		}
	NM_REQUIRE(matches == 1); publish_apply(&lm_master); return true;
}
static bool lm_wire(uint16 type, const ResourceXDecodedFrame *frame,
	ResourceXDecodedFrame *decoded)
{
	uint8 bytes[RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES];
	uint16 size = 0; ResourceXWireReject reject;
	NM_REQUIRE(cluster_resource_x_wire_encode(type, frame, bytes, sizeof(bytes), &size, &reject));
	NM_REQUIRE(cluster_resource_x_wire_decode(type, bytes, size, decoded, &reject));
	return true;
}
static ResourceXApplyResult lm_receive_exact(uint16 type, const ResourceXDecodedFrame *frame, uint32 ingress)
{
	ClusterICEnvelope env = {0}; ResourceXRequesterJoinSnapshot joined;
	ResourceXApplyResult result;
	env.msg_type = type;
	env.source_node_id = env.dest_node_id = 0; env.epoch = 17;
	env.payload_length = frame->payload_bytes; auth_peer_boot = 31;
	result = gcs_block_resource_x_requester_join_ingress(&env, frame, ingress, &joined);
	return result;
}
static ResourceXApplyResult lm_receive(uint16 type, const ResourceXDecodedFrame *frame)
{
	return lm_receive_exact(type, frame, 1);
}
static bool lm_deliver_actual(void)
{
	ResourceXDecodedFrame request, decoded;
	ResourceXIntentSlot ticket = request_ticket(&request);
	UT_ASSERT_EQ(disk_reads, 0);
	NM_REQUIRE(request.common.logical_assertion.requester_node == 0);
	NM_REQUIRE(request.body.acquire_intent.requester_incarnation == 31);
	NM_REQUIRE(lm_wire(RESOURCE_X_MSG_ASSERT_X, &request, &decoded));
	cluster_lms_outbound_resource_x_send_complete(&ticket, true);
	auth_peer_boot = 31;
	NM_REQUIRE(lm_admit(&decoded));
	nm_grant = publish_decode(lm_master.state->grant_intent.payload, false);
	UT_ASSERT_EQ(nm_grant.body.acquire_decision.required_holders_bitmap, 0);
	lm_grant_slot = lm_master.state->grant_intent.slot;
	if (lm_mode != 1) NM_REQUIRE(nm_master_callback(&lm_master.state->grant_intent.slot, true));
	prepared_episode = request.body.acquire_intent;
	input_observation = ordinary_active->observation; input_grant = nm_grant;
	NM_REQUIRE(lm_wire(RESOURCE_X_MSG_IMAGE_OR_GRANT, &nm_grant, &decoded));
	if (lm_mode == 2) {
		ClusterPcmResourceXRequesterJoin before = lm_master.state->requester_join;
		/* A remote connection generation cannot authenticate a self frame.
		 * The actual receiver must preserve both the join and native owner. */
		NM_REQUIRE(lm_receive_exact(RESOURCE_X_MSG_IMAGE_OR_GRANT, &decoded, 61) == RESOURCE_X_APPLY_STALE);
		UT_ASSERT(memcmp(&before, &lm_master.state->requester_join, sizeof(before)) == 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), prepared_episode.base_generation);
		UT_ASSERT_EQ(disk_reads, 0);
	}
	NM_REQUIRE(lm_receive(RESOURCE_X_MSG_IMAGE_OR_GRANT, &decoded) == RESOURCE_X_APPLY_APPLIED);
	if (lm_mode == 2) NM_REQUIRE(lm_receive(RESOURCE_X_MSG_IMAGE_OR_GRANT, &decoded) == RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), prepared_episode.base_generation);
	return !ut_current_failed;
}
static void lm_deliver(void)
{
	if (!lm_deliver_actual()) pg_re_throw();
}
static ResourceXBootstrapRoundAction
lm_successor_step(const ClusterPcmResourceXBootstrapRound *old,
	const ClusterPcmOwnSnapshot *base, const ResourceXDecodedAcquireIntent *episode)
{
	ResourceXDecodedFrame request;
	ResourceXAcquisitionRef terminal;
	return cluster_pcm_lock_resource_x_acquire_round_step_exact(&old->request.logical_assertion,
		old->current_master_node, old->resource_formation, old->master_session_incarnation,
		old->r4_record_generation, old->requester_sender_connection_generation,
		old->master_ingress_connection_generation, 900000000, 890000000, ++fake_pcm_clock_us,
		10000, base, episode, &request, &terminal);
}

static void
lm_probe_callback_wait(void)
{
	const ClusterPcmResourceXBootstrapRound *old = &request_entry()->resource_x_bootstrap_round;
	ResourceXDecodedAcquireIntent episode = old->acquire_intent;
	ResourceXIntentSlot *slot = &lm_master.state->requester_settlement_intent.slot;
	ClusterPcmOwnSnapshot base;

	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &base), CLUSTER_PCM_OWN_OK);
	if (base.pcm_state == PCM_STATE_X) {
		base.pcm_state = PCM_STATE_N;
		base.buffer_type = BUF_TYPE_PI;
		base.generation++;
	}
	episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
	episode.base_generation = base.generation;
	episode.reservation_token = base.reservation_token + 1;
	UT_ASSERT_EQ(slot->state, RESOURCE_X_INTENT_SLOT_STAGED);
	UT_ASSERT_EQ(lm_successor_step(old, &base, &episode), RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
	/* The last staged episode can complete. The same episode returned
	 * to ARMED cannot stage again. Leave the real callback in lm_settle. */
	UT_ASSERT_EQ(slot->send_episode, UINT64_MAX);
	slot->state = RESOURCE_X_INTENT_SLOT_ARMED;
	UT_ASSERT_EQ(lm_successor_step(old, &base, &episode), RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	slot->state = RESOURCE_X_INTENT_SLOT_STAGED;
	UT_ASSERT_EQ(lm_successor_step(old, &base, &episode), RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
}

/* Bind a full source request to the same resource as the native successor. */
static bool
lm_source_retry(const ResourceXDecodedFrame *source, const BufferTag *tag,
	ClusterPcmResourceXSettlementRetry *retry)
{
	ResourceXDecodedFrame grant = *source, request = {0};
	ResourceXWireReject reject;
	uint16 length;

	grant.common.logical_assertion.resource = *tag;
	NM_REQUIRE(lm_wire(RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant, &grant));
	request.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
	request.has_acquire_decision = true;
	request.payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	request.common = grant.common;
	request.common.action_node = grant.body.acquire_decision.source_node;
	request.common.outcome = RESOURCE_X_OUTCOME_QUIET_NO_IMAGE;
	request.common.sender_connection_generation = PGRAC_RESOURCE_X_RETAINED_SENDER_GENERATION;
	request.body.acquire_completion.decision = grant.body.acquire_decision;
	request.body.acquire_completion.native_generation = grant.body.acquire_decision.episode.base_generation;
	request.body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	NM_REQUIRE(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &request, retry->payload,
		sizeof(retry->payload), &length, &reject));
	NM_REQUIRE(length == RESOURCE_X_SOURCE_COMPLETE_V11_BYTES);
	retry->generation = 1;
	retry->pending = 1;
	retry->master = grant.body.acquire_decision.master_node;
	retry->peer_generation = 1;
	return true;
}

static bool lm_settle(void)
{
	ClusterPcmResourceXMasterState *state = NULL;
	ResourceXDecodedFrame done, notice, decoded; ResourceXWireReject reject;
	ClusterPcmResourceXMasterRequest empty = {0};
	ClusterICEnvelope env = {0};
	NM_REQUIRE(nm_requester_notice(&state));
	NM_REQUIRE(state == lm_master.state);
	NM_REQUIRE(cluster_resource_x_wire_decode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE,
		state->requester_settlement_intent.payload, state->requester_settlement_intent.slot.payload_bytes, &done, &reject));
	lm_notice_slot = state->requester_settlement_intent.slot;
	if (lm_mode == 4) {
		ResourceXIntentSlot staged;
		ResourceXIntentSlot *slot = &state->requester_settlement_intent.slot;

		slot->last_attempt_us = slot->first_armed_us;
		slot->send_episode = UINT64_MAX - 1;
		fake_pcm_clock_us += 1000000;
		NM_REQUIRE(cluster_pcm_lock_resource_x_outbound_intent_stage_capture_exact(
			slot, ++fake_pcm_clock_us, &staged) == RESOURCE_X_INTENT_STAGED);
	} else
		NM_REQUIRE(nm_master_callback(&state->requester_settlement_intent.slot, true));
	NM_REQUIRE(lm_wire(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &done, &decoded));
	env.msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE; env.epoch = 17;
	env.source_node_id = env.dest_node_id = 0; env.payload_length = decoded.payload_bytes;
	NM_REQUIRE(gcs_block_resource_x_acquire_done_ingress(&env, &decoded, 1) == RESOURCE_X_APPLY_APPLIED);
	if (lm_mode == 1) {
		UT_ASSERT(state->deferred_settlement.present != 0);
		UT_ASSERT(state->requests[0].phase != RESOURCE_X_MASTER_NONE);
		NM_REQUIRE(nm_master_callback(&state->grant_intent.slot, true));
		NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&lm_master.work) == RESOURCE_X_APPLY_APPLIED);
	}
	NM_REQUIRE(state->deferred_settlement.present == 3);
	if (lm_mode == 2) NM_REQUIRE(gcs_block_resource_x_acquire_done_ingress(&env, &decoded, 1) == RESOURCE_X_APPLY_DUPLICATE);
	NM_REQUIRE(cluster_resource_x_wire_decode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE,
		state->grant_intent.payload, state->grant_intent.slot.payload_bytes, &notice, &reject));
	if (lm_mode == 3) {
		NM_REQUIRE(nm_master_callback(&state->grant_intent.slot, false));
		UT_ASSERT_EQ(state->deferred_settlement.present, 3);
		UT_ASSERT_EQ(state->grant_intent.slot.state, RESOURCE_X_INTENT_SLOT_ARMED);
		UT_ASSERT_EQ(state->requester_settlement_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
			RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE);
		fake_pcm_clock_us += 1000000;
	}
	NM_REQUIRE(lm_wire(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &notice, &decoded));
	NM_REQUIRE(lm_receive(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &decoded) == RESOURCE_X_APPLY_APPLIED);
	if (lm_mode == 4) {
		lm_probe_callback_wait();
		NM_REQUIRE(nm_master_callback(&state->requester_settlement_intent.slot, true));
	}
	if (lm_mode == 2) NM_REQUIRE(lm_receive(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &decoded) == RESOURCE_X_APPLY_DUPLICATE);
	NM_REQUIRE(nm_master_callback(&state->grant_intent.slot, true));
	UT_ASSERT(memcmp(&state->requests[0], &empty, sizeof(empty)) == 0);
	UT_ASSERT_EQ(state->deferred_settlement.present, 0);
	UT_ASSERT_EQ(state->requester_settlement_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.send.pending, 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose, 9);
	/* S becomes resident authorization; X keeps its terminal writer cover. */
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.has_acquire_intent,
		request_buf.pcm_state == PCM_STATE_S ? 0 : 1);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	return !ut_current_failed;
}
static bool lm_read(int mode)
{
	ClusterBufmgrFirstFill read;
	/* Fresh case only: reset process-local ledger alongside the new PCM
	 * fixture. The later S->X episode must preserve this case's S state. */
	MemSet(cluster_bufmgr_pcm_x_writer_ledger, 0, sizeof(cluster_bufmgr_pcm_x_writer_ledger));
	ordinary_start(&read, 0); cluster_node_id = 0; ut_master_session = auth_peer_boot = 31;
	ordinary_connection = ready_connection_generation = 1;
	lm_mode = mode; ordinary_delivery_transport = lm_deliver;
	NM_REQUIRE(ordinary_run(&read));
	UT_ASSERT_EQ(ordinary_sends, 1); UT_ASSERT_EQ(disk_reads, 1);
	UT_ASSERT_EQ(complete_commits, 1); UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(complete_broadcasts, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), prepared_episode.base_generation + 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(nm_grant.body.acquire_decision.source_kind, RESOURCE_X_ACQUIRE_SOURCE_DISK);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	NM_REQUIRE(lm_settle()); complete_idle(); return !ut_current_failed;
}
static bool lm_writer(int mode, bool read_first)
{
	ClusterPcmXWriterLedgerEntry *entry = NULL;
	ResourceXAcquisitionRef ref;
	uint64 previous_generation;
	if (read_first) {
		NM_REQUIRE(lm_read(0));
		/* Reset exhausted transport leaves, preserving the actual resident
		 * S grant, canonical directory and native generation. */
		memset(&request_shared, 0, sizeof(request_shared));
		pg_atomic_init_u64(&request_shared.resource_x_transport_mutation_sequence, 1);
		ordinary_sends = ordinary_pauses = ordinary_leaves = 0;
		ordinary_peer_samples = ordinary_current_calls = 0;
		complete_commits = complete_io_calls = complete_broadcasts = 0; disk_reads = 0;
		wc_legacy = wc_failures = wc_waits = wc_object_checks = 0;
		wc_unavailable = wc_pauses = 0; wc_cancel_pause = false;
		wc_path = RESOURCE_X_WRITER_TARGET; wc_object_enabled = false;
		wc_r4 = 77; wc_session_id = 31; wc_master = 0;
		ordinary_active = NULL;
	} else {
		rx_writer_start(1, 1); cluster_node_id = 0; ut_master_session = 31;
	}
	ordinary_connection = ready_connection_generation = 1;
	auth_peer_boot = 31; lm_mode = mode;
	previous_generation = cluster_pcm_own_gen_get(0);
	ordinary_delivery_transport = lm_deliver;
	entry = rx_prepare(NULL); NM_REQUIRE(entry != NULL);
	UT_ASSERT(entry != NULL); UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), previous_generation + 1);
	UT_ASSERT_EQ(complete_io_calls, read_first ? 0 : 1);
	UT_ASSERT_EQ(complete_broadcasts, read_first ? 0 : 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X); UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_XCUR);
	ref.assertion = input_observation.request.logical_assertion;
	ref.formation = input_observation.request.resource_formation;
	ref.acquisition_generation = input_observation.request.assertion_sequence;
	UT_ASSERT(cluster_pcm_lock_resource_x_bootstrap_round_cover_matches_exact(&ref, 31, 77, previous_generation + 1));
	UT_ASSERT_EQ(disk_reads, read_first ? 0 : 1);
	UT_ASSERT_EQ(nm_grant.body.acquire_decision.source_kind, read_first
		? RESOURCE_X_ACQUIRE_SOURCE_LOCAL_CURRENT : RESOURCE_X_ACQUIRE_SOURCE_DISK);
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	LWLockAcquire(entry->content_lock, LW_EXCLUSIVE);
	NM_REQUIRE(cluster_bufmgr_pcm_x_writer_activate(entry, true));
	cluster_bufmgr_pcm_x_writer_mark_releasing(entry); LWLockRelease(entry->content_lock);
	cluster_bufmgr_pcm_x_writer_release(entry);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.writer_activation_token), 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.resource_x_activation_generation), 0);
	NM_REQUIRE(lm_settle());
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), previous_generation + 1);
	UT_ASSERT_EQ(ordinary_sends, 1);
	complete_idle(); return !ut_current_failed;
}
/* Both directory and requester are the originals from lm_writer. */
static void
lm_x_directory_or_evict(unsigned probe)
{
	struct StopPcmEntryLayout *entry = request_entry();
	ClusterPcmResourceXBootstrapRound *round = &entry->resource_x_bootstrap_round;
	ClusterPcmResourceXBootstrapRound saved = *round;
	ResourceXApplyResult result;

	if (probe == 3) {
		ResourceXDecodedFrame release;
		ResourceXLocalOwnerHandle owner;
		ResourceXMasterSnapshot snapshot;

		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_target_evict_prepare_exact(&request_buf.tag,
			round->current_master_node, round->resource_formation, round->master_session_incarnation,
			round->r4_record_generation, round->cached_ownership_generation,
			cluster_pcm_own_reservation_token_get(0), round->requester_sender_connection_generation,
			MyProc->pgprocno, &release, &owner), RESOURCE_X_APPLY_APPLIED);
		if (ut_current_failed) return;
		lm_master.state->grant_intent.x_transition_generation++;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_release_x_exact(&release, cluster_node_id,
			&snapshot), RESOURCE_X_APPLY_STALE);
		lm_master.state->grant_intent.x_transition_generation--;
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_X);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_release_x_exact(&release, cluster_node_id,
			&snapshot), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_release_x_exact(&release, cluster_node_id,
			&snapshot), RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_target_evict_commit_exact(&release,
			saved.current_master_node, saved.r4_record_generation, saved.cached_ownership_generation,
			&owner), RESOURCE_X_APPLY_APPLIED);
		return;
	}
	if (probe == 4) {
		PcmRxStats before, after;
		ResourceXIntentSlot slot;
		ResourceXAcquisitionRef work;
		uint8 payload[RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES];
		uint32 examined;
		ResourceXIntentProbeResult result;
		UT_ASSERT(cluster_pcm_rx_stats_snapshot(&before));
		fake_pcm_clock_us += 1000000;
		for (unsigned pass = 0; pass < 64; pass++) {
			result = cluster_pcm_lock_resource_x_outbound_work_probe_exact(4, &slot,
				payload, sizeof(payload), &examined, &work);
			UT_ASSERT(result != RESOURCE_X_INTENT_PROBE_DELIVERY && result != RESOURCE_X_INTENT_PROBE_CORRUPT);
			if (result == RESOURCE_X_INTENT_PROBE_IDLE) break;
		}
		UT_ASSERT_EQ(result, RESOURCE_X_INTENT_PROBE_IDLE);
		UT_ASSERT(cluster_pcm_rx_stats_snapshot(&after));
		UT_ASSERT_EQ(after.count[PCM_RX_DELIVERY_PENDING_MAX_US], before.count[PCM_RX_DELIVERY_PENDING_MAX_US]);
		return;
	}
	LWLockAcquire(&entry->entry_lock.lock, LW_EXCLUSIVE);
	if (probe == 2)
		round->delivery_target.flags = PCM_OWN_FLAG_GRANT_PENDING;
	result = cluster_pcm_transition_apply((struct GrdEntry *)entry,
		probe == 5 ? PCM_TRANS_X_TO_N_RELEASE :
		probe == 1 ? PCM_TRANS_X_TO_N_DOWNGRADE : PCM_TRANS_X_TO_S_DOWNGRADE, cluster_node_id);
	LWLockRelease(&entry->entry_lock.lock);
	if (probe == 2 || probe == 5) {
		UT_ASSERT_EQ(result, probe == 2 ? RESOURCE_X_APPLY_RECOVERY_BLOCKED : RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_X);
		if (probe == 2)
			saved.delivery_target.flags = PCM_OWN_FLAG_GRANT_PENDING;
	} else {
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), probe == 1 ? PCM_STATE_N : PCM_STATE_S);
	}
	UT_ASSERT(memcmp(round, &saved, sizeof(saved)) == 0);
}

UT_TEST(test_local_master_settled_X_directory_downgrades_and_clean_eviction)
{
	for (unsigned probe = 0; probe < 6; probe++) {
		UT_ASSERT(lm_writer(0, false));
		lm_x_directory_or_evict(probe);
	}
}
/* Place the scheduler cut after the completed native grant. The incoming
 * BufferDesc sample is taken after the old writer's X-to-N handoff. */
static void
lm_successor_cut(bool shared, bool master_outbound, unsigned invalid)
{
	ClusterPcmResourceXBootstrapRound old;
	ClusterPcmOwnSnapshot base;
	ResourceXDecodedAcquireIntent episode;
	ClusterPcmResourceXMasterState *state;
	int mode = !invalid && !master_outbound ? 4 : 0;
	ResourceXDecodedFrame source_grant;
	if (invalid == 6) {
		PublishFixture source;
		if (!publish_start(1, PCM_STATE_S, &source)) return;
		publish_apply(&source);
		source_grant = publish_decode(source.state->grant_intent.payload, false);
	}

	if (!(shared ? lm_read(mode) : lm_writer(mode, false))) return;
	old = request_entry()->resource_x_bootstrap_round;
	state = lm_master.state;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &base), CLUSTER_PCM_OWN_OK);
	if (!shared) {
		lm_x_directory_or_evict(1);
		base.pcm_state = PCM_STATE_N;
		base.buffer_type = BUF_TYPE_PI;
		base.generation++;
	}
	episode = old.acquire_intent;
	episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
	episode.base_generation = base.generation;
	episode.reservation_token = base.reservation_token + 1;
	if (invalid != 0) {
		switch (invalid) {
		case 1: episode.requester_incarnation++; break;
		case 2: state->holder_status_intent.slot = lm_notice_slot; break;
		case 3: state->holder_image_intent = lm_notice_slot; break;
		case 4:
			state->requester_settlement_intent.slot = lm_notice_slot;
			state->requester_settlement_intent.slot.logical_generation++;
			break;
		case 5: state->settlement_retry.running = 1; break;
		case 6:
			if (!lm_source_retry(&source_grant, &base.tag, &state->settlement_retry)) return;
			UT_ASSERT_EQ(lm_successor_step(&old, &base, &episode), RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
			state->settlement_retry.running = 1;
			break;
		}
		UT_ASSERT_EQ(lm_successor_step(&old, &base, &episode), RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, old.highest_attempt_floor);
		return;
	}
	if (master_outbound) {
		state->grant_intent.slot = lm_grant_slot;
		state->block_intents[1].slot = lm_grant_slot;
		state->source_settlement.state = RESOURCE_X_SOURCE_SETTLEMENT_PENDING;
		state->source_settlement.intent.slot = lm_grant_slot;
	}
	UT_ASSERT_EQ(lm_successor_step(&old, &base, &episode), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT(request_entry()->resource_x_bootstrap_round.highest_attempt_floor > old.highest_attempt_floor);
	if (master_outbound) {
		UT_ASSERT(memcmp(&state->grant_intent.slot, &lm_grant_slot, sizeof(lm_grant_slot)) == 0);
		UT_ASSERT(memcmp(&state->block_intents[1].slot, &lm_grant_slot, sizeof(lm_grant_slot)) == 0);
		UT_ASSERT_EQ(state->source_settlement.state, RESOURCE_X_SOURCE_SETTLEMENT_PENDING);
	}
}

UT_TEST(test_master_outbound_preserved_across_local_X_successor) { lm_successor_cut(false, true, false); }
UT_TEST(test_installed_X_waits_for_requester_callback) { lm_successor_cut(false, false, false); }
UT_TEST(test_resident_S_waits_for_requester_callback) { lm_successor_cut(true, false, false); }
UT_TEST(test_successor_rejects_changed_requester_identity) { lm_successor_cut(false, false, true); }

UT_TEST(test_successor_rejects_wrong_slot_generation_and_retry)
{
	for (unsigned invalid = 2; invalid <= 6; invalid++)
		lm_successor_cut(invalid == 4, false, invalid);
}

static ResourceXTargetInstallFollowState
lm_install_capture(const ClusterPcmOwnSnapshot *sample, ResourceXTargetInstallContinuation *follow)
{
	const ClusterPcmResourceXBootstrapRound *r = &request_entry()->resource_x_bootstrap_round;
	return cluster_pcm_lock_resource_x_bootstrap_round_target_install_capture_exact(&r->request.logical_assertion,
		r->current_master_node, r->resource_formation, r->master_session_incarnation, r->r4_record_generation,
		r->requester_sender_connection_generation, r->master_ingress_connection_generation,
		10000, fake_pcm_clock_us + 900000, sample, follow);
}

/* Exercise the registered CV recheck for one coherent native transition.
 * Keep the same caller through repeated timed wakes and a later clear. */
static void
lm_install_busy_wait(ClusterPcmOwnSnapshot *x, bool output_io)
{
	ResourceXTargetInstallContinuation follow, stale;
	ResourceXAcquisitionRef ref = {0};
	uint64 token;
	uint32 workers;
	uint32 state = request_header_lock(&request_buf);
	int sleeps = fake_cv_sleep_count;

	if (output_io) {
		UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
		state |= BM_IO_IN_PROGRESS;
	} else
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, x->generation,
			PCM_OWN_FLAG_REVOKING, &token), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state);
	for (int i = 0; i < 2; i++) {
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, x), CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(lm_install_capture(x, &follow), RESOURCE_X_TARGET_INSTALL_PREUSE_RETRY);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_target_install_classify_exact(
			&follow, x, &ref), RESOURCE_X_TARGET_INSTALL_PREUSE_RETRY);
		UT_ASSERT_EQ(ref.acquisition_generation, 0);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_target_install_wait_exact(
			&follow, RESOURCE_X_TARGET_INSTALL_PREUSE_RETRY, 200), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + i + 1);
		UT_ASSERT_EQ(fake_cv_timed_sleep_timeout, 10);
	}

	stale = follow;
	stale.observed_head_change_generation++;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_target_install_wait_exact(
		&stale, RESOURCE_X_TARGET_INSTALL_PREUSE_RETRY, 200), RESOURCE_X_APPLY_DUPLICATE);
	stale = follow;
	stale.entry_binding_generation++;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_target_install_wait_exact(
		&stale, RESOURCE_X_TARGET_INSTALL_PREUSE_RETRY, 200), RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 2);

	state = request_header_lock(&request_buf);
	if (output_io) {
		UT_ASSERT_EQ(cluster_pcm_own_write_io_complete(0, &workers), CLUSTER_PCM_OWN_OK);
		state &= ~BM_IO_IN_PROGRESS;
	} else
		UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, x->generation,
			token, PCM_OWN_FLAG_REVOKING), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, x), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_target_install_classify_exact(
		&follow, x, &ref), RESOURCE_X_TARGET_INSTALL_TERMINAL);
	UT_ASSERT_EQ(ref.acquisition_generation, follow.acquisition_generation);
}

UT_TEST(test_settled_X_install_followers_release_old_install_wait)
{
	ClusterPcmOwnSnapshot x;
	ResourceXTargetInstallContinuation follow;
	ResourceXAcquisitionRef ref;
	ClusterPcmResourceXBootstrapRound *r;

	if (!lm_writer(0, false)) return;
	r = &request_entry()->resource_x_bootstrap_round;
	UT_ASSERT_EQ(r->acquire_read_handoff, 1);
	UT_ASSERT_EQ(r->delivery_executor_purpose, RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &x), CLUSTER_PCM_OWN_OK);
	for (unsigned i = 0; i < 3; i++) {
		UT_ASSERT_EQ(lm_install_capture(&x, &follow), RESOURCE_X_TARGET_INSTALL_TERMINAL);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_target_install_classify_exact(
			&follow, &x, &ref), RESOURCE_X_TARGET_INSTALL_TERMINAL);
		UT_ASSERT_EQ(ref.acquisition_generation, r->request.assertion_sequence);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_target_install_wait_exact(
			&follow, RESOURCE_X_TARGET_INSTALL_INFLIGHT, 1), RESOURCE_X_APPLY_DUPLICATE);
		lm_install_busy_wait(&x, false);
	}
	lm_install_busy_wait(&x, true);
	x.semantic_buf_state |= BM_IO_ERROR;
	UT_ASSERT_EQ(lm_install_capture(&x, &follow), RESOURCE_X_TARGET_INSTALL_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(r->delivery_target.buffer_id_plus_one, 1);
}

#define LM_READ(name, mode) UT_TEST(name) { UT_ASSERT(lm_read(mode)); }
#define LM_WRITE(name, mode, prior) UT_TEST(name) { UT_ASSERT(lm_writer(mode, prior)); }
LM_READ(test_local_master_first_fill_disk, 0)
LM_READ(test_local_master_first_fill_late_grant_callback, 1)
LM_READ(test_local_master_first_fill_duplicate_frames, 2)
LM_READ(test_local_master_first_fill_failed_notice_send, 3)
LM_WRITE(test_local_master_N_X_disk, 0, false)
LM_WRITE(test_local_master_N_X_late_grant_callback, 1, false)
LM_WRITE(test_local_master_N_X_duplicate_frames, 2, false)
LM_WRITE(test_local_master_N_X_failed_notice_send, 3, false)
LM_WRITE(test_local_master_S_X_current, 0, true)
LM_WRITE(test_local_master_S_X_late_grant_callback, 1, true)
LM_WRITE(test_local_master_S_X_duplicate_frames, 2, true)
LM_WRITE(test_local_master_S_X_failed_notice_send, 3, true)
int main(void)
{
	UT_PLAN(19);
	UT_RUN(test_settled_X_install_followers_release_old_install_wait);
	UT_RUN(test_successor_rejects_wrong_slot_generation_and_retry);
	UT_RUN(test_master_outbound_preserved_across_local_X_successor);
	UT_RUN(test_installed_X_waits_for_requester_callback);
	UT_RUN(test_resident_S_waits_for_requester_callback);
	UT_RUN(test_successor_rejects_changed_requester_identity);
	UT_RUN(test_local_master_settled_X_directory_downgrades_and_clean_eviction);
	UT_RUN(test_local_master_first_fill_disk);
	UT_RUN(test_local_master_first_fill_late_grant_callback);
	UT_RUN(test_local_master_first_fill_duplicate_frames);
	UT_RUN(test_local_master_first_fill_failed_notice_send);
	UT_RUN(test_local_master_N_X_disk);
	UT_RUN(test_local_master_N_X_late_grant_callback);
	UT_RUN(test_local_master_N_X_duplicate_frames);
	UT_RUN(test_local_master_N_X_failed_notice_send);
	UT_RUN(test_local_master_S_X_current);
	UT_RUN(test_local_master_S_X_late_grant_callback);
	UT_RUN(test_local_master_S_X_duplicate_frames);
	UT_RUN(test_local_master_S_X_failed_notice_send);
	UT_DONE(); return ut_failed_count == 0 ? 0 : 1;
}

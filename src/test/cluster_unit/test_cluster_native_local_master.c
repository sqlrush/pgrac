/* Requester and master share their actual PCM entry. Only authenticated
 * environment, transport scheduling and storage leaves are controlled.
 * Author: SqlRush <sqlrush@gmail.com> */
#define NATIVE_HOLDER_X_REQUESTER_COMPOSITION
#define NATIVE_MASTER_HOLDER_COMPOSITION
#include "test_cluster_native_master_fixture.inc"
#undef NATIVE_MASTER_HOLDER_COMPOSITION
#undef NATIVE_HOLDER_X_REQUESTER_COMPOSITION

static PublishFixture lm_master;
static int lm_mode;
static ResourceXIntentSlot lm_notice_slot, lm_grant_slot;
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

/* A later reservation arrives while the original requester's completion
 * is still owned by transport. The ordinary receive/callback path drains it. */
static bool
lm_wait_for_notice(void)
{
	const ClusterPcmResourceXBootstrapRound *old = &request_entry()->resource_x_bootstrap_round;
	ClusterPcmOwnSnapshot base;
	ResourceXDecodedAcquireIntent next = old->acquire_intent;
	ResourceXIntentSlot staged;
	const uint64 floor = old->highest_attempt_floor;

	NM_REQUIRE(cluster_bufmgr_pcm_own_snapshot(&request_buf, &base) == CLUSTER_PCM_OWN_OK);
	if (base.pcm_state == PCM_STATE_X) {
		base.pcm_state = PCM_STATE_N;
		base.buffer_type = BUF_TYPE_PI;
		base.generation++;
	}
	next.path = RESOURCE_X_ACQUIRE_RESIDENT;
	next.base_generation = base.generation;
	next.reservation_token = base.reservation_token + 1;
	NM_REQUIRE(cluster_pcm_lock_resource_x_outbound_intent_stage_capture_exact(
		&lm_master.state->requester_settlement_intent.slot, ++fake_pcm_clock_us, &staged) == RESOURCE_X_INTENT_STAGED);
	NM_REQUIRE(lm_successor_step(old, &base, &next) == RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
	NM_REQUIRE(old->highest_attempt_floor == floor);
	NM_REQUIRE(memcmp(&staged, &lm_master.state->requester_settlement_intent.slot, sizeof(staged)) == 0);
	return true;
}

/* A failed callback re-arms its original slot. The last stageable episode
 * still owns its callback, but a rearmed maximum cannot acquire a sender. */
static bool
lm_exhaust_notice(void)
{
	ResourceXIntentSlot *slot = &lm_master.state->requester_settlement_intent.slot;
	ResourceXIntentSlot exhausted, staged, observed;
	uint8 payload[RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES];
	const ClusterPcmResourceXBootstrapRound *old = &request_entry()->resource_x_bootstrap_round;
	ResourceXDecodedAcquireIntent next = old->acquire_intent;
	ClusterPcmOwnSnapshot base;

	NM_REQUIRE(nm_master_callback(slot, false));
	NM_REQUIRE(slot->state == RESOURCE_X_INTENT_SLOT_ARMED && slot->last_attempt_us != 0);
	slot->send_episode = UINT64_MAX - 1;
	fake_pcm_clock_us += 1000000;
	NM_REQUIRE(cluster_pcm_lock_resource_x_outbound_intent_stage_capture_exact(
		slot, ++fake_pcm_clock_us, &staged) == RESOURCE_X_INTENT_STAGED);
	NM_REQUIRE(staged.send_episode == UINT64_MAX);
	NM_REQUIRE(cluster_pcm_lock_resource_x_outbound_intent_snapshot_exact(&staged,
		&observed, payload, sizeof(payload)) == RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
		&staged, false, ++fake_pcm_clock_us));
	NM_REQUIRE(slot->state == RESOURCE_X_INTENT_SLOT_ARMED && slot->send_episode == UINT64_MAX);
	NM_REQUIRE(cluster_bufmgr_pcm_own_snapshot(&request_buf, &base) == CLUSTER_PCM_OWN_OK);
	next.path = RESOURCE_X_ACQUIRE_RESIDENT;
	next.base_generation = base.generation;
	next.reservation_token = base.reservation_token + 1;
	UT_ASSERT_EQ(lm_successor_step(old, &base, &next), RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	exhausted = *slot;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_outbound_intent_snapshot_exact(slot,
		&observed, payload, sizeof(payload)), RESOURCE_X_APPLY_STALE);
	NM_REQUIRE(memcmp(&exhausted, slot, sizeof(exhausted)) == 0);
	/* Replay the alternative successful callback on the last staged ticket. */
	*slot = staged;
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
	if (lm_mode == 4) NM_REQUIRE(lm_wait_for_notice());
	if (lm_mode == 5) NM_REQUIRE(lm_exhaust_notice());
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
static pg_attribute_unused() bool lm_read(int mode)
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
	volatile bool caught = false;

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
	fake_error_use_pg_exception_stack = true;
	PG_TRY();
	{
		cluster_pcm_transition_apply((struct GrdEntry *)entry,
			probe == 1 ? PCM_TRANS_X_TO_N_DOWNGRADE : PCM_TRANS_X_TO_S_DOWNGRADE, cluster_node_id);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	fake_error_use_pg_exception_stack = false;
	LWLockRelease(&entry->entry_lock.lock);
	UT_ASSERT_EQ(caught, probe == 2);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state),
		probe == 2 ? saved.request.target_mode : (probe == 1 ? PCM_STATE_N : PCM_STATE_S));
	if (probe != 2)
		UT_ASSERT(memcmp(round, &saved, sizeof(saved)) == 0);
}

UT_TEST(test_local_master_settled_X_directory_downgrades_and_clean_eviction)
{
	for (unsigned probe = 0; probe < 5; probe++) {
		UT_ASSERT(lm_writer(0, false));
		lm_x_directory_or_evict(probe);
	}
}
/* Place the scheduler cut after the completed native grant. The incoming
 * BufferDesc sample is taken after the old writer's X-to-N handoff. */
typedef enum LocalSuccessorCase {
	LM_NOTICE, LM_MASTER_OUTBOUND, LM_CHANGED_REQUESTER, LM_WRONG_SLOT, LM_WRONG_AUTHORITY,
	LM_ORPHAN_RETRY, LM_BAD_PAYLOAD, LM_WRONG_SEQUENCE, LM_HOLDER, LM_WRONG_TAG, LM_BAD_RETRY
} LocalSuccessorCase;

static void
lm_successor_cut(bool shared, LocalSuccessorCase scenario)
{
	ClusterPcmResourceXBootstrapRound old;
	ClusterPcmOwnSnapshot base;
	ResourceXDecodedAcquireIntent episode;
	ClusterPcmResourceXMasterState *state;
	ResourceXDecodedFrame block;
	ResourceXIntentSlot staged;
	bool holder = scenario >= LM_WRONG_SLOT;
	int mode = scenario == LM_NOTICE ? 4 : 0;

	if (!(shared ? lm_read(mode) : lm_writer(mode, false))) return;
	old = request_entry()->resource_x_bootstrap_round;
	state = lm_master.state;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &base), CLUSTER_PCM_OWN_OK);
	if (!shared) {
		lm_x_directory_or_evict(holder ? 0 : 1);
		base.pcm_state = PCM_STATE_N;
		base.buffer_type = BUF_TYPE_PI;
		base.generation++;
	}
	episode = old.acquire_intent;
	episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
	episode.base_generation = base.generation;
	episode.reservation_token = base.reservation_token + 1;
	if (scenario == LM_CHANGED_REQUESTER) {
		episode.requester_incarnation++;
		UT_ASSERT_EQ(lm_successor_step(&old, &base, &episode), RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, old.highest_attempt_floor);
		return;
	}
	if (scenario == LM_MASTER_OUTBOUND) {
		state->grant_intent.slot = lm_grant_slot;
		state->block_intents[1].slot = lm_grant_slot;
		state->source_settlement.state = RESOURCE_X_SOURCE_SETTLEMENT_PENDING;
		state->source_settlement.intent.slot = lm_grant_slot;
	} else if (holder) {
		ResourceXIntentSlot *slot = &state->holder_status_intent.slot;

		block = make_resource_x_master_frame(RESOURCE_X_WIRE_BLOCK_TO_N, base.tag, 2, cluster_node_id);
		block.common.base_authority_generation = state->authority_generation;
		block.common.authority_generation = state->authority_generation;
		block.common.master_session_incarnation = old.master_session_incarnation;
		block.common.observed_mode = PCM_STATE_S;
		block.common.target_mode = PCM_STATE_N;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_block_to_n_exact(&block, old.current_master_node),
					 RESOURCE_X_APPLY_APPLIED);
		if (scenario != LM_HOLDER) {
			if (scenario == LM_WRONG_SLOT)
				*slot = lm_notice_slot;
			else if (scenario == LM_WRONG_AUTHORITY)
				slot->authority_generation++;
			else if (scenario == LM_ORPHAN_RETRY)
				state->settlement_retry.running = 1;
			else if (scenario == LM_BAD_PAYLOAD)
				state->holder_status_intent.payload[0] ^= 1;
			else if (scenario == LM_WRONG_TAG)
				slot->body.assertion.resource.blockNum++;
			else if (scenario == LM_BAD_RETRY) {
				state->settlement_retry.generation = 1;
				state->settlement_retry.pending = 1;
			} else
				slot->logical_generation++;
			staged = *slot;
			UT_ASSERT_EQ(lm_successor_step(&old, &base, &episode), RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
			UT_ASSERT(memcmp(slot, &staged, sizeof(staged)) == 0);
			UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, old.highest_attempt_floor);
			return;
		}
		UT_ASSERT_EQ(lm_successor_step(&old, &base, &episode), RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_outbound_intent_stage_capture_exact(
			slot, ++fake_pcm_clock_us, &staged), RESOURCE_X_INTENT_STAGED);
		UT_ASSERT_EQ(lm_successor_step(&old, &base, &episode), RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, old.highest_attempt_floor);
		UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true, ++fake_pcm_clock_us));
		UT_ASSERT_EQ(slot->state, RESOURCE_X_INTENT_SLOT_EMPTY);
		return;
	}
	UT_ASSERT_EQ(lm_successor_step(&old, &base, &episode), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT(request_entry()->resource_x_bootstrap_round.highest_attempt_floor > old.highest_attempt_floor);
	if (scenario == LM_MASTER_OUTBOUND) {
		UT_ASSERT(memcmp(&state->grant_intent.slot, &lm_grant_slot, sizeof(lm_grant_slot)) == 0);
		UT_ASSERT(memcmp(&state->block_intents[1].slot, &lm_grant_slot, sizeof(lm_grant_slot)) == 0);
		UT_ASSERT_EQ(state->source_settlement.state, RESOURCE_X_SOURCE_SETTLEMENT_PENDING);
	}
}

UT_TEST(test_master_outbound_preserved_across_local_X_successor) { lm_successor_cut(false, LM_MASTER_OUTBOUND); }
UT_TEST(test_installed_X_waits_for_requester_callback) { lm_successor_cut(false, LM_NOTICE); }
UT_TEST(test_resident_S_waits_for_requester_callback) { lm_successor_cut(true, LM_NOTICE); }
UT_TEST(test_successor_rejects_changed_requester_identity) { lm_successor_cut(false, LM_CHANGED_REQUESTER); }

UT_TEST(test_successor_rejects_wrong_slot) { lm_successor_cut(false, LM_WRONG_SLOT); }
UT_TEST(test_successor_rejects_wrong_authority) { lm_successor_cut(false, LM_WRONG_AUTHORITY); }
UT_TEST(test_successor_rejects_orphan_retry) { lm_successor_cut(false, LM_ORPHAN_RETRY); }
UT_TEST(test_successor_rejects_damaged_payload) { lm_successor_cut(false, LM_BAD_PAYLOAD); }
UT_TEST(test_successor_rejects_wrong_sequence) { lm_successor_cut(false, LM_WRONG_SEQUENCE); }
UT_TEST(test_real_holder_status_waits_through_transport_completion) { lm_successor_cut(false, LM_HOLDER); }
UT_TEST(test_successor_rejects_wrong_tag) { lm_successor_cut(false, LM_WRONG_TAG); }
UT_TEST(test_successor_rejects_wrong_retry_payload) { lm_successor_cut(false, LM_BAD_RETRY); }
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
LM_READ(test_local_master_exhausted_notice_preserves_final_callback, 5)

UT_TEST(test_extended_settlement_has_no_running_claim)
{
	HolderFixture f;
	ResourceXDecodedFrame request;
	ClusterPcmResourceXSettlementRetry damaged;
	bool ok = holder_start_role(&f, PCM_STATE_S, PCM_STATE_X, 2);

	UT_ASSERT(ok);
	if (!ok) return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	ok = holder_control_settlement(&f, &request, RESOURCE_X_OUTCOME_OK);
	UT_ASSERT(ok);
	if (!ok) return;
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&request, 0, 61),
			  RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(f.master.state->settlement_retry.pending, 1);
	UT_ASSERT_EQ(f.master.state->settlement_retry.running, 0);
	f.master.state->settlement_retry.running = 1;
	damaged = f.master.state->settlement_retry;
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&request, 0, 61),
			  RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT(memcmp(&damaged, &f.master.state->settlement_retry, sizeof(damaged)) == 0);
	f.master.state->settlement_retry.running = 0;
	HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED),
			  RESOURCE_X_APPLY_APPLIED);
	holder_send_control(&f, false, true);
	holder_send_control(&f, true, true);
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&request, 0, 61),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.master.state->settlement_retry.pending, 0);
	holder_send_control(&f, false, true);
	holder_no_debt();
}

int main(void)
{
	UT_PLAN(27);
	UT_RUN(test_master_outbound_preserved_across_local_X_successor);
	UT_RUN(test_installed_X_waits_for_requester_callback);
	UT_RUN(test_resident_S_waits_for_requester_callback);
	UT_RUN(test_successor_rejects_changed_requester_identity);
	UT_RUN(test_successor_rejects_wrong_tag);
	UT_RUN(test_successor_rejects_wrong_retry_payload);
	UT_RUN(test_real_holder_status_waits_through_transport_completion);
	UT_RUN(test_successor_rejects_wrong_slot);
	UT_RUN(test_successor_rejects_wrong_authority);
	UT_RUN(test_successor_rejects_orphan_retry);
	UT_RUN(test_successor_rejects_damaged_payload);
	UT_RUN(test_successor_rejects_wrong_sequence);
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
	UT_RUN(test_extended_settlement_has_no_running_claim);
	UT_RUN(test_local_master_exhausted_notice_preserves_final_callback);
	UT_DONE(); return ut_failed_count == 0 ? 0 : 1;
}

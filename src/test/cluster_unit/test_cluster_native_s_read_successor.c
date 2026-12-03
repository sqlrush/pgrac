/* S is installed by an ordinary read, revoked for a real peer writer, then
 * reacquired on the same native descriptor. M, R and H keep separate state.
 * Only sockets, authentication, storage and OS scheduling are test leaves.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "test_cluster_native_remote_x_fixture.inc"
/* Use both real directory predicates in the buffer reservation loop. */
#define cluster_gcs_block_resource_x_local_s_barrier_active(tag) \
	(cluster_pcm_lock_resource_x_s_barrier_active(&(tag)) || \
	 cluster_pcm_lock_resource_x_requester_s_barrier_active_exact(&(tag)))
#define NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#include "test_cluster_native_resident_lock_fixture.inc"
#undef NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#undef cluster_gcs_block_resource_x_local_s_barrier_active

#include "test_cluster_native_mapping_check.inc"

static bool ss_check_lifecycle;
static ResourceXDecodedFrame ss_old_consumed;
static ResourceXIntentSlot ss_old_callback;

/* Exercise committed DROP against an independent copy of each real S and
 * revoked-N state. The parent goes on to exercise the ordinary successor. */
static void
ss_discard_probe(void)
{
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;
	uint64 formation = round->resource_formation;
	uint64 floor = round->highest_attempt_floor;
	ClusterPcmResourceXBootstrapRound saved = *round;
	uint32 cursor = 0;
	PcmEntryRef pin;
	PcmEntryAcquireResult result;
	pid_t child;

	fflush(NULL);
	child = fork();
	UT_ASSERT(child >= 0);
	if (child == 0) {
		object_origin_discard = true;
		object_drop_locator = BufTagGetRelFileLocator(&request_buf.tag);
		UT_ASSERT(pcm_entry_ref_acquire(&request_buf.tag, false, &pin, &result));
		UT_ASSERT_EQ(cluster_pcm_lock_ko_local_relation_discard_v4(object_drop_locator,
			formation, 128, &cursor), CLUSTER_PCM_PI_RELATION_PENDING);
		UT_ASSERT(memcmp(round, &saved, sizeof(saved)) == 0);
		pcm_entry_ref_release(&pin);
		cursor = 0;
		UT_ASSERT_EQ(cluster_pcm_lock_ko_local_relation_discard_v4(object_drop_locator,
			formation, 128, &cursor), CLUSTER_PCM_PI_RELATION_EMPTY);
		UT_ASSERT_EQ(round->phase, 0); /* EMPTY */
		UT_ASSERT_EQ(round->highest_attempt_floor, floor);
		if (nt_install_source_wal) {
			ClusterPcmLocalPiSnapshotV1 pi;
			ClusterPcmLocalPiFloorV1 cover;
			UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_buf.tag, &pi));
			UT_ASSERT_EQ(pi.first.record_start, 0);
			UT_ASSERT(cluster_pcm_local_pi_floor_v1(&local_pi_writer, &cover));
			UT_ASSERT_EQ(cover.bounded, 0);
		}
		fflush(NULL);
		_exit(ut_current_failed ? 1 : 0);
	}
	if (child > 0)
		nm_wait_child(child);
}
/* Run a clean input on a different physical slot, with the old reader's
 * actual master/session and the original request encoder and DATA ring. */
static void
ss_first_fill(const ClusterPcmResourceXBootstrapRound *old, uint8 mode, bool release, bool keep_mapping, bool recycled)
{
	BufferDescPadded slots[2] = {0};
	ClusterPcmOwnEntry own[2] = {0};
	BufferTag tag = request_buf.tag;
	ResourceXDecodedFrame prepared;
	ResourceXAcquisitionRef terminal;
	ResourceXDecodedAcquireIntent episode;
	ClusterPcmOwnSnapshot base;
	ResourceXBootstrapRoundAction action;
	ResourceXDecodedCommon key = old->request;
	uint64 generation = cluster_pcm_own_gen_get(0) + 1;
	uint64 token = cluster_pcm_own_reservation_token_get(0);
	uint8 old_mode = request_buf.pcm_state;
	uint64 new_generation = 0;
	uint32 header;
	BufferDesc *incoming;

	BufferDescriptors = slots;
	NBuffers = 2;
	*GetBufferDescriptor(0) = request_buf;
	if (!keep_mapping)
		pg_atomic_write_u32(&GetBufferDescriptor(0)->state, 0);
	if (release) {
		cluster_pcm_lock_retire_evicted_s(&tag, 1, old_mode, generation, token);
		UT_ASSERT(memcmp(&request_entry()->resource_x_bootstrap_round, old, sizeof(*old)) == 0);
		cluster_pcm_lock_retire_evicted_s(&tag, 0, old_mode, old->delivery_target.generation, token);
		UT_ASSERT(memcmp(&request_entry()->resource_x_bootstrap_round, old, sizeof(*old)) == 0);
		cluster_pcm_lock_retire_evicted_s(&tag, 0, old_mode, generation, token);
		if (nt_install_source_wal) {
			ClusterPcmLocalPiSnapshotV1 pi;
			UT_ASSERT(request_entry() != NULL);
			UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.phase, 0);
			UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(tag, &pi));
			UT_ASSERT(pi.first.record_start != 0);
		} else
			UT_ASSERT(request_entry() == NULL);
	}
	incoming = GetBufferDescriptor(1);
	incoming->buf_id = request_buf.buf_id = 1;
	incoming->tag = tag;
	incoming->buffer_type = BUF_TYPE_CURRENT;
	incoming->pcm_state = PCM_STATE_N;
	pg_atomic_init_u32(&incoming->state, BM_TAG_VALID | BM_IO_IN_PROGRESS | BUF_REFCOUNT_ONE);
	ClusterPcmOwnArray = own;
	header = request_header_lock(incoming);
	if (recycled) {
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(1, 0,
			PCM_OWN_FLAG_GRANT_PENDING, &token), CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(1, 0, token,
			PCM_OWN_FLAG_GRANT_PENDING), CLUSTER_PCM_OWN_OK);
		UT_ASSERT(cluster_pcm_own_gen_bump_checked(1, &new_generation));
		UT_ASSERT_EQ(new_generation, 1);
	}
	cluster_pcm_own_snapshot_locked(incoming, &base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(1, new_generation, PCM_OWN_FLAG_GRANT_PENDING,
		&token), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(incoming, header);
	UT_ASSERT_EQ(token, recycled ? 2 : 1);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_intent_exact(incoming, &base, token,
		RESOURCE_X_ACQUIRE_FIRST_FILL, &request_admission, NULL, &episode), CLUSTER_PCM_OWN_OK);
	action = cluster_pcm_lock_resource_x_acquire_round_step_exact(&key.logical_assertion,
		old->current_master_node, old->resource_formation, old->master_session_incarnation,
		old->r4_record_generation, old->requester_sender_connection_generation,
		old->master_ingress_connection_generation, 9000000, 8900000, ++fake_pcm_clock_us,
		10000, &base, &episode, &prepared, &terminal);
	if (keep_mapping) {
		UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT(memcmp(&request_entry()->resource_x_bootstrap_round, old, sizeof(*old)) == 0);
		return;
	}
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT_EQ(cluster_lms_outbound_enqueue_resource_x_acquire(old->current_master_node,
		&prepared, incoming, &base, token, RESOURCE_X_ACQUIRE_FIRST_FILL, mode,
		&request_admission), CLUSTER_LMS_ENQUEUE_ADMITTED);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.request.target_mode, mode);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_intent.buffer_id, 1);
	if (nt_install_source_wal) {
		ClusterPcmLocalPiFloorV1 cover;
		UT_ASSERT(cluster_pcm_local_pi_floor_v1(&local_pi_writer, &cover));
		UT_ASSERT_EQ(cover.bounded, 2);
	}
}

static void
ss_lifecycle_probes(void)
{
	ClusterPcmResourceXBootstrapRound old;

	if (!ss_check_lifecycle)
		return;
	ss_discard_probe();
	old = request_entry()->resource_x_bootstrap_round;
	for (unsigned i = 0; i < 9; i++) {
		pid_t child;
		fflush(NULL);
		child = fork();
		UT_ASSERT(child >= 0);
		if (child == 0) {
			ss_first_fill(&old, i % 2 ? PCM_STATE_X : PCM_STATE_S, i < 2,
						  i == 4 || i >= 7, i >= 5);
			fflush(NULL);
			_exit(ut_current_failed ? 1 : 0);
		}
		if (child > 0)
			nm_wait_child(child);
	}
}
static void ss_capture(const ResourceXIntentSlot *slot, const ResourceXDecodedFrame *receipt)
{
	ss_old_callback = *slot; ss_old_consumed = *receipt;
	ss_lifecycle_probes();
}
static bool ss_seed_kept(int fd, int mode)
{
	(void)fd; (void)mode;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	return true;
}
static bool ss_holder_kept(int fd, int mode, int node)
{
	(void)fd; (void)mode;
	UT_ASSERT_EQ(cluster_node_id, node);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	return true;
}
static void ss_roles(bool second)
{
	nt_holder_node = second ? 1 : 2; nt_requester_node = second ? 2 : 1;
	nt_source_mode = second ? PCM_STATE_X : PCM_STATE_S;
	nt_target_mode = second ? PCM_STATE_S : PCM_STATE_X;
	nt_seed_master = second ? ss_seed_kept : nm_master;
	nt_seed_holder = second ? ss_holder_kept : nm_parent_as;
	nt_source_finished = second ? xt_source_finished : NULL;
	nt_keep_seed_bytes = true;
}
static bool ss_accept(const ResourceXDecodedFrame *frame, ResourceXApplyResult expected)
{
	ClusterICEnvelope env = {0}; ResourceXRequesterJoinSnapshot joined;
	env.msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE;
	env.source_node_id = 0; env.dest_node_id = cluster_node_id;
	env.epoch = 17; env.payload_length = frame->payload_bytes; auth_peer_boot = 31;
	NM_REQUIRE(gcs_block_resource_x_requester_join_ingress(&env, frame, 61, &joined) == expected);
	return true;
}
static bool ss_reader(int master, int writer, int mode)
{
	PGIOAlignedBlock old_bytes;
	ClusterPcmOwnSnapshot base;
	ClusterPcmResourceXMasterState *state = NULL;
	ClusterPcmResourceXBootstrapRound before;
	ResourceXDecodedFrame done, consumed; ResourceXIntentSlot staged;
	uint64 floor = request_entry()->resource_x_bootstrap_round.highest_attempt_floor;
	NM_REQUIRE(cluster_bufmgr_pcm_own_snapshot(&request_buf, &base) == CLUSTER_PCM_OWN_OK);
	/* This N is the result of the preceding real FORWARD, native invalidate,
	 * holder ACK and source cleanup. Never call the lower S RELEASE tail. */
	UT_ASSERT_EQ(base.pcm_state, PCM_STATE_N);
	ss_lifecycle_probes();
	NM_REQUIRE(!cluster_pcm_lock_resource_x_requester_s_barrier_active_exact(&request_buf.tag));
	memcpy(old_bytes.data, disk_shared.data, BLCKSZ);
	memset(&request_shared, 0, sizeof(request_shared));
	pg_atomic_init_u64(&request_shared.resource_x_transport_mutation_sequence, 1);
	ordinary_sends = ordinary_pauses = ordinary_leaves = 0;
	ordinary_current_calls = ordinary_peer_samples = 0;
	disk_reads = complete_commits = complete_io_calls = complete_broadcasts = 0;
	rl_waits = rl_share_locks = 0; rl_barrier = rl_cancel_wait = false;
	rl_on_wait = rl_on_share = rl_after_deliver = NULL;
	ordinary_active = NULL; nc_fd = master; nc_image_fd = writer; nc_mode = mode;
	nc_source_node = 1; nc_source_boot = 101;
	auth_observation_hook = nc_auth_peer; ordinary_delivery_transport = xt_deliver;
	MyBackendType = B_BACKEND;
	cluster_enabled = cluster_shared_config = cluster_gcs_block_local_cache = true;
	NM_REQUIRE(rl_run(NULL));
	UT_ASSERT_EQ(ordinary_sends, 1); UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), base.generation + 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(memcmp(disk_shared.data, nc_image.body.acquire_image.original_image.page_bytes, BLCKSZ) == 0);
	UT_ASSERT(memcmp(old_bytes.data, disk_shared.data, BLCKSZ) != 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, floor + 1);
	rl_actual_unlock(&request_buf);
	NM_REQUIRE(nc_requester_state(&state));
	NM_REQUIRE(nc_decode(state->requester_settlement_intent.payload,
		RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, RESOURCE_X_SOURCE_COMPLETE_V11_BYTES, &done));
	NM_REQUIRE(nc_stage(&state->requester_settlement_intent.slot, &staged));
	NM_REQUIRE(cluster_pcm_lock_s_eviction_pending(&request_buf.tag, request_buf.buf_id));
	NM_REQUIRE(!cluster_pcm_lock_s_eviction_pending(&request_buf.tag, request_buf.buf_id + 1));
	before = request_entry()->resource_x_bootstrap_round;
	NM_REQUIRE(ss_accept(&ss_old_consumed, RESOURCE_X_APPLY_STALE));
	NM_REQUIRE(!cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
		&ss_old_callback, true, ++fake_pcm_clock_us));
	UT_ASSERT(memcmp(&before, &request_entry()->resource_x_bootstrap_round, sizeof(before)) == 0);
	if (mode != 4) NM_REQUIRE(nc_callback(&staged));
	NM_REQUIRE(nm_send(master, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &done));
	NM_REQUIRE(nm_receive(master, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &consumed));
	NM_REQUIRE(ss_accept(&consumed, RESOURCE_X_APPLY_APPLIED));
	if (mode == 4) {
		UT_ASSERT_EQ(state->requester_settlement_intent.slot.state, RESOURCE_X_INTENT_SLOT_STAGED);
		NM_REQUIRE(nc_callback(&staged));
	}
	UT_ASSERT_EQ(state->requester_settlement_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.resident_s_authorized, 1);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.has_acquire_intent, 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.send.pending, 0);
	NM_REQUIRE(!cluster_pcm_lock_s_eviction_pending(&request_buf.tag, request_buf.buf_id));
	/* The next local reader consumes the resulting real S without REQUEST. */
	NM_REQUIRE(rl_run(NULL)); rl_actual_unlock(&request_buf);
	UT_ASSERT_EQ(ordinary_sends, 1); UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), base.generation + 1);
	complete_idle(); return true;
}
static bool ss_master(int reader, int writer, int mode)
{
	ss_roles(false); NM_REQUIRE(nt_master(writer, reader, mode));
	/* Retain M's directory, grants, attempt floors and canonical cleanup. */
	ss_roles(true); NM_REQUIRE(nt_master(reader, writer, mode));
	return true;
}
static bool ss_reader_role(int master, int writer, int mode, int source, uint64 boot)
{
	ss_roles(false); nm_settled_observer = ss_capture;
	NM_REQUIRE(nt_holder(master, writer, mode)); nm_settled_observer = NULL;
	ss_roles(true); NM_REQUIRE(ss_reader(master, writer, mode));
	(void)source; (void)boot; return true;
}
/* After both real transfers the previous X requester has its completed
 * full-E receipt and now owns a native S. Exercise each successor on its
 * own copy of that state, after the source settlement ACK completed. */
static void
ss_old_writer_after_downgrade(bool ack_staged)
{
	ClusterPcmResourceXBootstrapRound old = request_entry()->resource_x_bootstrap_round;
	ClusterPcmOwnSnapshot base;
	ResourceXDecodedAcquireIntent episode = old.acquire_intent;
	ResourceXDecodedFrame request;
	ResourceXAcquisitionRef terminal;
	ResourceXBootstrapRoundAction action;
	pid_t child;

	UT_ASSERT_EQ(old.has_acquire_intent, 1);
	UT_ASSERT_EQ(old.request.target_mode, PCM_STATE_X);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &base), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(base.pcm_state, PCM_STATE_S);
	UT_ASSERT(base.generation > old.cached_ownership_generation);
	if (!ack_staged) {
		fflush(NULL);
		child = fork();
		UT_ASSERT(child >= 0);
		if (child == 0) {
			cluster_pcm_lock_retire_evicted_s(&base.tag, request_buf.buf_id, PCM_STATE_S,
				base.generation + 1, base.reservation_token + 1);
			UT_ASSERT(request_entry() == NULL || request_entry()->resource_x_bootstrap_round.phase == 0);
			fflush(NULL);
			_exit(ut_current_failed ? 1 : 0);
		}
		if (child > 0)
			nm_wait_child(child);
	}
	episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
	episode.base_generation = base.generation;
	episode.reservation_token = base.reservation_token + 1;
	action = cluster_pcm_lock_resource_x_acquire_round_step_exact(&old.terminal_ref.assertion,
		old.current_master_node, old.resource_formation, old.master_session_incarnation,
		old.r4_record_generation, old.requester_sender_connection_generation,
		old.master_ingress_connection_generation, 900000000, 890000000, ++fake_pcm_clock_us, 10000,
		&base, &episode, &request, &terminal);
	if (ack_staged) {
		UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, old.highest_attempt_floor);
		return;
	}
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT(request.common.assertion_sequence > old.highest_attempt_floor);
}

static void
ss_old_writer_ack_staged(const ClusterPcmResourceXMasterState *state)
{
	UT_ASSERT_EQ(state->holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_STAGED);
	UT_ASSERT_EQ(state->settlement_retry.pending, 0);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
	ss_old_writer_after_downgrade(true);
}

static bool ss_writer_role(int master, int reader, int mode)
{
	ClusterPcmXWriterLedgerEntry *entry;
	ss_roles(false); NM_REQUIRE(xt_requester(master, reader, mode, 2, 101));
	/* A real local X writer changes the page, then the original holder flush
	 * and X-to-S service supplies these bytes to the old reader. */
	entry = rx_prepare(NULL); NM_REQUIRE(entry != NULL);
	NM_REQUIRE(xt_use_writer(entry, true)); UT_ASSERT_EQ(ordinary_sends, 1);
	holder_writes = holder_write_notes = holder_output_wakes = holder_wal_flushes = 0;
	holder_written_wal_flushes = 0; holder_redirty = false;
	local_pi_writer_ready = local_pi_covered = false;
	BufferDescriptorGetContentLock(&request_buf)->tranche = LWTRANCHE_BUFFER_CONTENT;
	if (ss_check_lifecycle)
		nt_source_ack_staged = ss_old_writer_ack_staged;
	ss_roles(true); NM_REQUIRE(nt_holder(master, reader, mode));
	if (ss_check_lifecycle) {
		nt_source_ack_staged = NULL;
		ss_old_writer_after_downgrade(false);
	}
	return true;
}
static void ss_run(int mode)
{
	nt_master_role = ss_master; nt_holder_role = ss_writer_role;
	nt_requester = ss_reader_role;
	nt_run(mode);
}
UT_TEST(test_settled_S_and_revoked_N_drop_evict_and_first_fill)
{
	ss_check_lifecycle = true;
	ss_run(0);
	ss_check_lifecycle = false;
}
UT_TEST(test_revoked_S_reacquires_S_through_real_peer_writer) { ss_run(0); }
UT_TEST(test_S_read_successor_DONE_precedes_holder_ACK) { ss_run(2); }
UT_TEST(test_S_read_successor_retains_inflight_image_and_notice) { ss_run(4); }
UT_TEST(test_S_read_successor_resumes_original_content_wait) { ss_run(5); }
/* Two serial X transfers. Node 2 starts its writer while its own original
 * FIRST_FILL S still owes READ_NOTICE. Only the two local wait slices schedule
 * the message handlers; M0 and the competing writer run in separate processes. */
static int pd_master_fd, pd_writer_fd;
static ClusterPcmResourceXMasterState *pd_read_state;
static ResourceXDecodedFrame pd_forward;
static uint64 pd_seed_attempt, pd_seed_generation, pd_seed_token;

static void
pd_roles(bool second)
{
	ss_roles(second);
	nt_target_mode = PCM_STATE_X;
}
static bool
pd_master(int reader, int writer, int mode)
{
	pd_roles(false);
	NM_REQUIRE(nt_master(writer, reader, mode));
	pd_roles(true);
	return nt_master(reader, writer, mode);
}
static bool
pd_writer(int master, int reader, int mode)
{
	pd_roles(false);
	NM_REQUIRE(xt_requester(master, reader, mode, 2, 101));
	/* The new holder dirties a byte before the return transfer. */
	NM_REQUIRE(xt_use_writer(rx_prepare(NULL), true));
	holder_writes = holder_write_notes = holder_output_wakes = holder_wal_flushes = 0;
	holder_written_wal_flushes = 0; holder_redirty = false;
	local_pi_writer_ready = local_pi_covered = false;
	BufferDescriptorGetContentLock(&request_buf)->tranche = LWTRANCHE_BUFFER_CONTENT;
	pd_roles(true);
	return nt_holder(master, reader, mode);
}
static void
pd_yield(void)
{
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;
	uint32 flags = cluster_pcm_own_flags_get(0);
	unsigned slice = wc_waits + ordinary_pauses;

	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(round->request.assertion_sequence, pd_seed_attempt);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), pd_seed_generation);
	UT_ASSERT_EQ(flags, 0);
	if (wc_waits == 0 || flags != 0) {
		printf("# pre-dispatch S->X paused inside GCS with flags=%u, original read=%llu, resident REQUESTs=%u\n",
			   flags, (unsigned long long)pd_seed_attempt, ordinary_sends);
		pg_re_throw();
	}
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), pd_seed_token + slice);
	MyBackendType = B_LMS;
	if (slice == 1) {
		UT_ASSERT_EQ(round->acquire_read_handoff, 1);
		UT_ASSERT_EQ(round->resident_s_authorized, 0);
		if (!xt_notice(pd_master_fd, pd_read_state, false)) pg_re_throw();
		UT_ASSERT_EQ(round->resident_s_authorized, 1);
		UT_ASSERT_EQ(round->has_acquire_intent, 0);
		if (!nt_queue_forward(pd_master_fd, &pd_forward)) pg_re_throw();
		UT_ASSERT_EQ(pd_forward.kind, RESOURCE_X_WIRE_BLOCK_TO_N);
		UT_ASSERT(pd_forward.has_acquire_decision);
		UT_ASSERT_EQ(pd_forward.body.acquire_decision.source_node, cluster_node_id);
		UT_ASSERT_EQ(pd_forward.common.target_mode, PCM_STATE_X);
	} else {
		UT_ASSERT_EQ(slice, 2);
		UT_ASSERT_EQ(round->resident_s_authorized, 1);
		UT_ASSERT_EQ(round->has_acquire_intent, 0);
		if (!nt_service_forward(pd_master_fd, pd_writer_fd, 0, pd_forward)) pg_re_throw();
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), pd_seed_generation + 1);
		rx_on_wait = ordinary_on_pause = NULL;
	}
	MyBackendType = B_BACKEND;
}
static bool
pd_reader(int master, int writer, int mode, int source, uint64 boot)
{
	ClusterBufmgrFirstFill read;
	ClusterPcmResourceXMasterState *state;
	ClusterPcmXWriterLedgerEntry *entry;
	PGAlignedBlock before;
	bool refused = false;
	(void)source; (void)boot;
	pd_roles(false);
	ordinary_start(&read, 0);
	cluster_node_id = nt_holder_node; nm_fd = master; nm_mode = mode;
	ordinary_delivery_transport = nm_deliver;
	NM_REQUIRE(ordinary_run(&read));
	NM_REQUIRE(nm_requester_notice(&pd_read_state));
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(pd_read_state->requester_settlement_intent.slot.state, RESOURCE_X_INTENT_SLOT_ARMED);
	pd_seed_attempt = request_entry()->resource_x_bootstrap_round.request.assertion_sequence;
	pd_seed_generation = cluster_pcm_own_gen_get(0);
	pd_seed_token = cluster_pcm_own_reservation_token_get(0);
	memcpy(before.data, disk_shared.data, BLCKSZ);
	/* Reuse the drained REQUEST transport. All process, GRD, native and
	 * still-armed settlement state from the first read remains in place. */
	memset(&request_shared, 0, sizeof(request_shared));
	pg_atomic_init_u64(&request_shared.resource_x_transport_mutation_sequence, 1);
	ordinary_sends = ordinary_pauses = wc_waits = wc_failures = 0;
	disk_reads = complete_io_calls = complete_commits = complete_broadcasts = 0;
	wc_r4 = 77; wc_path = RESOURCE_X_WRITER_TARGET; wc_master = 0; wc_session_id = 31;
	pd_master_fd = nc_fd = master; pd_writer_fd = nc_image_fd = writer;
	nc_mode = mode; nc_source_node = 1; nc_source_boot = 101;
	ordinary_delivery_transport = xt_deliver;
	auth_observation_hook = nc_auth_peer;
	/* A separate caller can refuse the first retry at its barrier. */
	rx_barrier = true;
	NM_REQUIRE(rx_prepare(&refused) == NULL && refused);
	UT_ASSERT_EQ(wc_waits, 1); UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), pd_seed_generation);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff, 1);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, pd_seed_attempt);
	rx_barrier = false; wc_waits = 0;
	pd_seed_token = cluster_pcm_own_reservation_token_get(0);
	ordinary_on_pause = rx_on_wait = pd_yield;
	entry = rx_prepare(NULL);
	ordinary_on_pause = rx_on_wait = NULL;
	NM_REQUIRE(entry != NULL);
	UT_ASSERT_EQ(wc_waits, 2); UT_ASSERT_EQ(ordinary_pauses, 0);
	UT_ASSERT_EQ(nc_request.common.observed_mode, PCM_STATE_N);
	UT_ASSERT_EQ(nc_request.common.target_mode, PCM_STATE_X);
	UT_ASSERT_EQ(prepared_episode.path, RESOURCE_X_ACQUIRE_RESIDENT);
	UT_ASSERT_EQ(prepared_episode.base_generation, pd_seed_generation + 1);
	UT_ASSERT(prepared_episode.reservation_token > pd_seed_token + 2);
	UT_ASSERT_EQ(nc_request.common.assertion_sequence, pd_seed_attempt + 1);
	UT_ASSERT_EQ(ordinary_sends, 1); UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_io_calls, 1); UT_ASSERT_EQ(complete_broadcasts, 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), pd_seed_generation + 2);
	UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) != 0);
	UT_ASSERT(memcmp(disk_shared.data, nc_image.body.acquire_image.original_image.page_bytes, BLCKSZ) == 0);
	NM_REQUIRE(xt_use_writer(entry, false));
	NM_REQUIRE(nc_requester_state(&state));
	NM_REQUIRE(xt_notice(master, state, true));
	complete_idle();
	return true;
}
UT_TEST(test_first_fill_notice_and_V4_drain_precede_one_fresh_resident_X)
{
	nt_master_role = pd_master; nt_holder_role = pd_writer; nt_requester = pd_reader;
	nt_run(0);
}
int main(void)
{
	UT_PLAN(6);
	UT_RUN(test_settled_S_and_revoked_N_drop_evict_and_first_fill);
	UT_RUN(test_revoked_S_reacquires_S_through_real_peer_writer);
	UT_RUN(test_S_read_successor_DONE_precedes_holder_ACK);
	UT_RUN(test_S_read_successor_retains_inflight_image_and_notice);
	UT_RUN(test_S_read_successor_resumes_original_content_wait);
	UT_RUN(test_first_fill_notice_and_V4_drain_precede_one_fresh_resident_X);
	UT_DONE(); return ut_failed_count == 0 ? 0 : 1;
}

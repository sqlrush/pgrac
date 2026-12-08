/* S is installed by an ordinary read, revoked for a real peer writer, then
 * reacquired on the same native descriptor. M, R and H keep separate state.
 * Only sockets, authentication, storage and OS scheduling are test leaves.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "test_cluster_native_remote_x_fixture.inc"
/* Use both real directory predicates in the buffer reservation loop. */
#define cluster_gcs_block_resource_x_local_s_barrier_active(tag)                                   \
	(cluster_pcm_lock_resource_x_s_barrier_active(&(tag))                                          \
	 || cluster_pcm_lock_resource_x_requester_s_barrier_active_exact(&(tag)))
#define NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#include "test_cluster_native_resident_lock_fixture.inc"
#undef NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#undef cluster_gcs_block_resource_x_local_s_barrier_active

#include "test_cluster_native_mapping_check.inc"

static bool ss_check_lifecycle;
static bool ss_check_same_slot;
static bool ss_check_retire_evicted_s_broadcast;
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
		UT_ASSERT_EQ(cluster_pcm_lock_ko_local_relation_discard_v4(object_drop_locator, formation,
																   128, &cursor),
					 CLUSTER_PCM_PI_RELATION_PENDING);
		UT_ASSERT(memcmp(round, &saved, sizeof(saved)) == 0);
		pcm_entry_ref_release(&pin);
		cursor = 0;
		UT_ASSERT_EQ(cluster_pcm_lock_ko_local_relation_discard_v4(object_drop_locator, formation,
																   128, &cursor),
					 CLUSTER_PCM_PI_RELATION_EMPTY);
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
ss_first_fill(const ClusterPcmResourceXBootstrapRound *old, uint8 mode, bool release,
			  bool keep_mapping, bool recycled)
{
	BufferDescPadded slots[2] = { 0 };
	ClusterPcmOwnEntry own[2] = { 0 };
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
	uint64 old_binding = request_entry()->binding_generation;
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
		cluster_pcm_lock_retire_evicted_s(&tag, 0, old_mode, old->delivery_target.generation,
										  token);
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
		UT_ASSERT_EQ(
			cluster_pcm_own_reservation_begin_exact(1, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
			CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(
			cluster_pcm_own_reservation_abort_exact(1, 0, token, PCM_OWN_FLAG_GRANT_PENDING),
			CLUSTER_PCM_OWN_OK);
		UT_ASSERT(cluster_pcm_own_gen_bump_checked(1, &new_generation));
		UT_ASSERT_EQ(new_generation, 1);
	}
	cluster_pcm_own_snapshot_locked(incoming, &base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(1, new_generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(incoming, header);
	UT_ASSERT_EQ(token, recycled ? 2 : 1);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_intent_exact(incoming, &base, token,
															 RESOURCE_X_ACQUIRE_FIRST_FILL,
															 &request_admission, NULL, &episode),
				 CLUSTER_PCM_OWN_OK);
	action = cluster_pcm_lock_resource_x_acquire_round_step_exact(
		&key.logical_assertion, old->current_master_node, old->resource_formation,
		old->master_session_incarnation, old->r4_record_generation,
		old->requester_sender_connection_generation, old->master_ingress_connection_generation,
		9000000, 8900000, ++fake_pcm_clock_us, 10000, &base, &episode, &prepared, &terminal);
	if (keep_mapping) {
		UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT(memcmp(&request_entry()->resource_x_bootstrap_round, old, sizeof(*old)) == 0);
		return;
	}
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT_EQ(cluster_lms_outbound_enqueue_resource_x_acquire(
					 old->current_master_node, &prepared, incoming, &base, token,
					 RESOURCE_X_ACQUIRE_FIRST_FILL, mode, &request_admission),
				 CLUSTER_LMS_ENQUEUE_ADMITTED);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.request.target_mode, mode);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_intent.buffer_id, 1);
	if (!release) {
		/* Another backend had observed the original notice. The real
		 * settled-requester clear and replacement above ran in one entry
		 * lock interval. Resuming the observer must leave this new E intact. */
		ResourceXAcquireRoundWait wait = { 0 };
		ClusterPcmResourceXBootstrapRound successor = request_entry()->resource_x_bootstrap_round;

		wait.binding = old_binding;
		wait.sequence = key.assertion_sequence;
		wait.master = old->current_master_node;
		wait.formation = old->resource_formation;
		wait.master_session = old->master_session_incarnation;
		wait.r4_generation = old->r4_record_generation;
		wait.sender_connection = old->requester_sender_connection_generation;
		wait.ingress_connection = old->master_ingress_connection_generation;
		cluster_pcm_decision_record(
			&wait.reason, cluster_pcm_decide_wait(
							  2302, "install_settlement", RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE,
							  RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED,
							  "requester_settlement_intent", wait.sequence, "entry.wait_cv"));
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_prior_wait(&tag, &wait, 9000000, NULL, NULL),
			RESOURCE_X_APPLY_REOBSERVE);
		UT_ASSERT(
			memcmp(&successor, &request_entry()->resource_x_bootstrap_round, sizeof(successor))
			== 0);
	}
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
			ss_first_fill(&old, i % 2 ? PCM_STATE_X : PCM_STATE_S, i < 2, i == 4 || i >= 7, i >= 5);
			fflush(NULL);
			_exit(ut_current_failed ? 1 : 0);
		}
		if (child > 0)
			nm_wait_child(child);
	}
}
static void
ss_capture(const ResourceXIntentSlot *slot, const ResourceXDecodedFrame *receipt)
{
	ss_old_callback = *slot;
	ss_old_consumed = *receipt;
	ss_lifecycle_probes();
}
static bool
ss_seed_kept(int fd, int mode)
{
	(void)fd;
	(void)mode;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	return true;
}
static bool
ss_holder_kept(int fd, int mode, int node)
{
	(void)fd;
	(void)mode;
	UT_ASSERT_EQ(cluster_node_id, node);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	return true;
}
static void
ss_roles(bool second)
{
	nt_holder_node = second ? 1 : 2;
	nt_requester_node = second ? 2 : 1;
	nt_source_mode = second ? PCM_STATE_X : PCM_STATE_S;
	nt_target_mode = second ? PCM_STATE_S : PCM_STATE_X;
	nt_seed_master = second ? ss_seed_kept : nm_master;
	nt_seed_holder = second ? ss_holder_kept : nm_parent_as;
	nt_source_finished = second ? xt_source_finished : NULL;
	nt_keep_seed_bytes = true;
}
static bool
ss_accept(const ResourceXDecodedFrame *frame, ResourceXApplyResult expected)
{
	ClusterICEnvelope env = { 0 };
	ResourceXRequesterJoinSnapshot joined;
	env.msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE;
	env.source_node_id = 0;
	env.dest_node_id = cluster_node_id;
	env.epoch = 17;
	env.payload_length = frame->payload_bytes;
	auth_peer_boot = 31;
	NM_REQUIRE(gcs_block_resource_x_requester_join_ingress(&env, frame, 61, &joined) == expected);
	return true;
}
/* A8 request 3116 completed S, then a peer acquired X. A new first fill
 * reuses the original descriptor with a later generation and reservation. */
static void
ss_revoked_same_slot_first_fill(void)
{
	ClusterPcmResourceXBootstrapRound old = request_entry()->resource_x_bootstrap_round;
	ResourceXDecodedFrame prepared;
	ResourceXAcquisitionRef terminal;
	ResourceXDecodedAcquireIntent episode;
	ClusterPcmOwnSnapshot base;
	uint32 header;
	uint64 token, generation;
	pid_t child;

	fflush(NULL);
	child = fork();
	UT_ASSERT(child >= 0);
	if (child != 0) {
		if (child > 0)
			nm_wait_child(child);
		return;
	}
	UT_ASSERT_EQ(old.resident_s_authorized, 1);
	UT_ASSERT_EQ(request_buf.buf_id, old.acquire_intent.buffer_id);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	/* Mapping invalidation advances the same native slot without resetting
	 * its token. The next pinned input has no valid page to consume. */
	header = request_header_lock(&request_buf);
	UT_ASSERT(cluster_pcm_own_gen_bump_checked(request_buf.buf_id, &generation));
	request_buf.buffer_type = BUF_TYPE_CURRENT;
	UnlockBufHdr(&request_buf, BM_TAG_VALID | BM_IO_IN_PROGRESS | BUF_REFCOUNT_ONE);
	header = request_header_lock(&request_buf);
	cluster_pcm_own_snapshot_locked(&request_buf, &base);
	UT_ASSERT_EQ(base.generation, generation);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(request_buf.buf_id, generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, header);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_intent_exact(&request_buf, &base, token,
															 RESOURCE_X_ACQUIRE_FIRST_FILL,
															 &request_admission, NULL, &episode),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT(base.generation > old.delivery_target.generation);
	UT_ASSERT(base.reservation_token > old.delivery_target.reservation_token);
	for (int cut = 0; cut < 4; cut++) {
		ClusterPcmOwnSnapshot observed = base;
		ResourceXDecodedAcquireIntent intent = episode;
		ResourceXBootstrapRoundAction action;

		if (cut == 0)
			observed.generation = intent.base_generation = old.delivery_target.generation;
		else if (cut == 1) {
			observed.reservation_token = old.delivery_target.reservation_token - 1;
			intent.reservation_token = observed.reservation_token + 1;
		} else if (cut == 2)
			observed.semantic_buf_state |= BM_VALID;
		action = cluster_pcm_lock_resource_x_acquire_round_step_exact(
			&old.request.logical_assertion, old.current_master_node, old.resource_formation,
			old.master_session_incarnation, old.r4_record_generation,
			old.requester_sender_connection_generation, old.master_ingress_connection_generation,
			9000000, 8900000, ++fake_pcm_clock_us, 10000, &observed, &intent, &prepared, &terminal);
		if (cut < 3) {
			UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
			UT_ASSERT(memcmp(&request_entry()->resource_x_bootstrap_round, &old, sizeof(old)) == 0);
		} else {
			UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
			if (action == RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST) {
				UT_ASSERT(prepared.common.assertion_sequence > old.highest_attempt_floor);
				UT_ASSERT_EQ(cluster_lms_outbound_enqueue_resource_x_acquire(
								 old.current_master_node, &prepared, &request_buf, &base, token,
								 RESOURCE_X_ACQUIRE_FIRST_FILL, PCM_STATE_S, &request_admission),
							 CLUSTER_LMS_ENQUEUE_ADMITTED);
			}
		}
	}
	fflush(NULL);
	_exit(ut_current_failed ? 1 : 0);
}

static struct {
	BufferTag tag;
	uint64 generation;
	uint64 token;
	uint64 binding;
} ss_retire_ctx;

static void
ss_retire_evicted_s_at_sleep(ConditionVariable *cv, long timeout, uint32 event)
{
	struct StopPcmEntryLayout *entry = request_entry();

	UT_ASSERT(entry != NULL);
	UT_ASSERT(cv == &entry->wait_cv && cv == fake_cv_prepared_on);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_COMPATIBLE_STATE_WAIT);
	UT_ASSERT_EQ(timeout, 10);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->wait_refcount), 1);
	fake_cv_watch = cv;
	fake_cv_watch_broadcasts = 0;
	cluster_pcm_lock_retire_evicted_s(&ss_retire_ctx.tag, 0, PCM_STATE_S, ss_retire_ctx.generation,
									  ss_retire_ctx.token);
	UT_ASSERT(request_entry() == entry);
	UT_ASSERT_EQ(entry->binding_generation, ss_retire_ctx.binding);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.phase, 0);
	UT_ASSERT_EQ(fake_cv_watch_broadcasts, 1);
	fake_cv_watch = NULL;
}

/* Evicting a settled-S copy while a slow-path waiter is enrolled on entry->wait_cv
 * must broadcast wait_cv when the settled requester history is cleared, and must
 * not broadcast when no retirement occurs. */
static void
ss_retire_evicted_s_broadcast_probe(void)
{
	pid_t child;

	fflush(NULL);
	child = fork();
	UT_ASSERT(child >= 0);
	if (child != 0) {
		if (child > 0)
			nm_wait_child(child);
		return;
	}
	{
		struct StopPcmEntryLayout *entry = request_entry();
		ClusterPcmResourceXBootstrapRound old = entry->resource_x_bootstrap_round;
		ClusterPcmOwnSnapshot native;
		ResourceXCallerWitness caller = { 0 };
		ResourceXDecodedFrame dispatch = { 0 };
		ResourceXAcquisitionRef terminal = { 0 };
		ResourceXBootstrapRoundAction action;
		ResourceXApplyResult waited;
		BufferTag tag = request_buf.tag;
		uint64 old_gen = cluster_pcm_own_gen_get(0);
		uint64 evict_gen = old_gen + 1;
		uint64 token = cluster_pcm_own_reservation_token_get(0);
		uint64 deadline = fake_pcm_clock_us + 50000;
		int sleeps;

		UT_ASSERT_EQ(old.phase, 1); /* REQUEST_DISPATCHED */
		UT_ASSERT_EQ(old.resident_s_authorized, 1);
		UT_ASSERT_EQ(old.has_acquire_intent, 0);
		UT_ASSERT_EQ(old.delivery_target.buffer_id_plus_one, 1);
		UT_ASSERT_EQ(old.delivery_target.generation, old_gen);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &native), CLUSTER_PCM_OWN_OK);

		/* Negative checks: mismatched buffer or stale generation must not clear or broadcast. */
		fake_cv_watch = &entry->wait_cv;
		fake_cv_watch_broadcasts = 0;
		cluster_pcm_lock_retire_evicted_s(&tag, 1, PCM_STATE_S, evict_gen, token);
		UT_ASSERT(memcmp(&entry->resource_x_bootstrap_round, &old, sizeof(old)) == 0);
		UT_ASSERT_EQ(fake_cv_watch_broadcasts, 0);
		cluster_pcm_lock_retire_evicted_s(&tag, 0, PCM_STATE_S, old.delivery_target.generation,
										  token);
		UT_ASSERT(memcmp(&entry->resource_x_bootstrap_round, &old, sizeof(old)) == 0);
		UT_ASSERT_EQ(fake_cv_watch_broadcasts, 0);
		fake_cv_watch = NULL;

		/* Positive check: slow-path waiter sleeps on entry->wait_cv with wait_refcount == 1
		 * and must be signaled (not timed out) when retire_evicted_s clears the settled S. */
		action = cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
			&old.request.logical_assertion, old.current_master_node, old.resource_formation,
			old.master_session_incarnation, old.r4_record_generation,
			old.requester_sender_connection_generation, old.master_ingress_connection_generation,
			deadline, 10000, fake_pcm_clock_us, 10, 0, 0, true, true, false, 0, &caller, &native,
			&dispatch, &terminal);
		UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_WAIT);

		ss_retire_ctx.tag = tag;
		ss_retire_ctx.generation = evict_gen;
		ss_retire_ctx.token = token;
		ss_retire_ctx.binding = entry->binding_generation;
		sleeps = fake_cv_sleep_count;
		fake_cv_sleep_hook = ss_retire_evicted_s_at_sleep;
		waited = cluster_pcm_lock_resource_x_bootstrap_round_wait_caller_exact(
			&old.request.logical_assertion, old.current_master_node, old.resource_formation,
			old.master_session_incarnation, old.r4_record_generation,
			old.requester_sender_connection_generation, old.master_ingress_connection_generation,
			10000, deadline, 10, &caller);
		UT_ASSERT_EQ(waited, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
		UT_ASSERT(fake_cv_sleep_hook == NULL);
		UT_ASSERT(!fake_cv_timed_sleep_timed_out);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->wait_refcount), 0);

		action = cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
			&old.request.logical_assertion, old.current_master_node, old.resource_formation,
			old.master_session_incarnation, old.r4_record_generation,
			old.requester_sender_connection_generation, old.master_ingress_connection_generation,
			deadline, 10000, ++fake_pcm_clock_us, 10, 0, 0, true, true, false, 0, &caller, &native,
			&dispatch, &terminal);
		UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
		UT_ASSERT_EQ(dispatch.common.assertion_sequence, old.highest_attempt_floor + 1);
	}
	fflush(NULL);
	_exit(ut_current_failed ? 1 : 0);
}
static bool
ss_reader(int master, int writer, int mode)
{
	PGIOAlignedBlock old_bytes;
	ClusterPcmOwnSnapshot base;
	ClusterPcmResourceXMasterState *state = NULL;
	ClusterPcmResourceXBootstrapRound before;
	ResourceXDecodedFrame done, consumed;
	ResourceXIntentSlot staged;
	uint64 floor = request_entry()->resource_x_bootstrap_round.highest_attempt_floor;
	NM_REQUIRE(cluster_bufmgr_pcm_own_snapshot(&request_buf, &base) == CLUSTER_PCM_OWN_OK);
	/* This N is the result of the preceding real FORWARD, native invalidate,
	 * holder ACK and source cleanup. Never call the lower S RELEASE tail. */
	UT_ASSERT_EQ(base.pcm_state, PCM_STATE_N);
	ss_lifecycle_probes();
	if (ss_check_same_slot)
		ss_revoked_same_slot_first_fill();
	NM_REQUIRE(!cluster_pcm_lock_resource_x_requester_s_barrier_active_exact(&request_buf.tag));
	memcpy(old_bytes.data, disk_shared.data, BLCKSZ);
	memset(&request_shared, 0, sizeof(request_shared));
	pg_atomic_init_u64(&request_shared.resource_x_transport_mutation_sequence, 1);
	ordinary_sends = ordinary_pauses = ordinary_leaves = 0;
	ordinary_current_calls = ordinary_peer_samples = 0;
	disk_reads = complete_commits = complete_io_calls = complete_broadcasts = 0;
	rl_waits = rl_share_locks = 0;
	rl_barrier = rl_cancel_wait = false;
	rl_on_wait = rl_on_share = rl_after_deliver = NULL;
	ordinary_active = NULL;
	nc_fd = master;
	nc_image_fd = writer;
	nc_mode = mode;
	nc_source_node = 1;
	nc_source_boot = 101;
	auth_observation_hook = nc_auth_peer;
	ordinary_delivery_transport = xt_deliver;
	MyBackendType = B_BACKEND;
	cluster_enabled = cluster_shared_config = cluster_gcs_block_local_cache = true;
	NM_REQUIRE(rl_run(NULL));
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), base.generation + 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(
		memcmp(disk_shared.data, nc_image.body.acquire_image.original_image.page_bytes, BLCKSZ)
		== 0);
	UT_ASSERT(memcmp(old_bytes.data, disk_shared.data, BLCKSZ) != 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, floor + 1);
	rl_actual_unlock(&request_buf);
	NM_REQUIRE(nc_requester_state(&state));
	NM_REQUIRE(nc_decode(state->requester_settlement_intent.payload,
						 RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, RESOURCE_X_SOURCE_COMPLETE_V11_BYTES,
						 &done));
	NM_REQUIRE(nc_stage(&state->requester_settlement_intent.slot, &staged));
	NM_REQUIRE(cluster_pcm_lock_s_eviction_pending(&request_buf.tag, request_buf.buf_id));
	NM_REQUIRE(!cluster_pcm_lock_s_eviction_pending(&request_buf.tag, request_buf.buf_id + 1));
	before = request_entry()->resource_x_bootstrap_round;
	NM_REQUIRE(ss_accept(&ss_old_consumed, RESOURCE_X_APPLY_STALE));
	NM_REQUIRE(!cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
		&ss_old_callback, true, ++fake_pcm_clock_us));
	UT_ASSERT(memcmp(&before, &request_entry()->resource_x_bootstrap_round, sizeof(before)) == 0);
	if (mode != 4)
		NM_REQUIRE(nc_callback(&staged));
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
	if (ss_check_retire_evicted_s_broadcast)
		ss_retire_evicted_s_broadcast_probe();
	/* The next local reader consumes the resulting real S without REQUEST. */
	NM_REQUIRE(rl_run(NULL));
	rl_actual_unlock(&request_buf);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), base.generation + 1);
	complete_idle();
	return true;
}
static bool
ss_master(int reader, int writer, int mode)
{
	ss_roles(false);
	NM_REQUIRE(nt_master(writer, reader, mode));
	/* Retain M's directory, grants, attempt floors and canonical cleanup. */
	ss_roles(true);
	NM_REQUIRE(nt_master(reader, writer, mode));
	return true;
}
static bool
ss_reader_role(int master, int writer, int mode, int source, uint64 boot)
{
	ss_roles(false);
	nm_settled_observer = ss_capture;
	NM_REQUIRE(nt_holder(master, writer, mode));
	nm_settled_observer = NULL;
	ss_roles(true);
	NM_REQUIRE(ss_reader(master, writer, mode));
	(void)source;
	(void)boot;
	return true;
}
/* After both real transfers the previous X requester has its completed
 * full-E receipt and now owns a native S. Exercise each successor on its
 * own copy of that state, after the source settlement ACK completed. */
static ResourceXCallerWitness ss_remote_join;

static void
ss_join_before_image(void)
{
	const ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;

	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT(round->current_master_node != cluster_node_id);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_caller_observe_exact(
					 &round->request.logical_assertion, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation,
					 &ss_remote_join),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ss_remote_join.joined_request.assertion_sequence,
				 round->request.assertion_sequence);
	UT_ASSERT_EQ(ss_remote_join.entry_binding_generation, request_entry()->binding_generation);
	ordinary_delivery_transport = xt_deliver;
	xt_deliver();
}

static void
ss_schedule_inflight_join(void)
{
	ordinary_delivery_transport = ss_join_before_image;
}

static void
ss_check_remote_join_after_handoff(const ClusterPcmResourceXBootstrapRound *old,
								   const ClusterPcmOwnSnapshot *current)
{
	for (unsigned cut = 0; cut < 2; cut++) {
		ResourceXCallerWitness caller = ss_remote_join;
		ClusterPcmOwnSnapshot native = *current;
		ResourceXDecodedFrame dispatch = { 0 };
		ResourceXAcquisitionRef terminal = { 0 };
		ResourceXBootstrapRoundAction action;
		unsigned steps = 0, immediate_duplicates = 0;
		int sleeps = fake_cv_sleep_count;
		const uint64 deadline = fake_pcm_clock_us + 1000;

		UT_ASSERT(old->current_master_node != cluster_node_id);
		UT_ASSERT_EQ(caller.joined_request.assertion_sequence, old->request.assertion_sequence);
		UT_ASSERT_EQ(caller.entry_binding_generation, request_entry()->binding_generation);
		if (cut == 0)
			native.generation = old->cached_ownership_generation - 1;
		/* Bound the historical GCS WAIT -> DUPLICATE -> same-step cycle. */
		for (steps = 1;; steps++) {
			ResourceXApplyResult waited;

			action = cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
				&old->request.logical_assertion, old->current_master_node, old->resource_formation,
				old->master_session_incarnation, old->r4_record_generation,
				old->requester_sender_connection_generation,
				old->master_ingress_connection_generation, deadline, 10000, fake_pcm_clock_us, 10,
				0, 0, true, true, false, 0, &caller, &native, &dispatch, &terminal);
			if (action != RESOURCE_X_BOOTSTRAP_ROUND_WAIT || steps == 2)
				break;
			waited = cluster_pcm_lock_resource_x_bootstrap_round_wait_caller_exact(
				&old->request.logical_assertion, old->current_master_node, old->resource_formation,
				old->master_session_incarnation, old->r4_record_generation,
				old->requester_sender_connection_generation,
				old->master_ingress_connection_generation, 10, deadline, 1, &caller);
			if (waited != RESOURCE_X_APPLY_DUPLICATE || fake_cv_sleep_count != sleeps)
				break;
			immediate_duplicates++;
		}
		printf("# remote joined X: cut=%u master=%d requester=%d original=%llu binding=%llu "
			   "action=%d reobserve=%llu steps=%u immediate_duplicate=%u sleeps=%d\n",
			   cut, old->current_master_node, cluster_node_id,
			   (unsigned long long)old->request.assertion_sequence,
			   (unsigned long long)ss_remote_join.entry_binding_generation, action,
			   (unsigned long long)caller.reobserve_attempt, steps, immediate_duplicates,
			   fake_cv_sleep_count - sleeps);
		UT_ASSERT_EQ(steps, 1);
		UT_ASSERT_EQ(immediate_duplicates, 0);
		UT_ASSERT_EQ(fake_cv_sleep_count, sleeps);
		UT_ASSERT_EQ(action, cut == 0 ? RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED
									  : RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
		UT_ASSERT_EQ(caller.reobserve_attempt, cut == 0 ? 0 : old->request.assertion_sequence);
		if (cut != 0)
			UT_ASSERT_EQ(caller.joined_request.assertion_sequence, 0);
		UT_ASSERT_EQ(terminal.acquisition_generation, 0);
		UT_ASSERT(memcmp(old, &request_entry()->resource_x_bootstrap_round, sizeof(*old)) == 0);
	}
}

static PROC_HDR ss_proc_header;

static void
ss_register_waiter(void)
{
	ss_proc_header.allProcs = MyProc;
	ss_proc_header.allProcCount = 1;
	ProcGlobal = &ss_proc_header;
	my_wait_event_info = &MyProc->wait_event_info;
}

static uint64 ss_wait_deadline;
static unsigned ss_wait_enrollments;
static void
ss_expire_2409(void)
{
	ss_wait_enrollments++;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	fake_pcm_clock_us = ss_wait_deadline;
}

/* The caller has a pinned S, while the previous owner still owes its
 * physically staged holder ACK. An original deadline cannot release that ACK. */
static void
ss_2301_resident_deadline(void)
{
	pid_t child;
	fflush(NULL);
	child = fork();
	UT_ASSERT(child >= 0);
	if (child == 0) {
		const uint64 old_seq
			= request_entry()->resource_x_bootstrap_round.request.assertion_sequence;
		unsigned old_sends = ordinary_sends;
		ResourceXApplyResult result = RESOURCE_X_APPLY_INVALID;
		uint64 deadline;
		bool retry = false;
		volatile bool threw = false;

		MyBackendType = B_BACKEND;
		cluster_enabled = cluster_shared_config = cluster_gcs_block_local_cache = true;
		ss_wait_deadline = deadline = fake_pcm_clock_us + 5000;
		ss_wait_enrollments = wc_waits = 0;
		ss_register_waiter();
		fake_cv_prepare_hook = ss_expire_2409;
		PG_TRY();
		{
			result = cluster_bufmgr_pcm_acquire_resident_x(&request_buf, &request_buf.tag, 77,
														   &deadline, NULL, &retry, NULL,
														   &(ClusterWriterFailure){ 0 });
		}
		PG_CATCH();
		{
			threw = true;
		}
		PG_END_TRY();
		printf("# 2301 staged holder ACK: result=%d retry=%d threw=%d entry_enrollments=%u "
			   "generic_waits=%u old_seq=%llu new_sends=%u native_flags=%u\n",
			   (int)result, retry, (bool)threw, ss_wait_enrollments, wc_waits,
			   (unsigned long long)old_seq, ordinary_sends - old_sends,
			   cluster_pcm_own_flags_get(0));
		UT_ASSERT(!threw && retry && result == RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT_EQ(ss_wait_enrollments, 1);
		UT_ASSERT_EQ(wc_waits, 0);
		UT_ASSERT_EQ(deadline, ss_wait_deadline);
		UT_ASSERT_EQ(fake_pcm_clock_us, deadline);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(ordinary_sends, old_sends);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.request.assertion_sequence,
					 old_seq);
		fflush(NULL);
		_exit(ut_current_failed ? 1 : 0);
	}
	if (child > 0)
		nm_wait_child(child);
}

static ResourceXIntentSlot ss_wait_ack;

static void
ss_ack_at_sleep(ConditionVariable *cv, long timeout, uint32 event)
{
	ResourceXIntentSlot wrong = ss_wait_ack;

	UT_ASSERT(cv == &request_entry()->wait_cv);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_PRIOR_ROUND);
	UT_ASSERT_EQ(timeout, -1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	wrong.send_episode++;
	fake_cv_watch = cv;
	fake_cv_watch_broadcasts = 0;
	UT_ASSERT(!cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&wrong, true,
																			 ++fake_pcm_clock_us));
	UT_ASSERT_EQ(fake_cv_watch_broadcasts, 0);
	UT_ASSERT(nc_callback(&ss_wait_ack));
	UT_ASSERT(fake_cv_watch_broadcasts > 0);
	fake_cv_watch = NULL;
}

/* Change the original request after the ordinary writer has withdrawn its
 * own GP. A real failure must carry that prior identity past local cleanup. */
static void
ss_fail_prior_at_enrollment(void)
{
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;

	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	round->failed_attempt_floor = round->request.assertion_sequence;
	round->highest_attempt_floor = ++round->request.assertion_sequence;
}

static void
ss_prior_failure_reaches_writer(void)
{
	pid_t child;

	fflush(NULL);
	child = fork();
	UT_ASSERT(child >= 0);
	if (child == 0) {
		ResourceXDecodedCommon old = request_entry()->resource_x_bootstrap_round.request;
		ClusterWriterFailure cause = { 0 };
		uint64 deadline = fake_pcm_clock_us + 5000;
		unsigned sends = ordinary_sends;
		bool retry = false;

		MyBackendType = B_BACKEND;
		cluster_enabled = cluster_shared_config = cluster_gcs_block_local_cache = true;
		ss_register_waiter();
		fake_cv_prepare_hook = ss_fail_prior_at_enrollment;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_acquire_resident_x(&request_buf, &request_buf.tag, 77,
														   &deadline, NULL, &retry, NULL, &cause),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(!retry);
		UT_ASSERT(cause.function && strcmp(cause.function, "pcm_acquire_prior_current") == 0);
		UT_ASSERT(cause.predicate
				  && strcmp(cause.predicate, "prior_requester_failed_or_blocked") == 0);
		UT_ASSERT_EQ(cause.actual, old.assertion_sequence);
		UT_ASSERT_EQ(cause.expected, old.assertion_sequence);
		UT_ASSERT_EQ(cause.request.assertion_sequence, old.assertion_sequence);
		UT_ASSERT_EQ(cause.request.resource_formation, old.resource_formation);
		UT_ASSERT_EQ(cause.request.master_session_incarnation, old.master_session_incarnation);
		UT_ASSERT(
			resource_x_assertion_equal(&cause.request.logical_assertion, &old.logical_assertion));
		printf("# resident writer refusal: producer=%s predicate=%s request=%llu formation=%llu "
			   "session=%llu new_sends=%u\n",
			   cause.function ? cause.function : "-", cause.predicate ? cause.predicate : "-",
			   (unsigned long long)cause.request.assertion_sequence,
			   (unsigned long long)cause.request.resource_formation,
			   (unsigned long long)cause.request.master_session_incarnation,
			   ordinary_sends - sends);
		UT_ASSERT_EQ(ordinary_sends, sends);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		fflush(NULL);
		_exit(ut_current_failed ? 1 : 0);
	}
	if (child > 0)
		nm_wait_child(child);
}

static void
ss_old_writer_after_downgrade(bool ack_staged)
{
	ClusterPcmResourceXBootstrapRound old = request_entry()->resource_x_bootstrap_round;
	ClusterPcmOwnSnapshot base;
	ResourceXDecodedAcquireIntent episode = old.acquire_intent;
	ResourceXDecodedFrame request;
	ResourceXAcquisitionRef terminal;
	ResourceXBootstrapRoundAction action;
	ResourceXAcquireRoundWait wait;
	pid_t child;

	UT_ASSERT_EQ(old.has_acquire_intent, 1);
	UT_ASSERT_EQ(old.request.target_mode, PCM_STATE_X);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &base), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(base.pcm_state, PCM_STATE_S);
	UT_ASSERT(base.generation > old.cached_ownership_generation);
	if (!ack_staged) {
		ss_check_remote_join_after_handoff(&old, &base);
		fflush(NULL);
		child = fork();
		UT_ASSERT(child >= 0);
		if (child == 0) {
			cluster_pcm_lock_retire_evicted_s(&base.tag, request_buf.buf_id, PCM_STATE_S,
											  base.generation + 1, base.reservation_token + 1);
			UT_ASSERT(request_entry() == NULL
					  || request_entry()->resource_x_bootstrap_round.phase == 0);
			fflush(NULL);
			_exit(ut_current_failed ? 1 : 0);
		}
		if (child > 0)
			nm_wait_child(child);
	}
	episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
	episode.base_generation = base.generation;
	episode.reservation_token = base.reservation_token + 1;
	action = cluster_pcm_lock_resource_x_acquire_round_step_observe_exact(
		&old.terminal_ref.assertion, old.current_master_node, old.resource_formation,
		old.master_session_incarnation, old.r4_record_generation,
		old.requester_sender_connection_generation, old.master_ingress_connection_generation,
		900000000, 890000000, ++fake_pcm_clock_us, 10000, &base, &episode, &request, &terminal,
		&wait);
	if (ack_staged) {
		UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
		UT_ASSERT_EQ(wait.reason.id, 2301);
		UT_ASSERT(wait.reason.field && strcmp(wait.reason.field, "holder_status") == 0);
		UT_ASSERT(wait.reason.owner && strcmp(wait.reason.owner, "LMS_sender") == 0);
		UT_ASSERT_EQ(wait.reason.decision, CLUSTER_PCM_DECISION_WAIT);
		UT_ASSERT_EQ(wait.sequence, old.request.assertion_sequence);
		UT_ASSERT_EQ(wait.binding, request_entry()->binding_generation);
		fflush(NULL);
		child = fork();
		UT_ASSERT(child >= 0);
		if (child == 0) {
			uint32 pins = pg_atomic_read_u32(&request_entry()->pin_count);
			uint32 wait_refs = pg_atomic_read_u32(&request_entry()->wait_refcount);
			int sleeps = fake_cv_sleep_count;

			fake_cv_sleep_hook = ss_ack_at_sleep;
			UT_ASSERT_EQ(
				cluster_pcm_lock_resource_x_acquire_prior_wait(&base.tag, &wait, 0, NULL, NULL),
				RESOURCE_X_APPLY_REOBSERVE);
			UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
			UT_ASSERT_EQ(pg_atomic_read_u32(&request_entry()->wait_refcount), wait_refs);
			UT_ASSERT_EQ(pg_atomic_read_u32(&request_entry()->pin_count), pins);
			UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor,
						 old.highest_attempt_floor);
			fflush(NULL);
			_exit(ut_current_failed ? 1 : 0);
		}
		if (child > 0)
			nm_wait_child(child);
		ss_wait_deadline = fake_pcm_clock_us + 5000;
		ss_wait_enrollments = 0;
		ss_register_waiter();
		fake_cv_prepare_hook = ss_expire_2409;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_prior_wait(&base.tag, &wait,
																	ss_wait_deadline, NULL, NULL),
					 RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT_EQ(ss_wait_enrollments, 1);
		UT_ASSERT_EQ(fake_pcm_clock_us, ss_wait_deadline);
		ClusterWriterFailure cause = { 0 };
		wait.binding++;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_prior_wait(&base.tag, &wait,
																	ss_wait_deadline, NULL, &cause),
					 RESOURCE_X_APPLY_STALE);
		UT_ASSERT(cause.predicate && strcmp(cause.predicate, "prior_entry_binding") == 0);
		UT_ASSERT_EQ(cause.expected, wait.binding);
		UT_ASSERT_EQ(cause.actual, request_entry()->binding_generation);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor,
					 old.highest_attempt_floor);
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
	ss_wait_ack = state->holder_status_intent.slot;
	ss_2301_resident_deadline();
	ss_prior_failure_reaches_writer();
	ss_old_writer_after_downgrade(true);
}

static bool
ss_writer_role(int master, int reader, int mode)
{
	ClusterPcmXWriterLedgerEntry *entry;
	ss_roles(false);
	if (ss_check_lifecycle) {
		rx_writer_start(1, 4);
		memset(&ss_remote_join, 0, sizeof(ss_remote_join));
		request_hook = ss_schedule_inflight_join;
		NM_REQUIRE(xt_requester_started(master, reader, mode, 2, 101));
		request_hook = NULL;
	} else {
		NM_REQUIRE(xt_requester(master, reader, mode, 2, 101));
	}
	/* A real local X writer changes the page, then the original holder flush
	 * and X-to-S service supplies these bytes to the old reader. */
	entry = rx_prepare(NULL);
	NM_REQUIRE(entry != NULL);
	NM_REQUIRE(xt_use_writer(entry, true));
	UT_ASSERT_EQ(ordinary_sends, 1);
	holder_writes = holder_write_notes = holder_output_wakes = holder_wal_flushes = 0;
	holder_written_wal_flushes = 0;
	holder_redirty = false;
	local_pi_writer_ready = local_pi_covered = false;
	BufferDescriptorGetContentLock(&request_buf)->tranche = LWTRANCHE_BUFFER_CONTENT;
	if (ss_check_lifecycle)
		nt_source_ack_staged = ss_old_writer_ack_staged;
	ss_roles(true);
	NM_REQUIRE(nt_holder(master, reader, mode));
	if (ss_check_lifecycle) {
		nt_source_ack_staged = NULL;
		ss_old_writer_after_downgrade(false);
	}
	return true;
}
static void
ss_run(int mode)
{
	nt_master_role = ss_master;
	nt_holder_role = ss_writer_role;
	nt_requester = ss_reader_role;
	nt_run(mode);
}
UT_TEST(test_settled_S_and_revoked_N_drop_evict_and_first_fill)
{
	ss_check_lifecycle = true;
	ss_run(0);
	ss_check_lifecycle = false;
}
UT_TEST(test_revoked_S_allows_a_new_first_fill_on_the_same_later_slot)
{
	ss_check_same_slot = true;
	ss_run(0);
	ss_check_same_slot = false;
}
UT_TEST(test_retire_evicted_s_broadcasts_wait_cv_to_sleeping_bootstrap_waiter)
{
	ss_check_retire_evicted_s_broadcast = true;
	ss_run(0);
	ss_check_retire_evicted_s_broadcast = false;
}
UT_TEST(test_revoked_S_reacquires_S_through_real_peer_writer)
{
	ss_run(0);
}
UT_TEST(test_S_read_successor_DONE_precedes_holder_ACK)
{
	ss_run(2);
}
UT_TEST(test_S_read_successor_retains_inflight_image_and_notice)
{
	ss_run(4);
}
UT_TEST(test_S_read_successor_resumes_original_content_wait)
{
	ss_run(5);
}
/* Two serial X transfers. Node 2 starts its writer while its own original
 * FIRST_FILL S still owes READ_NOTICE. Only the two local wait slices schedule
 * the message handlers; M0 and the competing writer run in separate processes. */
static int pd_master_fd, pd_writer_fd;
static ClusterPcmResourceXMasterState *pd_read_state;
static ResourceXDecodedFrame pd_forward;
static uint64 pd_seed_attempt, pd_seed_generation, pd_seed_token;
static unsigned pd_registered_waits;
static unsigned pd_prior_sleeps, pd_prior_timeouts, pd_prior_wakes;
static void (*pd_sleep_publication)(void);

/* Only replace the host sleep syscall. A real producer must wake the same
 * registered entry CV or publish the gate to this backend's process latch. */
void
ResetLatch(Latch *latch)
{
	latch->is_set = false;
}

int
WaitLatch(Latch *latch, int events, long timeout, uint32 event)
{
	unsigned before = source_drain_latch_wakes;
	unsigned broadcasts = fake_cv_broadcast_count;
	void (*publish)(void) = pd_sleep_publication;

	if (event != WAIT_EVENT_PCM_PRIOR_ROUND || !publish)
		pg_re_throw();
	UT_ASSERT(latch == &MyProc->procLatch);
	UT_ASSERT_EQ(MyProc->wait_event_info, event);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(BufTagGetForkNum(&request_buf.tag), MAIN_FORKNUM);
	UT_ASSERT_EQ(request_buf.tag.blockNum, 761);
	UT_ASSERT_EQ(ordinary_sends, 0);
	pd_sleep_publication = NULL;
	pd_prior_sleeps++;
	/* CV broadcast targets the enrolled process even while another
	 * backend executes the synchronous host publication callback. */
	prior_test_blocked_latch = latch;
	publish();
	prior_test_blocked_latch = NULL;
	if (before == source_drain_latch_wakes || source_drain_woken_latch != latch) {
		/* No simulated timer can make this missing wake pass. */
		fprintf(stderr,
				"# missing wake sleep=%u bcast=%u wakes=%u event=%u ref=%p actual=%p prepared=%u\n",
				pd_prior_sleeps, fake_cv_broadcast_count - broadcasts,
				source_drain_latch_wakes - before, MyProc->wait_event_info, (void *)latch,
				(void *)source_drain_woken_latch, fake_cv_prepared);
		pd_prior_timeouts++;
		UT_ASSERT(false);
		pg_re_throw();
	}
	pd_prior_wakes++;
	return WL_LATCH_SET;
}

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
	holder_written_wal_flushes = 0;
	holder_redirty = false;
	local_pi_writer_ready = local_pi_covered = false;
	BufferDescriptorGetContentLock(&request_buf)->tranche = LWTRANCHE_BUFFER_CONTENT;
	pd_roles(true);
	return nt_holder(master, reader, mode);
}
static void pd_complete_while_sleeping(ConditionVariable *cv, long timeout, uint32 event);
static void
pd_yield(void)
{
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;
	uint32 flags = cluster_pcm_own_flags_get(0);
	unsigned slice = ++pd_registered_waits;

	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(round->request.assertion_sequence, pd_seed_attempt);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), pd_seed_generation);
	UT_ASSERT_EQ(flags, 0);
	if (!fake_cv_prepared || flags != 0) {
		printf("# pre-dispatch S->X paused inside GCS with flags=%u, original read=%llu, resident "
			   "REQUESTs=%u\n",
			   flags, (unsigned long long)pd_seed_attempt, ordinary_sends);
		pg_re_throw();
	}
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), pd_seed_token + slice);
	MyBackendType = B_LMS;
	if (slice == 1) {
		UT_ASSERT_EQ(round->acquire_read_handoff, 1);
		UT_ASSERT_EQ(round->resident_s_authorized, 0);
		if (!xt_notice(pd_master_fd, pd_read_state, false))
			pg_re_throw();
		UT_ASSERT_EQ(round->resident_s_authorized, 1);
		UT_ASSERT_EQ(round->has_acquire_intent, 0);
		if (!nt_queue_forward(pd_master_fd, &pd_forward))
			pg_re_throw();
		UT_ASSERT_EQ(pd_forward.kind, RESOURCE_X_WIRE_BLOCK_TO_N);
		UT_ASSERT(pd_forward.has_acquire_decision);
		UT_ASSERT_EQ(pd_forward.body.acquire_decision.source_node, cluster_node_id);
		UT_ASSERT_EQ(pd_forward.common.target_mode, PCM_STATE_X);
		fake_cv_sleep_hook = pd_complete_while_sleeping;
	} else {
		UT_ASSERT_EQ(slice, 2);
		UT_ASSERT_EQ(round->resident_s_authorized, 1);
		UT_ASSERT_EQ(round->has_acquire_intent, 0);
		if (!nt_service_forward(pd_master_fd, pd_writer_fd, 0, pd_forward))
			pg_re_throw();
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), pd_seed_generation + 1);
		rx_on_wait = ordinary_on_pause = NULL;
	}
	MyBackendType = B_BACKEND;
}
static void
pd_complete_while_sleeping(ConditionVariable *cv, long timeout, uint32 event)
{
	UT_ASSERT(cv == &request_entry()->wait_cv);
	UT_ASSERT_EQ(timeout, -1);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_PRIOR_ROUND);
	fake_cv_watch = cv;
	fake_cv_watch_broadcasts = 0;
	pd_sleep_publication = pd_yield;
	(void)WaitLatch(&MyProc->procLatch, WL_LATCH_SET, -1, event);
	UT_ASSERT(fake_cv_watch_broadcasts > 0);
	fake_cv_watch = NULL;
}

static void
pd_freeze_gate(void)
{
	ResourceXGateSnapshot gate;
	ResourceXReconfigToken token;
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT(cluster_resource_x_reconfig_freeze(gate.formation, gate.formation + 1, &token));
}

static void
pd_freeze_wait(ConditionVariable *cv, long timeout, uint32 event)
{
	UT_ASSERT(cv == &request_entry()->wait_cv);
	UT_ASSERT_EQ(timeout, -1);
	pd_sleep_publication = pd_freeze_gate;
	(void)WaitLatch(&MyProc->procLatch, WL_LATCH_SET, -1, event);
}

static bool
pd_reader(int master, int writer, int mode, int source, uint64 boot)
{
	ClusterBufmgrFirstFill read;
	ClusterPcmResourceXMasterState *state;
	ClusterPcmXWriterLedgerEntry *entry;
	PGAlignedBlock before;
	bool refused = false;
	pid_t barrier_child;
	(void)source;
	(void)boot;
	pd_roles(false);
	ordinary_start(&read, 0);
	cluster_node_id = nt_holder_node;
	nm_fd = master;
	nm_mode = mode;
	ordinary_delivery_transport = nm_deliver;
	NM_REQUIRE(ordinary_run(&read));
	NM_REQUIRE(nm_requester_notice(&pd_read_state));
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(pd_read_state->requester_settlement_intent.slot.state,
				 RESOURCE_X_INTENT_SLOT_ARMED);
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
	wc_r4 = 77;
	wc_path = RESOURCE_X_WRITER_TARGET;
	wc_master = 0;
	wc_session_id = 31;
	pd_master_fd = nc_fd = master;
	pd_writer_fd = nc_image_fd = writer;
	nc_mode = mode;
	nc_source_node = 1;
	nc_source_boot = 101;
	ordinary_delivery_transport = xt_deliver;
	auth_observation_hook = nc_auth_peer;
	ss_register_waiter();
	pd_prior_sleeps = pd_prior_timeouts = pd_prior_wakes = 0;
	prior_test_forbid_timer = true;
	/* Freeze the real gate during a separate caller's original CV enrollment.
	 * The parent retains its open gate and the same outstanding READ_NOTICE. */
	fflush(NULL);
	barrier_child = fork();
	NM_REQUIRE(barrier_child >= 0);
	if (barrier_child == 0) {
		fake_cv_sleep_hook = pd_freeze_wait;
		UT_ASSERT(rx_prepare(&refused) == NULL && refused);
		UT_ASSERT_EQ(pd_prior_sleeps, 1);
		UT_ASSERT_EQ(pd_prior_timeouts, 0);
		UT_ASSERT_EQ(pd_prior_wakes, 1);
		UT_ASSERT_EQ(wc_waits, 0);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), pd_seed_generation);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff, 1);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor,
					 pd_seed_attempt);
		fflush(NULL);
		_exit(ut_current_failed ? 1 : 0);
	}
	nm_wait_child(barrier_child);
	pd_registered_waits = 0;
	fake_cv_sleep_hook = pd_complete_while_sleeping;
	entry = rx_prepare(NULL);
	NM_REQUIRE(entry != NULL);
	printf("# MAIN/%u typed prior sleeps=%u event_wakes=%u timeouts=%u ordinary_sends=%u\n",
		   request_buf.tag.blockNum, pd_prior_sleeps, pd_prior_wakes, pd_prior_timeouts,
		   ordinary_sends);
	UT_ASSERT_EQ(pd_prior_sleeps, 2);
	UT_ASSERT_EQ(pd_prior_wakes, 2);
	UT_ASSERT_EQ(pd_prior_timeouts, 0);
	UT_ASSERT_EQ(pd_registered_waits, 2);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(ordinary_pauses, 0);
	UT_ASSERT_EQ(nc_request.common.observed_mode, PCM_STATE_N);
	UT_ASSERT_EQ(nc_request.common.target_mode, PCM_STATE_X);
	UT_ASSERT_EQ(prepared_episode.path, RESOURCE_X_ACQUIRE_RESIDENT);
	UT_ASSERT_EQ(prepared_episode.base_generation, pd_seed_generation + 1);
	UT_ASSERT(prepared_episode.reservation_token > pd_seed_token + 2);
	UT_ASSERT_EQ(nc_request.common.assertion_sequence, pd_seed_attempt + 1);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(complete_broadcasts, 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), pd_seed_generation + 2);
	UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) != 0);
	UT_ASSERT(
		memcmp(disk_shared.data, nc_image.body.acquire_image.original_image.page_bytes, BLCKSZ)
		== 0);
	NM_REQUIRE(xt_use_writer(entry, false));
	NM_REQUIRE(nc_requester_state(&state));
	NM_REQUIRE(xt_notice(master, state, true));
	complete_idle();
	return true;
}
UT_TEST(test_first_fill_notice_and_V4_drain_precede_one_fresh_resident_X)
{
	request_main_test_block = 761;
	nt_master_role = pd_master;
	nt_holder_role = pd_writer;
	nt_requester = pd_reader;
	nt_run(0);
	request_main_test_block = 940;
}
/* Schedule a second caller between the reader's original cached S snapshot
 * and its content-S acquire.  Both actors use the original pinned mapping. */
static ClusterPcmOwnSnapshot g6_s_base;
static uint64 g6_s_token;

static void
g6_start_s_conversion(void)
{
	rl_on_share = NULL;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &g6_s_base), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(
		cluster_bufmgr_pcm_begin_s_x_reservation(&request_buf, &g6_s_base, &g6_s_token, NULL),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
}

static void
g6_withdraw_s_conversion(void)
{
	rl_on_wait = NULL;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), g6_s_base.generation);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), g6_s_token);
	UT_ASSERT_EQ(cluster_pcm_own_abort_grant_reservation(&request_buf, &g6_s_base, g6_s_token),
				 CLUSTER_PCM_OWN_OK);
}

UT_TEST(test_m8139_active_S_to_X_reader_waits_for_original_holder)
{
	rl_start(3, 2);
	rl_cached(PCM_STATE_S);
	rl_on_share = g6_start_s_conversion;
	rl_on_wait = g6_withdraw_s_conversion;
	UT_ASSERT(rl_run(NULL));
	UT_ASSERT(LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(rl_slot_parks, 1);
	UT_ASSERT_EQ(rl_share_locks, 2);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), g6_s_base.generation);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), g6_s_token);
	rl_release();
}

static void
g6_complete_s_conversion(void)
{
	rl_on_share = NULL;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(xt_use_writer(rx_prepare(NULL), true));
}

UT_TEST(test_m8139_reader_observes_bytes_from_completed_S_to_X)
{
	uint64 generation;
	uint64 token;
	uint8 byte_before;

	rx_writer_start(3, 6);
	memcpy(disk_shared.data, disk_bytes.data, BLCKSZ);
	generation = cluster_pcm_own_gen_get(0);
	token = cluster_pcm_own_reservation_token_get(0);
	byte_before = (uint8)disk_shared.data[BLCKSZ - 16];
	rl_waits = rl_share_locks = 0;
	rl_barrier = rl_cancel_wait = false;
	rl_on_wait = rl_after_deliver = NULL;
	rl_on_share = g6_complete_s_conversion;
	UT_ASSERT(rl_run(NULL));
	UT_ASSERT(LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(rl_share_locks, 1);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_XCUR);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation + 1);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token + 1);
	UT_ASSERT_EQ((uint8)disk_shared.data[BLCKSZ - 16], byte_before ^ 0x7a);
	UT_ASSERT_EQ(complete_io_calls, 0);
	rl_release();
}

/* The four distinct old/new heads in survey 2 cover nine ordinary writers.
 * Keep a real ref throughout and create the successor through the requester
 * allocator. The old acquisition floor was not in the trace. Exercise both
 * sides of it independently of the requester history. */
UT_TEST(test_survey2_retired_prior_reenters_after_same_binding_successor)
{
	static const struct {
		int node, master, connection, block, old_head, new_head, site, owner;
		uint64 session;
		const char *predicate;
	} cases[]
		= { { 2, 1, 1, 753, 1048, 1050, 2302, 1048, UINT64CONST(849699171300939),
			  "install_settlement" },
			{ 3, 1, 1, 763, 1048, 1050, 2302, 1048, UINT64CONST(849699171300939),
			  "install_settlement" },
			{ 1, 3, 2, 744, 939, 957, 2301, 1433, UINT64CONST(849699395493790), "holder_status" },
			{ 2, 3, 2, 744, 940, 957, 2301, 1434, UINT64CONST(849703065713068),
			  "retained_source_pair" } };

	for (unsigned i = 0; i < lengthof(cases); i++) {
		BufferTag tag = make_tag(cases[i].block);
		ResourceXAcquireRoundWait wait = { 0 };
		ResourceXDecodedFrame dispatch;
		ResourceXAcquisitionRef terminal;
		ResourceXAssertion assertion;
		PcmEntryRef ref;
		PcmEntryAcquireResult result;
		struct StopPcmEntryLayout *entry;
		ClusterPcmResourceXBootstrapRound *round;
		ClusterPcmResourceXBootstrapRound saved;

		tag.dbOid = 5;
		tag.relNumber = 16389;
		reset_fake_pcm_runtime(4);
		cluster_node_id = cases[i].node;
		fake_pcm_clock_us = 100;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(2),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(resource_x_assertion_init(&tag, cluster_node_id, &assertion));
		if (!pcm_entry_ref_acquire(&tag, true, &ref, &result)) {
			UT_ASSERT(false);
			return;
		}
		entry = (struct StopPcmEntryLayout *)ref.entry;
		round = &entry->resource_x_bootstrap_round;
		wait.binding = ref.binding_generation;
		wait.sequence = cases[i].old_head;
		wait.master = cases[i].master;
		wait.r4_generation = 6;
		wait.sender_connection = wait.ingress_connection = cases[i].connection;
		wait.formation = 2;
		wait.master_session = cases[i].session;
		wait.purpose = cases[i].site == 2302 ? RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE
											 : RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED;
		cluster_pcm_decision_record(
			&wait.reason,
			cluster_pcm_decide_wait(cases[i].site, cases[i].predicate,
									cases[i].site == 2302 ? 7 : 1, cases[i].site == 2302 ? 9 : 0,
									cases[i].predicate, cases[i].owner, "completion"));
		round->highest_attempt_floor = round->cancelled_attempt_floor = wait.sequence;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_prior_wait(&tag, &wait, 9000000, NULL, NULL),
			RESOURCE_X_APPLY_REOBSERVE);
		UT_ASSERT_EQ(wait.outcome.kind, CLUSTER_PCM_DECISION_RESAMPLE);
		round->cancelled_attempt_floor = 0;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_prior_wait(&tag, &wait, 9000000, NULL, NULL),
			RESOURCE_X_APPLY_STALE);
		round->cancelled_attempt_floor = wait.sequence;
		round->send.pending = 1;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_prior_wait(&tag, &wait, 9000000, NULL, NULL),
			RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		round->send.pending = 0;
		round->highest_attempt_floor = cases[i].new_head - 1;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_step_exact(
						 &assertion, wait.master, 2, wait.master_session, 6, cases[i].connection,
						 cases[i].connection, 9000000, 8900000, 100, 10000, false, 0, &dispatch,
						 &terminal),
					 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
		UT_ASSERT_EQ(round->request.assertion_sequence, cases[i].new_head);
		saved = *round;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_prior_wait(&tag, &wait, 9000000, NULL, NULL),
			RESOURCE_X_APPLY_REOBSERVE);
		UT_ASSERT(memcmp(&saved, round, sizeof(saved)) == 0);
		/* A retired acquisition at or above the old requester sequence
		 * cannot conceal a failed requester, a rebound slot or a foreign head. */
		entry->resource_x_retired_acquisition_generation = wait.sequence;
		round->failed_attempt_floor = wait.sequence;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_prior_wait(&tag, &wait, 9000000, NULL, NULL),
			RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		*round = saved;
		wait.binding++;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_prior_wait(&tag, &wait, 9000000, NULL, NULL),
			RESOURCE_X_APPLY_STALE);
		UT_ASSERT(wait.outcome.predicate
				  && strcmp(wait.outcome.predicate, "prior_entry_binding") == 0);
		UT_ASSERT_EQ(wait.outcome.actual, ref.binding_generation);
		UT_ASSERT_EQ(wait.outcome.expected, wait.binding);
		UT_ASSERT(wait.producer && strcmp(wait.producer, "pcm_acquire_prior_current") == 0);
		UT_ASSERT(wait.producer_line > 0);
		wait.binding--;
		round->master_session_incarnation++;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_prior_wait(&tag, &wait, 9000000, NULL, NULL),
			RESOURCE_X_APPLY_STALE);
		*round = saved;
		round->request.sender_connection_generation++;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_prior_wait(&tag, &wait, 9000000, NULL, NULL),
			RESOURCE_X_APPLY_STALE);
		*round = saved;
		{
			ResourceXReconfigToken token;
			bool refused = false;

			UT_ASSERT(cluster_resource_x_reconfig_freeze(2, 3, &token));
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_prior_wait(&tag, &wait, 9000000,
																		&refused, NULL),
						 RESOURCE_X_APPLY_BAD_STATE);
			UT_ASSERT(refused);
		}
		UT_ASSERT(memcmp(&saved, round, sizeof(saved)) == 0);
		UT_ASSERT_EQ(fake_pcm_clock_us, 100);
		pcm_entry_ref_release(&ref);
	}
}

int
main(int argc, char **argv)
{
	if (argc == 2 && strcmp(argv[1], "prior") == 0) {
		UT_PLAN(1);
		UT_RUN(test_first_fill_notice_and_V4_drain_precede_one_fresh_resident_X);
		UT_DONE();
		return ut_failed_count != 0;
	}
	if (argc == 2 && strcmp(argv[1], "survey2") == 0) {
		UT_PLAN(1);
		UT_RUN(test_survey2_retired_prior_reenters_after_same_binding_successor);
		UT_DONE();
		return ut_failed_count != 0;
	}
	UT_PLAN(11);
	UT_RUN(test_survey2_retired_prior_reenters_after_same_binding_successor);
	UT_RUN(test_m8139_active_S_to_X_reader_waits_for_original_holder);
	UT_RUN(test_m8139_reader_observes_bytes_from_completed_S_to_X);
	UT_RUN(test_settled_S_and_revoked_N_drop_evict_and_first_fill);
	UT_RUN(test_revoked_S_allows_a_new_first_fill_on_the_same_later_slot);
	UT_RUN(test_retire_evicted_s_broadcasts_wait_cv_to_sleeping_bootstrap_waiter);
	UT_RUN(test_revoked_S_reacquires_S_through_real_peer_writer);
	UT_RUN(test_S_read_successor_DONE_precedes_holder_ACK);
	UT_RUN(test_S_read_successor_retains_inflight_image_and_notice);
	UT_RUN(test_S_read_successor_resumes_original_content_wait);
	UT_RUN(test_first_fill_notice_and_V4_drain_precede_one_fresh_resident_X);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

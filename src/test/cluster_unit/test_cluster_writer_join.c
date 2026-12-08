/* Resume a parked ordinary writer at its next directory observation. */
#define G6_JOIN_DRIVER
#include "test_cluster_native_local_master.c"
#include "cluster/cluster_content_trace.h"
#include "test_cluster_successor_observe.inc"

static bool resume_pending, corrupt_binding, deadline_exceeded;
static bool keep_cached_x, capture_draft_mode;
static uint64 original_attempt, original_deadline;
static ResourceXApplyResult driver_result;
static bool typed_reentry;
static ResourceXApplyResult adapter_result = RESOURCE_X_APPLY_REOBSERVE;
static unsigned follow_observe_calls;
static unsigned follow_classify_calls;
static unsigned follow_cv_sleeps;
static bool follow_preflight_conn_bump;
static void (*follow_on_observe_call)(unsigned call);
static void (*follow_on_classify_call)(unsigned call);
static void downgrade_settled_writer(void);

/* Capture the caller's time bound when its actual witness is recorded,
 * before the original master has even chosen the source. */
static bool
capture_join(const ResourceXDecodedFrame *request)
{
	original_deadline = fake_pcm_clock_us + 1000;
	return lm_join_reader(request);
}

/* Capture the follower's witness in the exact unsent-draft window right after
 * acquire_round_step creates the draft (flags=REMOTE_ADMISSION) and before
 * enqueue_acquire runs bind_acquire (flags=0). */
static void
capture_draft_join(ResourceXBootstrapRoundAction action)
{
	ResourceXAssertion assertion;

	if (action != RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST
		|| joined_reader.joined_request.assertion_sequence != 0)
		return;
	original_deadline = fake_pcm_clock_us + 1000;
	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_caller_observe_exact(&assertion, 17, 31, 77, &joined_reader),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(joined_reader.joined_request.flags, RESOURCE_X_COMMON_FLAG_REMOTE_ADMISSION);
	UT_ASSERT_EQ(joined_reader.joined_request.observed_mode, PCM_STATE_N);
	UT_ASSERT_EQ(joined_reader.joined_request.target_mode, PCM_STATE_X);
	UT_ASSERT_EQ(joined_reader.joined_request.semantic_crc32c, UINT32_C(0));
}

static uint64
g6_clock(void)
{
	if (++fake_pcm_clock_us > original_deadline) {
		deadline_exceeded = true;
		pg_re_throw();
	}
	return fake_pcm_clock_us;
}

static void
resume_at_observation(ResourceXCallerWitness *caller)
{
	if (resume_pending) {
		uint32 workers;
		uint32 header = request_header_lock(&request_buf);

		resume_pending = false;
		*caller = joined_reader;
		UT_ASSERT_EQ(cluster_pcm_own_write_io_complete(0, &workers), CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&request_buf, header & ~BM_IO_IN_PROGRESS);
		if (corrupt_binding) {
			/* The caller's original binding cannot authenticate a replacement. */
			LWLockAcquire(&request_entry()->entry_lock.lock, LW_EXCLUSIVE);
			request_entry()->binding_generation++;
			LWLockRelease(&request_entry()->entry_lock.lock);
		} else if (!keep_cached_x)
			downgrade_settled_writer();
	}
}

static ResourceXApplyResult
g6_observe(const ResourceXAssertion *assertion, uint64 formation, uint64 session, uint64 r4,
		   ResourceXCallerWitness *caller)
{
	ResourceXApplyResult r;

	resume_at_observation(caller);
	r = cluster_pcm_lock_resource_x_caller_observe_exact(assertion, formation, session, r4, caller);
	if (follow_on_observe_call != NULL) {
		if (++follow_observe_calls > 16) {
			UT_ASSERT(false);
			pg_re_throw();
		}
		follow_on_observe_call(follow_observe_calls);
	}
	return r;
}

static ResourceXApplyResult
g6_wait_exact(const ResourceXTargetInstallContinuation *continuation,
			  ResourceXTargetInstallFollowState expected_follow_state, long timeout_ms)
{
	if (follow_on_classify_call != NULL) {
		if (++follow_classify_calls > 16) {
			UT_ASSERT(false);
			pg_re_throw();
		}
		follow_on_classify_call(follow_classify_calls);
	}
	return cluster_pcm_lock_resource_x_bootstrap_round_target_install_wait_exact(
		continuation, expected_follow_state, timeout_ms);
}

static void
follow_bounded_cv_sleep(ConditionVariable *cv pg_attribute_unused(),
						long timeout pg_attribute_unused(), uint32 event pg_attribute_unused())
{
	if (++follow_cv_sleeps > 4) {
		UT_ASSERT(false);
		pg_re_throw();
	}
}

/* A parked resident must reenter the ordinary acquisition with its pin.
 * Starting a legacy bootstrap or pinless initializer would use a different
 * protocol and cannot satisfy a resident acquire request. */
static int
unexpected_path(const char *name)
{
	printf("# unexpected fixture boundary: %s\n", name);
	UT_ASSERT(false);
	pg_re_throw();
}

static bool
writer_join_peer(int32 node, uint32 *generation)
{
	if (follow_on_observe_call == NULL)
		return ordinary_peer(node, generation);
	UT_ASSERT_EQ(node, 0);
	if (ordinary_peer_unready_once) {
		ordinary_peer_unready_once = false;
		return false;
	}
	if (++ordinary_peer_samples > 32) {
		UT_ASSERT(false);
		pg_re_throw();
	}
	*generation = ordinary_connection;
	if (follow_preflight_conn_bump && ordinary_peer_samples == 1)
		ordinary_connection++;
	return true;
}

#define LockBufHdr stage_header_lock
#define gcs_block_resource_x_gate_session_snapshot_result ordinary_session
#define gcs_block_resource_x_gate_session_recheck_result ordinary_current
#define gcs_block_pcm_x_resource_x_peer_ready_exact writer_join_peer
#define gcs_block_resource_x_target_peer_matches_exact ordinary_peer_matches
#define gcs_block_resource_x_target_peer_result_exact ordinary_peer_result
#define cluster_sf_peer_capability_record_snapshot(n, c) (unexpected_path("remote HELLO"), false)
#define cluster_semantic_activation_enter ordinary_enter
#define cluster_semantic_activation_leave ordinary_leave
#define gcs_block_pcm_x_monotonic_us g6_clock
#define gcs_block_pcm_x_retry_timeout_us ordinary_budget
#define gcs_block_resource_x_observation_pause() ((void)g6_clock())
#define gcs_block_resource_x_next_diagnostic_request_sequence() UINT64_C(1)
#define gcs_block_resource_x_requester_wait_note(d, reason) ((void)(reason), (void)diagnostic_stage)
#define gcs_block_resource_x_first_failure_record(f) ((void)(f))
#define gcs_block_resource_x_target_acquire_internal_trace_impl cell_full_driver
#define cluster_pcm_lock_resource_x_caller_observe_exact g6_observe
#define cluster_pcm_lock_resource_x_bootstrap_round_target_install_wait_exact g6_wait_exact
#define gcs_block_resource_x_aux_creation_reobserve_coherent(...) unexpected_path("direct init")
#define cluster_bufmgr_pcm_own_n_direct_init_candidate_exact(...) unexpected_path("direct init")
#define ClusterBufferAuxiliaryObservationUnowned(...) unexpected_path("pinless auxiliary")
#define gcs_block_resource_x_bootstrap_request_stage_exact(...)                                    \
	unexpected_path("new bootstrap stage")
#define gcs_block_resource_x_native_assert_stage_exact(...) unexpected_path("new assert stage")
#define cluster_content_trace_pair_event(buf, event, value) ((void)0)
#define cluster_content_trace_pair_active(...) false
#define cluster_content_trace_pair_request(...) ((void)0)
#define ereport(level, rest) ordinary_report(level)
#include "test_cluster_successor_driver.inc"
#undef ereport
#undef cluster_content_trace_pair_request
#undef cluster_content_trace_pair_active
#undef cluster_content_trace_pair_event
#undef gcs_block_resource_x_native_assert_stage_exact
#undef gcs_block_resource_x_bootstrap_request_stage_exact
#undef ClusterBufferAuxiliaryObservationUnowned
#undef cluster_bufmgr_pcm_own_n_direct_init_candidate_exact
#undef gcs_block_resource_x_aux_creation_reobserve_coherent
#undef cluster_pcm_lock_resource_x_bootstrap_round_target_install_wait_exact
#undef cluster_pcm_lock_resource_x_caller_observe_exact
#undef gcs_block_resource_x_target_acquire_internal_trace_impl
#undef gcs_block_resource_x_first_failure_record
#undef gcs_block_resource_x_requester_wait_note
#undef gcs_block_resource_x_next_diagnostic_request_sequence
#undef gcs_block_resource_x_observation_pause
#undef gcs_block_pcm_x_retry_timeout_us
#undef gcs_block_pcm_x_monotonic_us
#undef cluster_semantic_activation_leave
#undef cluster_semantic_activation_enter
#undef gcs_block_resource_x_target_peer_result_exact
#undef cluster_sf_peer_capability_record_snapshot
#undef gcs_block_resource_x_target_peer_matches_exact
#undef gcs_block_pcm_x_resource_x_peer_ready_exact
#undef gcs_block_resource_x_gate_session_recheck_result
#undef gcs_block_resource_x_gate_session_snapshot_result
#undef LockBufHdr


static void
downgrade_settled_writer(void)
{
	ClusterPcmOwnSnapshot revoking, shared;
	LWLock *lock = BufferDescriptorGetContentLock(&request_buf);
	uint64 token;
	uint32 header;

	lm_x_directory_or_evict(0);
	LWLockAcquire(lock, LW_EXCLUSIVE);
	header = request_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, cluster_pcm_own_gen_get(0),
														 PCM_OWN_FLAG_REVOKING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, header);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &revoking), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_x_to_s_downgrade(&request_buf, &revoking, &shared),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(shared.generation, revoking.generation + 1);
	LWLockRelease(lock);
}

static ResourceXApplyResult
g6_resume_writer(BufferDesc *buf, const BufferTag *tag, uint64 r4, uint64 *deadline,
				 ResourceXAcquisitionRef *ref)
{
	UT_ASSERT_EQ(*deadline, original_deadline);
	if (typed_reentry) {
		ResourceXCallerWitness witness = { 0 };

		/* The producer and consumer have separate owners. Exercise the
		 * consumer contract after the original X actually settled and moved. */
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
		resume_at_observation(&witness);
		UT_ASSERT_EQ(witness.joined_request.assertion_sequence, original_attempt);
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(buf->buf_id), 0);
		memset(ref, 0, sizeof(*ref));
		g6_resume = false;
		driver_result = adapter_result;
		return driver_result;
	}
	driver_result = cell_full_driver(buf, tag, r4, 0, 0, false, deadline, NULL, NULL, NULL, ref);
	return driver_result;
}

static void
deliver_new_x(void)
{
	ResourceXDecodedFrame frame = { 0 };

	(void)request_ticket(&frame);
	UT_ASSERT(frame.common.assertion_sequence > original_attempt);
	UT_ASSERT_EQ(frame.common.target_mode, PCM_STATE_X);
	UT_ASSERT(fake_pcm_clock_us <= original_deadline);
	lm_deliver();
}

static void
run_writer(bool wrong_binding, bool joined, ClusterCleanerLockAttempt *cleaner)
{
	ClusterPcmXWriterLedgerEntry *volatile writer = NULL;
	volatile bool threw = false;
	bool retry = false;
	PGAlignedBlock old_page;
	uint64 deadline, generation;
	uint32 header;
	bool ready;

	g6_resume = false;
	memset(&joined_reader, 0, sizeof(joined_reader));
	if (capture_draft_mode)
		g6_after_round = capture_draft_join;
	else
		lm_before_pick = capture_join;
	ready = lm_writer(0, false);
	lm_before_pick = NULL;
	g6_after_round = NULL;
	UT_ASSERT(ready);
	if (!ready)
		return;
	original_attempt = joined_reader.joined_request.assertion_sequence;
	UT_ASSERT_EQ(original_attempt,
				 request_entry()->resource_x_bootstrap_round.request.assertion_sequence);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
	if (capture_draft_mode) {
		UT_ASSERT_EQ(joined_reader.joined_request.flags, RESOURCE_X_COMMON_FLAG_REMOTE_ADMISSION);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.request.flags, UINT16_C(0));
	}
	generation = cluster_pcm_own_gen_get(0);
	memcpy(old_page.data, disk_shared.data, BLCKSZ);
	memset(&request_shared.rings[1], 0, sizeof(request_shared.rings[1]));
	ordinary_sends = ordinary_pauses = ordinary_leaves = 0;
	ordinary_peer_samples = ordinary_current_calls = 0;
	complete_commits = complete_io_calls = complete_broadcasts = disk_reads = 0;
	ordinary_active = NULL;
	ordinary_delivery_transport = deliver_new_x;
	deadline = original_deadline;
	deadline_exceeded = false;
	corrupt_binding = wrong_binding;
	driver_result = RESOURCE_X_APPLY_INVALID;
	if (joined) {
		header = request_header_lock(&request_buf);
		UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&request_buf, header | BM_IO_IN_PROGRESS);
	} else
		downgrade_settled_writer();
	g6_resume = resume_pending = joined;
	PG_TRY();
	{
		writer = cluster_bufmgr_pcm_x_writer_prepare_target(
			&request_buf, &request_buf.tag, PCM_LOCK_MODE_X, 77, &deadline, NULL,
			cleaner ? &retry : NULL, NULL, cleaner ? &retry : NULL, cleaner);
	}
	PG_CATCH();
	{
		threw = true;
	}
	PG_END_TRY();
	g6_resume = false;
	printf("# original_attempt=" UINT64_FORMAT
		   " driver_returned=%d reporter=%u sent=%u expired=%d\n",
		   original_attempt, deadline_exceeded || !joined ? -1 : (int)driver_result, wc_failures,
		   ordinary_sends, deadline_exceeded);
	UT_ASSERT(!resume_pending && !deadline_exceeded);
	UT_ASSERT_EQ(deadline, original_deadline);
	UT_ASSERT_EQ(memcmp(old_page.data, disk_shared.data, BLCKSZ), 0);
	if (cleaner && cleaner->before_publication) {
		UT_ASSERT(!threw && retry && writer == NULL && wc_failures == 0);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation + 1);
		UT_ASSERT_EQ(cleaner->result, RESOURCE_X_APPLY_REOBSERVE);
	} else if (typed_reentry && adapter_result == RESOURCE_X_APPLY_RECOVERY_BLOCKED) {
		UT_ASSERT(threw && writer == NULL && wc_failures == 1);
		UT_ASSERT_EQ(wc_error_result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation + 1);
	} else if (wrong_binding) {
		UT_ASSERT(threw && writer == NULL && wc_failures == 1);
		UT_ASSERT_EQ(driver_result, RESOURCE_X_APPLY_STALE);
		UT_ASSERT_EQ(wc_error_sqlstate, ERRCODE_DATA_CORRUPTED);
		UT_ASSERT(wc_error_operation
				  && strcmp(wc_error_operation, "Resource-X target acquire") == 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.request.assertion_sequence,
					 original_attempt);
	} else if (keep_cached_x) {
		UT_ASSERT(!threw && writer != NULL && wc_failures == 0);
		if (writer == NULL)
			return;
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(writer->granted.generation, generation);
		UT_ASSERT_EQ(writer->authority.ref.acquisition_generation, original_attempt);
		LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
		UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_XCUR);
		cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
		LWLockRelease(writer->content_lock);
		cluster_bufmgr_pcm_x_writer_release(writer);
	} else {
		UT_ASSERT(!threw && writer != NULL && wc_failures == 0);
		if (writer == NULL)
			return;
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(writer->granted.generation, generation + 2);
		UT_ASSERT(writer->authority.ref.acquisition_generation > original_attempt);
		LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
		UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_XCUR);
		cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
		LWLockRelease(writer->content_lock);
		cluster_bufmgr_pcm_x_writer_release(writer);
		UT_ASSERT(lm_settle());
	}
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.writer_activation_token), 0);
}

UT_TEST(joined_writer_uses_new_x_after_downgrade)
{
	run_writer(false, true, NULL);
}
UT_TEST(joined_writer_rejects_replaced_binding)
{
	run_writer(true, true, NULL);
}

UT_TEST(fresh_writer_uses_new_x_after_downgrade)
{
	run_writer(false, false, NULL);
}

UT_TEST(joined_draft_writer_reobserves_cached_x_after_bind_acquire)
{
	uint64 reobserve_before = cluster_pcm_rx_caller_draft_reobserve_count;

	capture_draft_mode = true;
	keep_cached_x = true;
	run_writer(false, true, NULL);
	UT_ASSERT_EQ(cluster_pcm_rx_caller_draft_reobserve_count, reobserve_before + 1);
	keep_cached_x = false;
	capture_draft_mode = false;
}

UT_TEST(joined_draft_writer_reobserves_new_x_after_downgrade)
{
	uint64 reobserve_before = cluster_pcm_rx_caller_draft_reobserve_count;

	capture_draft_mode = true;
	keep_cached_x = false;
	run_writer(false, true, NULL);
	UT_ASSERT_EQ(cluster_pcm_rx_caller_draft_reobserve_count, reobserve_before + 1);
	capture_draft_mode = false;
}

UT_TEST(writer_consumes_settled_join_result_before_reporting)
{
	typed_reentry = true;
	run_writer(false, true, NULL);
	typed_reentry = false;
}

UT_TEST(writer_preserves_unclassified_recovery_blocked_after_settlement)
{
	typed_reentry = true;
	adapter_result = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
	run_writer(false, true, NULL);
	adapter_result = RESOURCE_X_APPLY_REOBSERVE;
	typed_reentry = false;
}

UT_TEST(cleanout_discards_settled_join_only_before_publication)
{
	ClusterCleanerLockAttempt cleaner = { .before_publication = true };

	typed_reentry = true;
	run_writer(false, true, &cleaner);
	cleaner.before_publication = false;
	run_writer(false, true, &cleaner);
	typed_reentry = false;
}

typedef enum FollowStaleDriftMode {
	FOLLOW_STALE_SAME_DOMAIN_CLASSIFY = 0,
	FOLLOW_STALE_PREUSE_WAIT_SAME_DOMAIN,
	FOLLOW_STALE_PREUSE_WAIT_SESSION_DRIFT,
	FOLLOW_STALE_SESSION_DRIFT,
	FOLLOW_STALE_R4_DRIFT,
	FOLLOW_STALE_GATE_CLOSED,
	FOLLOW_STALE_PEER_CONN_DRIFT,
	FOLLOW_STALE_PREFLIGHT_CONN_MISMATCH,
	FOLLOW_STALE_DEADLINE_EXPIRED,
	FOLLOW_STALE_DIRECT_INIT,
	FOLLOW_STALE_CORRUPT_BINDING
} FollowStaleDriftMode;

static FollowStaleDriftMode follow_stale_mode;
static bool follow_stale_injected;
static bool follow_terminal_published;
static uint64 follow_inflight_token;
static uint64 follow_current_token;
static uint64 follow_old_binding_gen;
static uint64 follow_new_binding_gen;
static ResourceXAcquisitionRef follow_inflight_ref;
static ResourceXDecodedFrame follow_evict_release;
static ResourceXLocalOwnerHandle follow_evict_handle;

static void
setup_inflight_target_install_round(uint32 master_conn)
{
	ResourceXAssertion assertion;
	ResourceXDecodedFrame request, ack, assert_frame;
	ResourceXAcquisitionRef terminal_ref = { 0 };
	ClusterPcmOwnSnapshot reserved;
	uint32 header;
	uint64 token;

	/* Initialize the fixture cleanly from scratch, then put the buffer and
	 * entry into a real ASSERT_DISPATCHED + T1-bound INFLIGHT install. */
	rx_writer_start(1, 1);
	cluster_node_id = 1;
	ut_master_session = auth_peer_boot = 31;
	ordinary_master_session = 31;
	ordinary_connection = ready_connection_generation = 61;
	master_durable_admission = true;
	ordinary_peer_samples = 0;
	ordinary_current_calls = 0;
	if (fake_pcm_clock_us < 100)
		fake_pcm_clock_us = 100;

	header = request_header_lock(&request_buf);
	request_buf.pcm_state = PCM_STATE_N;
	request_buf.buffer_type = BUF_TYPE_CURRENT;
	pg_atomic_write_u64(&request_own.generation, 4);
	pg_atomic_write_u64(&request_own.reservation_token, 40);
	pg_atomic_write_u64(&request_own.writer_activation_token, 0);
	pg_atomic_write_u64(&request_own.resource_x_activation_generation, 0);
	pg_atomic_write_u32(&request_own.flags, 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 4, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, header | BM_TAG_VALID | BM_VALID);
	follow_inflight_token = token;
	follow_current_token = token;

	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_step_exact(
					 &assertion, 0, 17, 31, 77, 61, master_conn, fake_pcm_clock_us + 5000000,
					 fake_pcm_clock_us + 4000000, fake_pcm_clock_us, 50, false, 0, &request,
					 &terminal_ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	ack = make_resource_x_bootstrap_ack_values(&request, UINT64_C(9), UINT32_C(71));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_accept_ack_exact(
					 &ack, 0, master_conn, 77, fake_pcm_clock_us + 1, &assert_frame),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_ASSERT);
	follow_inflight_ref = make_resource_x_acquisition_ref(request_buf.tag, cluster_node_id, 17,
														  request.common.assertion_sequence);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_t1_grant_exact(&follow_inflight_ref),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &reserved), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_install_claim_bind_t1_exact(&follow_inflight_ref, &reserved),
		RESOURCE_X_APPLY_APPLIED);
}

static void
advance_inflight_token_only(void)
{
	uint32 header;
	uint64 next_token = 0;

	/* Real reversible reservation abort + re-begin advances reservation_token
	 * while ASSERT_DISPATCHED is still active: raw classify_exact sees STALE
	 * with target_install_preuse_retry_seen == false. */
	header = request_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, 4, follow_current_token,
														 PCM_OWN_FLAG_GRANT_PENDING),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(0, 4, PCM_OWN_FLAG_GRANT_PENDING, &next_token),
		CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, header | BM_TAG_VALID | BM_VALID);
	follow_current_token = next_token;
}

static void
finish_terminal_x_publication(void)
{
	ResourceXBufferInstallProof install = { 0 };
	ResourceXBufferActivationProof activation = { 0 };
	uint32 header;
	uint64 new_gen = 0;

	if (follow_terminal_published)
		return;
	follow_terminal_published = true;
	header = request_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_grant_commit_exact(0, 4, follow_current_token, &new_gen),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(new_gen, UINT64_C(5));
	request_buf.pcm_state = PCM_STATE_X;
	request_buf.buffer_type = BUF_TYPE_XCUR;
	UnlockBufHdr(&request_buf, header | BM_TAG_VALID | BM_VALID);

	install.ownership_generation = 5;
	install.writer_activation_token = follow_current_token;
	install.resource_x_activation_generation = follow_inflight_ref.acquisition_generation;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_apply_exact(&follow_inflight_ref, &install),
				 RESOURCE_X_APPLY_APPLIED);
	activation.ownership_generation = 5;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_requester_activate_exact(&follow_inflight_ref, &activation),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_publish_terminal_exact(
					 &follow_inflight_ref, 31, 77, 5, 10, fake_pcm_clock_us + 2),
				 RESOURCE_X_APPLY_APPLIED);
}

static void
prepare_preuse_evicting_terminal_round(void)
{
	/* Move the round to TERMINAL_X_CACHED(5) with an active EVICTING local
	 * owner so a fresh caller (unbound caller_witness) captures PREUSE_RETRY
	 * and enters target-install-preuse-wait. */
	finish_terminal_x_publication();
	follow_terminal_published = false;
	memset(&follow_evict_release, 0, sizeof(follow_evict_release));
	memset(&follow_evict_handle, 0, sizeof(follow_evict_handle));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_target_evict_prepare_exact(
					 &request_buf.tag, 0, 17, 31, 77, 5, follow_current_token, 61, 7,
					 &follow_evict_release, &follow_evict_handle),
				 RESOURCE_X_APPLY_APPLIED);
}

static void
commit_preuse_eviction_and_retire(void)
{
	/* Real target_evict_commit_exact + pcm_entry_try_retire_exact right before
	 * target_install_wait_exact(PREUSE_RETRY) makes wait_exact return
	 * RESOURCE_X_APPLY_STALE. */
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_target_evict_commit_exact(&follow_evict_release, 0, 77,
																	   5, &follow_evict_handle),
				 RESOURCE_X_APPLY_APPLIED);
}

static void
publish_fresh_terminal_x_after_evict(void)
{
	ResourceXAssertion assertion;
	ResourceXDecodedFrame request, ack, assert_frame;
	ResourceXAcquisitionRef terminal_ref = { 0 };
	ClusterPcmOwnSnapshot reserved;
	ResourceXBufferInstallProof install = { 0 };
	ResourceXBufferActivationProof activation = { 0 };
	uint32 header;
	uint64 revoke_token = 0;
	uint64 token = 0;
	uint64 new_gen = 0;

	if (follow_terminal_published)
		return;
	follow_terminal_published = true;

	header = request_header_lock(&request_buf);
	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(0, 5, PCM_OWN_FLAG_REVOKING, &revoke_token),
		CLUSTER_PCM_OWN_OK);
	request_buf.pcm_state = PCM_STATE_N;
	request_buf.buffer_type = BUF_TYPE_CURRENT;
	pg_atomic_write_u64(&request_own.generation, 6);
	pg_atomic_write_u32(&request_own.flags, 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 6, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, header | BM_TAG_VALID | BM_VALID);
	follow_current_token = token;

	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_step_exact(
					 &assertion, 0, 17, 31, 77, 61, 61, fake_pcm_clock_us + 5000000,
					 fake_pcm_clock_us + 4000000, fake_pcm_clock_us, 50, false, 0, &request,
					 &terminal_ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	follow_new_binding_gen = request_entry()->binding_generation;
	ack = make_resource_x_bootstrap_ack_values(&request, UINT64_C(11), UINT32_C(72));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_accept_ack_exact(
					 &ack, 0, 61, 77, fake_pcm_clock_us + 1, &assert_frame),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_ASSERT);
	follow_inflight_ref = make_resource_x_acquisition_ref(request_buf.tag, cluster_node_id, 17,
														  request.common.assertion_sequence);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_t1_grant_exact(&follow_inflight_ref),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &reserved), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_install_claim_bind_t1_exact(&follow_inflight_ref, &reserved),
		RESOURCE_X_APPLY_APPLIED);

	header = request_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_grant_commit_exact(0, 6, follow_current_token, &new_gen),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(new_gen, UINT64_C(7));
	request_buf.pcm_state = PCM_STATE_X;
	request_buf.buffer_type = BUF_TYPE_XCUR;
	UnlockBufHdr(&request_buf, header | BM_TAG_VALID | BM_VALID);

	install.ownership_generation = 7;
	install.writer_activation_token = follow_current_token;
	install.resource_x_activation_generation = follow_inflight_ref.acquisition_generation;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_apply_exact(&follow_inflight_ref, &install),
				 RESOURCE_X_APPLY_APPLIED);
	activation.ownership_generation = 7;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_requester_activate_exact(&follow_inflight_ref, &activation),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_publish_terminal_exact(
					 &follow_inflight_ref, 31, 77, 7, 12, fake_pcm_clock_us + 2),
				 RESOURCE_X_APPLY_APPLIED);
}

static void
inject_follow_stale_drift(void)
{
	ResourceXGateSnapshot gate;

	follow_stale_injected = true;
	switch (follow_stale_mode) {
	case FOLLOW_STALE_SAME_DOMAIN_CLASSIFY:
		advance_inflight_token_only();
		break;
	case FOLLOW_STALE_PREUSE_WAIT_SAME_DOMAIN:
		commit_preuse_eviction_and_retire();
		break;
	case FOLLOW_STALE_PREUSE_WAIT_SESSION_DRIFT:
		commit_preuse_eviction_and_retire();
		ordinary_master_session++;
		break;
	case FOLLOW_STALE_SESSION_DRIFT:
		advance_inflight_token_only();
		ordinary_master_session++;
		break;
	case FOLLOW_STALE_R4_DRIFT:
		advance_inflight_token_only();
		master_durable_admission = false;
		break;
	case FOLLOW_STALE_GATE_CLOSED:
		advance_inflight_token_only();
		UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
					 RESOURCE_X_APPLY_APPLIED);
		break;
	case FOLLOW_STALE_PEER_CONN_DRIFT:
		advance_inflight_token_only();
		ordinary_connection++;
		break;
	case FOLLOW_STALE_PREFLIGHT_CONN_MISMATCH:
		advance_inflight_token_only();
		break;
	case FOLLOW_STALE_DEADLINE_EXPIRED:
		advance_inflight_token_only();
		fake_pcm_clock_us = original_deadline - 1;
		break;
	case FOLLOW_STALE_DIRECT_INIT:
		advance_inflight_token_only();
		break;
	case FOLLOW_STALE_CORRUPT_BINDING:
		LWLockAcquire(&request_entry()->entry_lock.lock, LW_EXCLUSIVE);
		request_entry()->binding_generation++;
		LWLockRelease(&request_entry()->entry_lock.lock);
		break;
	}
}

static void
follow_observe_hook(unsigned call)
{
	bool preuse_mode = (follow_stale_mode == FOLLOW_STALE_PREUSE_WAIT_SAME_DOMAIN
						|| follow_stale_mode == FOLLOW_STALE_PREUSE_WAIT_SESSION_DRIFT);

	if (call == 2 && !follow_stale_injected && !preuse_mode)
		inject_follow_stale_drift();
	else if (call == 3 && follow_stale_injected) {
		if (follow_stale_mode == FOLLOW_STALE_SAME_DOMAIN_CLASSIFY)
			finish_terminal_x_publication();
		else if (follow_stale_mode == FOLLOW_STALE_PREUSE_WAIT_SAME_DOMAIN)
			publish_fresh_terminal_x_after_evict();
	}
}

static void
follow_wait_hook(unsigned call)
{
	if (call == 1 && !follow_stale_injected
		&& (follow_stale_mode == FOLLOW_STALE_PREUSE_WAIT_SAME_DOMAIN
			|| follow_stale_mode == FOLLOW_STALE_PREUSE_WAIT_SESSION_DRIFT))
		inject_follow_stale_drift();
}

static ResourceXApplyResult
run_driver_inflight_follow_stale(FollowStaleDriftMode mode, uint64 *deadline_out,
								 ResourceXAcquisitionRef *ref_out)
{
	uint64 deadline;
	volatile ResourceXApplyResult res = RESOURCE_X_APPLY_INVALID;
	bool direct_init = (mode == FOLLOW_STALE_DIRECT_INIT);
	uint32 master_conn = (mode == FOLLOW_STALE_PREFLIGHT_CONN_MISMATCH) ? 62 : 61;

	setup_inflight_target_install_round(master_conn);
	if (ut_current_failed)
		return RESOURCE_X_APPLY_INVALID;
	follow_old_binding_gen = request_entry()->binding_generation;
	follow_new_binding_gen = 0;
	follow_terminal_published = false;
	if (mode == FOLLOW_STALE_PREUSE_WAIT_SAME_DOMAIN
		|| mode == FOLLOW_STALE_PREUSE_WAIT_SESSION_DRIFT) {
		prepare_preuse_evicting_terminal_round();
		if (ut_current_failed)
			return RESOURCE_X_APPLY_INVALID;
	}

	ordinary_peer_samples = 0;
	ordinary_current_calls = 0;
	ordinary_master_session = 31;
	ordinary_connection = 61;
	master_durable_admission = true;
	original_deadline = fake_pcm_clock_us + 1000;
	deadline = original_deadline;
	deadline_exceeded = false;
	follow_stale_mode = mode;
	follow_stale_injected = false;
	follow_observe_calls = 0;
	follow_classify_calls = 0;
	follow_cv_sleeps = 0;
	follow_preflight_conn_bump = (mode == FOLLOW_STALE_PREFLIGHT_CONN_MISMATCH);
	follow_on_observe_call = follow_observe_hook;
	follow_on_classify_call = follow_wait_hook;
	fake_cv_sleep_hook = follow_bounded_cv_sleep;
	memset(ref_out, 0, sizeof(*ref_out));

	PG_TRY();
	{
		res = cell_full_driver(&request_buf, &request_buf.tag, 77, direct_init ? 4 : 0,
							   direct_init ? follow_inflight_token : 0, false, &deadline, NULL,
							   NULL, NULL, ref_out);
	}
	PG_CATCH();
	{
		res = RESOURCE_X_APPLY_INVALID;
	}
	PG_END_TRY();
	fake_cv_sleep_hook = NULL;
	follow_on_observe_call = NULL;
	follow_on_classify_call = NULL;
	follow_preflight_conn_bump = false;
	ordinary_master_session = 31;
	ordinary_connection = 61;
	master_durable_admission = true;
	if (deadline_out != NULL)
		*deadline_out = deadline;
	return res;
}

UT_TEST(inflight_follow_stale_classify_reobserves_same_domain)
{
	uint64 deadline = 0;
	ResourceXAcquisitionRef ref = { 0 };
	ResourceXApplyResult res;

	res = run_driver_inflight_follow_stale(FOLLOW_STALE_SAME_DOMAIN_CLASSIFY, &deadline, &ref);
	UT_ASSERT(follow_stale_injected);
	UT_ASSERT(follow_terminal_published);
	UT_ASSERT_EQ(ordinary_peer_samples, 3);
	UT_ASSERT(!deadline_exceeded);
	UT_ASSERT_EQ(deadline, original_deadline);
	UT_ASSERT_EQ(res, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ref.acquisition_generation, follow_inflight_ref.acquisition_generation);
}

UT_TEST(preuse_wait_stale_reobserves_same_domain_and_refuses_drift)
{
	uint64 deadline = 0;
	ResourceXAcquisitionRef ref = { 0 };
	ResourceXApplyResult res;

	/* Same-domain eviction + entry retirement during target-install-preuse-wait
	 * clears the stale local receipt and re-observes on the fresh entry. */
	res = run_driver_inflight_follow_stale(FOLLOW_STALE_PREUSE_WAIT_SAME_DOMAIN, &deadline, &ref);
	UT_ASSERT(follow_stale_injected);
	UT_ASSERT(follow_terminal_published);
	UT_ASSERT_EQ(follow_classify_calls, 1);
	UT_ASSERT_EQ(ordinary_peer_samples, 3);
	UT_ASSERT(follow_new_binding_gen > follow_old_binding_gen);
	UT_ASSERT(!deadline_exceeded);
	UT_ASSERT_EQ(deadline, original_deadline);
	UT_ASSERT_EQ(res, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ref.acquisition_generation, follow_inflight_ref.acquisition_generation);

	/* Even after PREUSE_RETRY was seen, a master session drift during
	 * target-install-preuse-wait must fail closed immediately with STALE
	 * instead of re-observing into iteration 3. */
	res = run_driver_inflight_follow_stale(FOLLOW_STALE_PREUSE_WAIT_SESSION_DRIFT, &deadline, &ref);
	UT_ASSERT(follow_stale_injected);
	UT_ASSERT(!follow_terminal_published);
	UT_ASSERT_EQ(follow_classify_calls, 1);
	UT_ASSERT_EQ(follow_observe_calls, 2);
	UT_ASSERT(!deadline_exceeded);
	UT_ASSERT_EQ(deadline, original_deadline);
	UT_ASSERT_EQ(res, RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(ref.acquisition_generation, UINT64_C(0));
}

UT_TEST(inflight_follow_stale_refuses_domain_drift_and_deadline_expiry)
{
	static const FollowStaleDriftMode negative_modes[] = { FOLLOW_STALE_SESSION_DRIFT,
														   FOLLOW_STALE_R4_DRIFT,
														   FOLLOW_STALE_GATE_CLOSED,
														   FOLLOW_STALE_PEER_CONN_DRIFT,
														   FOLLOW_STALE_PREFLIGHT_CONN_MISMATCH,
														   FOLLOW_STALE_DEADLINE_EXPIRED,
														   FOLLOW_STALE_DIRECT_INIT,
														   FOLLOW_STALE_CORRUPT_BINDING };

	for (size_t i = 0; i < lengthof(negative_modes); i++) {
		uint64 deadline = 0;
		ResourceXAcquisitionRef ref = { 0 };
		ResourceXApplyResult res;

		res = run_driver_inflight_follow_stale(negative_modes[i], &deadline, &ref);
		UT_ASSERT(follow_stale_injected);
		UT_ASSERT(!follow_terminal_published);
		UT_ASSERT(!deadline_exceeded);
		UT_ASSERT_EQ(deadline, original_deadline);
		UT_ASSERT_EQ(res, RESOURCE_X_APPLY_STALE);
		UT_ASSERT_EQ(ref.acquisition_generation, UINT64_C(0));
		if (negative_modes[i] == FOLLOW_STALE_PEER_CONN_DRIFT
			|| negative_modes[i] == FOLLOW_STALE_PREFLIGHT_CONN_MISMATCH)
			UT_ASSERT_EQ(ordinary_peer_samples, 3);
	}
}

int
main(void)
{
	UT_PLAN(11);
	UT_RUN(cleanout_discards_settled_join_only_before_publication);
	UT_RUN(writer_preserves_unclassified_recovery_blocked_after_settlement);
	UT_RUN(writer_consumes_settled_join_result_before_reporting);
	UT_RUN(fresh_writer_uses_new_x_after_downgrade);
	UT_RUN(joined_writer_uses_new_x_after_downgrade);
	UT_RUN(joined_writer_rejects_replaced_binding);
	UT_RUN(joined_draft_writer_reobserves_cached_x_after_bind_acquire);
	UT_RUN(joined_draft_writer_reobserves_new_x_after_downgrade);
	UT_RUN(inflight_follow_stale_classify_reobserves_same_domain);
	UT_RUN(preuse_wait_stale_reobserves_same_domain_and_refuses_drift);
	UT_RUN(inflight_follow_stale_refuses_domain_drift_and_deadline_expiry);
	UT_DONE();
	return ut_failed_count != 0;
}

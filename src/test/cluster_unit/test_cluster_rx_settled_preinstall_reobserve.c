/*-------------------------------------------------------------------------
 * test_cluster_rx_settled_preinstall_reobserve.c
 *
 * Author: SqlRush <sqlrush@gmail.com>
 * Verify that an ordinary writer holding a pre-install lockless N/S buffer
 * ownership snapshot against an already-settled Resource-X round resamples
 * cleanly under its original deadline instead of failing closed, while
 * identity/tag/monotonicity/shape/settlement/stuck-loop violations remain
 * refused.
 *-------------------------------------------------------------------------
 */
#define G6_JOIN_DRIVER
#include "test_cluster_native_local_master.c"
#include "cluster/cluster_content_trace.h"
#include "test_cluster_successor_observe.inc"

extern uint64 cluster_pcm_rx_settled_preinstall_reobserve_count;

static ClusterPcmOwnSnapshot captured_pre_install_own;
static ClusterPcmOwnSnapshot saved_installed_x_own;
static uint32 saved_installed_x_buf_state;
static bool pending_concurrent_x_publish;
static int step_observed_calls;
static uint64 test_deadline_us;
static bool test_clock_exceeded;

static bool
capture_pre_install_and_join(const ResourceXDecodedFrame *request)
{
	if (request->common.target_mode != PCM_STATE_X)
		return true;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &captured_pre_install_own),
				 CLUSTER_PCM_OWN_OK);
	/* Rewind only the in-flight GRANT_PENDING bit to the real pre-reservation
	 * lockless snapshot observed immediately before B reserved the buffer. */
	captured_pre_install_own.flags = 0;
	if (captured_pre_install_own.reservation_token > 0)
		captured_pre_install_own.reservation_token--;
	return lm_join_reader(request);
}

static uint64
l3_test_clock(void)
{
	if (++fake_pcm_clock_us > test_deadline_us)
		test_clock_exceeded = true;
	return fake_pcm_clock_us;
}

static void
l3_apply_buf_state(const ClusterPcmOwnSnapshot *snap, uint32 buf_state)
{
	request_buf.pcm_state = snap->pcm_state;
	request_buf.buffer_type = snap->buffer_type;
	pg_atomic_write_u32(&request_buf.state, buf_state);
	pg_atomic_write_u64(&request_own.generation, snap->generation);
	pg_atomic_write_u64(&request_own.reservation_token, snap->reservation_token);
	pg_atomic_write_u32(&request_own.flags, snap->flags);
	pg_atomic_write_u64(&request_own.writer_activation_token, snap->writer_activation_token);
	pg_atomic_write_u64(&request_own.resource_x_activation_generation,
						snap->resource_x_activation_generation);
}

static ResourceXBootstrapRoundAction
l3_step_observed_race_hook(const ResourceXAssertion *assertion, int32 master, uint64 formation,
						   uint64 session, uint64 r4, uint32 sender, uint32 ingress,
						   uint64 deadline_us, uint64 budget_us, uint64 now_us, uint64 slice_us,
						   uint64 direct_gen, uint64 direct_tok, bool allow_create,
						   bool allow_remote_admission, bool cached_local_x, uint64 cached_gen,
						   ResourceXCallerWitness *caller, const ClusterPcmOwnSnapshot *observed,
						   ResourceXDecodedFrame *dispatch_out,
						   ResourceXAcquisitionRef *terminal_ref_out)
{
	step_observed_calls++;
	if (pending_concurrent_x_publish) {
		/* Publish B's real installed X onto request_buf in the lockless window
		 * between A's buffer observation and A acquiring entry_lock here. */
		pending_concurrent_x_publish = false;
		l3_apply_buf_state(&saved_installed_x_own, saved_installed_x_buf_state);
	}
	return cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
		assertion, master, formation, session, r4, sender, ingress, deadline_us, budget_us, now_us,
		slice_us, direct_gen, direct_tok, allow_create, allow_remote_admission, cached_local_x,
		cached_gen, caller, observed, dispatch_out, terminal_ref_out);
}

static int
unexpected_path(const char *name)
{
	printf("# unexpected fixture boundary: %s\n", name);
	UT_ASSERT(false);
	pg_re_throw();
}

#define LockBufHdr stage_header_lock
#define gcs_block_resource_x_gate_session_snapshot_result ordinary_session
#define gcs_block_resource_x_gate_session_recheck_result ordinary_current
#define gcs_block_pcm_x_resource_x_peer_ready_exact ordinary_peer
#define gcs_block_resource_x_target_peer_matches_exact ordinary_peer_matches
#define gcs_block_resource_x_target_peer_result_exact ordinary_peer_result
#define cluster_sf_peer_capability_record_snapshot(n, c) (unexpected_path("remote HELLO"), false)
#define cluster_semantic_activation_enter ordinary_enter
#define cluster_semantic_activation_leave ordinary_leave
#define gcs_block_pcm_x_monotonic_us l3_test_clock
#define gcs_block_pcm_x_retry_timeout_us ordinary_budget
#define gcs_block_resource_x_observation_pause() ((void)l3_test_clock())
#define gcs_block_resource_x_next_diagnostic_request_sequence() UINT64_C(1)
#define gcs_block_resource_x_requester_wait_note(d, reason) ((void)(reason), (void)diagnostic_stage)
#define gcs_block_resource_x_first_failure_record(f) ((void)(f))
#define gcs_block_resource_x_target_acquire_internal_trace_impl l3_full_driver
#define cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact l3_step_observed_race_hook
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
#undef cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact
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

static ResourceXApplyResult
g6_resume_writer(BufferDesc *buf pg_attribute_unused(), const BufferTag *tag pg_attribute_unused(),
				 uint64 r4 pg_attribute_unused(), uint64 *deadline pg_attribute_unused(),
				 ResourceXAcquisitionRef *ref pg_attribute_unused())
{
	return RESOURCE_X_APPLY_INVALID;
}

static bool
setup_settled_x_round(bool prior_shared, ResourceXAssertion *assertion_out,
					  ClusterPcmResourceXBootstrapRound *round_out)
{
	bool ready;

	g6_resume = false;
	memset(&joined_reader, 0, sizeof(joined_reader));
	memset(&captured_pre_install_own, 0, sizeof(captured_pre_install_own));
	lm_before_pick = capture_pre_install_and_join;
	ready = lm_writer(0, prior_shared);
	lm_before_pick = NULL;
	UT_ASSERT(ready);
	if (!ready)
		return false;
	*round_out = request_entry()->resource_x_bootstrap_round;
	UT_ASSERT_EQ(round_out->delivery_executor_purpose, RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
	UT_ASSERT_EQ(round_out->acquire_read_handoff, 1);
	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, assertion_out));
	UT_ASSERT_EQ(captured_pre_install_own.pcm_state,
				 prior_shared ? (uint8)PCM_STATE_S : (uint8)PCM_STATE_N);
	UT_ASSERT(captured_pre_install_own.generation < round_out->cached_ownership_generation);
	UT_ASSERT(captured_pre_install_own.reservation_token
			  <= round_out->delivery_target.reservation_token);
	return true;
}

static ResourceXBootstrapRoundAction
call_step_observed(const ResourceXAssertion *assertion,
				   const ClusterPcmResourceXBootstrapRound *round, uint64 now_us,
				   uint64 deadline_us, ResourceXCallerWitness *caller,
				   const ClusterPcmOwnSnapshot *observed, ResourceXAcquisitionRef *ref_out)
{
	ResourceXDecodedFrame dispatch = { 0 };

	memset(ref_out, 0, sizeof(*ref_out));
	return cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
		assertion, round->current_master_node, round->resource_formation,
		round->master_session_incarnation, round->r4_record_generation,
		round->requester_sender_connection_generation, round->master_ingress_connection_generation,
		deadline_us, 10000, now_us, 1000, 0, 0, true, observed->pcm_state == (uint8)PCM_STATE_N,
		false, 0, caller, observed, &dispatch, ref_out);
}

static void
run_preinstall_driver_reobserve_case(bool prior_shared, bool shared_from_x_yield)
{
	ResourceXAssertion assertion = { 0 };
	ClusterPcmResourceXBootstrapRound round;
	ResourceXCallerWitness caller = { 0 };
	ResourceXAcquisitionRef ref = { 0 };
	ResourceXBootstrapRoundAction action;
	ResourceXApplyResult driver_res;
	ClusterPcmOwnSnapshot sample;
	uint64 now_us;
	uint64 deadline;
	uint64 count_before;

	if (!setup_settled_x_round(prior_shared, &assertion, &round))
		return;
	sample = captured_pre_install_own;
	if (prior_shared && shared_from_x_yield)
		sample.buffer_type = (uint8)BUF_TYPE_XCUR;
	now_us = fake_pcm_clock_us;
	deadline = now_us + 50000;
	count_before = cluster_pcm_rx_settled_preinstall_reobserve_count;

	/* 1. Direct step_observed_exact with pre-install lockless N/S snapshot must
	 *    request REOBSERVE without granting terminal_ref or clearing witness. */
	action = call_step_observed(&assertion, &round, now_us, deadline, &caller, &sample, &ref);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	UT_ASSERT_EQ(caller.reobserve_reason, PCM_RX_WAIT_OBSERVATION);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);
	UT_ASSERT_EQ(cluster_pcm_rx_settled_preinstall_reobserve_count, count_before + 1);

	/* 2. Same check with a joined caller witness from the same settled round:
	 *    witness stays bound (not prematurely cleared) and resamples cleanly. */
	caller = joined_reader;
	action = call_step_observed(&assertion, &round, now_us, deadline, &caller, &sample, &ref);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	UT_ASSERT_EQ(caller.joined_request.assertion_sequence, round.request.assertion_sequence);
	UT_ASSERT_EQ(caller.reobserve_reason, PCM_RX_WAIT_OBSERVATION);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);
	UT_ASSERT_EQ(cluster_pcm_rx_settled_preinstall_reobserve_count, count_before + 2);

	/* 3. End-to-end real foreground driver: hold request_buf in the real
	 *    pre-install N/S state through real cached-X check, own_snapshot (and
	 *    n_assertion_candidate for N), then publish B's installed X right before
	 *    round-step acquires entry_lock.  Both N and S paths must resample to
	 *    live X(G, T) and converge to APPLIED in 2 steps with zero new wire
	 *    sends and unchanged original deadline. */
	ordinary_sends = 0;
	step_observed_calls = 0;
	test_clock_exceeded = false;
	test_deadline_us = fake_pcm_clock_us + 50000;
	deadline = test_deadline_us;
	memset(&ref, 0, sizeof(ref));
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &saved_installed_x_own),
				 CLUSTER_PCM_OWN_OK);
	saved_installed_x_buf_state = pg_atomic_read_u32(&request_buf.state);
	l3_apply_buf_state(&sample,
					   (saved_installed_x_buf_state & ~BM_DIRTY) | BM_VALID | BM_TAG_VALID);
	pending_concurrent_x_publish = true;
	driver_res = l3_full_driver(&request_buf, &request_buf.tag, round.r4_record_generation, 0, 0,
								false, &deadline, NULL, NULL, NULL, &ref);
	if (pending_concurrent_x_publish) {
		pending_concurrent_x_publish = false;
		l3_apply_buf_state(&saved_installed_x_own, saved_installed_x_buf_state);
	}
	UT_ASSERT_EQ(step_observed_calls, 2);
	UT_ASSERT_EQ(cluster_pcm_rx_settled_preinstall_reobserve_count, count_before + 3);
	UT_ASSERT(!test_clock_exceeded);
	UT_ASSERT_EQ(deadline, test_deadline_us);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(driver_res, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ref.acquisition_generation, round.request.assertion_sequence);
	UT_ASSERT_EQ(ref.formation, round.resource_formation);
}

UT_TEST(test_settled_preinstall_n_snapshot_reobserves_and_acquires_x)
{
	run_preinstall_driver_reobserve_case(false, false);
}

UT_TEST(test_settled_preinstall_s_scur_snapshot_reobserves_and_acquires_x)
{
	run_preinstall_driver_reobserve_case(true, false);
}

UT_TEST(test_settled_preinstall_s_xcur_snapshot_reobserves_and_acquires_x)
{
	run_preinstall_driver_reobserve_case(true, true);
}

UT_TEST(test_settled_post_revoke_s_xcur_successor_reobserves_cleanly)
{
	ResourceXAssertion assertion = { 0 };
	ClusterPcmResourceXBootstrapRound round;
	ResourceXCallerWitness caller;
	ResourceXAcquisitionRef ref = { 0 };
	ClusterPcmOwnSnapshot post_s_xcur;
	ResourceXBootstrapRoundAction action;
	uint64 count_before;

	if (!setup_settled_x_round(false, &assertion, &round))
		return;
	count_before = cluster_pcm_rx_settled_preinstall_reobserve_count;
	memset(&post_s_xcur, 0, sizeof(post_s_xcur));
	post_s_xcur.tag = request_buf.tag;
	post_s_xcur.pcm_state = (uint8)PCM_STATE_S;
	post_s_xcur.buffer_type = (uint8)BUF_TYPE_XCUR;
	post_s_xcur.generation = round.cached_ownership_generation + 1;
	post_s_xcur.reservation_token = round.delivery_target.reservation_token + 1;
	post_s_xcur.semantic_buf_state = BM_TAG_VALID | BM_VALID;

	caller = joined_reader;
	action = call_step_observed(&assertion, &round, fake_pcm_clock_us, fake_pcm_clock_us + 50000,
								&caller, &post_s_xcur, &ref);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	UT_ASSERT_EQ(caller.joined_request.assertion_sequence, 0);
	UT_ASSERT_EQ(caller.reobserve_attempt, round.request.assertion_sequence);
	UT_ASSERT_EQ(caller.reobserve_reason, PCM_RX_WAIT_TERMINAL);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);
	UT_ASSERT_EQ(cluster_pcm_rx_settled_preinstall_reobserve_count, count_before);
}

UT_TEST(test_settled_preinstall_driver_bounds_non_converging_stale_snapshot)
{
	ResourceXAssertion assertion = { 0 };
	ClusterPcmResourceXBootstrapRound round;
	ResourceXAcquisitionRef ref = { 0 };
	ResourceXApplyResult driver_res;
	uint64 deadline;

	/* Keep request_buf persistently stuck at pre-install S (never publishing X)
	 * under a bounded caller deadline; the foreground loop must inherit the
	 * unchanged deadline and fall back to the original FAIL_CLOSED -> STALE
	 * path once now_us reaches deadline instead of looping indefinitely. */
	if (!setup_settled_x_round(true, &assertion, &round))
		return;
	ordinary_sends = 0;
	step_observed_calls = 0;
	pending_concurrent_x_publish = false;
	test_clock_exceeded = false;
	test_deadline_us = fake_pcm_clock_us + 25;
	deadline = test_deadline_us;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &saved_installed_x_own),
				 CLUSTER_PCM_OWN_OK);
	saved_installed_x_buf_state = pg_atomic_read_u32(&request_buf.state);
	l3_apply_buf_state(&captured_pre_install_own,
					   (saved_installed_x_buf_state & ~BM_DIRTY) | BM_VALID | BM_TAG_VALID);
	driver_res = l3_full_driver(&request_buf, &request_buf.tag, round.r4_record_generation, 0, 0,
								false, &deadline, NULL, NULL, NULL, &ref);
	l3_apply_buf_state(&saved_installed_x_own, saved_installed_x_buf_state);
	UT_ASSERT_EQ(driver_res, RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(deadline, test_deadline_us);
	UT_ASSERT(fake_pcm_clock_us >= test_deadline_us);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT(step_observed_calls >= 2);
}

UT_TEST(test_settled_preinstall_refuses_tag_equal_gen_non_monotonic_and_bad_shape)
{
	ResourceXAssertion assertion = { 0 };
	ClusterPcmResourceXBootstrapRound round;
	ResourceXCallerWitness caller;
	ResourceXAcquisitionRef ref;
	ClusterPcmOwnSnapshot bad_own;
	uint64 now_us;
	uint64 deadline;
	uint64 count_before;

	if (!setup_settled_x_round(false, &assertion, &round))
		return;
	now_us = fake_pcm_clock_us;
	deadline = now_us + 50000;
	count_before = cluster_pcm_rx_settled_preinstall_reobserve_count;

	/* (a) Wrong BufferTag must remain FAIL_CLOSED. */
	memset(&caller, 0, sizeof(caller));
	bad_own = captured_pre_install_own;
	bad_own.tag.blockNum++;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller, &bad_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);

	/* (b) Impossible equal generation: N/S cannot share the installed X generation. */
	memset(&caller, 0, sizeof(caller));
	bad_own = captured_pre_install_own;
	bad_own.generation = round.cached_ownership_generation;
	bad_own.reservation_token = round.delivery_target.reservation_token;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller, &bad_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

	bad_own.pcm_state = (uint8)PCM_STATE_S;
	bad_own.buffer_type = (uint8)BUF_TYPE_SCUR;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller, &bad_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

	/* (c) Non-monotonic: generation advanced past settled X while token regressed. */
	memset(&caller, 0, sizeof(caller));
	bad_own = captured_pre_install_own;
	bad_own.generation = round.cached_ownership_generation + 1;
	UT_ASSERT(round.delivery_target.reservation_token > 0);
	bad_own.reservation_token = round.delivery_target.reservation_token - 1;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller, &bad_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

	/* (d) Non-monotonic: generation behind settled X while token exceeded it. */
	memset(&caller, 0, sizeof(caller));
	bad_own = captured_pre_install_own;
	bad_own.generation = round.cached_ownership_generation - 1;
	bad_own.reservation_token = round.delivery_target.reservation_token + 1;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller, &bad_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

	/* (e) Sentinel UINT64_MAX generation or token must remain FAIL_CLOSED. */
	memset(&caller, 0, sizeof(caller));
	bad_own = captured_pre_install_own;
	bad_own.generation = UINT64_MAX;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller, &bad_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

	memset(&caller, 0, sizeof(caller));
	bad_own = captured_pre_install_own;
	bad_own.reservation_token = UINT64_MAX;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller, &bad_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

	/* (f) Non-zero activation sidecar or corrupt flags on N/S must remain FAIL_CLOSED. */
	memset(&caller, 0, sizeof(caller));
	bad_own = captured_pre_install_own;
	bad_own.writer_activation_token = 1;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller, &bad_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

	memset(&caller, 0, sizeof(caller));
	bad_own = captured_pre_install_own;
	bad_own.flags = PCM_OWN_FLAG_GRANT_PENDING;
	bad_own.reservation_token = 0;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller, &bad_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

	/* (g) Invalid buffer_type for N (XCUR) or S (PI) must remain FAIL_CLOSED. */
	memset(&caller, 0, sizeof(caller));
	bad_own = captured_pre_install_own;
	bad_own.buffer_type = (uint8)BUF_TYPE_XCUR;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller, &bad_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

	memset(&caller, 0, sizeof(caller));
	bad_own = captured_pre_install_own;
	bad_own.pcm_state = (uint8)PCM_STATE_S;
	bad_own.buffer_type = (uint8)BUF_TYPE_PI;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller, &bad_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT_EQ(cluster_pcm_rx_settled_preinstall_reobserve_count, count_before);
}

UT_TEST(test_settled_preinstall_refuses_broken_proof_and_identity_drift)
{
	ResourceXAssertion assertion = { 0 };
	ClusterPcmResourceXBootstrapRound round;
	ResourceXCallerWitness caller;
	ResourceXAcquisitionRef ref;
	uint64 now_us;
	uint64 deadline;
	uint64 count_before;

	if (!setup_settled_x_round(false, &assertion, &round))
		return;
	now_us = fake_pcm_clock_us;
	deadline = now_us + 50000;
	count_before = cluster_pcm_rx_settled_preinstall_reobserve_count;

	/* (a) Expired caller deadline (now_us >= absolute_deadline_us) falls back
	 *     to the original settled_native_generation FAIL_CLOSED path. */
	memset(&caller, 0, sizeof(caller));
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, deadline, deadline, &caller,
									&captured_pre_install_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT_EQ(cluster_pcm_rx_settled_preinstall_reobserve_count, count_before);

	/* (b) Master session drift must remain FAIL_CLOSED. */
	{
		ClusterPcmResourceXBootstrapRound drifted = round;

		memset(&caller, 0, sizeof(caller));
		drifted.master_session_incarnation++;
		UT_ASSERT_EQ(call_step_observed(&assertion, &drifted, now_us, deadline, &caller,
										&captured_pre_install_own, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	}

	/* (b) Caller with recorded failure floor must remain FAIL_CLOSED. */
	memset(&caller, 0, sizeof(caller));
	caller.failed_attempt = round.request.assertion_sequence;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller,
									&captured_pre_install_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT_EQ(cluster_pcm_rx_settled_preinstall_reobserve_count, count_before);

	/* (c) Corrupted settlement proof (broken requester_settlement_intent
	 *     payload or non-empty slot) must remain FAIL_CLOSED even with a valid
	 *     pre-install N snapshot. */
	memset(&caller, 0, sizeof(caller));
	lm_master.state->requester_settlement_intent.payload[0] ^= 0xff;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller,
									&captured_pre_install_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT_EQ(cluster_pcm_rx_settled_preinstall_reobserve_count, count_before);
	lm_master.state->requester_settlement_intent.payload[0] ^= 0xff;
	lm_master.state->requester_settlement_intent.slot.state = RESOURCE_X_INTENT_SLOT_STAGED;
	UT_ASSERT_EQ(call_step_observed(&assertion, &round, now_us, deadline, &caller,
									&captured_pre_install_own, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT_EQ(cluster_pcm_rx_settled_preinstall_reobserve_count, count_before);
}

int
main(void)
{
	UT_PLAN(7);
	UT_RUN(test_settled_preinstall_n_snapshot_reobserves_and_acquires_x);
	UT_RUN(test_settled_preinstall_s_scur_snapshot_reobserves_and_acquires_x);
	UT_RUN(test_settled_preinstall_s_xcur_snapshot_reobserves_and_acquires_x);
	UT_RUN(test_settled_post_revoke_s_xcur_successor_reobserves_cleanly);
	UT_RUN(test_settled_preinstall_driver_bounds_non_converging_stale_snapshot);
	UT_RUN(test_settled_preinstall_refuses_tag_equal_gen_non_monotonic_and_bad_shape);
	UT_RUN(test_settled_preinstall_refuses_broken_proof_and_identity_drift);
	UT_DONE();
	return ut_failed_count != 0;
}

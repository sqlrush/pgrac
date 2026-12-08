/*-------------------------------------------------------------------------
 * test_cluster_rx_cached_x_stale_reobserve.c
 *
 * Author: SqlRush <sqlrush@gmail.com>
 * Verify that an ordinary writer holding a stale lockless cached-X buffer
 * ownership snapshot against a legitimately superseded Resource-X round
 * (downgraded to S, multi-step drift to N, sibling active round, or newer
 * TERMINAL_X_CACHED) resamples cleanly under its unchanged absolute deadline
 * instead of failing closed, while identity/tag/monotonicity/shape/gate/
 * corruption/expired-deadline violations remain refused.
 *-------------------------------------------------------------------------
 */
#define G6_JOIN_DRIVER
#include "test_cluster_native_local_master.c"
#include "cluster/cluster_content_trace.h"
#include "test_cluster_successor_observe.inc"

/* Private bootstrap round phase values from cluster_pcm_lock.c. */
#define CX_ROUND_PHASE_EMPTY UINT8_C(0)
#define CX_ROUND_PHASE_REQUEST_DISPATCHED UINT8_C(1)
#define CX_ROUND_PHASE_BASE_BOUND UINT8_C(2)
#define CX_ROUND_PHASE_ASSERT_DISPATCHED UINT8_C(3)
#define CX_ROUND_PHASE_TERMINAL_X_CACHED UINT8_C(4)
#define CX_ROUND_PHASE_FAILED_CLOSED UINT8_C(5)

extern uint64 cluster_pcm_rx_cached_x_stale_reobserve_count;

typedef enum CxRaceAction {
	CX_RACE_NONE = 0,
	CX_RACE_EVICT_TO_S,
	CX_RACE_EVICT_TO_N_MULTISTEP,
	CX_RACE_EVICT_AND_SIBLING_DRAFT,
	CX_RACE_EVICT_AND_NEW_TERMINAL_X
} CxRaceAction;

static CxRaceAction pending_race_action = CX_RACE_NONE;
static int step_observed_calls = 0;
static bool second_step_cached_local_x = true;
static ClusterPcmOwnSnapshot second_step_observed;
static ResourceXBootstrapRoundAction first_step_action = RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED;
static ResourceXBootstrapRoundAction second_step_action = RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED;
static int staged_request_count = 0;
static ResourceXDecodedFrame staged_request;
static bool stop_after_verified_wait = false;
static int wait_caller_calls = 0;
static ResourceXApplyResult last_real_wait_result = RESOURCE_X_APPLY_INVALID;
static uint64 test_deadline_us = 0;
static bool test_clock_exceeded = false;
static ClusterPcmOwnSnapshot race_stale_x_own;
static uint64 race_round1_seq = 0;
static uint64 race_round2_seq = 0;

static uint64
cx_test_clock(void)
{
	if (++fake_pcm_clock_us > test_deadline_us)
		test_clock_exceeded = true;
	return fake_pcm_clock_us;
}

static void
cx_apply_buf_state(const ClusterPcmOwnSnapshot *snap, uint32 buf_state)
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

static void
cx_reset_transport_for_reacquire(void)
{
	memset(&request_shared, 0, sizeof(request_shared));
	pg_atomic_init_u64(&request_shared.resource_x_transport_mutation_sequence, 1);
	ordinary_sends = ordinary_pauses = ordinary_leaves = 0;
	ordinary_peer_samples = ordinary_current_calls = 0;
	complete_commits = complete_io_calls = complete_broadcasts = 0;
	disk_reads = 0;
	wc_legacy = wc_failures = wc_waits = wc_object_checks = 0;
	wc_unavailable = wc_pauses = 0;
	wc_cancel_pause = false;
	wc_path = RESOURCE_X_WRITER_TARGET;
	wc_object_enabled = false;
	wc_r4 = 77;
	wc_session_id = 31;
	wc_master = 0;
	ordinary_active = NULL;
	ordinary_connection = ready_connection_generation = 1;
	auth_peer_boot = 31;
	lm_mode = 0;
	ordinary_delivery_transport = lm_deliver;
}

static bool
cx_evict_and_acquire_new_terminal_x(ClusterPcmOwnSnapshot *old_x_out,
									ClusterPcmOwnSnapshot *new_x_out)
{
	ClusterPcmOwnSnapshot old_x;
	ClusterPcmOwnSnapshot n_snap;
	ClusterPcmXWriterLedgerEntry *entry;
	uint32 buf_state;

	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &old_x), CLUSTER_PCM_OWN_OK);
	if (old_x_out != NULL)
		*old_x_out = old_x;
	buf_state = pg_atomic_read_u32(&request_buf.state);

	lm_x_directory_or_evict(3);
	if (ut_current_failed)
		return false;
	/* Retire the evicted node's PI bit (checkpointer writeback) so the
	 * subsequent disk-sourced acquire can plan cleanly on the same entry. */
	pg_atomic_write_u32(&request_entry()->pi_holders_bitmap, 0);

	n_snap = old_x;
	n_snap.pcm_state = (uint8)PCM_STATE_N;
	n_snap.buffer_type = (uint8)BUF_TYPE_CURRENT;
	n_snap.flags = 0;
	n_snap.generation = old_x.generation + 1;
	n_snap.reservation_token = old_x.reservation_token + 1;
	cx_apply_buf_state(&n_snap, (buf_state & ~BM_DIRTY) | BM_VALID | BM_TAG_VALID);

	cx_reset_transport_for_reacquire();
	entry = rx_prepare(NULL);
	UT_ASSERT(entry != NULL);
	if (entry == NULL)
		return false;
	LWLockAcquire(entry->content_lock, LW_EXCLUSIVE);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(entry, true));
	cluster_bufmgr_pcm_x_writer_mark_releasing(entry);
	LWLockRelease(entry->content_lock);
	cluster_bufmgr_pcm_x_writer_release(entry);
	UT_ASSERT(lm_settle());
	if (ut_current_failed)
		return false;
	complete_idle();

	if (new_x_out != NULL)
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, new_x_out), CLUSTER_PCM_OWN_OK);
	race_round2_seq = request_entry()->resource_x_bootstrap_round.request.assertion_sequence;
	return !ut_current_failed;
}

static void
cx_apply_race_transition(CxRaceAction race)
{
	ClusterPcmOwnSnapshot cur;
	ClusterPcmOwnSnapshot next;
	uint32 buf_state;

	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &cur), CLUSTER_PCM_OWN_OK);
	buf_state = pg_atomic_read_u32(&request_buf.state);
	race_stale_x_own = cur;
	race_round1_seq = request_entry()->resource_x_bootstrap_round.request.assertion_sequence;

	if (race == CX_RACE_EVICT_TO_S) {
		lm_x_directory_or_evict(3);
		next = cur;
		next.pcm_state = (uint8)PCM_STATE_S;
		next.buffer_type = (uint8)BUF_TYPE_SCUR;
		next.flags = 0;
		next.generation = cur.generation + 1;
		next.reservation_token = cur.reservation_token + 1;
		cx_apply_buf_state(&next, (buf_state & ~BM_DIRTY) | BM_VALID | BM_TAG_VALID);
	} else if (race == CX_RACE_EVICT_TO_N_MULTISTEP) {
		lm_x_directory_or_evict(3);
		next = cur;
		next.pcm_state = (uint8)PCM_STATE_N;
		next.buffer_type = (uint8)BUF_TYPE_CURRENT;
		next.flags = 0;
		next.generation = cur.generation + 3;
		next.reservation_token = cur.reservation_token + 3;
		cx_apply_buf_state(&next, (buf_state & ~BM_DIRTY) | BM_VALID | BM_TAG_VALID);
	} else if (race == CX_RACE_EVICT_AND_SIBLING_DRAFT) {
		ResourceXAssertion assertion = { 0 };
		ResourceXCallerWitness sibling = { 0 };
		ResourceXDecodedFrame dispatch = { 0 };
		ResourceXAcquisitionRef terminal = { 0 };
		ResourceXBootstrapRoundAction sib_action;

		lm_x_directory_or_evict(3);
		next = cur;
		next.pcm_state = (uint8)PCM_STATE_N;
		next.buffer_type = (uint8)BUF_TYPE_CURRENT;
		next.flags = 0;
		next.generation = cur.generation + 1;
		next.reservation_token = cur.reservation_token + 1;
		cx_apply_buf_state(&next, (buf_state & ~BM_DIRTY) | BM_VALID | BM_TAG_VALID);

		UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
		sib_action = cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
			&assertion, 0, 17, 31, 77, 51, 1, fake_pcm_clock_us + 50000, 10000, fake_pcm_clock_us,
			1000, 0, 0, true, true, false, 0, &sibling, &next, &dispatch, &terminal);
		UT_ASSERT_EQ(sib_action, RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
		race_round2_seq = dispatch.common.assertion_sequence;
	} else if (race == CX_RACE_EVICT_AND_NEW_TERMINAL_X) {
		ClusterPcmOwnSnapshot new_x;

		UT_ASSERT(cx_evict_and_acquire_new_terminal_x(NULL, &new_x));
		if (ut_current_failed) {
			stop_after_verified_wait = true;
			return;
		}
		UT_ASSERT(new_x.generation > cur.generation);
		UT_ASSERT(new_x.reservation_token > cur.reservation_token);
	}
}

static ResourceXBootstrapRoundAction
cx_step_observed_race_hook(const ResourceXAssertion *assertion, int32 master, uint64 formation,
						   uint64 session, uint64 r4, uint32 sender, uint32 ingress,
						   uint64 deadline_us, uint64 budget_us, uint64 now_us, uint64 slice_us,
						   uint64 direct_gen, uint64 direct_tok, bool allow_create,
						   bool allow_remote_admission, bool cached_local_x, uint64 cached_gen,
						   ResourceXCallerWitness *caller, const ClusterPcmOwnSnapshot *observed,
						   ResourceXDecodedFrame *dispatch_out,
						   ResourceXAcquisitionRef *terminal_ref_out)
{
	ResourceXBootstrapRoundAction action;

	step_observed_calls++;
	if (pending_race_action != CX_RACE_NONE) {
		CxRaceAction race = pending_race_action;

		pending_race_action = CX_RACE_NONE;
		cx_apply_race_transition(race);
	}
	if (step_observed_calls == 2) {
		second_step_cached_local_x = cached_local_x;
		if (observed != NULL)
			second_step_observed = *observed;
	}
	action = cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
		assertion, master, formation, session, r4, sender, ingress, deadline_us, budget_us, now_us,
		slice_us, direct_gen, direct_tok, allow_create, allow_remote_admission, cached_local_x,
		cached_gen, caller, observed, dispatch_out, terminal_ref_out);
	if (step_observed_calls == 1)
		first_step_action = action;
	else if (step_observed_calls == 2)
		second_step_action = action;
	return action;
}

static bool
cx_bootstrap_request_stage_hook(int32 master_node pg_attribute_unused(),
								const ResourceXDecodedFrame *dispatch)
{
	staged_request_count++;
	if (dispatch != NULL)
		staged_request = *dispatch;
	return true;
}

static ResourceXApplyResult
cx_wait_caller_hook(const ResourceXAssertion *assertion, int32 master, uint64 formation,
					uint64 session, uint64 r4, uint32 sender, uint32 ingress, uint64 slice_us,
					uint64 deadline_us, long timeout_ms, ResourceXCallerWitness *caller)
{
	ResourceXApplyResult res;

	wait_caller_calls++;
	if (wait_caller_calls > 16) {
		UT_ASSERT(false);
		return RESOURCE_X_APPLY_BAD_STATE;
	}
	res = cluster_pcm_lock_resource_x_bootstrap_round_wait_caller_exact(
		assertion, master, formation, session, r4, sender, ingress, slice_us, deadline_us,
		timeout_ms, caller);
	last_real_wait_result = res;
	if (stop_after_verified_wait)
		return RESOURCE_X_APPLY_LOCAL_WAIT;
	return res;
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
#define gcs_block_pcm_x_monotonic_us cx_test_clock
#define gcs_block_pcm_x_retry_timeout_us ordinary_budget
#define gcs_block_resource_x_observation_pause() ((void)cx_test_clock())
#define gcs_block_resource_x_next_diagnostic_request_sequence() UINT64_C(1)
#define gcs_block_resource_x_requester_wait_note(d, reason) ((void)(reason), (void)diagnostic_stage)
#define gcs_block_resource_x_first_failure_record(f) ((void)(f))
#define gcs_block_resource_x_target_acquire_internal_trace_impl cx_full_driver
#define cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact cx_step_observed_race_hook
#define cluster_pcm_lock_resource_x_bootstrap_round_wait_caller_exact cx_wait_caller_hook
#define gcs_block_resource_x_aux_creation_reobserve_coherent(...) unexpected_path("direct init")
#define cluster_bufmgr_pcm_own_n_direct_init_candidate_exact(...) unexpected_path("direct init")
#define ClusterBufferAuxiliaryObservationUnowned(...) unexpected_path("pinless auxiliary")
#define gcs_block_resource_x_bootstrap_request_stage_exact cx_bootstrap_request_stage_hook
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
#undef cluster_pcm_lock_resource_x_bootstrap_round_wait_caller_exact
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

static void
cx_reset_driver_counters(uint64 deadline_span_us)
{
	pending_race_action = CX_RACE_NONE;
	step_observed_calls = 0;
	second_step_cached_local_x = true;
	memset(&second_step_observed, 0, sizeof(second_step_observed));
	first_step_action = RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED;
	second_step_action = RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED;
	staged_request_count = 0;
	memset(&staged_request, 0, sizeof(staged_request));
	stop_after_verified_wait = false;
	wait_caller_calls = 0;
	last_real_wait_result = RESOURCE_X_APPLY_INVALID;
	test_clock_exceeded = false;
	test_deadline_us = fake_pcm_clock_us + deadline_span_us;
	race_round1_seq = 0;
	race_round2_seq = 0;
	memset(&race_stale_x_own, 0, sizeof(race_stale_x_own));
}

static ResourceXBootstrapRoundAction
call_cached_x_step(const ResourceXAssertion *assertion, int32 master, uint64 formation,
				   uint64 session, uint64 r4, uint32 sender, uint32 ingress, uint64 now_us,
				   uint64 deadline_us, uint64 direct_gen, uint64 direct_tok, bool allow_create,
				   uint64 cached_gen, ResourceXCallerWitness *caller,
				   const ClusterPcmOwnSnapshot *observed, ResourceXAcquisitionRef *ref_out)
{
	ResourceXDecodedFrame dispatch = { 0 };

	memset(ref_out, 0, sizeof(*ref_out));
	return cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
		assertion, master, formation, session, r4, sender, ingress, deadline_us, 10000, now_us,
		1000, direct_gen, direct_tok, allow_create, false, true, cached_gen, caller, observed,
		&dispatch, ref_out);
}

/* Case 1: lockless cached-X downgraded to S and round cleared to EMPTY. */
UT_TEST(test_cached_x_downgraded_to_s_empty_round_reobserves)
{
	ResourceXAssertion assertion = { 0 };
	ResourceXCallerWitness caller = { 0 };
	ResourceXAcquisitionRef ref = { 0 };
	ResourceXBootstrapRoundAction action;
	ResourceXApplyResult driver_res;
	ClusterPcmOwnSnapshot stale_x;
	uint64 deadline;
	uint64 count_before;

	UT_ASSERT(lm_writer(0, false));
	if (ut_current_failed)
		return;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &stale_x), CLUSTER_PCM_OWN_OK);
	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));

	/* End-to-end real foreground driver across the exact lockless window. */
	count_before = cluster_pcm_rx_cached_x_stale_reobserve_count;
	cx_reset_driver_counters(50000);
	deadline = test_deadline_us;
	pending_race_action = CX_RACE_EVICT_TO_S;
	stop_after_verified_wait = true;
	driver_res = cx_full_driver(&request_buf, &request_buf.tag, 77, 0, 0, false, &deadline, NULL,
								NULL, NULL, &ref);
	UT_ASSERT_EQ(first_step_action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	UT_ASSERT_EQ(second_step_action, RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT(!second_step_cached_local_x);
	UT_ASSERT_EQ(second_step_observed.pcm_state, (uint8)PCM_STATE_S);
	UT_ASSERT_EQ(second_step_observed.generation, stale_x.generation + 1);
	UT_ASSERT_EQ(staged_request_count, 1);
	UT_ASSERT_EQ(staged_request.common.assertion_sequence, race_round1_seq + 1);
	UT_ASSERT_EQ(wait_caller_calls, 1);
	UT_ASSERT_EQ(last_real_wait_result, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(driver_res, RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(!test_clock_exceeded);
	UT_ASSERT_EQ(deadline, test_deadline_us);
	UT_ASSERT_EQ(cluster_pcm_rx_cached_x_stale_reobserve_count, count_before + 1);
	if (ut_current_failed)
		return;

	/* Direct step_observed_exact against clean EMPTY round. */
	UT_ASSERT(lm_writer(0, false));
	if (ut_current_failed)
		return;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &stale_x), CLUSTER_PCM_OWN_OK);
	lm_x_directory_or_evict(3);
	memset(&caller, 0, sizeof(caller));
	action = call_cached_x_step(&assertion, 0, 17, 31, 77, 1, 1, fake_pcm_clock_us,
								fake_pcm_clock_us + 50000, 0, 0, true, stale_x.generation, &caller,
								&stale_x, &ref);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	UT_ASSERT_EQ(caller.reobserve_reason, PCM_RX_WAIT_OBSERVATION);
	UT_ASSERT_EQ(caller.joined_request.assertion_sequence, 0);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);
	UT_ASSERT_EQ(cluster_pcm_rx_cached_x_stale_reobserve_count, count_before + 2);
}

/* Case 2: lockless cached-X drifted by k >= 2 steps to N and round cleared to EMPTY. */
UT_TEST(test_cached_x_multistep_drift_to_n_empty_round_reobserves)
{
	ResourceXAcquisitionRef ref = { 0 };
	ResourceXApplyResult driver_res;
	ClusterPcmOwnSnapshot stale_x;
	uint64 deadline;

	UT_ASSERT(lm_writer(0, false));
	if (ut_current_failed)
		return;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &stale_x), CLUSTER_PCM_OWN_OK);

	cx_reset_driver_counters(50000);
	deadline = test_deadline_us;
	pending_race_action = CX_RACE_EVICT_TO_N_MULTISTEP;
	stop_after_verified_wait = true;
	driver_res = cx_full_driver(&request_buf, &request_buf.tag, 77, 0, 0, false, &deadline, NULL,
								NULL, NULL, &ref);
	UT_ASSERT_EQ(first_step_action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	UT_ASSERT_EQ(second_step_action, RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT(!second_step_cached_local_x);
	UT_ASSERT_EQ(second_step_observed.pcm_state, (uint8)PCM_STATE_N);
	UT_ASSERT_EQ(second_step_observed.generation, stale_x.generation + 3);
	UT_ASSERT_EQ(staged_request_count, 1);
	UT_ASSERT_EQ(staged_request.common.assertion_sequence, race_round1_seq + 1);
	UT_ASSERT_EQ(wait_caller_calls, 1);
	UT_ASSERT_EQ(last_real_wait_result, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(driver_res, RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(!test_clock_exceeded);
	UT_ASSERT_EQ(deadline, test_deadline_us);
}

/* Case 3: lockless cached-X superseded by a sibling's active unsent draft / in-flight round. */
UT_TEST(test_cached_x_superseded_by_sibling_unsent_draft_reobserves)
{
	ResourceXAssertion assertion = { 0 };
	ResourceXCallerWitness caller = { 0 };
	ResourceXAcquisitionRef ref = { 0 };
	ResourceXBootstrapRoundAction action;
	ResourceXApplyResult driver_res;
	ClusterPcmOwnSnapshot stale_x;
	uint64 deadline;

	UT_ASSERT(lm_writer(0, false));
	if (ut_current_failed)
		return;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &stale_x), CLUSTER_PCM_OWN_OK);
	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));

	cx_reset_driver_counters(50000);
	deadline = test_deadline_us;
	pending_race_action = CX_RACE_EVICT_AND_SIBLING_DRAFT;
	stop_after_verified_wait = true;
	driver_res = cx_full_driver(&request_buf, &request_buf.tag, 77, 0, 0, false, &deadline, NULL,
								NULL, NULL, &ref);
	UT_ASSERT_EQ(first_step_action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	UT_ASSERT_EQ(second_step_action, RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
	UT_ASSERT(!second_step_cached_local_x);
	UT_ASSERT_EQ(second_step_observed.pcm_state, (uint8)PCM_STATE_N);
	UT_ASSERT_EQ(second_step_observed.generation, stale_x.generation + 1);
	UT_ASSERT_EQ(staged_request_count, 0);
	UT_ASSERT_EQ(wait_caller_calls, 1);
	UT_ASSERT_EQ(last_real_wait_result, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(driver_res, RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(!test_clock_exceeded);
	UT_ASSERT_EQ(deadline, test_deadline_us);

	/* Direct checks for REQUEST_DISPATCHED, BASE_BOUND, and ASSERT_DISPATCHED. */
	memset(&caller, 0, sizeof(caller));
	action = call_cached_x_step(&assertion, 0, 17, 31, 77, 51, 1, fake_pcm_clock_us,
								fake_pcm_clock_us + 50000, 0, 0, true, stale_x.generation, &caller,
								&stale_x, &ref);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	UT_ASSERT_EQ(caller.reobserve_reason, PCM_RX_WAIT_OBSERVATION);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);

	request_entry()->resource_x_bootstrap_round.phase = CX_ROUND_PHASE_BASE_BOUND;
	memset(&caller, 0, sizeof(caller));
	action = call_cached_x_step(&assertion, 0, 17, 31, 77, 51, 1, fake_pcm_clock_us,
								fake_pcm_clock_us + 50000, 0, 0, true, stale_x.generation, &caller,
								&stale_x, &ref);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);

	request_entry()->resource_x_bootstrap_round.phase = CX_ROUND_PHASE_ASSERT_DISPATCHED;
	memset(&caller, 0, sizeof(caller));
	action = call_cached_x_step(&assertion, 0, 17, 31, 77, 51, 1, fake_pcm_clock_us,
								fake_pcm_clock_us + 50000, 0, 0, true, stale_x.generation, &caller,
								&stale_x, &ref);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
}

/* Case 4: lockless cached-X superseded by a newer settled TERMINAL_X_CACHED
 * covering both Site 1 (token_covers_delivery) and Site 2 (terminal_cover). */
UT_TEST(test_cached_x_superseded_by_newer_terminal_x_token_and_gen_reobserves)
{
	ResourceXAssertion assertion = { 0 };
	ResourceXCallerWitness caller = { 0 };
	ResourceXAcquisitionRef ref = { 0 };
	ResourceXBootstrapRoundAction action;
	ResourceXApplyResult driver_res;
	ClusterPcmOwnSnapshot stale_x;
	ClusterPcmOwnSnapshot equal_tok_stale_x;
	ClusterPcmOwnSnapshot flush_io_stale_x;
	ClusterPcmResourceXBootstrapRound *round;
	ClusterPcmResourceXBootstrapRound saved_round;
	uint64 deadline;

	/* 1. End-to-end real foreground driver: round 1 evicted and round 2 installed
	 *    in the lockless window.  Driver resamples to live X(G2, T2) and converges
	 *    to APPLIED in 2 steps with 0 wire sends and unchanged deadline. */
	UT_ASSERT(lm_writer(0, false));
	if (ut_current_failed)
		return;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &stale_x), CLUSTER_PCM_OWN_OK);
	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));

	cx_reset_driver_counters(50000);
	deadline = test_deadline_us;
	pending_race_action = CX_RACE_EVICT_AND_NEW_TERMINAL_X;
	driver_res = cx_full_driver(&request_buf, &request_buf.tag, 77, 0, 0, false, &deadline, NULL,
								NULL, NULL, &ref);
	UT_ASSERT_EQ(step_observed_calls, 2);
	UT_ASSERT_EQ(first_step_action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	UT_ASSERT_EQ(second_step_action, RESOURCE_X_BOOTSTRAP_ROUND_TERMINAL);
	UT_ASSERT(second_step_cached_local_x);
	UT_ASSERT(second_step_observed.generation > stale_x.generation);
	UT_ASSERT_EQ(staged_request_count, 0);
	UT_ASSERT_EQ(driver_res, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ref.acquisition_generation, race_round2_seq);
	UT_ASSERT(ref.acquisition_generation > race_round1_seq);
	UT_ASSERT(!test_clock_exceeded);
	UT_ASSERT_EQ(deadline, test_deadline_us);

	round = &request_entry()->resource_x_bootstrap_round;
	UT_ASSERT_EQ(round->phase, CX_ROUND_PHASE_TERMINAL_X_CACHED);
	UT_ASSERT(round->delivery_target.buffer_id_plus_one != 0);
	UT_ASSERT(stale_x.generation < round->cached_ownership_generation);
	UT_ASSERT(stale_x.reservation_token < round->delivery_target.reservation_token);

	/* 2. Direct Site 1: older generation + older token with active delivery_target. */
	memset(&caller, 0, sizeof(caller));
	action = call_cached_x_step(
		&assertion, 0, 17, 31, 77, round->requester_sender_connection_generation,
		round->master_ingress_connection_generation, fake_pcm_clock_us, fake_pcm_clock_us + 50000,
		0, 0, true, stale_x.generation, &caller, &stale_x, &ref);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	UT_ASSERT_EQ(caller.reobserve_reason, PCM_RX_WAIT_OBSERVATION);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);

	/* 3. Direct Site 1 with concurrent dirty flush (BM_VALID|BM_TAG_VALID|BM_IO_IN_PROGRESS). */
	flush_io_stale_x = stale_x;
	flush_io_stale_x.semantic_buf_state |= BM_IO_IN_PROGRESS;
	memset(&caller, 0, sizeof(caller));
	action = call_cached_x_step(
		&assertion, 0, 17, 31, 77, round->requester_sender_connection_generation,
		round->master_ingress_connection_generation, fake_pcm_clock_us, fake_pcm_clock_us + 50000,
		0, 0, true, flush_io_stale_x.generation, &caller, &flush_io_stale_x, &ref);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);

	/* 4. Direct Site 2 (with delivery_target != 0 and equal token, strictly older gen). */
	equal_tok_stale_x = stale_x;
	equal_tok_stale_x.reservation_token = round->delivery_target.reservation_token;
	memset(&caller, 0, sizeof(caller));
	action = call_cached_x_step(
		&assertion, 0, 17, 31, 77, round->requester_sender_connection_generation,
		round->master_ingress_connection_generation, fake_pcm_clock_us, fake_pcm_clock_us + 50000,
		0, 0, true, equal_tok_stale_x.generation, &caller, &equal_tok_stale_x, &ref);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	UT_ASSERT_EQ(caller.reobserve_reason, PCM_RX_WAIT_OBSERVATION);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);

	/* 5. Direct Site 2 (classic TERMINAL_X_CACHED with delivery_target == 0). */
	saved_round = *round;
	memset(&round->delivery_target, 0, sizeof(round->delivery_target));
	round->has_acquire_intent = 0;
	round->acquire_read_handoff = 0;
	round->delivery_executor_purpose = 0;
	memset(&caller, 0, sizeof(caller));
	action = call_cached_x_step(
		&assertion, 0, 17, 31, 77, round->requester_sender_connection_generation,
		round->master_ingress_connection_generation, fake_pcm_clock_us, fake_pcm_clock_us + 50000,
		0, 0, true, stale_x.generation, &caller, &stale_x, &ref);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	UT_ASSERT_EQ(caller.reobserve_reason, PCM_RX_WAIT_OBSERVATION);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);
	*round = saved_round;
}

/* Negative: expired deadline at all 3 sites stays FAIL_CLOSED, and a stuck
 * buffer under the real driver terminates cleanly with STALE at deadline. */
UT_TEST(test_cached_x_stale_reobserve_respects_deadline_and_stuck_driver_exits)
{
	ResourceXAssertion assertion = { 0 };
	ResourceXCallerWitness caller = { 0 };
	ResourceXAcquisitionRef ref = { 0 };
	ResourceXApplyResult driver_res;
	ClusterPcmOwnSnapshot stale_x;
	ClusterPcmOwnSnapshot equal_tok;
	ClusterPcmOwnSnapshot new_x;
	ClusterPcmResourceXBootstrapRound *round;
	uint64 deadline;

	UT_ASSERT(lm_writer(0, false));
	if (ut_current_failed)
		return;
	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	UT_ASSERT(cx_evict_and_acquire_new_terminal_x(&stale_x, &new_x));
	if (ut_current_failed)
		return;
	round = &request_entry()->resource_x_bootstrap_round;

	/* Site 1 expired (now == deadline and now > deadline). */
	memset(&caller, 0, sizeof(caller));
	UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77,
									round->requester_sender_connection_generation,
									round->master_ingress_connection_generation, 5000, 5000, 0, 0,
									true, stale_x.generation, &caller, &stale_x, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77,
									round->requester_sender_connection_generation,
									round->master_ingress_connection_generation, 5001, 5000, 0, 0,
									true, stale_x.generation, &caller, &stale_x, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

	/* Site 2 expired (equal token, older gen). */
	equal_tok = stale_x;
	equal_tok.reservation_token = round->delivery_target.reservation_token;
	memset(&caller, 0, sizeof(caller));
	UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77,
									round->requester_sender_connection_generation,
									round->master_ingress_connection_generation, 5000, 5000, 0, 0,
									true, equal_tok.generation, &caller, &equal_tok, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

	/* Site 3 expired on EMPTY round. */
	lm_x_directory_or_evict(3);
	memset(&caller, 0, sizeof(caller));
	UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, 51, 1, 5000, 5000, 0, 0, true,
									stale_x.generation, &caller, &stale_x, &ref),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

	/* Stuck-buffer driver test: request_buf stays frozen at X(G_2, T_2) while
	 * round is EMPTY.  Driver must exit cleanly with STALE at original deadline. */
	cx_reset_driver_counters(12);
	deadline = test_deadline_us;
	driver_res = cx_full_driver(&request_buf, &request_buf.tag, 77, 0, 0, false, &deadline, NULL,
								NULL, NULL, &ref);
	UT_ASSERT_EQ(driver_res, RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);
	UT_ASSERT(step_observed_calls >= 2);
	UT_ASSERT(step_observed_calls <= 16);
	UT_ASSERT(test_clock_exceeded);
	UT_ASSERT_EQ(deadline, test_deadline_us);
}

/* Comprehensive negative matrix: identity drift, monotonicity violations,
 * corrupt snapshots, closed gate, FAILED_CLOSED, RECOVERY_BLOCKED, corrupt
 * EMPTY/terminal rounds, direct-init, and join-only all remain FAIL_CLOSED. */
UT_TEST(test_cached_x_stale_reobserve_refuses_real_mismatches_and_corruption)
{
	ResourceXAssertion assertion = { 0 };
	ResourceXCallerWitness caller = { 0 };
	ResourceXAcquisitionRef ref = { 0 };
	ClusterPcmOwnSnapshot stale_x;
	ClusterPcmOwnSnapshot new_x;
	ClusterPcmOwnSnapshot bad;
	ClusterPcmResourceXBootstrapRound *round;
	ClusterPcmResourceXBootstrapRound saved_round;
	ResourceXGateSnapshot gate;
	uint64 now_us;
	uint64 deadline;

	UT_ASSERT(lm_writer(0, false));
	if (ut_current_failed)
		return;
	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	UT_ASSERT(cx_evict_and_acquire_new_terminal_x(&stale_x, &new_x));
	if (ut_current_failed)
		return;
	round = &request_entry()->resource_x_bootstrap_round;
	now_us = fake_pcm_clock_us;
	deadline = now_us + 50000;
	{
		uint32 sender = round->requester_sender_connection_generation;
		uint32 ingress = round->master_ingress_connection_generation;
		uint64 neg_count_before = cluster_pcm_rx_cached_x_stale_reobserve_count;

		/* 1. Strictly newer generation than TERMINAL_X_CACHED -> FAIL_CLOSED. */
		bad = new_x;
		bad.generation = round->cached_ownership_generation + 1;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, bad.generation, &caller, &bad, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT_EQ(cluster_pcm_rx_cached_x_stale_reobserve_count, neg_count_before);

		/* 2. Equal generation with regressed token -> FAIL_CLOSED. */
		bad = new_x;
		bad.reservation_token = round->delivery_target.reservation_token - 1;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, bad.generation, &caller, &bad, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		/* 3. Non-monotonic: older generation with strictly newer token -> FAIL_CLOSED. */
		bad = stale_x;
		bad.reservation_token = round->delivery_target.reservation_token + 1;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, bad.generation, &caller, &bad, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		/* 4. Mismatched cached_ownership_generation argument -> FAIL_CLOSED. */
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation + 1, &caller,
										&stale_x, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		/* 5. Wrong BufferTag -> FAIL_CLOSED. */
		bad = stale_x;
		bad.tag.blockNum++;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, bad.generation, &caller, &bad, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		/* 6. BM_IO_ERROR or !BM_VALID (including input IO without BM_VALID) -> FAIL_CLOSED. */
		bad = stale_x;
		bad.semantic_buf_state |= BM_IO_ERROR;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, bad.generation, &caller, &bad, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		bad = stale_x;
		bad.semantic_buf_state = BM_TAG_VALID | BM_IO_IN_PROGRESS;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, bad.generation, &caller, &bad, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		/* 7. Wrong buffer_type (SCUR) -> FAIL_CLOSED. */
		bad = stale_x;
		bad.buffer_type = (uint8)BUF_TYPE_SCUR;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, bad.generation, &caller, &bad, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		/* 8. Non-zero flags / writer_activation_token / resource_x_activation_generation. */
		bad = stale_x;
		bad.flags = PCM_OWN_FLAG_REVOKING;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, bad.generation, &caller, &bad, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		bad = stale_x;
		bad.writer_activation_token = 1;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, bad.generation, &caller, &bad, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		bad = stale_x;
		bad.resource_x_activation_generation = 1;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, bad.generation, &caller, &bad, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		/* 9. Direct-init and join-only (allow_create == false):
		 *    - Retained TERMINAL_X_CACHED with direct_init hits pre-existing WAIT
		 *      (never stale cached-X REOBSERVE); classic delivery_target==0 TERMINAL_X_CACHED
		 *      with direct_init hits Site 2 FAIL_CLOSED; join-only hits FAIL_CLOSED. */
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, stale_x.generation - 1, stale_x.reservation_token,
										true, stale_x.generation, &caller, &stale_x, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
		saved_round = *round;
		memset(&round->delivery_target, 0, sizeof(round->delivery_target));
		round->has_acquire_intent = 0;
		round->acquire_read_handoff = 0;
		round->delivery_executor_purpose = 0;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, stale_x.generation - 1, stale_x.reservation_token,
										true, stale_x.generation, &caller, &stale_x, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		*round = saved_round;
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, false, stale_x.generation, &caller,
										&stale_x, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		/* 10. Caller with prior failed_attempt -> FAIL_CLOSED. */
		memset(&caller, 0, sizeof(caller));
		caller.failed_attempt = 1;
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		/* 11. Identity / session / R4 / formation / connection drift -> FAIL_CLOSED. */
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 32, 77, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 78, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 18, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender + 1, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress + 1, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		/* 12. Corrupt terminal_ref or corrupt acquire_read_receipt -> FAIL_CLOSED. */
		saved_round = *round;
		round->terminal_ref.acquisition_generation++;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		*round = saved_round;

		round->acquire_read_receipt.authority_generation++;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		*round = saved_round;

		/* Mismatched / corrupt local_owner on TERMINAL_X_CACHED -> FAIL_CLOSED. */
		{
			ClusterPcmResourceXLocalOwner saved_owner = request_entry()->resource_x_local_owner;

			request_entry()->resource_x_local_owner.state = 2;
			memset(&caller, 0, sizeof(caller));
			UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
											deadline, 0, 0, true, stale_x.generation, &caller,
											&stale_x, &ref),
						 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
			request_entry()->resource_x_local_owner = saved_owner;
			*round = saved_round;
		}

		/* RECOVERY_BLOCKED progress flag on TERMINAL_X_CACHED -> FAIL_CLOSED. */
		request_entry()->resource_x_progress_flags |= RESOURCE_X_PROGRESS_RECOVERY_BLOCKED;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		request_entry()->resource_x_progress_flags &= ~RESOURCE_X_PROGRESS_RECOVERY_BLOCKED;

		/* 13. Site 3 negative cases on EMPTY / FAILED_CLOSED / RECOVERY_BLOCKED / gate closed. */
		lm_x_directory_or_evict(3);
		saved_round = *round;

		/* Corrupt EMPTY round (residual accepted_base). */
		round->accepted_base = 99;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		*round = saved_round;

		/* Non-empty local_owner on EMPTY round -> FAIL_CLOSED. */
		{
			ClusterPcmResourceXLocalOwner saved_owner = request_entry()->resource_x_local_owner;

			request_entry()->resource_x_local_owner.state = 2;
			memset(&caller, 0, sizeof(caller));
			UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
											deadline, 0, 0, true, stale_x.generation, &caller,
											&stale_x, &ref),
						 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
			request_entry()->resource_x_local_owner = saved_owner;
		}

		/* RECOVERY_BLOCKED progress flag set on entry. */
		request_entry()->resource_x_progress_flags |= RESOURCE_X_PROGRESS_RECOVERY_BLOCKED;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		request_entry()->resource_x_progress_flags &= ~RESOURCE_X_PROGRESS_RECOVERY_BLOCKED;

		/* Join-only and direct-init on EMPTY round. */
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, false, stale_x.generation, &caller,
										&stale_x, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, stale_x.generation - 1, stale_x.reservation_token,
										true, stale_x.generation, &caller, &stale_x, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);

		/* Active FAILED_CLOSED round and cancelled active round. */
		{
			ClusterPcmOwnSnapshot n_snap = stale_x;
			ResourceXCallerWitness sibling = { 0 };
			ResourceXDecodedFrame dispatch = { 0 };

			n_snap.pcm_state = (uint8)PCM_STATE_N;
			n_snap.buffer_type = (uint8)BUF_TYPE_CURRENT;
			n_snap.generation = new_x.generation + 1;
			n_snap.reservation_token = new_x.reservation_token + 1;
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
							 &assertion, 0, 17, 31, 77, sender, ingress, deadline, 10000, now_us,
							 1000, 0, 0, true, true, false, 0, &sibling, &n_snap, &dispatch, &ref),
						 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);

			saved_round = *round;
			round->phase = CX_ROUND_PHASE_FAILED_CLOSED;
			memset(&caller, 0, sizeof(caller));
			UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
											deadline, 0, 0, true, stale_x.generation, &caller,
											&stale_x, &ref),
						 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
			*round = saved_round;

			round->cancelled_attempt_floor = round->request.assertion_sequence;
			memset(&caller, 0, sizeof(caller));
			UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
											deadline, 0, 0, true, stale_x.generation, &caller,
											&stale_x, &ref),
						 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
			*round = saved_round;
		}

		/* Closed / fenced gate on active round -> FAIL_CLOSED. */
		UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
					 RESOURCE_X_APPLY_APPLIED);
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT_EQ(cluster_pcm_rx_cached_x_stale_reobserve_count, neg_count_before);
	}
}

/* Structured trace observability across all 3 reobserve sites. */
UT_TEST(test_cached_x_stale_reobserve_emits_structured_trace)
{
	ResourceXAssertion assertion = { 0 };
	ResourceXCallerWitness caller = { 0 };
	ResourceXAcquisitionRef ref = { 0 };
	ClusterPcmOwnSnapshot stale_x;
	ClusterPcmOwnSnapshot equal_tok;
	ClusterPcmOwnSnapshot new_x;
	ClusterPcmResourceXBootstrapRound *round;
	uint64 now_us;
	uint64 deadline;

	UT_ASSERT(lm_writer(0, false));
	if (ut_current_failed)
		return;
	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	UT_ASSERT(cx_evict_and_acquire_new_terminal_x(&stale_x, &new_x));
	if (ut_current_failed)
		return;
	round = &request_entry()->resource_x_bootstrap_round;
	now_us = fake_pcm_clock_us;
	deadline = now_us + 50000;
	{
		uint32 sender = round->requester_sender_connection_generation;
		uint32 ingress = round->master_ingress_connection_generation;
		uint64 count_before = cluster_pcm_rx_cached_x_stale_reobserve_count;

		cluster_trace_tx_identity = true;

		/* Site 1 trace */
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);

		/* Site 2 trace */
		equal_tok = stale_x;
		equal_tok.reservation_token = round->delivery_target.reservation_token;
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, equal_tok.generation, &caller,
										&equal_tok, &ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);

		/* Site 3 trace */
		lm_x_directory_or_evict(3);
		memset(&caller, 0, sizeof(caller));
		UT_ASSERT_EQ(call_cached_x_step(&assertion, 0, 17, 31, 77, sender, ingress, now_us,
										deadline, 0, 0, true, stale_x.generation, &caller, &stale_x,
										&ref),
					 RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);

		cluster_trace_tx_identity = false;
		UT_ASSERT_EQ(cluster_pcm_rx_cached_x_stale_reobserve_count, count_before + 3);
	}
}

int
main(void)
{
	UT_PLAN(7);
	UT_RUN(test_cached_x_downgraded_to_s_empty_round_reobserves);
	UT_RUN(test_cached_x_multistep_drift_to_n_empty_round_reobserves);
	UT_RUN(test_cached_x_superseded_by_sibling_unsent_draft_reobserves);
	UT_RUN(test_cached_x_superseded_by_newer_terminal_x_token_and_gen_reobserves);
	UT_RUN(test_cached_x_stale_reobserve_respects_deadline_and_stuck_driver_exits);
	UT_RUN(test_cached_x_stale_reobserve_refuses_real_mismatches_and_corruption);
	UT_RUN(test_cached_x_stale_reobserve_emits_structured_trace);
	UT_DONE();
	return ut_failed_count != 0;
}

/*-------------------------------------------------------------------------
 *
 * test_cluster_g5_preflight.c
 *	  Test requester preflight under changes in peer state.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_g5_preflight.c
 *
 * NOTES
 *	  Run the real target loop with deterministic authenticated-peer
 *	  publications and a monotonic clock. The setup and cached directory
 *	  are production bodies.
 *
 *-------------------------------------------------------------------------
 */
#define SUCCESSOR_CELLS_FIXTURE
#include "test_cluster_native_local_master.c"
#undef SUCCESSOR_CELLS_FIXTURE
#include "test_cluster_successor_observe.inc"
#include "cluster/cluster_content_trace.h"
#include "cluster/cluster_sf_dep.h"
#include "cluster/cluster_wait_probe.h"

typedef enum PreflightCase {
	PREFLIGHT_READY,
	PREFLIGHT_PENDING,
	PREFLIGHT_CONFLICT,
	DISPATCH_PENDING,
	REBIND_PENDING,
	REBIND_CONFLICT,
	LOCAL_CAP_MISSING,
	REMOTE_CAP_MISSING,
	REMOTE_HELLO_PENDING,
	REMOTE_SESSION_CAP_MISSING,
	REMOTE_SESSION_PUBLISHED,
	REMOTE_READY_PUBLISHED,
	REMOTE_HELLO_FIRST_REQUEST,
	REMOTE_ALREADY_READY
} PreflightCase;
static PreflightCase scenario;
static uint64 clock_us, deadline, slept_us;
static unsigned sleeps, peer_checks, gates, preflight_staged;
static bool dispatched_cut;
static uint8 first_dispatch_phase;
static bool short_dispatch, enrolled;
static unsigned samples;
static unsigned named_publishes;
static uint64 completed_at;

static bool
perf_remote_case(void)
{
	return scenario >= REMOTE_SESSION_PUBLISHED;
}

static bool
first_packet_case(void)
{
	return scenario == REMOTE_HELLO_FIRST_REQUEST || scenario == REMOTE_ALREADY_READY;
}

static void
preflight_publish_hello(void)
{
	UT_ASSERT_EQ(MyProc->wait_event_info, WAIT_EVENT_PCM_PEER_HELLO + 1);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(preflight_staged, 0);
	source_drain_woken_latch = NULL;
	cluster_sf_note_peer_hello_capabilities_gen(0, PGRAC_IC_HELLO_CAP_PCM_X_CONVERT_V1, 61);
	UT_ASSERT(source_drain_woken_latch == NULL);
	cluster_sf_note_peer_hello_capabilities_gen(
		1,
		scenario == REMOTE_HELLO_FIRST_REQUEST
			? PGRAC_IC_HELLO_CAP_PCM_X_CONVERT_V1 | PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1
			: 0,
		63);
	UT_ASSERT(source_drain_woken_latch == &MyProc->procLatch);
	completed_at = clock_us;
	named_publishes++;
	ordinary_on_hello_wait = NULL;
}
static const char *last_wait;
static int last_action;

static uint64
preflight_now(void)
{
	if (++samples > 40) {
		printf("# stalled scenario=%d wait=%s action=%d gates=%u checks=%u sleeps=%u\n", scenario,
			   last_wait, last_action, gates, peer_checks, sleeps);
		UT_ASSERT(false);
		pg_re_throw();
	}
	return clock_us;
}

/* Stop at actual registration on the original request's entry CV. Waiting
 * after the diagnostic threshold is a separate producer/consumer contract. */
static void
preflight_enrolled(void)
{
	UT_ASSERT(fake_cv_prepared);
	UT_ASSERT_EQ(last_action, RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
	UT_ASSERT_EQ(clock_us, deadline);
	UT_ASSERT_EQ(preflight_staged, 0);
	enrolled = true;
	pg_re_throw();
}

static void
publish_preflight(long delay)
{
	sleeps++;
	UT_ASSERT(delay > 0);
	UT_ASSERT(clock_us < deadline);
	UT_ASSERT((uint64)delay <= deadline - clock_us);
	slept_us += delay;
	clock_us += delay;
	fake_pcm_clock_us = clock_us;
	if (short_dispatch)
		fake_cv_prepare_hook = preflight_enrolled;
	if (perf_remote_case() || sleeps > 1 || scenario == PREFLIGHT_CONFLICT
		|| scenario == REBIND_CONFLICT || scenario == LOCAL_CAP_MISSING
		|| scenario == REMOTE_CAP_MISSING || scenario == REMOTE_SESSION_CAP_MISSING) {
		UT_ASSERT(false);
		pg_re_throw();
	}
}

static ResourceXApplyResult
preflight_peer(const ClusterSemanticAdmissionToken *admission, int32 node, uint32 connection)
{
	peer_checks++;
	if (scenario == PREFLIGHT_CONFLICT || (scenario == REBIND_CONFLICT && gates > 1))
		return RESOURCE_X_APPLY_STALE;
	if ((scenario == PREFLIGHT_PENDING || (scenario == REBIND_PENDING && gates > 1)) && sleeps == 0)
		return RESOURCE_X_APPLY_BAD_STATE;
	return ordinary_peer_result(admission, node, connection);
}

static PcmXSessionAuthResult
preflight_gate(const BufferTag *tag, ResourceXGateSnapshot *gate, int32 *node, uint64 *session)
{
	PcmXSessionAuthResult result = ordinary_session(tag, gate, node, session);

	gates++;
	if (scenario == REMOTE_CAP_MISSING || scenario == REMOTE_HELLO_PENDING
		|| scenario == REMOTE_SESSION_CAP_MISSING || perf_remote_case())
		*node = 1;
	if (scenario == REMOTE_SESSION_CAP_MISSING || scenario == REMOTE_SESSION_PUBLISHED
		|| (scenario == REMOTE_ALREADY_READY && gates == 1)
		|| (scenario == REMOTE_HELLO_FIRST_REQUEST && !ordinary_sf.peer_capabilities[1].valid))
		return PCM_X_SESSION_AUTH_CONNECTION_NOT_READY;
	return result;
}

static bool
preflight_ready(int32 node, uint32 *generation)
{
	if (first_packet_case()) {
		UT_ASSERT_EQ(node, 1);
		*generation = ordinary_sf.peer_capabilities[node].generation;
		return ordinary_sf.peer_capabilities[node].valid;
	}
	if (scenario == LOCAL_CAP_MISSING || scenario == REMOTE_CAP_MISSING
		|| scenario == REMOTE_HELLO_PENDING || perf_remote_case()) {
		*generation = 0;
		return false;
	}
	return ordinary_peer(node, generation);
}

static uint32
preflight_capability(void)
{
	return scenario == LOCAL_CAP_MISSING ? 0 : cluster_ic_local_capability_word();
}

static bool
preflight_hello(int32 node, ClusterSfPeerCap *cap)
{
	UT_ASSERT_EQ(node, 1);
	if (perf_remote_case())
		return cluster_sf_peer_hello_observe(node, false, cap);
	cap->valid = scenario != REMOTE_HELLO_PENDING || sleeps != 0;
	cap->bits = scenario == REMOTE_SESSION_CAP_MISSING
					? PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1
					: PGRAC_IC_HELLO_CAP_PCM_X_CONVERT_V1;
	cap->generation = cap->valid ? 61 : 0;
	return true;
}

/* One torn pre-dispatch view requests a full authority recapture. The
 * recaptured identity is unchanged, so the original round remains current. */
static ResourceXApplyResult
preflight_gate_current(const BufferTag *tag, const ResourceXGateSnapshot *gate, int32 node,
					   uint64 session)
{
	if ((scenario == DISPATCH_PENDING || scenario == REBIND_PENDING || scenario == REBIND_CONFLICT)
		&& !dispatched_cut) {
		dispatched_cut = true;
		first_dispatch_phase = request_entry()->resource_x_bootstrap_round.phase;
		return scenario == DISPATCH_PENDING ? RESOURCE_X_APPLY_BAD_STATE : RESOURCE_X_APPLY_STALE;
	}
	if (first_packet_case()) {
		UT_ASSERT_EQ(node, 1);
		return gate->phase == RESOURCE_X_GATE_OPEN && session == ordinary_master_session
				   ? RESOURCE_X_APPLY_APPLIED
				   : RESOURCE_X_APPLY_STALE;
	}
	return ordinary_current(tag, gate, node, session);
}

static bool
preflight_stage(int32 master, const ResourceXDecodedFrame *request)
{
	UT_ASSERT_EQ(master, first_packet_case() ? 1 : 0);
	UT_ASSERT(clock_us <= deadline);
	UT_ASSERT(!short_dispatch);
	UT_ASSERT_EQ(request->common.assertion_sequence, 1);
	preflight_staged++;
	/* The observed endpoint is admission to the first send, with the same
	 * authenticated round. Do not synthesize a remote response. */
	pg_re_throw();
}

static int
preflight_unexpected(void)
{
	UT_ASSERT(false);
	pg_re_throw();
}

#define LockBufHdr stage_header_lock
#define gcs_block_resource_x_gate_session_snapshot_result preflight_gate
#define gcs_block_resource_x_gate_session_recheck_result preflight_gate_current
#define gcs_block_pcm_x_resource_x_peer_ready_exact preflight_ready
#define cluster_ic_local_capability_word preflight_capability
#define cluster_sf_peer_capability_record_snapshot preflight_hello
#define gcs_block_resource_x_target_peer_matches_exact(a, n, c)                                    \
	(preflight_peer(a, n, c) == RESOURCE_X_APPLY_APPLIED)
#define gcs_block_resource_x_target_peer_result_exact preflight_peer
#define cluster_semantic_activation_enter ordinary_enter
#define cluster_semantic_activation_leave ordinary_leave
#define gcs_block_pcm_x_monotonic_us preflight_now
#define gcs_block_pcm_x_retry_timeout_us ordinary_budget
#define pg_usleep publish_preflight
#define gcs_block_resource_x_observation_pause() publish_preflight(1000L)
#define gcs_block_resource_x_next_diagnostic_request_sequence() UINT64_C(1)
#define gcs_block_resource_x_requester_wait_note(d, r)                                             \
	((void)(r), (void)(last_wait = diagnostic_stage))
#define gcs_block_resource_x_first_failure_record(f) ((void)(f))
#define gcs_block_resource_x_target_acquire_internal_trace_impl preflight_driver
#define gcs_block_resource_x_aux_creation_reobserve_coherent(...) preflight_unexpected()
#define cluster_bufmgr_pcm_own_n_direct_init_candidate_exact(...) preflight_unexpected()
#define ClusterBufferAuxiliaryObservationUnowned(...) preflight_unexpected()
#define gcs_block_resource_x_bootstrap_request_stage_exact preflight_stage
#define gcs_block_resource_x_native_assert_stage_exact(...) preflight_unexpected()
#define cluster_content_trace_pair_event(b, e, v)                                                  \
	do {                                                                                           \
		if ((e) == CLPAIR_ROUND_STEP)                                                              \
			last_action = (v);                                                                     \
	} while (0)
#define cluster_content_trace_pair_active(...) false
#define cluster_content_trace_pair_request(...) ((void)0)
#define ereport(level, rest) ordinary_report(level)
#include "test_cluster_successor_driver.inc"
#undef ereport
#undef pg_usleep

static ResourceXApplyResult
cell_resume_writer(BufferDesc *buf, const BufferTag *tag, uint64 r4, uint64 *original,
				   ResourceXAcquisitionRef *ref)
{
	return preflight_driver(buf, tag, r4, 0, 0, false, original, NULL, NULL, NULL, ref);
}

static void
run_preflight(PreflightCase test, uint64 budget)
{
	ResourceXAcquisitionRef ref;
	volatile ResourceXApplyResult result = RESOURCE_X_APPLY_INVALID;
	bool rebind = test == REBIND_PENDING || test == REBIND_CONFLICT;
	bool dispatch = rebind || test == DISPATCH_PENDING || test >= REMOTE_HELLO_FIRST_REQUEST;
	bool conflict = test == PREFLIGHT_CONFLICT || test == REBIND_CONFLICT
					|| (test >= LOCAL_CAP_MISSING && test < REMOTE_HELLO_FIRST_REQUEST);
	uint64 original_deadline;
	PROC_HDR header = { 0 }, *saved_header = ProcGlobal;
	uint32 *saved_event = my_wait_event_info;

	if (dispatch) {
		rx_writer_start(1, 1);
		cluster_node_id = 0;
		ut_master_session = auth_peer_boot = 31;
		ordinary_connection = ready_connection_generation = 1;
	} else if (!lm_writer(0, false))
		return;
	ordinary_peer_samples = ordinary_current_calls = ordinary_leaves = 0;
	clock_us = fake_pcm_clock_us + 100;
	original_deadline = deadline = clock_us + budget;
	sleeps = peer_checks = gates = preflight_staged = 0;
	slept_us = 0;
	scenario = test;
	memset(&ordinary_sf, 0, sizeof(ordinary_sf));
	if (perf_remote_case()) {
		header.allProcs = MyProc;
		header.allProcCount = 1;
		ProcGlobal = &header;
		my_wait_event_info = &MyProc->wait_event_info;
		ordinary_fixed_clock = true;
		fake_pcm_clock_us = clock_us;
		MyBackendType = B_BACKEND;
		ordinary_wait_peer = fake_gcs_master_node = 1;
		ordinary_on_hello_wait = preflight_publish_hello;
		memset(&ordinary_sf, 0, sizeof(ordinary_sf));
		ordinary_hello_waits = named_publishes = 0;
		if (test == REMOTE_ALREADY_READY) {
			cluster_sf_note_peer_hello_capabilities_gen(
				1,
				PGRAC_IC_HELLO_CAP_PCM_X_CONVERT_V1 | PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1,
				63);
			completed_at = clock_us;
		}
	}
	samples = 0;
	last_wait = "entry";
	last_action = -1;
	dispatched_cut = enrolled = false;
	short_dispatch = dispatch && !conflict && budget < 1000;
	PG_TRY();
	{
		result = preflight_driver(&request_buf, &request_buf.tag, 77, 0, 0, false, &deadline, NULL,
								  NULL, NULL, &ref);
	}
	PG_CATCH();
	{
		UT_ASSERT((enrolled && short_dispatch)
				  || (preflight_staged == 1 && dispatch && !conflict && !short_dispatch));
	}
	PG_END_TRY();
	if (perf_remote_case()) {
		UT_ASSERT_EQ(named_publishes, test != REMOTE_ALREADY_READY);
		UT_ASSERT_EQ(ordinary_hello_waits, test != REMOTE_ALREADY_READY);
		UT_ASSERT_EQ(clock_us, completed_at);
		UT_ASSERT_EQ(fake_pcm_clock_us, clock_us);
		UT_ASSERT_EQ(MyProc->wait_event_info, 0);
		UT_ASSERT_EQ(sleeps, 0);
		ProcGlobal = saved_header;
		my_wait_event_info = saved_event;
		ordinary_fixed_clock = false;
		ordinary_wait_peer = fake_gcs_master_node = 0;
		ordinary_on_hello_wait = NULL;
	}
	UT_ASSERT_EQ(deadline, original_deadline);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	UT_ASSERT_EQ(sleeps, (test == PREFLIGHT_PENDING || test == REBIND_PENDING
						  || test == DISPATCH_PENDING || test == REMOTE_HELLO_PENDING));
	UT_ASSERT_EQ(preflight_staged, dispatch && !conflict && !short_dispatch);
	UT_ASSERT_EQ(enrolled, short_dispatch);
	UT_ASSERT_EQ(dispatched_cut, dispatch && test < REMOTE_HELLO_FIRST_REQUEST);
	if (dispatch) {
		ClusterPcmResourceXBootstrapRound *round;

		UT_ASSERT(request_entry() != NULL);
		if (!request_entry())
			return;
		round = &request_entry()->resource_x_bootstrap_round;

		UT_ASSERT_EQ(round->highest_attempt_floor, 1);
		UT_ASSERT_EQ(round->request.assertion_sequence, 1);
		if (test < REMOTE_HELLO_FIRST_REQUEST) {
			UT_ASSERT(first_dispatch_phase != 0);
			UT_ASSERT_EQ(round->phase, first_dispatch_phase);
		}
	}
	if (sleeps)
		UT_ASSERT_EQ(slept_us, Min(budget, UINT64_C(1000)));
	if (conflict) {
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_STALE);
		UT_ASSERT_EQ(ref.acquisition_generation, 0);
	} else if (!dispatch) {
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(ref.acquisition_generation, 1);
	}
}

static void
reject_corrupt_head(bool maintenance)
{
	ResourceXAcquisitionRef ref;
	ResourceXApplyResult result;
	bool deferred = false;
	ClusterPcmResourceXBootstrapRound *round;
	uint8 original_phase;

	if (!lm_writer(0, false))
		return;
	round = &request_entry()->resource_x_bootstrap_round;
	original_phase = round->phase;
	UT_ASSERT(original_phase != 0);
	round->request.assertion_sequence = 0; /* impossible for a nonempty head */
	clock_us = fake_pcm_clock_us + 100;
	deadline = clock_us + 137;
	scenario = PREFLIGHT_READY;
	samples = sleeps = preflight_staged = 0;
	ordinary_peer_samples = ordinary_current_calls = 0;
	result = preflight_driver(&request_buf, &request_buf.tag, 77, 0, 0, false, &deadline, NULL,
							  NULL, maintenance ? &deferred : NULL, &ref);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT(!deferred);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);
	UT_ASSERT_EQ(round->request.assertion_sequence, 0);
	UT_ASSERT_EQ(round->phase, original_phase);
	UT_ASSERT_EQ(preflight_staged, 0);
}

UT_TEST(corrupt_head_blocks_ordinary_writer)
{
	reject_corrupt_head(false);
}
UT_TEST(corrupt_head_blocks_maintenance_pass)
{
	reject_corrupt_head(true);
}
UT_TEST(already_ready_peer_reaches_first_packet_same_turn)
{
	run_preflight(REMOTE_ALREADY_READY, 310137);
}
UT_TEST(hello_completion_reaches_first_packet_same_turn)
{
	run_preflight(REMOTE_HELLO_FIRST_REQUEST, 310137);
}
UT_TEST(session_hello_completion_wakes_same_turn)
{
	run_preflight(REMOTE_SESSION_PUBLISHED, 310137);
}
UT_TEST(resource_ready_hello_completion_wakes_same_turn)
{
	run_preflight(REMOTE_READY_PUBLISHED, 310137);
}
UT_TEST(local_advertisement_missing_required_bit)
{
	run_preflight(LOCAL_CAP_MISSING, 137);
}
UT_TEST(remote_hello_missing_resource_x_bit)
{
	run_preflight(REMOTE_CAP_MISSING, 137);
}
UT_TEST(remote_hello_gap_then_incompatible_publication)
{
	run_preflight(REMOTE_HELLO_PENDING, 137);
}
UT_TEST(remote_hello_missing_session_capability)
{
	run_preflight(REMOTE_SESSION_CAP_MISSING, 137);
}
UT_TEST(current_peer_reuses_cached_x)
{
	run_preflight(PREFLIGHT_READY, 137);
}
UT_TEST(pending_peer_publishes_at_original_deadline)
{
	run_preflight(PREFLIGHT_PENDING, 137);
}
UT_TEST(contradictory_peer_refused_before_sleep)
{
	run_preflight(PREFLIGHT_CONFLICT, 137);
}
UT_TEST(dispatch_sample_keeps_original_deadline_and_request)
{
	run_preflight(DISPATCH_PENDING, 137);
}
UT_TEST(rebind_uses_original_submillisecond_budget)
{
	run_preflight(REBIND_PENDING, 137);
}
UT_TEST(healthy_dispatch_reaches_send_before_deadline)
{
	run_preflight(DISPATCH_PENDING, 1237);
}
UT_TEST(healthy_rebind_reaches_send_before_deadline)
{
	run_preflight(REBIND_PENDING, 1237);
}
UT_TEST(contradictory_rebind_preserves_original_request)
{
	run_preflight(REBIND_CONFLICT, 137);
}

int
main(void)
{
	UT_PLAN(18);
	UT_RUN(already_ready_peer_reaches_first_packet_same_turn);
	UT_RUN(hello_completion_reaches_first_packet_same_turn);
	UT_RUN(session_hello_completion_wakes_same_turn);
	UT_RUN(resource_ready_hello_completion_wakes_same_turn);
	UT_RUN(current_peer_reuses_cached_x);
	UT_RUN(pending_peer_publishes_at_original_deadline);
	UT_RUN(contradictory_peer_refused_before_sleep);
	UT_RUN(dispatch_sample_keeps_original_deadline_and_request);
	UT_RUN(rebind_uses_original_submillisecond_budget);
	UT_RUN(contradictory_rebind_preserves_original_request);
	UT_RUN(corrupt_head_blocks_ordinary_writer);
	UT_RUN(corrupt_head_blocks_maintenance_pass);
	UT_RUN(local_advertisement_missing_required_bit);
	UT_RUN(remote_hello_missing_resource_x_bit);
	UT_RUN(remote_hello_gap_then_incompatible_publication);
	UT_RUN(remote_hello_missing_session_capability);
	UT_RUN(healthy_dispatch_reaches_send_before_deadline);
	UT_RUN(healthy_rebind_reaches_send_before_deadline);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

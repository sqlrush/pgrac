/*-------------------------------------------------------------------------
 *
 * test_cluster_successor_join.h
 *	  Drive slow-path exclusive acquisition through writer admission.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_successor_join.h
 *
 * NOTES
 *	  Exercise the complete slow X loop, including its return into the
 *	  writer ledger. S has a separate production entry; it never consumes
 *	  an X caller witness.
 *
 *-------------------------------------------------------------------------
 */
#define NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#include "test_cluster_native_resident_lock_fixture.inc"
#undef NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#include "cluster/cluster_content_trace.h"
#include "cluster/cluster_sf_dep.h"

static void join_apply_successor(CellCut cut);
static ClusterSpaceReservation join_old_segment;
static CellCut join_cut;
static bool join_fresh_entrant, join_watchdog;
static bool join_resume_pending, join_release_pending;
static unsigned join_iterations;
static uint64 join_deadline, join_last_attempt;
static int join_last_history, join_last_action = -1, join_history_drops;
static const char *join_last_wait = "none";
static unsigned join_releases;
static bool join_repeat, join_unjoined;
static bool join_bound_checks;
static unsigned terminal_observations, terminal_steps, terminal_waits, terminal_duplicates;
static uint64 join_attempt;
static bool inject_joined_io_witness;
static void (*after_io_step)(ResourceXBootstrapRoundAction action);

static bool
observing_original_terminal(void)
{
	const ClusterPcmResourceXBootstrapRound *r = &request_entry()->resource_x_bootstrap_round;

	return join_bound_checks && r->request.assertion_sequence == join_attempt
		   && r->delivery_executor_purpose == RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED;
}

static ResourceXApplyResult
join_record_terminal_wait(ResourceXApplyResult result)
{
	if (observing_original_terminal()) {
		terminal_waits++;
		if (result == RESOURCE_X_APPLY_DUPLICATE)
			terminal_duplicates++;
	}
	return result;
}

static unsigned join_expired_observations;

static void
join_repeat_projection(void)
{
	uint32 state;

	before_writer_projection = NULL;
	UT_ASSERT_EQ(joined_reader.joined_request.assertion_sequence, 2);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff, 1);
	UT_ASSERT(lm_settle());
	/* Park the projection as in round one. The second real joined witness
	 * is restored at the observation immediately after the competing IO. */
	state = request_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state | BM_IO_IN_PROGRESS);
	join_resume_pending = true;
}

static bool
join_capture_second(const ResourceXDecodedFrame *request)
{
	lm_before_pick = NULL;
	UT_ASSERT_EQ(request->common.assertion_sequence, 2);
	memset(&joined_reader, 0, sizeof(joined_reader));
	before_writer_projection = join_repeat_projection;
	return lm_join_reader(request);
}

static int join_mode;

static void
join_release_revoke(void)
{
	uint32 state = request_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_revoke_retain_release_exact(
					 0, cluster_pcm_own_gen_get(0), cluster_pcm_own_reservation_token_get(0)),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state);
	join_release_pending = false;
	join_releases++;
	rl_on_wait = NULL;
	rx_on_wait = NULL;
	fake_cv_prepare_hook = NULL;
}

static ResourceXApplyResult
join_observe(const ResourceXAssertion *assertion, uint64 formation, uint64 session, uint64 r4,
			 ResourceXCallerWitness *caller)
{
	ResourceXApplyResult history;
	if (inject_joined_io_witness) {
		*caller = joined_reader;
		inject_joined_io_witness = false;
	}
	if (join_resume_pending) {
		uint32 state, workers;
		join_resume_pending = false;
		/* A slow arrival can first see the terminal head after its handoff. */
		if (!join_unjoined)
			*caller = joined_reader;
		state = request_header_lock(&request_buf);
		UT_ASSERT_EQ(cluster_pcm_own_write_io_complete(0, &workers), CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&request_buf, state & ~BM_IO_IN_PROGRESS);
		if (join_cut != LOCAL_WRITE && join_cut != NEW_SEGMENT)
			join_apply_successor(join_cut);
		if (join_repeat) {
			if (caller->joined_request.assertion_sequence == 1)
				lm_before_pick = join_capture_second;
			else {
				UT_ASSERT_EQ(caller->joined_request.assertion_sequence, 2);
				UT_ASSERT(fake_pcm_clock_us < join_deadline);
				fake_pcm_clock_us = join_deadline;
				join_expired_observations++;
			}
		}
		if (join_cut == REVOKING) {
			join_release_pending = true;
			fake_cv_prepare_hook = join_release_revoke;
			rx_on_wait = join_release_revoke;
		}
	} else if (join_release_pending) {
		/* The real release must run even when the waiter polls without enrolling. */
		fake_cv_prepare_hook = NULL;
		join_release_revoke();
	}
	if (observing_original_terminal() && ++terminal_observations > 1) {
		printf("# repeated settled observation: seq=" UINT64_FORMAT
			   " observations=%u waits=%u duplicates=%u\n",
			   join_attempt, terminal_observations, terminal_waits, terminal_duplicates);
		UT_ASSERT(false);
		pg_re_throw();
	}
	history = cluster_pcm_lock_resource_x_caller_observe_exact(assertion, formation, session, r4,
															   caller);
	join_last_attempt = caller->joined_request.assertion_sequence;
	join_last_history = history;
	if (history == RESOURCE_X_APPLY_DUPLICATE)
		join_history_drops++;
	return history;
}

static uint64
join_clock(void)
{
	if (++join_iterations > 4096) {
		join_watchdog = true;
		printf("# loop observation exceeded deadline: now=" UINT64_FORMAT " deadline=" UINT64_FORMAT
			   "\n",
			   fake_pcm_clock_us, join_deadline);
		printf("# last observation=%d joined=" UINT64_FORMAT " drops=%d action=%d stage=%s "
			   "local=%d directory=%u holder=%d releases=%u\n",
			   join_last_history, join_last_attempt, join_history_drops, join_last_action,
			   join_last_wait, request_buf.pcm_state,
			   pg_atomic_read_u32(&request_entry()->master_state), request_entry()->x_holder_node,
			   join_releases);
		pg_re_throw();
	}
	return ++fake_pcm_clock_us;
}

/* Any entry into an unrelated path must fail this test. */
static int
join_unexpected(const char *name)
{
	printf("# unexpected fixture boundary: %s\n", name);
	UT_ASSERT(false);
	pg_re_throw();
}

#define LockBufHdr stage_header_lock
#define gcs_block_resource_x_gate_session_snapshot_result ordinary_session
#define gcs_block_resource_x_gate_session_recheck_result ordinary_current
#define gcs_block_pcm_x_resource_x_peer_ready_exact ordinary_peer
#define cluster_sf_peer_capability_record_snapshot(n, c) (join_unexpected("remote HELLO"), false)
#define gcs_block_resource_x_target_peer_matches_exact ordinary_peer_matches
#define gcs_block_resource_x_target_peer_result_exact ordinary_peer_result
#define cluster_semantic_activation_enter ordinary_enter
#define cluster_semantic_activation_leave ordinary_leave
#define gcs_block_pcm_x_monotonic_us join_clock
#define gcs_block_pcm_x_retry_timeout_us ordinary_budget
#define gcs_block_resource_x_observation_pause() ((void)join_clock())
#define gcs_block_resource_x_next_diagnostic_request_sequence() UINT64_C(1)
#define gcs_block_resource_x_requester_wait_note(d, reason)                                        \
	((void)(reason), (void)(join_last_wait = diagnostic_stage))
#define gcs_block_resource_x_first_failure_record(f) ((void)(f))
#define gcs_block_resource_x_target_acquire_internal_trace_impl cell_full_driver
#define cluster_pcm_lock_resource_x_caller_observe_exact join_observe
#define gcs_block_resource_x_aux_creation_reobserve_coherent(...) join_unexpected("direct init")
#define cluster_bufmgr_pcm_own_n_direct_init_candidate_exact(...) join_unexpected("direct init")
#define ClusterBufferAuxiliaryObservationUnowned(...) join_unexpected("pinless auxiliary")
#define gcs_block_resource_x_bootstrap_request_stage_exact(...)                                    \
	join_unexpected("new bootstrap stage")
#define gcs_block_resource_x_native_assert_stage_exact(...) join_unexpected("new assert stage")
#define cluster_pcm_lock_resource_x_bootstrap_round_wait_caller_exact(...)                         \
	join_record_terminal_wait(                                                                     \
		cluster_pcm_lock_resource_x_bootstrap_round_wait_caller_exact(__VA_ARGS__))
#define cluster_content_trace_pair_event(buf, event, value)                                        \
	do {                                                                                           \
		if ((event) == CLPAIR_ROUND_STEP) {                                                        \
			join_last_action = (value);                                                            \
			if (after_io_step)                                                                     \
				after_io_step(value);                                                              \
			if (observing_original_terminal())                                                     \
				terminal_steps++;                                                                  \
		}                                                                                          \
	} while (0)
#define cluster_content_trace_pair_active(...) false
#define cluster_content_trace_pair_request(...) ((void)0)
#define ereport(level, rest) ordinary_report(level)
#include "test_cluster_successor_driver.inc"
#undef ereport
#undef cluster_content_trace_pair_request
#undef cluster_content_trace_pair_active
#undef cluster_content_trace_pair_event
#undef cluster_pcm_lock_resource_x_bootstrap_round_wait_caller_exact
#undef gcs_block_resource_x_native_assert_stage_exact
#undef gcs_block_resource_x_bootstrap_request_stage_exact
#undef ClusterBufferAuxiliaryObservationUnowned
#undef cluster_bufmgr_pcm_own_n_direct_init_candidate_exact
#undef gcs_block_resource_x_aux_creation_reobserve_coherent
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
#undef gcs_block_resource_x_target_peer_matches_exact
#undef cluster_sf_peer_capability_record_snapshot
#undef gcs_block_pcm_x_resource_x_peer_ready_exact
#undef gcs_block_resource_x_gate_session_recheck_result
#undef gcs_block_resource_x_gate_session_snapshot_result
#undef LockBufHdr

#include "test_cluster_g5_join_delivery.h"

/* Drive the production downgrade commit (including generation advancement),
 * not the earlier observer-only cut which varied mode without committing. */
static void
join_apply_successor(CellCut cut)
{
	ClusterPcmOwnSnapshot revoking, shared;
	uint32 state;
	uint64 token;
	LWLock *content = BufferDescriptorGetContentLock(&request_buf);

	if (cut == REMOTE && join_mode == PCM_STATE_X) {
		if (!join_grant_remote())
			pg_re_throw();
		return;
	}
	if (cut != SHARED) {
		cell_successor(cut);
		return;
	}
	lm_x_directory_or_evict(0);
	LWLockAcquire(content, LW_EXCLUSIVE);
	state = request_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, cluster_pcm_own_gen_get(0),
														 PCM_OWN_FLAG_REVOKING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &revoking), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_x_to_s_downgrade(&request_buf, &revoking, &shared),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(shared.generation, revoking.generation + 1);
	LWLockRelease(content);
}

static ResourceXApplyResult
cell_resume_writer(BufferDesc *buf, const BufferTag *tag, uint64 r4, uint64 *deadline,
				   ResourceXAcquisitionRef *ref)
{
	ResourceXApplyResult result
		= cell_full_driver(buf, tag, r4, 0, 0, false, deadline, NULL, NULL, NULL, ref);
	printf("# full driver result=%d reason=%s attempt=" UINT64_FORMAT "\n", result,
		   gcs_resource_x_acquire_diagnostic.valid ? gcs_resource_x_acquire_diagnostic.reason
												   : "none",
		   ref->acquisition_generation);
	return result;
}

static void
join_fresh_request(void)
{
	ResourceXDecodedFrame frame = { 0 };
	(void)request_ticket(&frame);
	UT_ASSERT(frame.common.assertion_sequence > join_attempt);
	UT_ASSERT_EQ(frame.common.target_mode, join_mode);
	UT_ASSERT_EQ(frame.body.acquire_intent.base_generation, cluster_pcm_own_gen_get(0));
	UT_ASSERT_EQ(frame.body.acquire_intent.reservation_token,
				 cluster_pcm_own_reservation_token_get(0));
	UT_ASSERT_EQ(frame.body.acquire_intent.path, RESOURCE_X_ACQUIRE_RESIDENT);
	UT_ASSERT(fake_pcm_clock_us <= join_deadline);
	printf("# admitted fresh request mode=%d attempt=" UINT64_FORMAT " gen=" UINT64_FORMAT
		   " token=" UINT64_FORMAT "\n",
		   join_mode, frame.common.assertion_sequence, frame.body.acquire_intent.base_generation,
		   frame.body.acquire_intent.reservation_token);
	/* The two existing S controls end at admission. Every fresh X has
	 * to finish its ordinary grant, install and locked writer activation. */
	if (join_mode == PCM_STATE_S) {
		fflush(NULL);
		_exit(ut_current_failed ? 1 : 0);
	}
	UT_ASSERT_EQ(frame.common.assertion_sequence, join_attempt + 1);
	UT_ASSERT_EQ(join_fresh_sequence, 0);
	join_fresh_sequence = frame.common.assertion_sequence;
	if (join_cut == REVOKING || join_cut == REVOKED) {
		UT_ASSERT(!join_release_pending);
		if (!join_retire_clean_pi(0))
			pg_re_throw();
	} else if (join_cut == REMOTE && !join_return_remote())
		pg_re_throw();
	if (!lm_deliver_actual())
		pg_re_throw();
	UT_ASSERT_EQ(nm_grant.common.assertion_sequence, join_fresh_sequence);
	UT_ASSERT_EQ(nm_grant.body.acquire_decision.source_kind,
				 join_cut == SHARED ? RESOURCE_X_ACQUIRE_SOURCE_LOCAL_CURRENT
									: RESOURCE_X_ACQUIRE_SOURCE_DISK);
	UT_ASSERT(fake_pcm_clock_us <= join_deadline);
}

static void
join_page_used(CellCut cut, bool exclusive)
{
	uint8 incarnation[16];
	UT_ASSERT(LWLockHeldByMe(BufferDescriptorGetContentLock(&request_buf)));
	UT_ASSERT((request_buf.pcm_state == PCM_STATE_X && request_buf.buffer_type == BUF_TYPE_XCUR)
			  || (!exclusive && request_buf.pcm_state == PCM_STATE_S
				  && request_buf.buffer_type == BUF_TYPE_SCUR));
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0),
				 prepared_episode.base_generation
					 + (cut == SHARED && join_fresh_sequence == 0 ? 2 : 1));
	UT_ASSERT(cluster_pcm_own_reservation_token_get(0) >= prepared_episode.reservation_token);
	if (join_fresh_sequence != 0) {
		ClusterPcmXWriterLedgerEntry *writer = cluster_bufmgr_pcm_x_writer_find(&request_buf);
		UT_ASSERT(writer != NULL);
		if (writer == NULL)
			return;
		UT_ASSERT_EQ(writer->phase, PCM_X_WRITER_LEDGER_ACTIVE);
		UT_ASSERT_EQ(writer->authority.ref.acquisition_generation, join_fresh_sequence);
		UT_ASSERT(cluster_pcm_lock_resource_x_bootstrap_round_cover_matches_exact(
			&writer->authority.ref, 31, 77, cluster_pcm_own_gen_get(0)));
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), prepared_episode.reservation_token);
		UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
		UT_ASSERT_EQ(disk_reads, cut == SHARED ? 0 : 1);
	}
	if (cut == NEW_SEGMENT) {
		UT_ASSERT(cluster_bufmgr_acquire_space_incarnation(&request_buf.tag, disk_shared.data,
														   incarnation));
		UT_ASSERT(memcmp(incarnation, cells_segment.identity.incarnation, sizeof(incarnation))
				  == 0);
		UT_ASSERT_EQ(incarnation[0], 0x62);
		ClusterSpaceReservation observed;
		uint64 token;
		UT_ASSERT(cluster_space_reservation_page_decode(
			disk_shared.data, BLCKSZ, SPACE_FORKNUM, request_buf.tag.blockNum,
			&join_old_segment.identity.key, &observed, &token));
		UT_ASSERT(!cluster_space_identity_equal(&observed.identity, &join_old_segment.identity));
		UT_ASSERT(cluster_space_identity_equal(&observed.identity, &cells_segment.identity));
		if (exclusive) {
			ClusterSpaceReservationChange change = { .action = CLUSTER_SPACE_RESERVATION_ADVANCE,
													 .first_block = observed.next_block,
													 .granted = 1,
													 .before_token = token,
													 .result_token = token + 1,
													 .before = join_old_segment,
													 .result = join_old_segment };
			uint32 checksum = cluster_gcs_block_compute_checksum(disk_shared.data);
			change.result.next_block++;
			UT_ASSERT_EQ(cluster_space_reservation_apply(&change, &observed.identity.key,
														 disk_shared.data, BLCKSZ),
						 CLUSTER_SPACE_IDENTITY_MISMATCH);
			UT_ASSERT_EQ(cluster_gcs_block_compute_checksum(disk_shared.data), checksum);
			change.before = change.result = observed;
			change.result.next_block++;
			UT_ASSERT_EQ(cluster_space_reservation_apply(&change, &observed.identity.key,
														 disk_shared.data, BLCKSZ),
						 CLUSTER_SPACE_IDENTITY_APPLY);
		}
	}
	if (cut == LOCAL_WRITE)
		UT_ASSERT(disk_shared.data[256] != disk_bytes.data[256]);
	printf("# current locked page mode=%d gen=" UINT64_FORMAT " token=" UINT64_FORMAT
		   " time=" UINT64_FORMAT "\n",
		   request_buf.pcm_state, cluster_pcm_own_gen_get(0),
		   cluster_pcm_own_reservation_token_get(0), fake_pcm_clock_us);
}

static void
join_endpoint(CellCut cut, bool exclusive)
{
	ClusterPcmXWriterLedgerEntry *writer;
	uint32 state;
	uint64 deadline;

	if (!cell_settled(cut))
		return;
	join_old_segment = cells_segment;
	join_cut = cut;
	join_attempt = joined_reader.joined_request.assertion_sequence;
	join_deadline = cells_joined_at + 1000;
	deadline = join_deadline;
	join_mode = exclusive ? PCM_STATE_X : PCM_STATE_S;
	join_fresh_sequence = 0;
	ordinary_peer_samples = ordinary_current_calls = 0;
	disk_reads = complete_commits = complete_io_calls = complete_broadcasts = 0;
	ordinary_sends = 0;
	ordinary_active = NULL;
	ordinary_delivery_transport = join_fresh_request;
	/* All old outbound frames have had their real callbacks. Model their
	 * transport dequeues, without modifying the master or native reservation. */
	memset(&request_shared.rings[1], 0, sizeof(request_shared.rings[1]));
	if (join_fresh_entrant || !exclusive || cut == LOCAL_WRITE || cut == NEW_SEGMENT)
		join_apply_successor(cut);
	if (ut_current_failed)
		return;
	if (exclusive) {
		bool refused = false;

		if (!join_fresh_entrant) {
			state = request_header_lock(&request_buf);
			UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
			UnlockBufHdr(&request_buf, state | BM_IO_IN_PROGRESS);
			resume_joined_writer = join_resume_pending = true;
			join_iterations = 0;
		}
		writer = cluster_bufmgr_pcm_x_writer_prepare_target(
			&request_buf, &request_buf.tag, PCM_LOCK_MODE_X, 77, &deadline, NULL,
			join_repeat ? &refused : NULL, NULL, NULL, NULL);
		if (join_repeat) {
			UT_ASSERT_EQ(join_expired_observations, 1);
			UT_ASSERT_EQ(join_history_drops, 2);
			UT_ASSERT_EQ(deadline, join_deadline);
			UT_ASSERT(writer == NULL && refused);
			UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
			UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, 2);
			UT_ASSERT(!join_watchdog);
			return;
		}
		UT_ASSERT(!join_resume_pending);
		UT_ASSERT(writer != NULL);
		if (!writer)
			return;
		if (cut == SHARED || cut == REVOKING || cut == REVOKED || cut == REMOTE) {
			UT_ASSERT_EQ(join_fresh_sequence, join_attempt + 1);
			UT_ASSERT_EQ(ordinary_sends, 1);
			if (cut == REVOKING)
				UT_ASSERT_EQ(join_releases, 1);
		}
		UT_ASSERT_EQ(writer->granted.generation, cluster_pcm_own_gen_get(0));
		UT_ASSERT_EQ(writer->granted.reservation_token, cluster_pcm_own_reservation_token_get(0));
		LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
		join_page_used(cut, true);
		cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
		LWLockRelease(writer->content_lock);
		cluster_bufmgr_pcm_x_writer_release(writer);
		if (join_fresh_sequence != 0) {
			UT_ASSERT(lm_settle());
			UT_ASSERT_EQ(request_entry()->x_holder_node, cluster_node_id);
			UT_ASSERT_EQ(lm_master.state->holder_grants[cluster_node_id].grant_generation,
						 nm_grant.common.authority_generation);
			printf("# fresh X used and settled: request=" UINT64_FORMAT " authority=" UINT64_FORMAT
				   " holder=%d disk_reads=%u\n",
				   join_fresh_sequence, nm_grant.common.authority_generation,
				   request_entry()->x_holder_node, disk_reads);
		}
	} else {
		rl_waits = rl_share_locks = 0;
		rl_barrier = rl_cancel_wait = false;
		rl_on_share = rl_after_deliver = NULL;
		rl_on_wait = cut == REVOKING ? join_release_revoke : NULL;
		if (!cluster_bufmgr_pcm_lock_shared(&request_buf, NULL)) {
			UT_ASSERT(false);
			return;
		}
		join_page_used(cut, false);
		rl_release();
	}
	if (join_bound_checks) {
		UT_ASSERT_EQ(terminal_observations, 1);
		UT_ASSERT(terminal_steps <= 1);
		UT_ASSERT_EQ(terminal_waits, 0);
		UT_ASSERT_EQ(terminal_duplicates, 0);
		UT_ASSERT_EQ(join_fresh_sequence, join_attempt + 1);
		printf("# settled seq=" UINT64_FORMAT
			   " observations=%u steps=%u waits=%u immediate_duplicates=%u fresh=" UINT64_FORMAT
			   "\n",
			   join_attempt, terminal_observations, terminal_steps, terminal_waits,
			   terminal_duplicates, join_fresh_sequence);
	}
	UT_ASSERT_EQ(deadline, join_deadline);
	UT_ASSERT(fake_pcm_clock_us <= deadline);
}

static void
join_case(CellCut cut, bool exclusive)
{
	int status;
	pid_t pid;
	fflush(NULL);
	pid = fork();
	UT_ASSERT(pid >= 0);
	if (pid == 0) {
		alarm(15);
		PG_TRY();
		{
			join_endpoint(cut, exclusive);
		}
		PG_CATCH();
		{
			printf("# %s: entered=%d clock=" UINT64_FORMAT " original_deadline=" UINT64_FORMAT "\n",
				   join_watchdog ? "host watchdog stopped waiter" : "waiter ERROR",
				   !join_resume_pending, fake_pcm_clock_us, join_deadline);
			UT_ASSERT(false);
		}
		PG_END_TRY();
		fflush(NULL);
		_exit(ut_current_failed ? 1 : 0);
	}
	if (pid > 0) {
		UT_ASSERT_EQ(waitpid(pid, &status, 0), pid);
		if (WIFSIGNALED(status))
			printf("# waiter signal=%d\n", WTERMSIG(status));
		UT_ASSERT(WIFEXITED(status) && WEXITSTATUS(status) == 0);
	}
}

#define JOIN_CELL(name, cut)                                                                       \
	UT_TEST(join_##name##_s)                                                                       \
	{                                                                                              \
		join_case(cut, false);                                                                     \
	}                                                                                              \
	UT_TEST(join_##name##_x)                                                                       \
	{                                                                                              \
		join_case(cut, true);                                                                      \
	}
JOIN_CELL(write, LOCAL_WRITE)
JOIN_CELL(shared, SHARED)
JOIN_CELL(revoking, REVOKING)
JOIN_CELL(remote, REMOTE)
JOIN_CELL(segment, NEW_SEGMENT)

UT_TEST(join_same_round)
{
	ResourceXCallerWitness before;
	if (!cell_settled(LOCAL_WRITE))
		return;
	before = joined_reader;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_caller_observe_exact(
					 &before.joined_request.logical_assertion, 17, 31, 77, &joined_reader),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&before, &joined_reader, sizeof(before)) == 0);
}

static void
join_fresh_x(CellCut cut)
{
	join_fresh_entrant = true;
	join_case(cut, true);
	join_fresh_entrant = false;
}
UT_TEST(fresh_shared_x)
{
	join_fresh_x(SHARED);
}
UT_TEST(fresh_revoked_x)
{
	join_fresh_x(REVOKED);
}
UT_TEST(fresh_remote_x)
{
	join_fresh_x(REMOTE);
}


UT_TEST(join_twice_superseded_x_keeps_original_deadline)
{
	join_repeat = true;
	join_case(SHARED, true);
	join_repeat = false;
}

/* An unjoined ordinary X observer has no right to consume the old X.
 * The production handoff and revoke establish the native PI and old receipt. */
typedef enum RetainedObservationFault {
	RETAINED_VALID,
	RETAINED_GENERATION_REGRESSED,
	RETAINED_WRONG_PAGE_TYPE
} RetainedObservationFault;

static void
retained_settlement_step(RetainedObservationFault fault)
{
	ResourceXDecodedFrame dispatch;
	ResourceXAcquisitionRef terminal;
	ResourceXCallerWitness caller = { 0 };
	ClusterPcmOwnSnapshot own;
	ClusterPcmResourceXBootstrapRound before;
	ResourceXBootstrapRoundAction action;

	if (!cell_settled(REVOKED))
		return;
	cell_successor(REVOKED);
	before = request_entry()->resource_x_bootstrap_round;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &own), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(own.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(own.pcm_state, PCM_STATE_N);
	UT_ASSERT(own.generation > before.cached_ownership_generation);
	if (fault == RETAINED_GENERATION_REGRESSED)
		own.generation = before.cached_ownership_generation - 1;
	if (fault == RETAINED_WRONG_PAGE_TYPE)
		own.buffer_type = BUF_TYPE_XCUR;
	action = cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
		&before.request.logical_assertion, before.current_master_node, before.resource_formation,
		before.master_session_incarnation, before.r4_record_generation,
		before.requester_sender_connection_generation, before.master_ingress_connection_generation,
		fake_pcm_clock_us + 1000, 10000, fake_pcm_clock_us, 10, 0, 0, true, true, false, 0, &caller,
		&own, &dispatch, &terminal);
	UT_ASSERT_EQ(action, fault == RETAINED_VALID ? RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE
												 : RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT_EQ(caller.reobserve_attempt,
				 fault == RETAINED_VALID ? before.request.assertion_sequence : 0);
	UT_ASSERT_EQ(caller.joined_request.assertion_sequence, 0);
	UT_ASSERT_EQ(terminal.acquisition_generation, 0);
	UT_ASSERT(memcmp(&before, &request_entry()->resource_x_bootstrap_round, sizeof(before)) == 0);
}
UT_TEST(retained_settlement_reobserves_pi)
{
	retained_settlement_step(RETAINED_VALID);
}
UT_TEST(retained_settlement_refuses_regressed_pi)
{
	retained_settlement_step(RETAINED_GENERATION_REGRESSED);
}
UT_TEST(retained_settlement_refuses_wrong_page_type)
{
	retained_settlement_step(RETAINED_WRONG_PAGE_TYPE);
}
UT_TEST(unjoined_settled_x_uses_fresh_grant)
{
	join_unjoined = true;
	join_case(REVOKED, true);
	join_unjoined = false;
}

UT_TEST(settled_writer_has_bounded_terminal_rechecks)
{
	join_bound_checks = true;
	join_case(REVOKED, true);
	join_unjoined = true;
	join_case(REVOKED, true);
	join_unjoined = false;
	join_bound_checks = false;
}

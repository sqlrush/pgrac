/*-------------------------------------------------------------------------
 *
 * test_cluster_writer_join.c
 *	  Test resumption of a waiting writer.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_writer_join.c
 *
 * NOTES
 *	  Resume a parked ordinary writer at its next directory observation.
 *
 *-------------------------------------------------------------------------
 */
#define G6_JOIN_DRIVER
#include "test_cluster_native_local_master.c"
#include "cluster/cluster_content_trace.h"
#include "test_cluster_successor_observe.inc"

static bool resume_pending, corrupt_binding, deadline_exceeded;
static uint64 original_attempt, original_deadline;
static ResourceXApplyResult driver_result;
static bool typed_reentry;
static ResourceXApplyResult adapter_result = RESOURCE_X_APPLY_REOBSERVE;
static void downgrade_settled_writer(void);

/* Capture the caller's time bound when its actual witness is recorded,
 * before the original master has even chosen the source. */
static bool
capture_join(const ResourceXDecodedFrame *request)
{
	original_deadline = fake_pcm_clock_us + 1000;
	return lm_join_reader(request);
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
		} else
			downgrade_settled_writer();
	}
}

static ResourceXApplyResult
g6_observe(const ResourceXAssertion *assertion, uint64 formation, uint64 session, uint64 r4,
		   ResourceXCallerWitness *caller)
{
	resume_at_observation(caller);
	return cluster_pcm_lock_resource_x_caller_observe_exact(assertion, formation, session, r4,
															caller);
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

#define LockBufHdr stage_header_lock
#define gcs_block_resource_x_gate_session_snapshot_result ordinary_session
#define gcs_block_resource_x_gate_session_recheck_result ordinary_current
#define gcs_block_pcm_x_resource_x_peer_ready_exact ordinary_peer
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
	lm_before_pick = capture_join;
	ready = lm_writer(0, false);
	lm_before_pick = NULL;
	UT_ASSERT(ready);
	if (!ready)
		return;
	original_attempt = joined_reader.joined_request.assertion_sequence;
	UT_ASSERT_EQ(original_attempt,
				 request_entry()->resource_x_bootstrap_round.request.assertion_sequence);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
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

int
main(void)
{
	UT_PLAN(6);
	UT_RUN(cleanout_discards_settled_join_only_before_publication);
	UT_RUN(writer_preserves_unclassified_recovery_blocked_after_settlement);
	UT_RUN(writer_consumes_settled_join_result_before_reporting);
	UT_RUN(fresh_writer_uses_new_x_after_downgrade);
	UT_RUN(joined_writer_uses_new_x_after_downgrade);
	UT_RUN(joined_writer_rejects_replaced_binding);
	UT_DONE();
	return ut_failed_count != 0;
}

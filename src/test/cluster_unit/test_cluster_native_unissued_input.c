/*-------------------------------------------------------------------------
 *
 * test_cluster_native_unissued_input.c
 *	  Test handling of unissued native input.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_native_unissued_input.c
 *
 * NOTES
 *	  Exercise exact unissued reservation cleanup after a previous failed
 *	  read.
 *
 *-------------------------------------------------------------------------
 */
#include "test_cluster_native_resident_lock_fixture.inc"

/* Both inputs own an idle descriptor. Reaching a physical wait or dropping
 * a retained PI here would invalidate the test setup. */
#define LockBufHdr stage_header_lock
#define WaitIO(buf)                                                                                \
	do {                                                                                           \
		UT_ASSERT(false);                                                                          \
		pg_re_throw();                                                                             \
	} while (0)
#define StartBufferIO unissued_start_io
static void unissued_end_io(BufferDesc *, bool, uint32) pg_attribute_unused();
#define TerminateBufferIO unissued_end_io
#define cluster_lever_h_note_pi_implicit_discard() UT_ASSERT(false)
#define ereport(level, rest) ordinary_report(level)
#include "test_cluster_native_hot_block_io.inc"
#undef ereport
#undef cluster_lever_h_note_pi_implicit_discard
#undef TerminateBufferIO
#undef StartBufferIO
#undef WaitIO
#undef LockBufHdr

/* Abort a real input operation, then have the next input owner on that
 * still-invalid descriptor fail admission before it can issue a request. */
UT_TEST(test_failed_input_retry_returns_only_its_own_unissued_reservation)
{
	ClusterBufmgrFirstFill read;
	PGIOAlignedBlock before;
	uint32 error_state;
	ResourceXGateSnapshot gate;

	ordinary_start(&read, 0);
	memcpy(before.data, disk_shared.data, BLCKSZ);
	/* Replay the last two reservations on a single descriptor.  The
	 * controlled closed gate supplies a pre-send refusal (result 6). */
	UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, request_base.generation, request_token,
														 PCM_OWN_FLAG_GRANT_PENDING),
				 CLUSTER_PCM_OWN_OK);
	pg_atomic_write_u64(&request_own.generation, 2);
	pg_atomic_write_u64(&request_own.reservation_token, 2);
	ordinary_reserve_driver = cluster_bufmgr_pcm_begin_grant_reservation_wait;
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!ordinary_run(&read));
	UT_ASSERT(!read.pending && read.unissued_quiet);
	UT_ASSERT(!ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	error_state = pg_atomic_read_u32(&request_buf.state);
	UT_ASSERT_EQ(error_state & CLUSTER_PCM_OWN_SEMANTIC_BUF_STATE_MASK, BM_TAG_VALID | BM_IO_ERROR);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);

	UT_ASSERT_EQ(read.token, 3);
	UT_ASSERT_EQ(read.base.generation, 2);
	UT_ASSERT(read.request.failure.predicate
			  && strcmp(read.request.failure.predicate, "gate_session") == 0);
	UT_ASSERT(unissued_start_io(&request_buf, true));
	UT_ASSERT(ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	memset(&read, 0, sizeof(read));
	read.buf = &request_buf;
	ordinary_active = &read.request;
	UT_ASSERT(!ordinary_run(&read));
	ordinary_reserve_driver = NULL;
	UT_ASSERT_EQ(read.base.generation, 2);
	UT_ASSERT(read.request.failure.predicate
			  && strcmp(read.request.failure.predicate, "gate_session") == 0);
	UT_ASSERT_EQ(read.token, 4);
	UT_ASSERT_EQ(read.base.semantic_buf_state, BM_TAG_VALID | BM_IO_IN_PROGRESS | BM_IO_ERROR);
	UT_ASSERT(!read.pending && read.unissued_quiet);
	UT_ASSERT_EQ(ordinary_panics, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(read.request.observation.request.assertion_sequence, 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), 4);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), read.base.generation);
	UT_ASSERT(!ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state), error_state);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(memcmp(before.data, disk_shared.data, BLCKSZ), 0);
	complete_idle();
}

/* A newly appearing error bit or a vanished input owner is different from
 * the historical error recorded by StartBufferIO and reservation begin. */
UT_TEST(test_failed_input_cleanup_requires_the_original_state_and_io_owner)
{
	for (unsigned lost_owner = 0; lost_owner < 2; lost_owner++) {
		ClusterBufmgrFirstFill read;
		volatile bool caught = false;

		ordinary_start(&read, 0);
		read.owner = CurrentResourceOwner;
		read.backend_id = MyBackendId;
		read.backend_generation = MyProc->cluster_grd_generation;
		read.base = request_base;
		read.token = request_token;
		read.pending = true;
		pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_ERROR);
		if (lost_owner) {
			read.base.semantic_buf_state |= BM_IO_ERROR;
			ResourceOwnerForgetBufferIO(CurrentResourceOwner, 1);
		}
		PG_TRY();
		{
			cluster_bufmgr_first_fill_cleanup(&request_buf, &read);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught && read.pending && !read.unissued_quiet);
		UT_ASSERT_EQ(ordinary_panics, 1);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), request_token);
		UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
						 & CLUSTER_PCM_OWN_SEMANTIC_BUF_STATE_MASK,
					 BM_TAG_VALID | BM_IO_IN_PROGRESS | BM_IO_ERROR);
		UT_ASSERT_EQ(ResourceOwnerHasBufferIO(CurrentResourceOwner, 1), !lost_owner);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(disk_reads, 0);
		complete_idle();
	}
}

int
main(void)
{
	setvbuf(stdout, NULL, _IONBF, 0);
	UT_PLAN(2);
	UT_RUN(test_failed_input_retry_returns_only_its_own_unissued_reservation);
	UT_RUN(test_failed_input_cleanup_requires_the_original_state_and_io_owner);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

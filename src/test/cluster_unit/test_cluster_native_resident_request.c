/*-------------------------------------------------------------------------
 *
 * test_cluster_native_resident_request.c
 *	  Test native requests against resident buffers.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_native_resident_request.c
 *
 * NOTES
 *	  Resident N/CURRENT and N/PI read request responsibility. Actual
 *	  native, PCM, wire and LMS bodies; authenticated peers and interrupts
 *	  are leaves.
 *
 *-------------------------------------------------------------------------
 */
#define PCM_FORKED_WAIT_TEST
#define NATIVE_RESIDENT_REQUEST_COMPOSITION
#include "test_cluster_native_first_fill_fixture.inc"
#undef NATIVE_RESIDENT_REQUEST_COMPOSITION

static unsigned resident_aborts;
static bool resident_after_abort_error;
#ifndef RESIDENT_REQUEST_PARENT_RED
static ClusterPcmOwnResult
resident_abort(int32 id, uint64 generation, uint64 token, uint32 flags)
{
	ClusterPcmOwnResult result
		= cluster_pcm_own_reservation_abort_exact(id, generation, token, flags);
	if (result == CLUSTER_PCM_OWN_OK)
		resident_aborts++;
	return result;
}
static void
resident_unlock(BufferDesc *buf, uint32 state)
{
	UnlockBufHdr(buf, state);
	if (resident_after_abort_error && resident_aborts != 0)
		pg_re_throw();
}
#define LockBufHdr stage_header_lock
#define UnlockBufHdr resident_unlock
#define GetPrivateRefCount(buffer) request_private_pin(buffer)
#define cluster_pcm_own_reservation_abort_exact resident_abort
#define cluster_pcm_lock_resource_x_requester_acquire_wait_seal_exact wait_seal
#define cluster_pcm_lock_resource_x_requester_acquire_wait_quiet_exact wait_publish
#include "test_cluster_native_resident_wait_cancel.inc"
#undef cluster_pcm_lock_resource_x_requester_acquire_wait_quiet_exact
#undef cluster_pcm_lock_resource_x_requester_acquire_wait_seal_exact
#undef cluster_pcm_own_reservation_abort_exact
#undef GetPrivateRefCount
#undef UnlockBufHdr
#undef LockBufHdr
#else
/* Run the same native inputs against the parent's real first-fill-only
 * entries. Their semantic refusals, not a missing symbol, are the RED. */
#define cluster_gcs_block_resident_read_begin cluster_gcs_block_first_fill_begin
#define cluster_bufmgr_pcm_own_acquire_cancel_resident_wait_exact                                  \
	cluster_bufmgr_pcm_own_acquire_cancel_wait_exact
#endif

/* UT_ASSERT is deliberately nonfatal. Stop a case after a missing parent
 * entry instead of dereferencing material that was never produced. */
#define RESIDENT_REQUIRE_EQ(call, expected)                                                        \
	do {                                                                                           \
		ResourceXApplyResult got = (call);                                                         \
		UT_ASSERT_EQ(got, (expected));                                                             \
		if (got != (expected)) {                                                                   \
			complete_idle();                                                                       \
			return;                                                                                \
		}                                                                                          \
	} while (0)

static void
resident_environment(ClusterBufmgrFirstFill *scratch)
{
	ordinary_start(scratch, 2);
	ResourceOwnerForgetBufferIO(CurrentResourceOwner, 1);
	resident_aborts = 0;
	resident_after_abort_error = false;
}
static void
resident_start(ClusterGcsFirstFill *request, unsigned profile)
{
	ClusterBufmgrFirstFill scratch;
	resident_environment(&scratch);
	request_start(profile, false);
	/* Only this fresh fixture's unused preparation is reset; no product
 * request has been issued. The actual native reservation stays intact. */
	reset_fake_pcm_runtime(4);
	cluster_node_id = 1;
	ut_master_session = 101;
	master_durable_admission = true;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(17),
				 RESOURCE_X_APPLY_APPLIED);
	fake_gcs_master_node = 0;
	cluster_enabled = cluster_shared_config = true;
	cluster_page_wal_shmem_init();
	memset(request, 0, sizeof(*request));
	ordinary_active = request;
	MyBackendType = B_BACKEND;
}
static bool
resident_seed(EvidenceFixture *f, int source, unsigned profile)
{
	ClusterBufmgrFirstFill scratch;
	resident_environment(&scratch);
	if (!input_begin(f, source, profile))
		return false;
	prepared_episode = f->request.body.acquire_intent;
	input_grant = f->decision;
	return true;
}
static ResourceXApplyResult
resident_cancel(void)
{
	return cluster_bufmgr_pcm_own_acquire_cancel_resident_wait_exact(
		&request_buf, &request_base, &prepared_episode, &input_observation);
}
static bool
resident_catches(void)
{
	volatile bool caught = false;
	PG_TRY();
	{
		(void)resident_cancel();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	return caught;
}
static void
resident_unchanged_bytes(void)
{
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_ERROR | BM_IO_IN_PROGRESS),
				 BM_VALID);
	UT_ASSERT_EQ(request_buf.buffer_type, request_base.buffer_type);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(wait_calls, 0);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	for (int n = 0; n < BLCKSZ; n++)
		UT_ASSERT_EQ((unsigned char)disk_shared.data[n], 0xA7);
}
static void
resident_quiet(void)
{
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose, WAIT_QUIET);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(resident_aborts, 1);
	resident_unchanged_bytes();
}
static void
resident_refused(void)
{
	ClusterPcmOwnEntry own = request_own;
	ClusterPcmResourceXBootstrapRound round = request_entry()->resource_x_bootstrap_round;
	uint32 state = pg_atomic_read_u32(&request_buf.state);
	ResourceXApplyResult result = resident_cancel();
	UT_ASSERT(result != RESOURCE_X_APPLY_APPLIED && result != RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT(memcmp(&own, &request_own, sizeof(own)) == 0);
	UT_ASSERT(memcmp(&round, &request_entry()->resource_x_bootstrap_round, sizeof(round)) == 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state), state);
	UT_ASSERT_EQ(resident_aborts, 0);
	UT_ASSERT_EQ(wait_calls, 0);
}

static ClusterPcmLocalPiSnapshotV1 resident_capacity_pi;
static void
resident_capacity_start(ClusterBufmgrFirstFill *read, unsigned profile)
{
	ClusterPageWalBindingV1 wal = local_pi_setup(make_tag(850));
	resident_start(&read->request, profile);
	read->buf = &request_buf;
	read->base = request_base;
	read->token = request_token;
	read->owner = CurrentResourceOwner;
	read->pending = read->resident = true;
	read->backend_id = MyBackendId;
	read->backend_generation = MyProc->cluster_grd_generation;
	cluster_enabled = cluster_shared_config = true;
	cluster_page_wal_shmem_init();
	wal.identity.locator = BufTagGetRelFileLocator(&request_base.tag);
	wal.identity.forknum = request_base.tag.forkNum;
	wal.identity.blockno = request_base.tag.blockNum;
	wal.source.claim.identity.origin_node_id = cluster_node_id;
	wal.source.claim.identity.origin_thread_id = cluster_node_id + 1;
	wal.source.claim.identity.origin_owner_incarnation = cluster_qvotec_get_self_incarnation();
	local_pi_writer = wal.source;
	local_pi_writer_ready = true;
	UT_ASSERT(cluster_pcm_local_pi_record_first_v1(request_base.tag, &wal, &wal));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &resident_capacity_pi));
}

static inline void
resident_capacity_valid_page(ClusterBufmgrFirstFill *read, unsigned profile)
{
	resident_capacity_start(read, profile);
	memset(disk_shared.data, 0, BLCKSZ);
	((PageHeader)disk_shared.data)->pd_lower = SizeOfPageHeaderData;
	((PageHeader)disk_shared.data)->pd_upper = BLCKSZ;
	((PageHeader)disk_shared.data)->pd_special = BLCKSZ;
	((PageHeader)disk_shared.data)->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	PageXLogRecPtrSet(((PageHeader)disk_shared.data)->pd_lsn, resident_capacity_pi.last.record_end);
	UT_ASSERT(PageSetLSNOrigin(disk_shared.data, cluster_node_id));
	((PageHeader)disk_shared.data)->pd_block_scn = resident_capacity_pi.last.version.mutation_token;
}

UT_TEST(test_resident_current_and_PI_issue_once_and_passively_join)
{
	for (unsigned profile = 1; profile <= 2; profile++) {
		ClusterGcsFirstFill request;
		ClusterPcmOwnEntry own;
		ClusterPcmOwnSnapshot pending;
		uint32 header;
		resident_start(&request, profile);
		own = request_own;
		RESIDENT_REQUIRE_EQ(cluster_gcs_block_resident_read_begin(&request_buf, &request_base,
																  request_token, &request),
							RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(request.episode.path, RESOURCE_X_ACQUIRE_RESIDENT);
		header = stage_header_lock(&request_buf);
		cluster_pcm_own_snapshot_locked(&request_buf, &pending);
		UnlockBufHdr(&request_buf, header);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_pi_wait_exact(
						 request_buf.buf_id, &pending, false, disk_shared.data),
					 pending.buffer_type == BUF_TYPE_PI);
		/* Original N/PI has no retained WAL endpoints in this fixture. */
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_pi_wait_exact(
						 request_buf.buf_id, &pending, true, disk_shared.data),
					 pending.buffer_type == BUF_TYPE_PI);
		pending.generation++;
		UT_ASSERT(!cluster_pcm_lock_resource_x_resident_pi_wait_exact(request_buf.buf_id, &pending,
																	  false, disk_shared.data));
		UT_ASSERT_EQ(cluster_gcs_block_first_fill_wait(&request), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT(memcmp(&own, &request_own, sizeof(own)) == 0);
		resident_unchanged_bytes();
		cluster_gcs_block_first_fill_end(&request);
		complete_idle();
	}
}
UT_TEST(test_resident_empty_wait_slices_keep_one_request)
{
	ClusterGcsFirstFill request;
	resident_start(&request, 2);
	RESIDENT_REQUIRE_EQ(
		cluster_gcs_block_resident_read_begin(&request_buf, &request_base, request_token, &request),
		RESOURCE_X_APPLY_APPLIED);
	fake_cv_prepare_hook = NULL;
	for (int n = 0; n < 4; n++)
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_wait_exact(&request.observation,
																			  &request.episode),
					 RESOURCE_X_APPLY_NOT_FOUND);
	UT_ASSERT_EQ(ordinary_sends, 1);
	resident_unchanged_bytes();
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
#include "test_cluster_pcm_wait_foreign_pin.h"

static sigjmp_buf resident_wait_exit;
static bool resident_table_full;
static bool resident_wait_fatal;

static void
resident_exit_callbacks(void)
{
	while (disk_exit_count > 0) {
		int slot = --disk_exit_count;
		disk_exit_callbacks[slot](1, disk_exit_arguments[slot]);
	}
	siglongjmp(resident_wait_exit, 1);
}

static void
resident_exit_full(void)
{
	resident_table_full = true;
	resident_exit_callbacks();
}

static void
resident_unused_exit_slot(int code, Datum arg)
{}


static void
exit_during_resident_wait_enrollment(void)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(fake_cv_prepared);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_entry()->wait_refcount), 1);
	if (!resident_wait_fatal)
		ereport_domain(ERROR, TEXTDOMAIN,
					   (errcode(ERRCODE_QUERY_CANCELED), errmsg("fixture canceled resident wait")));
	resident_exit_callbacks();
}

static void
exercise_resident_wait_exit(bool fatal)
{
	ClusterGcsFirstFill request;
	sigjmp_buf *saved_stack = PG_exception_stack;
	ErrorContextCallback *saved_context = error_context_stack;
	uint32 pins;

	resident_start(&request, 2);
	RESIDENT_REQUIRE_EQ(
		cluster_gcs_block_resident_read_begin(&request_buf, &request_base, request_token, &request),
		RESOURCE_X_APPLY_APPLIED);
	IsUnderPostmaster = true;
	cluster_pcm_lock_register_backend_exit_hook();
	UT_ASSERT_EQ(disk_exit_count, 1);
	while (disk_exit_count < lengthof(disk_exit_callbacks))
		before_shmem_exit(resident_unused_exit_slot, 0);
	foreign_pin_acquire(&request_base.tag);
	pins = pg_atomic_read_u32(&request_entry()->pin_count);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_entry()->wait_refcount), 0);
	fake_cv_prepare_hook = exit_during_resident_wait_enrollment;
	resident_wait_fatal = fatal;
	resident_table_full = false;
	disk_exit_full = resident_exit_full;
	fake_error_use_pg_exception_stack = true;
	if (sigsetjmp(resident_wait_exit, 0) == 0) {
		PG_TRY();
		{
			(void)cluster_pcm_lock_resource_x_requester_acquire_wait_exact(&request.observation,
																		   &request.episode);
			UT_ASSERT(false);
		}
		PG_CATCH();
		{
			UT_ASSERT(!fatal);
			UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_QUERY_CANCELED);
		}
		PG_END_TRY();
	} else
		UT_ASSERT(fatal);
	fake_error_use_pg_exception_stack = false;
	UT_ASSERT(!resident_table_full);
	PG_exception_stack = saved_stack;
	error_context_stack = saved_context;
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_entry()->pin_count), pins);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_entry()->wait_refcount), 0);
	UT_ASSERT_EQ(disk_exit_count, fatal ? 0 : lengthof(disk_exit_callbacks));
	disk_exit_count = 1;
	foreign_pin_release();
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}

UT_TEST(test_resident_wait_error_releases_only_its_enrollment)
{
	exercise_resident_wait_exit(false);
}
UT_TEST(test_resident_wait_exit_releases_only_its_enrollment)
{
	exercise_resident_wait_exit(true);
}

UT_TEST(test_resident_completion_during_wait_enrollment_is_not_lost)
{
	ClusterGcsFirstFill request;
	resident_start(&request, 1);
	RESIDENT_REQUIRE_EQ(
		cluster_gcs_block_resident_read_begin(&request_buf, &request_base, request_token, &request),
		RESOURCE_X_APPLY_APPLIED);
	/* The real CV preparation invokes the controlled peer delivery leaf. */
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_wait_exact(&request.observation,
																		  &request.episode),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ordinary_sends, 1);
	resident_unchanged_bytes();
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
UT_TEST(test_resident_cancel_before_or_after_join_preserves_current_and_PI)
{
	for (unsigned profile = 1; profile <= 2; profile++)
		for (int joined = 0; joined < 2; joined++) {
			EvidenceFixture f;
			UT_ASSERT(resident_seed(&f, 2, profile));
			if (joined)
				input_complete(&f, 2);
			UT_ASSERT_EQ(resident_cancel(), RESOURCE_X_APPLY_APPLIED);
			resident_quiet();
			complete_idle();
		}
}
UT_TEST(test_resident_cancel_replay_does_not_abort_twice)
{
	EvidenceFixture f;
	UT_ASSERT(resident_seed(&f, 2, 2));
	UT_ASSERT_EQ(resident_cancel(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(resident_cancel(), RESOURCE_X_APPLY_DUPLICATE);
	resident_quiet();
	complete_idle();
}
UT_TEST(test_resident_ERROR_after_seal_resumes_original_GP)
{
	EvidenceFixture f;
	UT_ASSERT(resident_seed(&f, 2, 2));
	wait_seal_error = true;
	UT_ASSERT(resident_catches());
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(resident_aborts, 0);
	wait_seal_error = false;
	UT_ASSERT_EQ(resident_cancel(), RESOURCE_X_APPLY_APPLIED);
	resident_quiet();
	complete_idle();
}
UT_TEST(test_resident_ERROR_after_GP_abort_resumes_without_second_abort)
{
	EvidenceFixture f;
	UT_ASSERT(resident_seed(&f, 2, 1));
	resident_after_abort_error = true;
	UT_ASSERT(resident_catches());
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	resident_after_abort_error = false;
	UT_ASSERT_EQ(resident_cancel(), RESOURCE_X_APPLY_APPLIED);
	resident_quiet();
	complete_idle();
}
UT_TEST(test_resident_ERROR_after_quiet_is_idempotent)
{
	EvidenceFixture f;
	UT_ASSERT(resident_seed(&f, 2, 2));
	wait_publish_error = true;
	UT_ASSERT(resident_catches());
	wait_publish_error = false;
	UT_ASSERT_EQ(resident_cancel(), RESOURCE_X_APPLY_DUPLICATE);
	resident_quiet();
	complete_idle();
}
UT_TEST(test_resident_cancel_rejects_changed_native_owner_and_IO)
{
	for (int n = 0; n < 17; n++) {
		EvidenceFixture f;
		UT_ASSERT(resident_seed(&f, 2, 2));
		if (n == 0)
			request_pins = 0;
		if (n == 1)
			request_proc.cluster_grd_generation++;
		if (n == 2)
			request_buf.tag.blockNum++;
		if (n == 3)
			pg_atomic_fetch_add_u64(&request_own.generation, 1);
		if (n == 4)
			pg_atomic_fetch_add_u64(&request_own.reservation_token, 1);
		if (n == 5)
			ResourceOwnerRememberBufferIO(CurrentResourceOwner, 1);
		if (n == 6)
			pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
		if (n == 7)
			pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_ERROR);
		if (n == 8)
			pg_atomic_write_u64(&request_own.write_io_generation, 1);
		if (n == 9)
			request_buf.buffer_type = BUF_TYPE_CURRENT;
		if (n == 10)
			pg_atomic_write_u64(&request_own.writer_activation_token, 8);
		if (n == 11)
			request_proc.pid++;
		if (n == 12)
			pg_atomic_write_u64(&request_own.resource_x_activation_generation, 8);
		if (n == 13)
			pg_atomic_write_u64(&request_own.delivery_attempt, 8);
		if (n == 14)
			request_buf.pcm_state = PCM_STATE_S;
		if (n == 15)
			pg_atomic_write_u32(&request_own.flags, PCM_OWN_FLAG_REVOKING);
		if (n == 16)
			pg_atomic_write_u64(&request_own.write_io_generation, UINT64_MAX - 1);
		resident_refused();
		complete_idle();
	}
}
UT_TEST(test_resident_incomplete_join_waits_but_lost_binding_is_terminal)
{
	EvidenceFixture f;
	ResourceXRequesterJoinSnapshot out;
	UT_ASSERT(resident_seed(&f, 3, 2));
	UT_ASSERT(evidence_accept(&f.decision, &out));
	UT_ASSERT(!(out.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_wait_exact(&input_observation,
																		  &prepared_episode),
				 RESOURCE_X_APPLY_NOT_FOUND);
	input_complete(&f, 3);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_wait_exact(&input_observation,
																		  &prepared_episode),
				 RESOURCE_X_APPLY_APPLIED);
	input_observation.entry_binding_generation++;
	UT_ASSERT(cluster_pcm_lock_resource_x_requester_acquire_wait_exact(&input_observation,
																	   &prepared_episode)
			  != RESOURCE_X_APPLY_NOT_FOUND);
	resident_unchanged_bytes();
	complete_idle();
}
UT_TEST(test_resident_read_entry_does_not_issue_S_or_X_conversion)
{
	for (unsigned profile = 3; profile <= 4; profile++) {
		ClusterGcsFirstFill request;
		resident_start(&request, profile);
		UT_ASSERT_EQ(cluster_gcs_block_resident_read_begin(&request_buf, &request_base,
														   request_token, &request),
					 RESOURCE_X_APPLY_INVALID);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT(!request.admission.entered);
		complete_idle();
	}
}
UT_TEST(test_resident_wait_cancel_does_not_take_claimed_executor)
{
	EvidenceFixture f;
	UT_ASSERT(resident_seed(&f, 2, 2));
	input_complete(&f, 2);
	UT_ASSERT_EQ(claim_get(), RESOURCE_X_APPLY_APPLIED);
	resident_refused();
	complete_idle();
}
/* Both writers arrived after the local epoch advanced. A stale R11
 * admission cannot create a round, reserve transport or consume native X. */
UT_TEST(resident_x_changed_admission_generation_creates_no_request)
{
	ClusterGcsFirstFill request;
	ClusterPcmOwnEntry own;
	ResourceXApplyResult result;

	resident_start(&request, 3);
	own = request_own;
	ordinary_admission_result = CLUSTER_SEMANTIC_ADMISSION_GENERATION_CHANGED;
	result = cluster_gcs_block_acquire_begin_until(&request_buf, &request_base, request_token,
												   RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X,
												   fake_pcm_clock_us + 5000000, &request);
	ordinary_admission_result = CLUSTER_SEMANTIC_ADMISSION_OK;
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT_EQ(request.failure.decision, CLUSTER_PCM_DECISION_RESAMPLE);
	UT_ASSERT_STR_EQ(request.failure.predicate, "unissued_admission_generation");
	UT_ASSERT(!request.admission.entered && !request.preparing && !request.round_prepared);
	UT_ASSERT_EQ(request.admission.formation_epoch, 0);
	UT_ASSERT_EQ(request.admission.record_generation, 0);
	UT_ASSERT(request_entry() == NULL);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(ordinary_pauses, 0);
	UT_ASSERT_EQ(ordinary_leaves, 0);
	UT_ASSERT(memcmp(&request_own, &own, sizeof(own)) == 0);
	complete_idle();
}

UT_TEST(test_resident_closed_gate_keeps_original_cancel_responsibility)
{
	EvidenceFixture f;
	ResourceXGateSnapshot gate;
	UT_ASSERT(resident_seed(&f, 2, 1));
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(resident_cancel(), RESOURCE_X_APPLY_APPLIED);
	resident_quiet();
	complete_idle();
}
UT_TEST(test_resident_unsent_retirement_preserves_native_and_attempt_floor)
{
	ClusterBufmgrFirstFill scratch;
	ResourceXDecodedAcquireIntent episode;
	ResourceXInstallClaimJoinObservation issued, prepared;
	ClusterPcmOwnEntry own;
	uint64 attempt;
	resident_environment(&scratch);
	request_start(2, false);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_intent_exact(
					 &request_buf, &request_base, request_token, RESOURCE_X_ACQUIRE_RESIDENT,
					 &request_admission, NULL, &episode),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_install_claim_join_observe_exact(
					 &request_prepared.common.logical_assertion, 0, 17, 31, 77, 51, 61, &prepared),
				 RESOURCE_X_APPLY_APPLIED);
	own = request_own;
	attempt = prepared.request.assertion_sequence;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_first_fill_retire_unsent_exact(&prepared, &episode, &issued),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&own, &request_own, sizeof(own)) == 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.phase, 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, attempt);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.cancelled_attempt_floor, attempt);
	UT_ASSERT_EQ(request_shared.rings[1].count, 0);
	resident_unchanged_bytes();
	complete_idle();
}
UT_TEST(test_resident_late_material_uses_real_LMS_and_both_retirement_events)
{
	for (int source = 0; source <= 3; source += source == 0 ? 2 : 1)
		for (int order = 0; order < 2; order++) {
			EvidenceFixture f;
			ResourceXIntentSlot slot;
			UT_ASSERT(resident_seed(&f, source, 2));
			RESIDENT_REQUIRE_EQ(resident_cancel(), RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT(wait_material(&f, source));
			slot = qn_stage();
			if (order == 0) {
				UT_ASSERT_EQ(wait_ack(), RESOURCE_X_APPLY_APPLIED);
				UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.has_acquire_intent, 1);
				UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
					&slot, true, ++fake_pcm_clock_us));
			} else {
				UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
					&slot, true, ++fake_pcm_clock_us));
				UT_ASSERT_EQ(wait_ack(), RESOURCE_X_APPLY_APPLIED);
			}
			UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.has_acquire_intent, 0);
			resident_unchanged_bytes();
			complete_idle();
		}
}
UT_TEST(test_resident_quiet_settlement_does_not_sample_successor_native)
{
	EvidenceFixture f;
	ResourceXIntentSlot slot;
	ClusterPcmOwnEntry successor;
	UT_ASSERT(resident_seed(&f, 2, 2));
	RESIDENT_REQUIRE_EQ(resident_cancel(), RESOURCE_X_APPLY_APPLIED);
	/* B has reused the descriptor. Only A's full-E receipt may be consumed. */
	pg_atomic_write_u64(&request_own.generation, 100);
	pg_atomic_write_u64(&request_own.reservation_token, 101);
	request_buf.tag.blockNum++;
	successor = request_own;
	UT_ASSERT(wait_material(&f, 2));
	slot = qn_stage();
	UT_ASSERT_EQ(wait_ack(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&slot, true,
																			++fake_pcm_clock_us));
	UT_ASSERT(memcmp(&successor, &request_own, sizeof(successor)) == 0);
	UT_ASSERT_EQ(request_buf.tag.blockNum, request_base.tag.blockNum + 1);
	complete_idle();
}
UT_TEST(test_resident_disk_quiet_codec_never_authorizes_normal_disk_completion)
{
	EvidenceFixture f;
	ResourceXIntentSlot slot;
	ResourceXDecodedFrame frame, bad;
	ResourceXWireReject reject;
	uint8 bytes[RESOURCE_X_COMPLETE_V5_BYTES];
	uint16 len;
	UT_ASSERT(resident_seed(&f, 0, 2));
	RESIDENT_REQUIRE_EQ(resident_cancel(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(wait_material(&f, 0));
	UT_ASSERT(qn_probe(&slot));
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE,
											 qn_intent->payload, slot.payload_bytes, &frame,
											 &reject));
	UT_ASSERT_EQ(frame.body.acquire_completion.decision.episode.path, RESOURCE_X_ACQUIRE_RESIDENT);
	for (int n = 0; n < 4; n++) {
		bad = frame;
		if (n == 0)
			bad.common.outcome = RESOURCE_X_OUTCOME_OK;
		/* X/no-image is a waiting cancellation, never normal disk completion. */
		if (n == 1)
			bad.common.target_mode = PCM_STATE_N;
		if (n == 2)
			bad.common.observed_mode = PCM_STATE_S;
		if (n == 3)
			bad.body.acquire_completion.page_crc32c = 1;
		UT_ASSERT(!cluster_resource_x_wire_encode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &bad, bytes,
												  sizeof(bytes), &len, &reject));
	}
	complete_idle();
}

static void
resident_capacity_retire(void)
{
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.phase, 0 /* EMPTY */);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, 0);
	local_pi_covered = pi_receipt_valid = true;
	pi_storage_receipt_valid = false;
	memset(&pi_receipt_cut, 0, sizeof(pi_receipt_cut));
	pi_ack_cut = pi_receipt_cut;
	pi_ack_available = UINT32_C(1) << cluster_node_id;
	pi_ack_imported = 0;
	UT_ASSERT(cluster_pcm_local_pi_retire_v1(&resident_capacity_pi,
											 (const void *)&pi_receipt_fixture, NULL, NULL, 0,
											 pi_acks[cluster_node_id]));
	ordinary_on_pause = NULL;
}
static unsigned hello_publications;
static uint64 hello_published_at;

static void
publish_hello_at_enrollment(void)
{
	UT_ASSERT_EQ(MyProc->wait_event_info, WAIT_EVENT_PCM_PEER_HELLO);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(
		(request_entry() ? request_entry()->resource_x_bootstrap_round.highest_attempt_floor : 0),
		0);
	ordinary_on_hello_wait = NULL;
	source_drain_woken_latch = NULL;
	cluster_sf_note_peer_hello_capabilities_gen(1, PGRAC_IC_HELLO_CAP_PCM_X_CONVERT_V1, 70);
	UT_ASSERT(source_drain_woken_latch == NULL);
	cluster_sf_note_peer_hello_capabilities_gen(
		0, PGRAC_IC_HELLO_CAP_PCM_X_CONVERT_V1 | PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1, 61);
	UT_ASSERT(source_drain_woken_latch == &MyProc->procLatch);
	hello_published_at = fake_pcm_clock_us;
	hello_publications++;
}

/* A SQL storage watchdog and peer HELLO share the backend latch. Only
 * the second callback publishes the target connection. */
static void
publish_after_storage_reminder(void)
{
	UT_ASSERT_EQ(ordinary_hello_reason.id, 0);
	UT_ASSERT_EQ(ordinary_hello_ms, 3100);
	publish_hello_at_enrollment();
}

static void
wake_for_storage_reminder(void)
{
	UT_ASSERT_EQ(ordinary_hello_ms, 4100);
	UT_ASSERT(!ordinary_hello.valid);
	fake_pcm_clock_us += 1000000;
	SetLatch(&MyProc->procLatch);
	ordinary_on_hello_wait = publish_after_storage_reminder;
}

static void
publish_ordinary_slot(void)
{
	UT_ASSERT_EQ(MyProc->wait_event_info, WAIT_EVENT_PCM_PEER_OBSERVATION);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	source_drain_woken_latch = NULL;
	ordinary_missing_slot = false;
	cluster_pcm_wake_gate_waiters();
	UT_ASSERT(source_drain_woken_latch == &MyProc->procLatch);
	ordinary_on_hello_wait = NULL;
	hello_published_at = fake_pcm_clock_us;
}

static void
close_gate_before_hello_enrollment(void)
{
	ResourceXGateSnapshot gate;

	UT_ASSERT_EQ(MyProc->wait_event_info, 0);
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
				 RESOURCE_X_APPLY_APPLIED);
}

static void
resident_hello(int variant)
{
	ClusterGcsFirstFill request;
	ResourceXApplyResult result;
	uint64 token, deadline;
	PROC_HDR local_header = { 0 };
	PROC_HDR *saved_header = ProcGlobal;
	uint32 *saved_event = my_wait_event_info;

	resident_start(&request, 3);
	UT_ASSERT_EQ(request_base.pcm_state, PCM_STATE_S);
	local_header.allProcs = MyProc;
	local_header.allProcCount = 1;
	ProcGlobal = &local_header;
	fake_gcs_master_node = 0; /* ordinary_session returns the remote master 0. */
	my_wait_event_info = &MyProc->wait_event_info;
	memset(&ordinary_sf, 0, sizeof(ordinary_sf));
	token = request_token;
	ordinary_connection_missing = ordinary_hello_case = true;
	ordinary_fixed_clock = true;
	fake_pcm_clock_us = UINT64_C(1000);
	ordinary_hello_churn = variant == 4 ? 2 : 0;
	memset(&ordinary_hello_reason, 0, sizeof(ordinary_hello_reason));
	ordinary_hello
		= (ClusterSfPeerCap){ .valid = variant == 1 || variant == 2 || variant == 4,
							  .generation = variant == 1 || variant == 2 || variant == 4 ? 61 : 60,
							  .bits = variant == 0 || variant == 3 ? 0
									  : variant == 2 ? PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1
													 : PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1
														   | PGRAC_IC_HELLO_CAP_PCM_X_CONVERT_V1 };
	hello_publications = 0;
	if (variant == 7) {
		ordinary_hello = (ClusterSfPeerCap){ .valid = true,
											 .bits = PGRAC_IC_HELLO_CAP_PCM_X_CONVERT_V1,
											 .generation = 61 };
		ordinary_missing_slot = true;
		ordinary_connection_missing = false;
		ordinary_on_hello_wait = publish_ordinary_slot;
	}
	if (variant == 5)
		ordinary_on_hello_reset = close_gate_before_hello_enrollment;
	if (variant == 0 || variant == 6)
		ordinary_on_hello_wait = publish_hello_at_enrollment;
	if (variant == 8)
		ordinary_on_hello_wait = wake_for_storage_reminder;
	deadline = fake_pcm_clock_us + (variant == 8 ? 4100137 : variant == 3 ? 310137 : 10000);
	result = cluster_gcs_block_acquire_begin_until(&request_buf, &request_base, request_token,
												   RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X,
												   variant == 6 ? 0 : deadline, &request);
	UT_ASSERT_EQ(hello_publications, variant == 0 || variant == 6 || variant == 8);
	if (variant == 8) {
		UT_ASSERT_EQ(ordinary_hello_waits, 2);
		UT_ASSERT_EQ(fake_pcm_clock_us, hello_published_at);
	}
	if (variant == 7) {
		UT_ASSERT_EQ(ordinary_hello_waits, 1);
		UT_ASSERT_EQ(fake_pcm_clock_us, hello_published_at);
		UT_ASSERT_EQ(ordinary_hello_reason.decision, CLUSTER_PCM_DECISION_WAIT);
	}
	if (variant == 5) {
		UT_ASSERT_EQ(ordinary_hello_waits, 0);
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(fake_pcm_clock_us, 1000);
	}
	if (variant == 6) {
		UT_ASSERT_EQ(ordinary_hello_waits, 1);
		UT_ASSERT_EQ(ordinary_hello_ms, -1);
		UT_ASSERT_EQ(fake_pcm_clock_us, hello_published_at);
	}
	if (variant == 0) {
		UT_ASSERT_EQ(ordinary_hello_waits, 1);
		UT_ASSERT_EQ(fake_pcm_clock_us, hello_published_at);
	}
	if (variant == 3) {
		UT_ASSERT_EQ(ordinary_hello_waits, 1);
		UT_ASSERT_EQ(ordinary_hello_ms, 310);
	}
	UT_ASSERT_EQ(ordinary_pauses, 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
	UT_ASSERT_EQ(MyProc->wait_event_info, 0);
	UT_ASSERT_EQ(ordinary_hello_reason.id, 2401);
	if (variant == 0 || variant == 3 || variant == 6 || variant == 8) {
		UT_ASSERT_EQ(ordinary_hello_reason.decision, CLUSTER_PCM_DECISION_WAIT);
		UT_ASSERT_EQ(ordinary_hello_reason.owner_generation, 60);
		UT_ASSERT(ordinary_hello_reason.event
				  && !strcmp(ordinary_hello_reason.event,
							 variant == 3 ? "peer_hello_deadline" : "peer_hello_published"));
	} else if (variant == 2) {
		UT_ASSERT_EQ(ordinary_hello_reason.decision, CLUSTER_PCM_DECISION_REFUSE);
		UT_ASSERT_EQ(ordinary_hello_reason.actual, 0);
		UT_ASSERT_EQ(ordinary_hello_reason.expected, PGRAC_IC_HELLO_CAP_PCM_X_CONVERT_V1);
	} else if (variant == 1) {
		UT_ASSERT_EQ(ordinary_hello_reason.decision, CLUSTER_PCM_DECISION_RESAMPLE);
		UT_ASSERT_EQ(ordinary_hello_reason.actual, PCM_X_SESSION_AUTH_CONNECTION_NOT_READY);
		UT_ASSERT_EQ(ordinary_hello_reason.expected, PCM_X_SESSION_AUTH_OK);
	}
	if (variant >= 2 && variant <= 5) {
		if (variant == 4)
			UT_ASSERT_EQ(ordinary_hello_churn, 1);
		UT_ASSERT_EQ(result, variant == 2	? RESOURCE_X_APPLY_STALE
							 : variant == 5 ? RESOURCE_X_APPLY_RECOVERY_BLOCKED
											: RESOURCE_X_APPLY_LOCAL_WAIT);
		if (variant == 3) {
			UT_ASSERT(fake_pcm_clock_us >= deadline - 1000 && fake_pcm_clock_us <= deadline);
		}
		UT_ASSERT(!request.round_prepared);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ((request_entry()
						  ? request_entry()->resource_x_bootstrap_round.highest_attempt_floor
						  : 0),
					 0);
	} else {
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT(fake_pcm_clock_us <= deadline);
		UT_ASSERT_EQ((request_entry()
						  ? request_entry()->resource_x_bootstrap_round.highest_attempt_floor
						  : 0),
					 1);
	}
	ordinary_hello_case = false;
	ProcGlobal = saved_header;
	my_wait_event_info = saved_event;
	cluster_gcs_block_first_fill_end(&request);
}

UT_TEST(resident_2401_watchdog_latch_preserves_original_subscription)
{
	resident_hello(8);
}
UT_TEST(resident_2401_hello_publishes_after_enrollment)
{
	resident_hello(0);
}
UT_TEST(resident_2401_rechecks_already_published_hello)
{
	resident_hello(1);
}
UT_TEST(resident_2401_refuses_incompatible_published_hello)
{
	resident_hello(2);
}

UT_TEST(resident_2401_absent_hello_keeps_original_deadline)
{
	resident_hello(3);
}

UT_TEST(resident_2401_changing_hello_yields_after_one_resample)
{
	resident_hello(4);
}

UT_TEST(resident_gate_closes_before_hello_registration)
{
	resident_hello(5);
}
UT_TEST(resident_hello_without_deadline_is_publication_driven)
{
	resident_hello(6);
}

static bool send_unrelated_open_wake;
static unsigned open_wakes;

static void
publish_registered_open(void)
{
	UT_ASSERT_EQ(MyProc->wait_event_info, WAIT_EVENT_PCM_PEER_OBSERVATION);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	if (!send_unrelated_open_wake || open_wakes > 0) {
		ordinary_open_cut = CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH;
		ordinary_on_hello_wait = NULL;
	}
	open_wakes++;
	source_drain_woken_latch = NULL;
	cluster_pcm_wake_gate_waiters();
	UT_ASSERT(source_drain_woken_latch == &MyProc->procLatch);
}

static void
resident_open_case(int cut)
{
	ClusterGcsFirstFill request;
	PROC_HDR header = { 0 }, *saved_header = ProcGlobal;
	uint32 *saved_event = my_wait_event_info;
	ResourceXApplyResult result;
	const uint64 deadline = 311137;

	resident_start(&request, 3);
	fake_gcs_master_node = 0;
	header.allProcs = MyProc;
	header.allProcCount = 1;
	ProcGlobal = &header;
	my_wait_event_info = &MyProc->wait_event_info;
	fake_pcm_clock_us = 1000;
	ordinary_fixed_clock = true;
	open_wakes = 0;
	send_unrelated_open_wake = cut == 1;
	ordinary_open_cut = cut == 3 ? CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_RECORD_MISMATCH
								 : CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_OBSERVATION_PENDING;
	if (cut < 2)
		ordinary_on_hello_wait = publish_registered_open;
	result = cluster_gcs_block_acquire_begin_until(&request_buf, &request_base, request_token,
												   RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X,
												   deadline, &request);
	UT_ASSERT_EQ(ordinary_pauses, 0);
	UT_ASSERT_EQ(open_wakes, cut < 2 ? 1 + cut : 0);
	UT_ASSERT_EQ(ordinary_sends, cut < 2 ? 1 : 0);
	UT_ASSERT_EQ(result, cut < 2	? RESOURCE_X_APPLY_APPLIED
						 : cut == 2 ? RESOURCE_X_APPLY_LOCAL_WAIT
									: RESOURCE_X_APPLY_STALE);
	if (cut < 2) {
		UT_ASSERT_EQ(fake_pcm_clock_us, 1000);
		UT_ASSERT(request.round_prepared);
	} else {
		UT_ASSERT(!request.round_prepared);
		if (cut == 2)
			UT_ASSERT_EQ(ordinary_hello_ms, 310);
	}
	UT_ASSERT_EQ(MyProc->wait_event_info, 0);
	cluster_gcs_block_first_fill_end(&request);
	ProcGlobal = saved_header;
	my_wait_event_info = saved_event;
	complete_idle();
}

UT_TEST(open2404_completion_admits_without_clock_advance)
{
	resident_open_case(0);
}
UT_TEST(open2404_unrelated_event_cannot_issue_request)
{
	resident_open_case(1);
}
UT_TEST(open2404_silent_peer_returns_original_budget)
{
	resident_open_case(2);
}
UT_TEST(open2404_contradictory_record_refuses_without_wait)
{
	resident_open_case(3);
}
UT_TEST(resident_membership_slot_published_in_same_turn)
{
	resident_hello(7);
}

UT_TEST(test_resident_unissued_domain_wait_returns_to_reservation_owner)
{
	for (int wait = 0; wait < 3; wait++) {
		ClusterGcsFirstFill request;
		ResourceXApplyResult result;

		resident_start(&request, 1);
		ordinary_session_unready_once = wait == 0;
		ordinary_peer_unready_once = wait == 1;
		ordinary_unavailable = wait == 2;
		result = cluster_gcs_block_resident_read_begin(&request_buf, &request_base, request_token,
													   &request);
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT(!request.round_prepared);
		UT_ASSERT_EQ(ordinary_pauses, 0);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
		cluster_gcs_block_first_fill_end(&request);
		complete_idle();
	}
}

UT_TEST(test_resident_PI_capacity_cancel_precedes_REQUEST_and_keeps_old_duty)
{
	for (unsigned profile = 1; profile <= 2; profile++) {
		ClusterBufmgrFirstFill read = { 0 };
		ClusterPcmOwnEntry before;
		ClusterPcmLocalPiSnapshotV1 after;
		volatile ResourceXApplyResult result = RESOURCE_X_APPLY_INVALID;
		resident_capacity_valid_page(&read, profile);
		before = request_own;
		fake_lwlock_conditional_fail_once = true;
		PG_TRY();
		{
			result = cluster_gcs_block_resident_read_begin(&request_buf, &request_base,
														   request_token, &read.request);
		}
		PG_CATCH();
		{
			UT_ASSERT(false);
		}
		PG_END_TRY();
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT_EQ(ordinary_pauses, 0);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT(!read.request.round_prepared);
		UT_ASSERT(memcmp(&before, &request_own, sizeof(before)) == 0);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, 0);
		/* Actual outer cleanup retires only its never-issued GP. */
		cluster_bufmgr_first_fill_cleanup(&request_buf, &read);
		UT_ASSERT(!read.pending);
		UT_ASSERT(read.unissued_quiet);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(ordinary_panics, 0);
		UT_ASSERT_EQ(disk_reads, 0);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &after));
		UT_ASSERT(memcmp(&after, &resident_capacity_pi, sizeof(after)) == 0);
		complete_idle();
	}
}
UT_TEST(test_resident_PI_DATA_progress_allows_fresh_reservation_one_REQUEST)
{
	ClusterBufmgrFirstFill read = { 0 };
	uint64 first_token;
	PGIOAlignedBlock original;
	uint32 state;

	resident_capacity_valid_page(&read, 2);
	fake_lwlock_conditional_fail_once = true;
	memcpy(original.data, disk_shared.data, BLCKSZ);
	first_token = request_token;
	ordinary_on_pause = resident_capacity_retire;
	RESIDENT_REQUIRE_EQ(cluster_gcs_block_resident_read_begin(&request_buf, &request_base,
															  request_token, &read.request),
						RESOURCE_X_APPLY_LOCAL_WAIT);
	cluster_bufmgr_first_fill_cleanup(&request_buf, &read);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT(!read.pending && !read.request.admission.entered);
	resident_capacity_retire();

	state = request_header_lock(&request_buf);
	cluster_pcm_own_snapshot_locked(&request_buf, &request_base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(
					 0, request_base.generation, PCM_OWN_FLAG_GRANT_PENDING, &request_token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state);
	memset(&read.request, 0, sizeof(read.request));
	RESIDENT_REQUIRE_EQ(cluster_gcs_block_resident_read_begin(&request_buf, &request_base,
															  request_token, &read.request),
						RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ordinary_pauses, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT(request_token > first_token);
	UT_ASSERT_EQ(read.request.episode.reservation_token, request_token);
	UT_ASSERT_EQ(read.request.episode.base_generation, request_base.generation);
	UT_ASSERT_EQ(cluster_gcs_block_first_fill_wait(&read.request), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT(memcmp(original.data, disk_shared.data, BLCKSZ) == 0);
	cluster_gcs_block_first_fill_end(&read.request);
	complete_idle();
}

UT_TEST(test_resident_PI_valid_local_body_precedes_the_only_REQUEST)
{
	for (unsigned profile = 1; profile <= 2; profile++) {
		ClusterBufmgrFirstFill read = { 0 };
		PGIOAlignedBlock saved;
		ClusterPcmLocalPiSnapshotV1 after;
		volatile bool caught = false;
		ResourceXApplyResult result = RESOURCE_X_APPLY_NOT_FOUND;
		resident_capacity_valid_page(&read, profile);

		memcpy(saved.data, disk_shared.data, BLCKSZ);
		PG_TRY();
		{
			result = cluster_gcs_block_resident_read_begin(&request_buf, &request_base,
														   request_token, &read.request);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(!caught);
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(ordinary_pauses, 0);
		UT_ASSERT(memcmp(saved.data, disk_shared.data, BLCKSZ) == 0);
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&request_base, saved.data),
			RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &after));
		UT_ASSERT(memcmp(&after, &resident_capacity_pi, sizeof(after)) == 0);
		cluster_gcs_block_first_fill_end(&read.request);
		complete_idle();
	}
}

static unsigned resident_capture_header_calls;
static bool resident_capture_raise;
static void
resident_capture_interrupt(void)
{
	resident_capture_header_calls++;
	UT_ASSERT(LWLockHeldByMe(BufferDescriptorGetContentLock(&request_buf)));
	if (resident_capture_raise)
		pg_re_throw();
	pg_atomic_fetch_add_u64(&request_own.generation, 1);
}
UT_TEST(test_resident_PI_exhausted_output_generation_has_no_writer_to_wait_for)
{
	for (unsigned i = 0; i < 2; i++) {
		ClusterBufmgrFirstFill read = { 0 };
		ResourceXDecodedAcquireIntent episode;
		ClusterPcmLocalPiSnapshotV1 after;
		ClusterPcmOwnEntry before;

		resident_capacity_valid_page(&read, 2);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_intent_exact(
						 &request_buf, &request_base, request_token, RESOURCE_X_ACQUIRE_RESIDENT,
						 &request_admission, NULL, &episode),
					 CLUSTER_PCM_OWN_OK);
		pg_atomic_write_u64(&request_own.write_io_generation, UINT64_MAX - i);
		before = request_own;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_preserve_resident_exact(
						 &request_buf, &request_base, &episode, &request_admission, NULL, NULL),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(memcmp(&before, &request_own, sizeof(before)) == 0);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &after));
		UT_ASSERT(memcmp(&after, &resident_capacity_pi, sizeof(after)) == 0);
		pg_atomic_write_u64(&request_own.write_io_generation, 0); /* remove injected exhaustion */
		cluster_bufmgr_first_fill_cleanup(&request_buf, &read);
		complete_idle();
	}
}
UT_TEST(test_resident_PI_capture_wait_turnover_and_ERROR_keep_original_duty)
{
	for (unsigned mode = 0; mode < 4; mode++) {
		ClusterBufmgrFirstFill read = { 0 };
		ResourceXDecodedAcquireIntent episode;
		ClusterPcmOwnEntry before;
		ClusterPcmLocalPiSnapshotV1 after;
		volatile bool caught = false;
		ResourceXApplyResult result = RESOURCE_X_APPLY_NOT_FOUND;
		resident_capacity_valid_page(&read, 2);
		before = request_own;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_intent_exact(
						 &request_buf, &request_base, request_token, RESOURCE_X_ACQUIRE_RESIDENT,
						 &request_admission, NULL, &episode),
					 CLUSTER_PCM_OWN_OK);
		if (mode == 0)
			fake_lwlock_conditional_fail_once = true;
		if (mode == 1)
			UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(request_buf.buf_id), CLUSTER_PCM_OWN_OK);
		if (mode >= 2) {
			resident_capture_header_calls = 0;
			resident_capture_raise = mode == 3;
			stage_header_hook = resident_capture_interrupt;
		}
		PG_TRY();
		{
			result = cluster_bufmgr_pcm_own_acquire_preserve_resident_exact(
				&request_buf, &request_base, &episode, &request_admission, NULL, NULL);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT_EQ(caught, mode == 3);
		if (!caught)
			UT_ASSERT_EQ(result, mode == 2 ? RESOURCE_X_APPLY_STALE : RESOURCE_X_APPLY_LOCAL_WAIT);
		if (mode >= 2)
			UT_ASSERT_EQ(resident_capture_header_calls, 1);
		UT_ASSERT_EQ(fake_lwlock_depth, 0);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &after));
		UT_ASSERT(memcmp(&after, &resident_capacity_pi, sizeof(after)) == 0);
		/* Only the injected descriptor scalars are restored by this leaf.
		 * The same original episode can then seal without rearming/requesting. */
		if (mode == 1) {
			uint32 workers = 0;
			UT_ASSERT_EQ(cluster_pcm_own_write_io_complete(request_buf.buf_id, &workers),
						 CLUSTER_PCM_OWN_OK);
			pg_atomic_write_u64(&before.write_io_generation, 2);
		} else
			request_own = before;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_preserve_resident_exact(
						 &request_buf, &request_base, &episode, &request_admission, NULL, NULL),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(fake_lwlock_depth, 0);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT(memcmp(&before, &request_own, sizeof(before)) == 0);
		cluster_bufmgr_first_fill_cleanup(&request_buf, &read);
		UT_ASSERT(!read.pending);
		UT_ASSERT(read.unissued_quiet);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &after));
		UT_ASSERT(memcmp(&after, &resident_capacity_pi, sizeof(after)) == 0);
		complete_idle();
	}
}

/* Locate the original sealed tuple in this fixture's native GRD allocation.
 * The lookup is read-only. Both the holder body and its WAL carrier are
 * compared in full after the second ordinary begin. */
static const ClusterPcmResourceXMasterState *
resident_sealed_current(const ClusterPcmOwnSnapshot *base)
{
	const unsigned char *memory = (const unsigned char *)fake_pcm_header.data;
	Size offset = offsetof(ClusterPcmResourceXMasterState, pi_carrier.completed);
	const ClusterPcmResourceXMasterState *found = NULL;

	for (Size i = 0; i + sizeof(*found) <= fake_pcm_header_requested_size; i += MAXIMUM_ALIGNOF) {
		const ClusterPcmResourceXMasterState *candidate;
		if (memcmp(memory + i + offset, base, sizeof(*base)) != 0)
			continue;
		candidate = (const ClusterPcmResourceXMasterState *)(memory + i);
		if (candidate->holder_image.valid != RESOURCE_X_HOLDER_LOCAL_PI
			|| candidate->pi_carrier.pi_refs != 1)
			continue;
		if (found != NULL)
			return NULL;
		found = candidate;
	}
	return found;
}

static ResourceXApplyResult
resident_current_begin(ClusterBufmgrFirstFill *read, uint8 target)
{
	if (target == PCM_STATE_S)
		return cluster_gcs_block_resident_read_begin(read->buf, &read->base, read->token,
													 &read->request);
	return cluster_gcs_block_acquire_begin(read->buf, &read->base, read->token,
										   RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X,
										   &read->request);
}

typedef enum ResidentRetryFault {
	RESIDENT_RETRY_EXACT,
	RESIDENT_RETRY_OLD_TOKEN,
	RESIDENT_RETRY_NEW_GENERATION,
	RESIDENT_RETRY_NEW_GENERATION_CHANGED_PAGE,
	RESIDENT_RETRY_CHANGED_PAGE,
	RESIDENT_RETRY_WRITER_ACTIVE,
	RESIDENT_RETRY_ACTIVATION_GENERATION
} ResidentRetryFault;

static void
resident_current_retry(uint8 target, ResidentRetryFault fault)
{
	ClusterBufmgrFirstFill read = { 0 };
	ClusterPcmOwnSnapshot original;
	ClusterPcmLocalPiSnapshotV1 local;
	ClusterPcmResourceXHolderImage image;
	ClusterPcmResourceXPiCarrier carrier;
	const ClusterPcmResourceXMasterState *sealed;
	ResourceXApplyResult result;
	uint32 header;
	int samples;

	resident_capacity_valid_page(&read, 1);
	original = read.base;
	UT_ASSERT_EQ(original.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(original.buffer_type, BUF_TYPE_CURRENT);
	UT_ASSERT_EQ(original.semantic_buf_state, BM_TAG_VALID | BM_VALID);
	samples = object_admission_samples;
	object_admission_allowed = false;
	result = resident_current_begin(&read, target);
	object_admission_allowed = true;
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(object_admission_samples > samples);
	UT_ASSERT(!read.request.round_prepared);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(request_shared.rings[1].count, 0);
	sealed = resident_sealed_current(&original);
	UT_ASSERT(sealed != NULL);
	if (sealed == NULL) {
		complete_idle();
		return;
	}
	image = sealed->holder_image;
	carrier = sealed->pi_carrier;

	cluster_bufmgr_resident_release_unissued(&read);
	UT_ASSERT(!read.pending && !read.request.admission.entered);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), read.token);
	header = request_header_lock(&request_buf);
	if (fault == RESIDENT_RETRY_OLD_TOKEN)
		pg_atomic_write_u64(&request_own.reservation_token, original.reservation_token - 1);
	if (fault == RESIDENT_RETRY_NEW_GENERATION
		|| fault == RESIDENT_RETRY_NEW_GENERATION_CHANGED_PAGE)
		pg_atomic_fetch_add_u64(&request_own.generation, 1);
	cluster_pcm_own_snapshot_locked(&request_buf, &read.base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, read.base.generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &read.token),
				 CLUSTER_PCM_OWN_OK);
	if (fault == RESIDENT_RETRY_WRITER_ACTIVE)
		pg_atomic_write_u64(&request_own.writer_activation_token, read.token);
	if (fault == RESIDENT_RETRY_ACTIVATION_GENERATION)
		pg_atomic_write_u64(&request_own.resource_x_activation_generation, read.base.generation);
	UnlockBufHdr(&request_buf, header);
	if (fault == RESIDENT_RETRY_CHANGED_PAGE || fault == RESIDENT_RETRY_NEW_GENERATION_CHANGED_PAGE)
		disk_shared.data[BLCKSZ - 1] ^= 1;
	read.pending = true;

	result = resident_current_begin(&read, target);
	if (fault == RESIDENT_RETRY_EXACT || fault == RESIDENT_RETRY_NEW_GENERATION) {
		UT_ASSERT(read.base.reservation_token > original.reservation_token);
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(request_shared.rings[1].count, 1);
		if (result == RESOURCE_X_APPLY_APPLIED) {
			UT_ASSERT_EQ(read.request.observation.request.target_mode, target);
			UT_ASSERT_EQ(read.request.episode.reservation_token, read.token);
			UT_ASSERT_EQ(read.request.episode.base_generation, read.base.generation);
		}
	} else {
		if (fault == RESIDENT_RETRY_OLD_TOKEN || fault == RESIDENT_RETRY_CHANGED_PAGE
			|| fault == RESIDENT_RETRY_NEW_GENERATION_CHANGED_PAGE)
			UT_ASSERT_EQ(result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		else
			UT_ASSERT_EQ(result, RESOURCE_X_APPLY_STALE);
		UT_ASSERT(!read.request.round_prepared);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(request_shared.rings[1].count, 0);
	}
	if (fault == RESIDENT_RETRY_NEW_GENERATION) {
		ClusterPcmResourceXLocalPiBody old_body, current_body;

		memcpy(&old_body, image.payload, sizeof(old_body));
		memcpy(&current_body, sealed->holder_image.payload, sizeof(current_body));
		UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&current_body.native, &read.base));
		UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&sealed->pi_carrier.completed, &read.base));
		/* Only the native receipt and its checksums change on equal bytes. */
		old_body.native = current_body.native;
		old_body.crc = current_body.crc;
		memcpy(image.payload, &old_body, sizeof(old_body));
		carrier.completed = sealed->pi_carrier.completed;
		carrier.image_crc = sealed->pi_carrier.image_crc;
	}
	UT_ASSERT(memcmp(&image, &sealed->holder_image, sizeof(image)) == 0);
	UT_ASSERT(memcmp(&carrier, &sealed->pi_carrier, sizeof(carrier)) == 0);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(original.tag, &local));
	UT_ASSERT(memcmp(&local, &resident_capacity_pi, sizeof(local)) == 0);
	cluster_gcs_block_first_fill_end(&read.request);
	complete_idle();
}

UT_TEST(test_sealed_current_resident_S_reenters_after_unissued_capacity_wait)
{
	resident_current_retry(PCM_STATE_S, RESIDENT_RETRY_EXACT);
}

UT_TEST(test_sealed_current_resident_X_reenters_after_unissued_capacity_wait)
{
	resident_current_retry(PCM_STATE_X, RESIDENT_RETRY_EXACT);
}

UT_TEST(test_sealed_current_resident_S_classifies_changed_fence_and_page)
{
	for (ResidentRetryFault fault = RESIDENT_RETRY_OLD_TOKEN;
		 fault <= RESIDENT_RETRY_ACTIVATION_GENERATION; fault++)
		resident_current_retry(PCM_STATE_S, fault);
}

UT_TEST(test_sealed_current_resident_X_classifies_changed_fence_and_page)
{
	for (ResidentRetryFault fault = RESIDENT_RETRY_OLD_TOKEN;
		 fault <= RESIDENT_RETRY_ACTIVATION_GENERATION; fault++)
		resident_current_retry(PCM_STATE_X, fault);
}

int
main(void)
{
	setvbuf(stdout, NULL, _IONBF, 0);
	share_wait_entries();
	UT_PLAN(43);
	UT_RUN(resident_x_changed_admission_generation_creates_no_request);
	UT_RUN(resident_2401_watchdog_latch_preserves_original_subscription);
	UT_RUN(open2404_completion_admits_without_clock_advance);
	UT_RUN(open2404_unrelated_event_cannot_issue_request);
	UT_RUN(open2404_silent_peer_returns_original_budget);
	UT_RUN(open2404_contradictory_record_refuses_without_wait);
	UT_RUN(test_resident_PI_exhausted_output_generation_has_no_writer_to_wait_for);
	UT_RUN(test_resident_current_and_PI_issue_once_and_passively_join);
	UT_RUN(test_resident_empty_wait_slices_keep_one_request);
	UT_RUN(test_resident_completion_during_wait_enrollment_is_not_lost);
	UT_RUN(test_resident_cancel_before_or_after_join_preserves_current_and_PI);
	UT_RUN(test_resident_cancel_replay_does_not_abort_twice);
	UT_RUN(test_resident_ERROR_after_seal_resumes_original_GP);
	UT_RUN(test_resident_ERROR_after_GP_abort_resumes_without_second_abort);
	UT_RUN(test_resident_ERROR_after_quiet_is_idempotent);
	UT_RUN(test_resident_cancel_rejects_changed_native_owner_and_IO);
	UT_RUN(test_resident_incomplete_join_waits_but_lost_binding_is_terminal);
	UT_RUN(test_resident_read_entry_does_not_issue_S_or_X_conversion);
	UT_RUN(test_resident_wait_cancel_does_not_take_claimed_executor);
	UT_RUN(test_resident_closed_gate_keeps_original_cancel_responsibility);
	UT_RUN(test_resident_unsent_retirement_preserves_native_and_attempt_floor);
	UT_RUN(test_resident_late_material_uses_real_LMS_and_both_retirement_events);
	UT_RUN(test_resident_quiet_settlement_does_not_sample_successor_native);
	UT_RUN(test_resident_disk_quiet_codec_never_authorizes_normal_disk_completion);
	UT_RUN(test_resident_PI_capacity_cancel_precedes_REQUEST_and_keeps_old_duty);
	UT_RUN(resident_2401_hello_publishes_after_enrollment);
	UT_RUN(resident_2401_rechecks_already_published_hello);
	UT_RUN(resident_2401_refuses_incompatible_published_hello);
	UT_RUN(resident_2401_absent_hello_keeps_original_deadline);
	UT_RUN(resident_2401_changing_hello_yields_after_one_resample);
	UT_RUN(resident_gate_closes_before_hello_registration);
	UT_RUN(resident_hello_without_deadline_is_publication_driven);
	UT_RUN(resident_membership_slot_published_in_same_turn);
	UT_RUN(test_resident_unissued_domain_wait_returns_to_reservation_owner);
	UT_RUN(test_resident_PI_DATA_progress_allows_fresh_reservation_one_REQUEST);
	UT_RUN(test_resident_PI_valid_local_body_precedes_the_only_REQUEST);
	UT_RUN(test_resident_PI_capture_wait_turnover_and_ERROR_keep_original_duty);
	UT_RUN(test_resident_wait_error_releases_only_its_enrollment);
	UT_RUN(test_resident_wait_exit_releases_only_its_enrollment);
	UT_RUN(test_sealed_current_resident_S_reenters_after_unissued_capacity_wait);
	UT_RUN(test_sealed_current_resident_X_reenters_after_unissued_capacity_wait);
	UT_RUN(test_sealed_current_resident_S_classifies_changed_fence_and_page);
	UT_RUN(test_sealed_current_resident_X_classifies_changed_fence_and_page);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

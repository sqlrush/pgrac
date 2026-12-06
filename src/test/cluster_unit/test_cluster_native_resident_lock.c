/*-------------------------------------------------------------------------
 *
 * test_cluster_native_resident_lock.c
 *	  Test locking of a resident native buffer.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_native_resident_lock.c
 *
 * NOTES
 *	  Ordinary resident SHARE: retain actual native reservation,
 *	  requester, installation and cleanup bodies. Peers, process and OS
 *	  events are leaves.
 *
 *-------------------------------------------------------------------------
 */
#ifndef NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#include "test_cluster_native_resident_fill_fixture.inc"
#endif
#include "cluster/cluster_pcm_x_bufmgr.h"

#undef cluster_bufmgr_pcm_begin_grant_reservation_wait
static unsigned rl_waits, rl_share_locks;
static unsigned rl_slot_parks, rl_slot_signals;
static bool rl_check_slot_signal;
static ResourceXApplyResult rl_install_result;
static bool rl_barrier, rl_cancel_wait;
static void (*rl_on_wait)(void), (*rl_on_share)(void);
static void (*rl_after_deliver)(void);
static ClusterPageWalBindingV1 rl_pi;
static ClusterPcmLocalPiSnapshotV1 rl_pi_before;
static ClusterConf rl_conf = { .node_count = 4 };
ClusterConf *ClusterConfShmem = &rl_conf;
bool cluster_recmerge_window_active = false;
static bool
rl_wait(LWLock *lock, int32 id, uint32 waits, bool *barrier, int branch, const char *predicate,
		uint64 value, uint64 request)
{
	(void)waits;
	UT_ASSERT(lock == BufferDescriptorGetContentLock(&request_buf));
	UT_ASSERT_EQ(id, 0);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	if (++rl_waits > 8) {
		UT_ASSERT(false);
		pg_re_throw();
	}
	if (rl_cancel_wait)
		pg_re_throw();
	if (rl_on_wait != NULL)
		rl_on_wait();
	if (barrier != NULL && rl_barrier) {
		*barrier = true;
		return false;
	}
	return true;
}
/* The scheduler dispatches the physical owner only at a parked wait. */
static void
rl_slot_broadcast(ConditionVariable *cv)
{
	if (cv == BufferDescriptorGetIOCV(&request_buf))
		rl_slot_signals++;
}

static int
rl_slot_latch(int events)
{
	UT_ASSERT(fake_cv_prepared_on == BufferDescriptorGetIOCV(&request_buf));
	UT_ASSERT_EQ(events & WL_TIMEOUT, 0);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	if (++rl_slot_parks > 1 || rl_cancel_wait || rl_on_wait == NULL)
		pg_re_throw();
	if (rl_check_slot_signal)
		fake_cv_broadcast_hook = rl_slot_broadcast;
	rl_on_wait();
	if (rl_check_slot_signal) {
		fake_cv_broadcast_hook = NULL;
		UT_ASSERT_EQ(rl_slot_signals, 1);
		UT_ASSERT(fake_cv_signaled);
		if (rl_slot_signals != 1 || !fake_cv_signaled)
			pg_re_throw();
	}
	return WL_LATCH_SET;
}
static bool
rl_content(LWLock *lock, LWLockMode mode)
{
	if (mode == LW_SHARED) {
		rl_share_locks++;
		if (rl_on_share != NULL)
			rl_on_share();
	}
	return LWLockAcquire(lock, mode);
}
static bool
rl_skip(const char *name)
{
	return rl_barrier && strcmp(name, "cluster-pcm-share-barrier-refuse-after-acquire") == 0;
}
static void
rl_fail(void)
{
	ordinary_report(ERROR);
}
static void
rl_cancel(void)
{
	pg_re_throw();
}
static void
rl_deliver(void)
{
	ordinary_deliver();
	/* Building an independent peer frame resets fixture globals, not the
	 * real requester process configuration. Restore the subject's leaves. */
	cluster_enabled = cluster_shared_config = true;
	if (rl_after_deliver != NULL)
		rl_after_deliver();
}
static ResourceXApplyResult
rl_begin(BufferDesc *buf, const ClusterPcmOwnSnapshot *base, uint64 token,
		 ClusterGcsFirstFill *request)
{
	ResourceXApplyResult result;
	request_base = *base;
	request_token = token;
	ordinary_active = request;
	result = cluster_gcs_block_resident_read_begin(buf, base, token, request);
	if (fake_cv_prepare_hook == ordinary_deliver)
		fake_cv_prepare_hook = rl_deliver;
	return result;
}
/* Schedule a delivery release between the original BUSY observation and
 * its first recheck. Delivery may end without changing the native token. */
static unsigned rl_headers_until_delivery_end;
static uint32
rl_reserve_header(BufferDesc *buf)
{
	uint32 state;

	if (rl_headers_until_delivery_end && --rl_headers_until_delivery_end == 0) {
		state = stage_header_lock(buf);
		UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_release_exact(
						 buf->buf_id, cluster_pcm_own_gen_get(buf->buf_id), 41),
					 CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(buf, state);
		ConditionVariableBroadcast(BufferDescriptorGetIOCV(buf));
	}
	return stage_header_lock(buf);
}
static ResourceXApplyResult
rl_fill_resident(BufferDesc *buf, const ClusterPcmOwnSnapshot *base,
				 const ResourceXDecodedAcquireIntent *episode,
				 const ClusterSemanticAdmissionToken *admission,
				 const ResourceXDeliveryClaim *claim)
{
	rl_install_result
		= cluster_bufmgr_pcm_own_acquire_fill_resident_exact(buf, base, episode, admission, claim);
	return rl_install_result;
}
#define cluster_pcm_own_report_bump_failure(...) rl_fail()
#define cluster_bufmgr_resource_x_wait_retry rl_wait
#define LockBufHdr rl_reserve_header
#define LWLockAcquireOrWait LWLockAcquire
#define cluster_pcm_own_reclaim_read_image_exact(...) (CLUSTER_PCM_OWN_INVALID)
#define WaitLatch(latch, events, timeout, info) rl_slot_latch(events)
#define ResetLatch(latch) ((void)0)
#define cluster_bufmgr_pcm_own_wake_waiters rl_publish_slot_change
#define cluster_bufmgr_wait_native_slot rl_wait_native_slot
#define cluster_bufmgr_resident_wait_now() fake_pcm_clock_us
#include "test_cluster_native_resident_lock_reserve.inc"
#undef cluster_bufmgr_resident_wait_now
#undef cluster_bufmgr_pcm_own_wake_waiters
#undef cluster_bufmgr_wait_native_slot
#undef ResetLatch
#undef WaitLatch
#undef cluster_pcm_own_reclaim_read_image_exact
#undef LWLockAcquireOrWait

static char rl_failure_detail[1024];

static int rl_record_detail(const char *format, ...) pg_attribute_printf(1, 2);

static int
rl_record_detail(const char *format, ...)
{
	va_list args;

	va_start(args, format);
	vsnprintf(rl_failure_detail, sizeof(rl_failure_detail), format, args);
	va_end(args);
	return 0;
}

#define errdetail rl_record_detail
#define GetPrivateRefCount(buffer) request_private_pin(buffer)
#define ereport(level, rest)                                                                       \
	do {                                                                                           \
		(void)(rest);                                                                              \
		ordinary_report(level);                                                                    \
	} while (0)
#define cluster_bufmgr_wait_native_slot rl_wait_native_slot
#define LWLockAcquire rl_content
#undef CLUSTER_INJECTION_POINT
#define CLUSTER_INJECTION_POINT(name) ((void)0)
#define cluster_injection_should_skip rl_skip
#define cluster_gcs_block_resident_read_begin rl_begin
#define cluster_bufmgr_pcm_own_acquire_fill_resident_exact rl_fill_resident
#ifdef RESIDENT_LOCK_PARENT_RED
#include RESIDENT_LOCK_PARENT_SOURCE
#else
#include "test_cluster_native_resident_lock.inc"
#endif
#undef cluster_bufmgr_pcm_own_acquire_fill_resident_exact
#undef cluster_gcs_block_resident_read_begin
#undef cluster_injection_should_skip
#undef CLUSTER_INJECTION_POINT
#undef LWLockAcquire
#undef cluster_bufmgr_wait_native_slot
#undef errdetail
#undef ereport
#undef GetPrivateRefCount
#undef LockBufHdr
#undef cluster_bufmgr_resource_x_wait_retry
#undef cluster_pcm_own_report_bump_failure

/* Execute the actual outer unlock and cache-OFF tail, not bare LWLockRelease.
 * This reader has no writer ledger. Any legacy release/mirror is forbidden. */
typedef struct ClusterPcmXWriterLedgerEntry ClusterPcmXWriterLedgerEntry;
static unsigned rl_legacy_releases, rl_service_wakes;
static void
rl_no_writer(ClusterPcmXWriterLedgerEntry *writer)
{
	UT_ASSERT(writer == NULL);
}
static void
rl_legacy_release(void)
{
	rl_legacy_releases++;
	rl_fail();
}
#define cluster_bufmgr_pcm_x_writer_find(buf) ((ClusterPcmXWriterLedgerEntry *)NULL)
#define cluster_bufmgr_pcm_x_writer_mark_releasing rl_no_writer
#define cluster_bufmgr_pcm_x_writer_release rl_no_writer
#define cluster_bufmgr_first_fill_service_wakeup(buf) ((void)rl_service_wakes++)
#define cluster_bufmgr_should_pcm_track(buf)                                                       \
	cluster_pcm_x_buffer_tag_tracked(&(buf)->tag, cluster_shared_catalog)
#define cluster_pcm_own_release_read_image_exact(...) (rl_fail(), CLUSTER_PCM_OWN_INVALID)
#define cluster_pcm_own_report_bump_failure(...) rl_fail()
#define cluster_pcm_lock_unlock_content_buffer(...) rl_legacy_release()
#define cluster_pcm_own_transition(...) rl_fail()
#include "test_cluster_native_resident_unlock.inc"
#undef cluster_pcm_own_transition
#undef cluster_pcm_lock_unlock_content_buffer
#undef cluster_pcm_own_report_bump_failure
#undef cluster_pcm_own_release_read_image_exact
#undef cluster_bufmgr_should_pcm_track
#undef cluster_bufmgr_first_fill_service_wakeup
#undef cluster_bufmgr_pcm_x_writer_release
#undef cluster_bufmgr_pcm_x_writer_mark_releasing
#undef cluster_bufmgr_pcm_x_writer_find

static void
rl_start(unsigned native, int source)
{
	ClusterGcsFirstFill scratch;
	resident_start(&scratch, native);
	/* This fixture's initial seed has never been issued. Start the subject
	 * at a stable resident page, before its real native reservation. */
	UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, request_base.generation, request_token,
														 PCM_OWN_FLAG_GRANT_PENDING),
				 CLUSTER_PCM_OWN_OK);
	request_base.reservation_token = request_token;
	ordinary_profile = source;
	ordinary_active = NULL;
	rl_slot_parks = rl_slot_signals = 0;
	rl_check_slot_signal = false;
	rl_install_result = RESOURCE_X_APPLY_INVALID;
	rl_waits = rl_share_locks = 0;
	rl_barrier = rl_cancel_wait = false;
	rl_on_wait = rl_on_share = NULL;
	rl_after_deliver = NULL;
	cluster_enabled = cluster_shared_config = cluster_gcs_block_local_cache = true;
	cluster_page_wal_shmem_init();
	rf_enlarge_error = false;
}
static bool
rl_run(bool *barrier)
{
	volatile bool result = false;
	PG_TRY();
	{
		result = cluster_bufmgr_pcm_lock_shared(&request_buf, barrier);
	}
	PG_CATCH();
	{
		result = false;
	}
	PG_END_TRY();
	UT_ASSERT_EQ(ordinary_panics, 0);
	return result;
}
static void
rl_release(void)
{
	if (LWLockHeldByMe(BufferDescriptorGetContentLock(&request_buf)))
		LWLockRelease(BufferDescriptorGetContentLock(&request_buf));
	complete_idle();
}
static void
rl_cached(uint8 mode)
{
	request_buf.pcm_state = mode;
	request_buf.buffer_type = mode == PCM_STATE_S ? BUF_TYPE_SCUR : BUF_TYPE_XCUR;
	pg_atomic_write_u32(&request_own.flags, 0);
}
static void
rl_install_cover(void)
{
	rl_on_wait = NULL;
	rl_cached(PCM_STATE_S);
}
static void
rl_finish_write(void)
{
	rl_on_wait = NULL;
	pg_atomic_fetch_and_u32(&request_buf.state, ~BM_IO_IN_PROGRESS);
	pg_atomic_write_u64(&request_own.write_io_generation, 2);
}
static void
rl_preserve_pi(void)
{
	rl_pi.identity.locator = BufTagGetRelFileLocator(&request_base.tag);
	rl_pi.identity.forknum = request_base.tag.forkNum;
	rl_pi.identity.blockno = request_base.tag.blockNum;
	rl_pi.source.claim.identity.origin_node_id = cluster_node_id;
	rl_pi.source.claim.identity.origin_thread_id = cluster_node_id + 1;
	rl_pi.source.claim.identity.origin_owner_incarnation = cluster_qvotec_get_self_incarnation();
	local_pi_writer = rl_pi.source;
	local_pi_writer_ready = true;
	UT_ASSERT(cluster_pcm_local_pi_record_first_v1(request_base.tag, &rl_pi, &rl_pi));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &rl_pi_before));
}
static void
rl_lose_cover(void)
{
	rl_on_share = NULL;
	request_buf.pcm_state = PCM_STATE_N;
	request_buf.buffer_type = BUF_TYPE_CURRENT;
	pg_atomic_fetch_add_u64(&request_own.generation, 1);
	request_base.generation++;
}

UT_TEST(test_ordinary_resident_sources_install_before_content_share)
{
	for (unsigned native = 1; native <= 2; native++)
		for (int source = 0; source <= 3; source += source == 0 ? 2 : 1) {
			rl_start(native, source);
			UT_ASSERT(rl_run(NULL));
			UT_ASSERT(
				LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
			rf_installed(source, 1);
			UT_ASSERT_EQ(rl_share_locks, 1);
			UT_ASSERT_EQ(ordinary_leaves, 1);
			rl_release();
		}
}
UT_TEST(test_cached_S_and_X_read_without_request_or_input_IO)
{
	for (uint8 mode = PCM_STATE_S; mode <= PCM_STATE_X; mode++) {
		rl_start(mode == PCM_STATE_S ? 3 : 4, 2);
		rl_cached(mode);
		UT_ASSERT(rl_run(NULL));
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(complete_commits, 0);
		UT_ASSERT_EQ(disk_reads, 0);
		UT_ASSERT_EQ(rl_share_locks, 1);
		rl_release();
	}
}
UT_TEST(test_cached_cover_lost_before_content_requalifies_before_one_request)
{
	rl_start(3, 2);
	rl_cached(PCM_STATE_S);
	rl_on_share = rl_lose_cover;
	UT_ASSERT(rl_run(NULL));
	UT_ASSERT_EQ(rl_share_locks, 2);
	rf_installed(2, 1);
	rl_release();
}
UT_TEST(test_local_reservation_follower_waits_for_cover_without_request)
{
	rl_start(1, 2);
	pg_atomic_write_u32(&request_own.flags, PCM_OWN_FLAG_GRANT_PENDING);
	rl_on_wait = rl_install_cover;
	UT_ASSERT(rl_run(NULL));
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(rl_slot_parks, 1);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	rl_release();
}
UT_TEST(test_unissued_share_withdraws_and_resamples_torn_session_once)
{
	for (unsigned tears = 1; tears <= 2; tears++) {
		rl_start(1, 2);
		ordinary_session_torn = tears;
		UT_ASSERT(rl_run(NULL));
		UT_ASSERT_EQ(rl_waits, tears - 1);
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(ordinary_session_torn, 0);
		rf_installed(2, 1);
		rl_release();
	}
}

UT_TEST(test_cancel_before_send_retires_only_own_reservation_and_keeps_old_page)
{
	rl_start(2, 2);
	request_ring_locks[1].tranche = 0;
	request_shared.rings[1].count = PGRAC_LMS_OUTBOUND_CAPACITY;
	request_on_sleep = rl_cancel; /* interrupt at the original capacity wait */
	UT_ASSERT(!rl_run(NULL));
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	resident_unchanged_bytes();
	UT_ASSERT_EQ(ordinary_leaves, 1);
	rl_release();
}
UT_TEST(test_cancel_after_send_keeps_old_page_and_quiets_original_E)
{
	rl_start(2, 2);
	ordinary_cancel_at = 1;
	UT_ASSERT(!rl_run(NULL));
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	resident_unchanged_bytes();
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose, WAIT_QUIET);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	rl_release();
}
UT_TEST(test_original_disk_error_is_not_returned_as_content_authority)
{
	rl_start(2, 0);
	disk_read_error = true;
	UT_ASSERT(!rl_run(NULL));
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(rl_share_locks, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_ERROR | BM_IO_IN_PROGRESS),
				 BM_IO_ERROR);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	rl_release();
}
UT_TEST(test_barrier_refusal_after_C_keeps_completed_node_cover_without_content)
{
	bool refused = false;
	rl_start(1, 2);
	rl_barrier = true;
	UT_ASSERT(!rl_run(&refused));
	UT_ASSERT(refused);
	UT_ASSERT_EQ(rl_share_locks, 0);
	rf_installed(2, 1);
	rl_release();
}
UT_TEST(test_error_after_C_finishes_original_IO_without_new_request)
{
	rl_start(2, 2);
	complete_after_io_error = true;
	UT_ASSERT(!rl_run(NULL));
	rf_installed(2, 1);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	rl_release();
}
UT_TEST(test_resident_read_waits_for_existing_write_before_reserving_or_requesting)
{
	rl_start(2, 2);
	pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
	pg_atomic_write_u64(&request_own.write_io_generation, 1);
	rl_on_wait = rl_finish_write;
	UT_ASSERT(rl_run(NULL));
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(rl_slot_parks, 1);
	rf_installed(2, 1);
	rl_release();
}
UT_TEST(test_cancel_waiting_for_existing_write_does_not_touch_its_native_IO)
{
	ClusterPcmOwnEntry own;
	uint32 state;
	rl_start(2, 2);
	pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
	pg_atomic_write_u64(&request_own.write_io_generation, 1);
	own = request_own;
	state = pg_atomic_read_u32(&request_buf.state);
	rl_cancel_wait = true;
	UT_ASSERT(!rl_run(NULL));
	request_native_unchanged(&own, state);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(ordinary_panics, 0);
	rl_release();
}
UT_TEST(test_first_fill_reserves_while_owning_its_original_input_IO)
{
	ClusterPcmOwnSnapshot base;
	ClusterPcmGrantBeginWaitReason reason;
	ClusterPcmOwnResult result;
	uint64 token = 0, prior_token;
	uint32 state;
	bool covered = true;

	rl_start(1, 2);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_CURRENT);
	pg_atomic_fetch_and_u32(&request_buf.state, ~BM_VALID);
	pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
	ResourceOwnerEnlargeBufferIOs(CurrentResourceOwner);
	ResourceOwnerRememberBufferIO(CurrentResourceOwner, 1);
	state = pg_atomic_read_u32(&request_buf.state);
	prior_token = pg_atomic_read_u64(&request_own.reservation_token);
	result = cluster_pcm_own_begin_grant_reservation(&request_buf, PCM_LOCK_MODE_S, &base, &token,
													 &covered, &reason, NULL, NULL);
	UT_ASSERT_EQ(result, CLUSTER_PCM_OWN_OK);
	UT_ASSERT(!covered);
	UT_ASSERT_EQ(token, prior_token + 1);
	UT_ASSERT_EQ(reason, CLUSTER_PCM_GRANT_WAIT_NONE);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state), state);
	UT_ASSERT(ResourceOwnerHasBufferIO(original_io_owner, 1));
	if (result == CLUSTER_PCM_OWN_OK) {
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
		UT_ASSERT_EQ(cluster_pcm_own_abort_grant_reservation(&request_buf, &base, token),
					 CLUSTER_PCM_OWN_OK);
		/* Retiring a reservation neither completes nor adopts native IO. */
		UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state), state);
		UT_ASSERT(ResourceOwnerHasBufferIO(original_io_owner, 1));
	}
	ResourceOwnerForgetBufferIO(original_io_owner, 1);
	rl_release();
}
UT_TEST(test_first_fill_never_adopts_foreign_IO_writeback_or_live_reservations)
{
	for (unsigned scenario = 0; scenario < 9; scenario++) {
		ClusterPcmOwnSnapshot base;
		ClusterPcmGrantBeginWaitReason reason;
		ClusterPcmOwnEntry before;
		uint64 token = 0;
		uint32 state;
		bool covered = true;

		rl_start(1, 2);
		pg_atomic_fetch_and_u32(&request_buf.state, ~BM_VALID);
		pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
		ResourceOwnerEnlargeBufferIOs(original_io_owner);
		ResourceOwnerRememberBufferIO(original_io_owner, 1);
		if (scenario == 0)
			CurrentResourceOwner = NULL;
		if (scenario == 1 || scenario == 2) {
			/* A parent's registration is not this child's IO ownership. */
			CurrentResourceOwner = ResourceOwnerCreate(original_io_owner, "other-IO-owner");
			if (scenario == 2) {
				ResourceOwnerEnlargeBufferIOs(CurrentResourceOwner);
				ResourceOwnerRememberBufferIO(CurrentResourceOwner, 2);
			}
		}
		if (scenario == 3 || scenario == 4)
			pg_atomic_fetch_or_u32(&request_buf.state, BM_VALID);
		if (scenario == 3 || scenario == 5)
			pg_atomic_write_u64(&request_own.write_io_generation, 1);
		if (scenario == 6)
			pg_atomic_write_u32(&request_own.flags, PCM_OWN_FLAG_GRANT_PENDING);
		if (scenario == 7)
			pg_atomic_write_u32(&request_own.flags, PCM_OWN_FLAG_REVOKING);
		if (scenario == 8)
			request_buf.buffer_type = BUF_TYPE_PI;
		before = request_own;
		state = pg_atomic_read_u32(&request_buf.state);
		UT_ASSERT_EQ(cluster_pcm_own_begin_grant_reservation(&request_buf, PCM_LOCK_MODE_S, &base,
															 &token, &covered, &reason, NULL, NULL),
					 CLUSTER_PCM_OWN_BUSY);
		UT_ASSERT(!covered);
		UT_ASSERT_EQ(token, 0);
		UT_ASSERT_EQ(reason, CLUSTER_PCM_GRANT_WAIT_LIVE_RESERVATION);
		request_native_unchanged(&before, state);
		UT_ASSERT(ResourceOwnerHasBufferIO(original_io_owner, 1));
		if (scenario == 2)
			ResourceOwnerForgetBufferIO(CurrentResourceOwner, 2);
		CurrentResourceOwner = original_io_owner;
		ResourceOwnerForgetBufferIO(original_io_owner, 1);
		rl_release();
	}
}
/* A5 N0 block 160 had equal installed and sealed page SCNs. Its local WAL
 * token and the sealed token are also in the writer's same-block DETAIL.
 * Keep a contradictory WAL record in the negative case: the same record
 * cannot describe both mutations. All three comparisons run in PCM. */
UT_TEST(test_resident_S_reports_original_PI_refusal_before_request)
{
	BufferTag tag = make_tag(160);
	const uint8 incarnation[16] = { 0x63, 0x19, 0x24, 0x8a, 0x87, 0x51, 0x27, 0x2e,
									0x7f, 0xe2, 0x1c, 0x6a, 0xe8, 0x05, 0x08, 0x49 };
	ClusterPageWalBindingV1 sealed, conflicting;
	ClusterPcmLocalPiSnapshotV1 before, after;
	ClusterPageWalInstallV1 install = { 0 };
	PageHeader header = (PageHeader)disk_shared.data;
	LWLock *content;

	tag.dbOid = 5;
	tag.relNumber = 16392;
	sealed = local_pi_setup(tag);
	rl_start(2, 2);
	request_buf.tag = request_base.tag = tag;
	BufferBlocks = disk_shared.data;
	memcpy(sealed.version.segment_incarnation, incarnation, sizeof(incarnation));
	sealed.version.mutation_token = UINT64CONST(216172782114441317);
	sealed.source.claim.identity.origin_node_id = cluster_node_id;
	sealed.source.claim.identity.origin_thread_id = cluster_node_id + 1;
	sealed.source.claim.identity.origin_owner_incarnation = cluster_qvotec_get_self_incarnation();
	local_pi_writer = sealed.source;
	local_pi_writer_ready = true;
	memset(header, 0, BLCKSZ);
	header->pd_lower = SizeOfPageHeaderData;
	header->pd_upper = header->pd_special = BLCKSZ;
	header->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	header->pd_block_scn = sealed.version.mutation_token;
	PageXLogRecPtrSet(header->pd_lsn, sealed.record_end);
	UT_ASSERT(PageSetLSNOrigin(disk_shared.data, cluster_node_id));
	pg_atomic_fetch_or_u32(&request_buf.state, BM_PERMANENT);
	content = BufferDescriptorGetContentLock(&request_buf);
	LWLockAcquire(content, LW_EXCLUSIVE);
	UT_ASSERT(cluster_page_wal_prepare_install_v1(1, &sealed, disk_shared.data, &install));
	UT_ASSERT(cluster_page_wal_publish_install_v1(1, &install));
	cluster_page_wal_release_install_v1(&install);
	LWLockRelease(content);
	UT_ASSERT(cluster_pcm_local_pi_record_v1(tag, &sealed));
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&request_base, disk_shared.data),
		RESOURCE_X_APPLY_APPLIED);
	conflicting = sealed;
	conflicting.version.mutation_token = 601273;
	UT_ASSERT(cluster_pcm_local_pi_record_first_v1(tag, &sealed, &conflicting));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(tag, &before));
	if (ut_current_failed) {
		rl_release();
		return;
	}

	rl_failure_detail[0] = 0;
	UT_ASSERT(!rl_run(NULL));
	UT_ASSERT_STR_CONTAINS(rl_failure_detail,
						   "stage=resident_read_begin producer=pcm_pi_resident_endpoint:");
	UT_ASSERT_STR_CONTAINS(
		rl_failure_detail,
		"predicate=resident_record_scn actual=601273 expected=216172782114441317");
	UT_ASSERT_STR_CONTAINS(rl_failure_detail,
						   "request=0 formation=0 session=0 tag=1663/5/16392/0/160");
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(rl_share_locks, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(tag, &after));
	UT_ASSERT(memcmp(&before, &after, sizeof(before)) == 0);
	rl_release();
}

UT_TEST(test_mismatched_PI_WAL_keeps_original_PI_and_quiets_prepared_E)
{
	ClusterPcmLocalPiSnapshotV1 after;
	rl_pi = local_pi_setup(make_tag(850));
	rl_start(2, 2);
	rl_after_deliver = rl_preserve_pi;
	UT_ASSERT(PageGetLSN((Page)disk_shared.data) != rl_pi.record_start);
	UT_ASSERT(!rl_run(NULL));
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(rl_install_result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(ordinary_sends, 1);
	resident_unchanged_bytes();
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_UNARMED_QUIET);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &after));
	UT_ASSERT(memcmp(&rl_pi_before, &after, sizeof(after)) == 0);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	rl_release();
}
UT_TEST(test_optional_cache_off_still_uses_resident_S_and_X_read_authority)
{
	for (uint8 mode = PCM_STATE_S; mode <= PCM_STATE_X; mode++) {
		rl_start(mode == PCM_STATE_S ? 3 : 4, 2);
		rl_cached(mode);
		cluster_gcs_block_local_cache = false;
		UT_ASSERT(rl_run(NULL));
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(complete_commits, 0);
		UT_ASSERT_EQ(disk_reads, 0);
		rl_release();
	}
}
UT_TEST(test_missing_native_owner_is_rejected_before_reservation)
{
	for (int n = 0; n < 3; n++) {
		ClusterPcmOwnEntry own;
		uint32 state;
		rl_start(2, 2);
		if (n == 0)
			request_pins = 0;
		if (n == 1)
			CurrentResourceOwner = NULL;
		if (n == 2)
			request_proc.backendId++;
		own = request_own;
		state = pg_atomic_read_u32(&request_buf.state);
		UT_ASSERT(!rl_run(NULL));
		request_native_unchanged(&own, state);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(ordinary_leaves, 0);
		CurrentResourceOwner = original_io_owner;
		request_pins = 1;
		rl_release();
	}
}
UT_TEST(test_real_cache_OFF_unlock_preserves_readers_resident_S_or_X_cover)
{
	for (unsigned native = 2; native <= 4; native++) {
		ClusterPcmOwnEntry own;
		uint32 state;
		volatile bool unlocked = false;
		rl_start(native, 2);
		if (native >= 3)
			rl_cached(native == 3 ? PCM_STATE_S : PCM_STATE_X);
		cluster_gcs_block_local_cache = false;
		UT_ASSERT(rl_run(NULL));
		UT_ASSERT(cluster_pcm_is_active());
		own = request_own;
		state = pg_atomic_read_u32(&request_buf.state);
		rl_legacy_releases = rl_service_wakes = 0;
		PG_TRY();
		{
			rl_actual_unlock(&request_buf);
			unlocked = true;
		}
		PG_CATCH();
		{
			unlocked = false;
		}
		PG_END_TRY();
		UT_ASSERT(unlocked);
		request_native_unchanged(&own, state);
		UT_ASSERT_EQ(rl_legacy_releases, 0);
		UT_ASSERT_EQ(rl_service_wakes, 1);
		UT_ASSERT(!LWLockHeldByMe(BufferDescriptorGetContentLock(&request_buf)));
		rl_release();
	}
}


/* The first-fill fixture normally starts with an already-issued native
 * reservation. Exercise the actual S reservation function on the same IO. */
static ClusterPcmOwnResult
g6_reserve(BufferDesc *buf, PcmLockMode mode, ClusterPcmOwnSnapshot *base, uint64 *token,
		   bool *covered, bool *barrier)
{
	ClusterPcmOwnResult result
		= cluster_bufmgr_pcm_begin_grant_reservation_wait(buf, mode, base, token, covered, barrier);
	if (result == CLUSTER_PCM_OWN_OK) {
		request_base = *base;
		request_token = *token;
	}
	return result;
}

static ResourceXDecodedFrame g6_blocking_request;
static unsigned g6_round_wakes;
static bool g6_first_fill;
extern int (*cluster_unit_wait_latch_hook)(Latch *, int, long, uint32);

static void
g6_note_barrier_wake(ConditionVariable *cv)
{
	if (cv == fake_cv_prepared_on && cv == &request_entry()->wait_cv) {
		g6_round_wakes++;
		MyLatch->is_set = true;
	}
}

static int
g6_open_s_barrier(Latch *latch, int events, long timeout, uint32 event)
{
	cluster_unit_wait_latch_hook = NULL;
	UT_ASSERT(latch == MyLatch);
	UT_ASSERT_EQ(timeout, -1);
	UT_ASSERT_EQ(events & WL_TIMEOUT, 0);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_S_BARRIER);
	UT_ASSERT_EQ(ut_wait_event_info_storage, event);
	UT_ASSERT(fake_cv_prepared_on == &request_entry()->wait_cv);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_entry()->wait_refcount), 1);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(ResourceOwnerHasBufferIO(original_io_owner, 1), g6_first_fill);
	UT_ASSERT_EQ(request_pins, 1);
	fake_cv_broadcast_hook = g6_note_barrier_wake;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_bootstrap_round_discard_pre_assert_authority_drift_exact(
			&g6_blocking_request, 0, 77, 61, 50, 10000, 0, 0),
		RESOURCE_X_APPLY_APPLIED);
	fake_cv_broadcast_hook = NULL;
	UT_ASSERT_EQ(g6_round_wakes, 1);
	UT_ASSERT(latch->is_set);
	return WL_LATCH_SET;
}

static void
g6_start_s_barrier(bool input)
{
	ResourceXAssertion assertion;
	ResourceXAcquisitionRef terminal;
	ResourceXCallerWitness caller = { 0 };

	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_step_caller_exact(
					 &assertion, 0, 17, 31, 77, 51, 61, 10000, 9500, 100, 50, 0, 0, true, false,
					 false, 0, &caller, &g6_blocking_request, &terminal),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT(cluster_pcm_lock_resource_x_requester_s_barrier_active_exact(&request_buf.tag));
	fake_pcm_x_probe_real_s_barrier = true;
	g6_round_wakes = 0;
	g6_first_fill = input;
	cluster_unit_wait_latch_hook = g6_open_s_barrier;
}

static void
g6_start_unreserved(ClusterBufmgrFirstFill *read)
{
	ordinary_start(read, 2);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, request_base.generation, request_token,
														 PCM_OWN_FLAG_GRANT_PENDING),
				 CLUSTER_PCM_OWN_OK);
	ordinary_reserve_driver = g6_reserve;
	rl_on_wait = NULL;
	rl_waits = 0;
	rl_barrier = rl_cancel_wait = false;
}

UT_TEST(test_m7837_unissued_s_barrier_reopens_with_original_io)
{
	ClusterBufmgrFirstFill read;
	g6_start_unreserved(&read);
	g6_start_s_barrier(true);
	UT_ASSERT(ordinary_run(&read));
	ordinary_reserve_driver = NULL;
	UT_ASSERT_EQ(g6_round_wakes, 1);
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(complete_commits, 1);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(memcmp(disk_bytes.data, disk_shared.data, BLCKSZ) == 0);
	complete_idle();
}

UT_TEST(test_m8139_resident_s_wakes_on_original_local_round)
{
	rl_start(1, 2);
	g6_start_s_barrier(false);
	UT_ASSERT(rl_run(NULL));
	UT_ASSERT_EQ(g6_round_wakes, 1);
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(request_pins, 1);
	UT_ASSERT(LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
	rl_release();
}

static int
g6_cancel_barrier(Latch *latch, int events, long timeout, uint32 event)
{
	cluster_unit_wait_latch_hook = NULL;
	UT_ASSERT(latch == MyLatch);
	UT_ASSERT_EQ(events & WL_TIMEOUT, 0);
	UT_ASSERT_EQ(timeout, -1);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_S_BARRIER);
	UT_ASSERT(fake_cv_prepared_on == &request_entry()->wait_cv);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_READ_IMAGE);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	pg_re_throw();
}

UT_TEST(test_m8139_cancel_read_image_barrier_releases_only_its_registration)
{
	ClusterPcmOwnSnapshot observed;
	uint64 token = 0;
	bool covered = false;
	volatile bool caught = false;

	rl_start(1, 2);
	request_buf.pcm_state = PCM_STATE_READ_IMAGE;
	g6_start_s_barrier(false);
	cluster_unit_wait_latch_hook = g6_cancel_barrier;
	PG_TRY();
	{
		(void)g6_reserve(&request_buf, PCM_LOCK_MODE_S, &observed, &token, &covered, NULL);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(ut_wait_event_info_storage, 0);
	UT_ASSERT(fake_cv_prepared_on == NULL);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_entry()->wait_refcount), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_entry()->pin_count), 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_READ_IMAGE);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT(cluster_pcm_lock_resource_x_requester_s_barrier_active_exact(&request_buf.tag));
	UT_ASSERT_EQ(request_pins, 1);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(rl_waits, 0);
	rl_release();
}

static unsigned g6_master_parks;
static uint64 g6_withdrawn_token;
static ResourceXDecodedFrame g6_settlement;
static ResourceXMasterSnapshot g6_settled;

static int
g6_release_master(Latch *latch, int events, long timeout, uint32 event)
{
	ResourceXMasterSnapshot head;

	UT_ASSERT(latch == MyLatch);
	UT_ASSERT_EQ(events & WL_TIMEOUT, 0);
	UT_ASSERT_EQ(timeout, -1);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_S_BARRIER);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(fake_cv_prepared_on == &request_entry()->wait_cv);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), g6_withdrawn_token);
	fake_cv_broadcast_hook = g6_note_barrier_wake;
	if (++g6_master_parks == 1) {
		ResourceXDecodedFrame other = g6_settlement;

		other.common.assertion_sequence++;
		UT_ASSERT(cluster_pcm_lock_resource_x_install_settlement_exact(&other, 2, &head)
				  != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(g6_round_wakes, 0);
		UT_ASSERT(!latch->is_set);
		/* An unrelated latch wake still has to recheck the same master head. */
	} else if (g6_master_parks == 2) {
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_install_settlement_exact(&g6_settlement, 2, &g6_settled),
			RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(g6_round_wakes, 1);
		UT_ASSERT(latch->is_set);
	} else {
		cluster_unit_wait_latch_hook = NULL;
		UT_ASSERT(!cluster_pcm_lock_resource_x_s_barrier_active_exact(&request_buf.tag));
		UT_ASSERT(cluster_pcm_lock_resource_x_s_barrier_active(&request_buf.tag));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_settled_retire_exact(
						 &g6_settled.assertion, g6_settled.assertion_sequence, &g6_settled),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(g6_round_wakes, 2);
		UT_ASSERT(latch->is_set);
	}
	fake_cv_broadcast_hook = NULL;
	return WL_LATCH_SET;
}

UT_TEST(test_m7837_master_head_spurious_wake_keeps_gp_withdrawn)
{
	ClusterBufmgrFirstFill read;
	ResourceXDecodedFrame request, assertion;
	ResourceXMasterSnapshot head;
	ResourceXDurableProof durable = { 0 };
	ClusterPcmOwnSnapshot base;
	uint64 token = 0;
	bool covered = false;

	g6_start_unreserved(&read);
	cluster_node_id = 0;
	request = make_resource_x_bootstrap_request(request_buf.tag, 2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_request_exact(&request, 2, 61, 77, 31, 71,
																	 31, &assertion),
				 RESOURCE_X_APPLY_APPLIED);
	assertion.kind = RESOURCE_X_WIRE_ASSERT_X;
	assertion.common.sender_connection_generation = 51;
	assertion.common.authority_generation = assertion.common.base_authority_generation;
	assertion.common.outcome = RESOURCE_X_OUTCOME_NONE;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_assert_bootstrapped_exact(&assertion, 2, 61, 77, 31,
																	   71, 31, &head),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(head.phase, RESOURCE_X_MASTER_WAIT_PROOF);
	durable.assertion = assertion.common.logical_assertion;
	durable.base_authority_generation = 1;
	durable.resource_formation = 17;
	durable.master_session_incarnation = 31;
	durable.assertion_sequence = durable.requester_target_generation = 41;
	durable.page_scn_lsn = 82;
	durable.page_checksum = 29;
	durable.source_proof_crc32c = 37;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_durable_proof_exact(&durable, &head),
				 RESOURCE_X_APPLY_APPLIED);
	g6_settlement
		= make_resource_x_master_frame(RESOURCE_X_WIRE_INSTALL_SETTLEMENT, request_buf.tag, 2, 2);
	g6_settlement.common.ordered_lane = 0;
	g6_settlement.common.outcome = RESOURCE_X_OUTCOME_OK;
	g6_settlement.common.authority_generation = head.final_authority_generation;
	g6_settlement.body.install_settlement.conversion_base_generation = 1;
	g6_settlement.body.install_settlement.final_authority_generation
		= head.final_authority_generation;
	g6_settlement.body.install_settlement.requester_connection_generation = 91;
	g6_settlement.body.install_settlement.requester_target_generation
		= durable.requester_target_generation;
	g6_settlement.body.install_settlement.page_scn_lsn = durable.page_scn_lsn;
	g6_settlement.body.install_settlement.page_checksum = durable.page_checksum;
	g6_settlement.body.install_settlement.source_proof_crc32c = durable.source_proof_crc32c;
	g6_settlement.body.install_settlement.installed_mode = PCM_STATE_X;
	g6_settlement.body.install_settlement.requester_role = RESOURCE_X_REQUESTER_ROLE_ACQUIRER;
	g6_settlement.body.install_settlement.terminal_outcome = RESOURCE_X_OUTCOME_OK;
	g6_settlement.body.install_settlement.terminal_state = RESOURCE_X_SETTLEMENT_TERMINAL_INSTALLED;
	fake_pcm_x_probe_real_s_barrier = true;
	g6_withdrawn_token = cluster_pcm_own_reservation_token_get(0) + 1;
	g6_master_parks = g6_round_wakes = 0;
	cluster_unit_wait_latch_hook = g6_release_master;
	UT_ASSERT_EQ(g6_reserve(&request_buf, PCM_LOCK_MODE_S, &base, &token, &covered, NULL),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(g6_master_parks, 3);
	UT_ASSERT(!covered);
	UT_ASSERT_EQ(token, g6_withdrawn_token + 1);
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT(ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT_EQ(cluster_pcm_own_abort_grant_reservation(&request_buf, &base, token),
				 CLUSTER_PCM_OWN_OK);
	ResourceOwnerForgetBufferIO(original_io_owner, 1);
	complete_idle();
}

UT_TEST(test_m7837_contradictory_activation_token_rejects_before_request)
{
	ClusterBufmgrFirstFill read;
	PGIOAlignedBlock before;
	uint32 state;

	g6_start_unreserved(&read);
	memcpy(before.data, disk_shared.data, BLCKSZ);
	state = pg_atomic_read_u32(&request_buf.state);
	pg_atomic_write_u64(&request_own.writer_activation_token, request_token + 1);
	UT_ASSERT(!ordinary_run(&read));
	ordinary_reserve_driver = NULL;
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(ordinary_leaves, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state), state);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT(ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) == 0);
	ResourceOwnerForgetBufferIO(original_io_owner, 1);
	complete_idle();
}


static ClusterPcmOwnSnapshot g6_foreign_base;
static uint64 g6_foreign_token;
/* Both readers start from the same pinned N. The original native owner
 * acquires and backs out its own unsent GP using the production entry. */
static void
g6_foreign_reserve(void)
{
	ClusterPcmGrantBeginWaitReason reason;
	bool covered = false;
	UT_ASSERT_EQ(cluster_pcm_own_begin_grant_reservation(&request_buf, PCM_LOCK_MODE_S,
														 &g6_foreign_base, &g6_foreign_token,
														 &covered, &reason, NULL, NULL),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT(!covered);
	UT_ASSERT_EQ(g6_foreign_token, g6_foreign_base.reservation_token + 1);
}
static void
g6_return_foreign_reservation(void)
{
	rl_on_wait = NULL;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), g6_foreign_base.generation);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), g6_foreign_token);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(
		cluster_pcm_own_abort_grant_reservation(&request_buf, &g6_foreign_base, g6_foreign_token),
		CLUSTER_PCM_OWN_OK);
}
UT_TEST(test_m281_resident_s_reenters_after_original_gp_withdrawal)
{
	rl_start(1, 2);
	g6_foreign_reserve();
	rl_check_slot_signal = true;
	rl_on_wait = g6_return_foreign_reservation;
	UT_ASSERT(rl_run(NULL));
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(rl_slot_parks, 1);
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(rl_slot_signals, 1);
	UT_ASSERT_EQ(prepared_episode.reservation_token, g6_foreign_token + 1);
	UT_ASSERT(LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
	rf_installed(2, 1);
	rl_release();
}

UT_TEST(test_m281_original_delivery_ends_before_slot_recheck)
{
	ClusterPcmOwnSnapshot base;
	uint64 token;
	bool covered;

	rl_start(1, 2);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_begin_exact(0, cluster_pcm_own_gen_get(0), 41),
				 CLUSTER_PCM_OWN_OK);
	rl_headers_until_delivery_end = 2;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_begin_grant_reservation_wait(&request_buf, PCM_LOCK_MODE_S,
																 &base, &token, &covered, NULL),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(rl_headers_until_delivery_end, 0);
	UT_ASSERT_EQ(rl_waits + rl_slot_parks, 0);
	UT_ASSERT(!covered);
	UT_ASSERT_EQ(cluster_pcm_own_abort_grant_reservation(&request_buf, &base, token),
				 CLUSTER_PCM_OWN_OK);
	rl_release();
}

UT_TEST(test_m281_original_gp_ends_during_wait_registration)
{
	rl_start(1, 2);
	g6_foreign_reserve();
	fake_cv_prepare_hook = g6_return_foreign_reservation;
	UT_ASSERT(rl_run(NULL));
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(rl_slot_parks, 0);
	UT_ASSERT_EQ(prepared_episode.reservation_token, g6_foreign_token + 1);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT(LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
	rl_release();
}

static ResourceOwner g6_input_publisher;

static void
g6_finish_original_input(void)
{
	ResourceOwner waiter = CurrentResourceOwner;

	rl_on_wait = NULL;
	UT_ASSERT(!ResourceOwnerHasBufferIO(waiter, 1));
	UT_ASSERT(ResourceOwnerHasBufferIO(g6_input_publisher, 1));
	CurrentResourceOwner = g6_input_publisher;
	ordinary_actual_terminate(&request_buf, false, BM_VALID);
	CurrentResourceOwner = waiter;
}

UT_TEST(test_m281_waits_for_foreign_input_completion_before_reserving)
{
	ClusterPcmOwnSnapshot base;
	uint64 token;
	bool covered;

	rl_start(1, 2);
	g6_input_publisher = ResourceOwnerCreate(original_io_owner, "original input");
	ResourceOwnerEnlargeBufferIOs(g6_input_publisher);
	ResourceOwnerRememberBufferIO(g6_input_publisher, 1);
	pg_atomic_fetch_and_u32(&request_buf.state, ~BM_VALID);
	pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
	rl_on_wait = g6_finish_original_input;
	rl_check_slot_signal = true;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_begin_grant_reservation_wait(&request_buf, PCM_LOCK_MODE_S,
																 &base, &token, &covered, NULL),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT(!covered);
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(rl_slot_parks, 1);
	UT_ASSERT_EQ(rl_slot_signals, 1);
	UT_ASSERT_EQ(base.semantic_buf_state & (BM_VALID | BM_IO_IN_PROGRESS), BM_VALID);
	UT_ASSERT(!ResourceOwnerHasBufferIO(g6_input_publisher, 1));
	UT_ASSERT_EQ(cluster_pcm_own_abort_grant_reservation(&request_buf, &base, token),
				 CLUSTER_PCM_OWN_OK);
	g6_input_publisher = NULL;
	rl_release();
}

UT_TEST(test_m281_resident_s_canceled_keeps_foreign_gp)
{
	ClusterPcmOwnEntry before;
	PGIOAlignedBlock bytes;
	uint32 state;
	rl_start(1, 2);
	g6_foreign_reserve();
	before = request_own;
	state = pg_atomic_read_u32(&request_buf.state);
	memcpy(bytes.data, disk_shared.data, BLCKSZ);
	rl_cancel_wait = true;
	UT_ASSERT(!rl_run(NULL));
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(rl_slot_parks, 1);
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(rl_share_locks, 0);
	request_native_unchanged(&before, state);
	UT_ASSERT(memcmp(bytes.data, disk_shared.data, BLCKSZ) == 0);
	g6_return_foreign_reservation();
	rl_release();
}

UT_TEST(test_m8139_unissued_reader_reobserves_proved_thaw)
{
	rl_start(1, 2);
	g6_arm_unissued_freeze(false);
	UT_ASSERT(rl_run(NULL));
	UT_ASSERT(g6_did_thaw);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(complete_commits, 1);
	UT_ASSERT_EQ(rl_share_locks, 1);
	UT_ASSERT(LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	rl_release();
}

static int g5_rl_thaw_case;
static bool g5_rl_thaw_ran;
static void
g5_rl_freeze_and_thaw_before_round(void)
{
	ResourceXReconfigBatch batch;
	ResourceXGateSnapshot gate;

	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT(cluster_resource_x_reconfig_freeze(17, 18, &g6_freeze));
	UT_ASSERT_EQ(cluster_resource_x_reconfig_sweep(&g6_freeze, 4, &batch),
				 RESOURCE_X_RECONFIG_MORE);
	UT_ASSERT_EQ(cluster_resource_x_reconfig_sweep(&g6_freeze, 4, &batch),
				 RESOURCE_X_RECONFIG_DONE);
	UT_ASSERT_EQ(batch.zero_residual, 1);
	UT_ASSERT(cluster_resource_x_reconfig_thaw_exact(&g6_freeze));
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(gate.phase, RESOURCE_X_GATE_OPEN);
	UT_ASSERT_EQ(gate.formation, 18);
	g5_rl_thaw_ran = true;
}

static void
g5_rl_gate_fault_before_round(void)
{
	ResourceXGateSnapshot gate;

	UT_ASSERT_EQ(ordinary_sends, 0);
	if (g5_rl_thaw_case == 1) {
		UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
					 RESOURCE_X_APPLY_APPLIED);
		return;
	}
	UT_ASSERT(cluster_resource_x_reconfig_freeze(17, 18, &g6_freeze));
}

static void
g5_rl_after_round_fault(ResourceXBootstrapRoundAction action)
{
	g6_after_round = NULL;
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	if (g5_rl_thaw_case == 2) {
		reset_fake_pcm_runtime(4);
		cluster_node_id = 1;
		ut_master_session = 101;
		master_durable_admission = true;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(18),
					 RESOURCE_X_APPLY_APPLIED);
		fake_gcs_master_node = 0;
	} else if (g5_rl_thaw_case == 3) {
		g6_thaw_after_round(action);
		ordinary_admission_result = CLUSTER_SEMANTIC_ADMISSION_CLOSED;
	}
}

UT_TEST(test_m8139_unissued_reader_reobserves_thaw_before_round)
{
	rl_start(1, 2);
	g5_rl_thaw_ran = false;
	ordinary_on_now = g5_rl_freeze_and_thaw_before_round;
	g6_after_round = NULL;
	UT_ASSERT(rl_run(NULL));
	UT_ASSERT(g5_rl_thaw_ran);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(complete_commits, 1);
	UT_ASSERT_EQ(rl_share_locks, 1);
	UT_ASSERT(LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	rl_release();
}

UT_TEST(test_m8139_unissued_reader_rejects_unthawed_blocked_forged_and_r11_closed)
{
	for (g5_rl_thaw_case = 0; g5_rl_thaw_case < 4; g5_rl_thaw_case++) {
		PGIOAlignedBlock before;

		rl_start(1, 2);
		memcpy(before.data, disk_shared.data, BLCKSZ);
		g6_is_first_fill = false;
		g6_did_thaw = false;
		ordinary_on_now = g5_rl_gate_fault_before_round;
		g6_after_round = g5_rl_after_round_fault;
		UT_ASSERT(!rl_run(NULL));
		ordinary_admission_result = CLUSTER_SEMANTIC_ADMISSION_OK;
		g6_after_round = NULL;
		ordinary_on_now = NULL;
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(complete_commits, 0);
		UT_ASSERT_EQ(rl_share_locks, 0);
		UT_ASSERT_EQ(ordinary_leaves, 1);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT(!LWLockHeldByMe(BufferDescriptorGetContentLock(&request_buf)));
		UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) == 0);
		rl_release();
	}
}

UT_TEST(test_m8139_join_wait_finishes_under_content_share)
{
	rl_start(1, 2);
	g6_input_owner = false;
	g6_wait_attempt = 0;
	ordinary_delivery_transport = g6_defer_first_material;
	UT_ASSERT(rl_run(NULL));
	UT_ASSERT(g6_wait_attempt > 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(rl_share_locks, 1);
	UT_ASSERT(LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	rf_installed(2, 1);
	rl_release();
}

UT_TEST(test_m8139_changed_grant_session_never_returns_content)
{
	rl_start(1, 2);
	ordinary_cancel_at = 2;
	UT_ASSERT(!rl_run(NULL));
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(rl_share_locks, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose, WAIT_QUIET);
	resident_unchanged_bytes();
	rl_release();
}

static unsigned g6_cover_fault;

static void
g6_inconsistent_cover(void)
{
	uint32 state;

	rl_on_share = NULL;
	LWLockAcquire(BufferDescriptorGetContentLock(&request_buf), LW_EXCLUSIVE);
	state = stage_header_lock(&request_buf);
	if (g6_cover_fault == 0)
		pg_atomic_write_u64(&request_own.generation, cluster_pcm_own_gen_get(0) - 1);
	else if (g6_cover_fault == 1)
		pg_atomic_write_u64(&request_own.reservation_token,
							cluster_pcm_own_reservation_token_get(0) - 1);
	else if (g6_cover_fault == 2) {
		/* Inject an XCUR publication with the old S generation. */
		request_buf.pcm_state = PCM_STATE_X;
		request_buf.buffer_type = BUF_TYPE_XCUR;
	} else {
		uint64 generation = cluster_pcm_own_gen_get(0);
		uint64 token = 0;
		uint64 committed = 0;

		/* Execute the native revoke, handoff and commit before injecting a
		 * single contradictory activation owner in the sampled XCUR. */
		UT_ASSERT_EQ(
			cluster_pcm_own_reservation_begin_exact(0, generation, PCM_OWN_FLAG_REVOKING, &token),
			CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_pcm_own_revoke_to_grant_handoff_exact(0, generation, token),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_pcm_own_writer_grant_commit_exact(0, generation, token, &committed),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(committed, generation + 1);
		UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.writer_activation_token), token);
		request_buf.pcm_state = PCM_STATE_X;
		request_buf.buffer_type = BUF_TYPE_XCUR;
		pg_atomic_write_u64(&request_own.writer_activation_token, token - 1);
	}
	UnlockBufHdr(&request_buf, state);
	LWLockRelease(BufferDescriptorGetContentLock(&request_buf));
}

typedef struct G6InputInstall {
	ForkNumber fork;
	BlockNumber block;
	uint64 generation;
	uint64 token;
	uint64 request;
} G6InputInstall;

/* Original X_INSTALL records observed next to resident reader errors. */
static const G6InputInstall g6_input_installs[] = {
	{ MAIN_FORKNUM, 781, 34, 72, 1693 },	{ MAIN_FORKNUM, 806, 59, 166, 2716 },
	{ SPACE_FORKNUM, 0, 646, 1196, 4001 },	{ MAIN_FORKNUM, 824, 39, 87, 5015 },
	{ SPACE_FORKNUM, 0, 1067, 1805, 5087 }, { MAIN_FORKNUM, 816, 68, 118, 3788 },
	{ SPACE_FORKNUM, 0, 1262, 2022, 5048 }, { SPACE_FORKNUM, 0, 403, 756, 2756 },
	{ SPACE_FORKNUM, 0, 599, 1109, 2892 },	{ SPACE_FORKNUM, 0, 709, 1394, 4373 },
	{ SPACE_FORKNUM, 0, 551, 820, 2992 },
};

static void
g6_activated_input(const G6InputInstall *install)
{
	uint64 token, generation;
	uint32 state;

	rl_start(1, 2);
	request_buf.tag = make_tag(install->block);
	request_buf.tag.forkNum = install->fork;
	request_buf.tag.dbOid = 5;
	request_buf.tag.relNumber = 16389;
	g6_input_publisher = ResourceOwnerCreate(original_io_owner, "original X input");
	ResourceOwnerEnlargeBufferIOs(g6_input_publisher);
	ResourceOwnerRememberBufferIO(g6_input_publisher, 1);
	state = stage_header_lock(&request_buf);
	pg_atomic_write_u64(&request_own.generation, install->generation);
	pg_atomic_write_u64(&request_own.reservation_token, install->token - 1);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, install->generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(token, install->token);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_adopt_grant_exact(0, install->generation, token, 41),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(
		cluster_pcm_own_writer_grant_commit_exact(0, install->generation, token, &generation),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(
		cluster_pcm_own_resource_x_activation_bind_exact(0, generation, token, install->request),
		CLUSTER_PCM_OWN_OK);
	request_buf.pcm_state = PCM_STATE_X;
	request_buf.buffer_type = BUF_TYPE_XCUR;
	UT_ASSERT_EQ(
		cluster_pcm_own_resource_x_activation_clear_exact(0, generation, token, install->request),
		CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, (state & ~BM_VALID) | BM_IO_IN_PROGRESS);
}

/* Complete IO as the original executor. Its delivery hold survives until
 * independent settlement; the reader must never release that hold. */
UT_TEST(test_resident_share_waits_for_original_X_input_after_activation)
{
	for (int i = 0; i < lengthof(g6_input_installs); i++) {
		g6_activated_input(&g6_input_installs[i]);
		rl_on_wait = g6_finish_original_input;
		rl_check_slot_signal = true;
		UT_ASSERT(rl_run(NULL));
		UT_ASSERT_EQ(rl_slot_parks, 1);
		UT_ASSERT_EQ(rl_slot_signals, 1);
		UT_ASSERT_EQ(rl_waits, 0);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 41);
		UT_ASSERT(LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
		if (ResourceOwnerHasBufferIO(g6_input_publisher, 1))
			ResourceOwnerForgetBufferIO(g6_input_publisher, 1);
		g6_input_publisher = NULL;
		rl_release();
	}
}

UT_TEST(test_resident_share_original_X_input_ends_at_enrollment)
{
	g6_activated_input(&g6_input_installs[0]);
	fake_cv_prepare_hook = g6_finish_original_input;
	UT_ASSERT(rl_run(NULL));
	UT_ASSERT_EQ(rl_slot_parks, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(g6_input_publisher, 1));
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 41);
	UT_ASSERT(LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
	if (ResourceOwnerHasBufferIO(g6_input_publisher, 1))
		ResourceOwnerForgetBufferIO(g6_input_publisher, 1);
	g6_input_publisher = NULL;
	rl_release();
}

UT_TEST(test_cancel_resident_share_leaves_original_X_input_and_delivery)
{
	g6_activated_input(&g6_input_installs[0]);
	rl_cancel_wait = true;
	UT_ASSERT(!rl_run(NULL));
	UT_ASSERT_EQ(rl_slot_parks, 1);
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT(!LWLockHeldByMe(BufferDescriptorGetContentLock(&request_buf)));
	UT_ASSERT(ResourceOwnerHasBufferIO(g6_input_publisher, 1));
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state) & (BM_IO_IN_PROGRESS | BM_VALID),
				 BM_IO_IN_PROGRESS);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 41);
	UT_ASSERT_EQ(ordinary_sends, 0);
	ResourceOwnerForgetBufferIO(g6_input_publisher, 1);
	g6_input_publisher = NULL;
	rl_release();
}

typedef enum G6SharePageFault {
	G6_NO_SIDECAR,
	G6_WRONG_TAG,
	G6_IO_ERROR,
	G6_NO_TAG,
	G6_CR_TYPE,
	G6_MISSING_DELIVERY,
	G6_ODD_OUTPUT,
	G6_DIRTY_INPUT,
	G6_OWN_INPUT,
	G6_TOKEN_REGRESSION
} G6SharePageFault;
static G6SharePageFault g6_page_fault;

static void
g6_break_share_page(void)
{
	uint32 state = stage_header_lock(&request_buf);

	rl_on_share = NULL;
	switch (g6_page_fault) {
	case G6_NO_SIDECAR:
		ClusterPcmOwnArray = NULL;
		break;
	case G6_WRONG_TAG:
		request_buf.tag.blockNum++;
		break;
	case G6_IO_ERROR:
		state |= BM_IO_ERROR;
		break;
	case G6_NO_TAG:
		state &= ~BM_TAG_VALID;
		break;
	case G6_CR_TYPE:
		request_buf.buffer_type = BUF_TYPE_CR;
		break;
	case G6_MISSING_DELIVERY:
		pg_atomic_write_u64(&request_own.delivery_attempt, 0);
		break;
	case G6_ODD_OUTPUT:
		pg_atomic_write_u64(&request_own.write_io_generation, 1);
		break;
	case G6_DIRTY_INPUT:
		state |= BM_DIRTY;
		break;
	case G6_OWN_INPUT:
		break; /* The caller already owns this input. */
	case G6_TOKEN_REGRESSION:
		pg_atomic_write_u64(&request_own.reservation_token, 71);
		break;
	}
	UnlockBufHdr(&request_buf, state);
}

UT_TEST(test_resident_share_reports_locked_page_refusal_before_access)
{
	static const char *const predicates[] = { "predicate=resident_snapshot actual=4 expected=0",
											  "predicate=resident_tag",
											  "predicate=resident_valid_bits",
											  "predicate=resident_valid_bits",
											  "predicate=resident_page_type",
											  "predicate=resident_valid_bits",
											  "predicate=resident_valid_bits",
											  "predicate=resident_valid_bits",
											  "predicate=resident_valid_bits",
											  "predicate=resident_valid_bits" };
	for (int i = 0; i < lengthof(predicates); i++) {
		ClusterPcmOwnEntry *sidecar;

		g6_page_fault = (G6SharePageFault)i;
		if (i >= G6_MISSING_DELIVERY)
			g6_activated_input(&g6_input_installs[0]);
		else {
			rl_start(4, 2);
			rl_cached(PCM_STATE_X);
		}
		if (i == G6_OWN_INPUT) {
			ResourceOwnerForgetBufferIO(g6_input_publisher, 1);
			g6_input_publisher = CurrentResourceOwner;
			ResourceOwnerEnlargeBufferIOs(g6_input_publisher);
			ResourceOwnerRememberBufferIO(g6_input_publisher, 1);
		}
		sidecar = ClusterPcmOwnArray;
		rl_failure_detail[0] = 0;
		rl_on_share = g6_break_share_page;
		UT_ASSERT(!rl_run(NULL));
		ClusterPcmOwnArray = sidecar;
		UT_ASSERT_STR_CONTAINS(rl_failure_detail, predicates[i]);
		if (i == G6_WRONG_TAG) {
			UT_ASSERT_STR_CONTAINS(rl_failure_detail, "tag=1663/5/16392/0/940");
			UT_ASSERT_STR_CONTAINS(rl_failure_detail, "live_tag=1663/5/16392/0/941");
		}
		if (i == G6_CR_TYPE)
			UT_ASSERT_STR_CONTAINS(rl_failure_detail, "type=1");
		if (i == G6_MISSING_DELIVERY)
			UT_ASSERT_STR_CONTAINS(rl_failure_detail, "delivery=0 write_generation=0");
		if (i == G6_ODD_OUTPUT)
			UT_ASSERT_STR_CONTAINS(rl_failure_detail, "delivery=41 write_generation=1");
		UT_ASSERT_EQ(rl_slot_parks, 0);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT(!LWLockHeldByMe(BufferDescriptorGetContentLock(&request_buf)));
		if (i >= G6_MISSING_DELIVERY) {
			UT_ASSERT(ResourceOwnerHasBufferIO(g6_input_publisher, 1));
			ResourceOwnerForgetBufferIO(g6_input_publisher, 1);
			g6_input_publisher = NULL;
		}
		rl_release();
	}
}

UT_TEST(test_m8139_rejects_contradictory_counters_on_same_pinned_cover)
{
	for (g6_cover_fault = 0; g6_cover_fault < 4; g6_cover_fault++) {
		PGIOAlignedBlock before;

		rl_start(3, 2);
		rl_cached(PCM_STATE_S);
		UT_ASSERT(cluster_pcm_own_gen_get(0) != 0 && cluster_pcm_own_reservation_token_get(0) != 0);
		memcpy(before.data, disk_shared.data, BLCKSZ);
		rl_on_share = g6_inconsistent_cover;
		/* A mismatched token must be rejected before even the first wait. */
		rl_cancel_wait = true;
		UT_ASSERT(!rl_run(NULL));
		UT_ASSERT(!LWLockHeldByMe(BufferDescriptorGetContentLock(&request_buf)));
		UT_ASSERT_EQ(rl_share_locks, 1);
		UT_ASSERT_EQ(rl_waits, 0);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(complete_commits, 0);
		UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) == 0);
		rl_release();
	}
}

int
main(void)
{
	setvbuf(stdout, NULL, _IONBF, 0);
	UT_PLAN(39);
	UT_RUN(test_resident_share_original_X_input_ends_at_enrollment);
	UT_RUN(test_cancel_resident_share_leaves_original_X_input_and_delivery);
	UT_RUN(test_resident_share_waits_for_original_X_input_after_activation);
	UT_RUN(test_resident_share_reports_locked_page_refusal_before_access);
	UT_RUN(test_resident_S_reports_original_PI_refusal_before_request);
	UT_RUN(test_m8139_rejects_contradictory_counters_on_same_pinned_cover);
	UT_RUN(test_m281_resident_s_reenters_after_original_gp_withdrawal);
	UT_RUN(test_m281_original_delivery_ends_before_slot_recheck);
	UT_RUN(test_m281_original_gp_ends_during_wait_registration);
	UT_RUN(test_m281_waits_for_foreign_input_completion_before_reserving);
	UT_RUN(test_m281_resident_s_canceled_keeps_foreign_gp);
	UT_RUN(test_m8139_unissued_reader_reobserves_proved_thaw);
	UT_RUN(test_m8139_unissued_reader_reobserves_thaw_before_round);
	UT_RUN(test_m8139_unissued_reader_rejects_unthawed_blocked_forged_and_r11_closed);
	UT_RUN(test_m7837_unissued_s_barrier_reopens_with_original_io);
	UT_RUN(test_m8139_resident_s_wakes_on_original_local_round);
	UT_RUN(test_m8139_cancel_read_image_barrier_releases_only_its_registration);
	UT_RUN(test_m7837_master_head_spurious_wake_keeps_gp_withdrawn);
	UT_RUN(test_m7837_contradictory_activation_token_rejects_before_request);
	UT_RUN(test_m8139_join_wait_finishes_under_content_share);
	UT_RUN(test_m8139_changed_grant_session_never_returns_content);
	UT_RUN(test_ordinary_resident_sources_install_before_content_share);
	UT_RUN(test_cached_S_and_X_read_without_request_or_input_IO);
	UT_RUN(test_cached_cover_lost_before_content_requalifies_before_one_request);
	UT_RUN(test_local_reservation_follower_waits_for_cover_without_request);
	UT_RUN(test_unissued_share_withdraws_and_resamples_torn_session_once);
	UT_RUN(test_cancel_before_send_retires_only_own_reservation_and_keeps_old_page);
	UT_RUN(test_cancel_after_send_keeps_old_page_and_quiets_original_E);
	UT_RUN(test_original_disk_error_is_not_returned_as_content_authority);
	UT_RUN(test_barrier_refusal_after_C_keeps_completed_node_cover_without_content);
	UT_RUN(test_error_after_C_finishes_original_IO_without_new_request);
	UT_RUN(test_resident_read_waits_for_existing_write_before_reserving_or_requesting);
	UT_RUN(test_cancel_waiting_for_existing_write_does_not_touch_its_native_IO);
	UT_RUN(test_first_fill_reserves_while_owning_its_original_input_IO);
	UT_RUN(test_first_fill_never_adopts_foreign_IO_writeback_or_live_reservations);
	UT_RUN(test_mismatched_PI_WAL_keeps_original_PI_and_quiets_prepared_E);
	UT_RUN(test_optional_cache_off_still_uses_resident_S_and_X_read_authority);
	UT_RUN(test_missing_native_owner_is_rejected_before_reservation);
	UT_RUN(test_real_cache_OFF_unlock_preserves_readers_resident_S_or_X_cover);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

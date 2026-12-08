/* Actual resident N/PI to X: original request, image/disk, T1-T3 and C.
 * Authenticated peer, process scheduling and storage are controlled leaves.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "postgres.h"
#include "storage/lwlock.h"
#include <pthread.h>
static void xd_content_release(LWLock *lock);
static void (*rx_native_boundary)(void);
static void rx_local_bytes(void);
#include "cluster/cluster_wait_probe.h"
static bool chain_watch_withdraw;
static int chain_withdraw_records, chain_withdraw_ends;
static uint32 chain_withdraw_flags;
static ClusterPcmDecisionKind chain_withdraw_kind;

static void
chain_native_probe(int site, int branch, const ClusterWaitProbeReason *reason, const BufferTag *tag,
				   int requester, uint64 request, uint64 session, int phase, int buffer,
				   const ClusterPcmOwnSnapshot *own)
{
	if (chain_watch_withdraw && site == 26 && branch == 2601) {
		chain_withdraw_records++;
		chain_withdraw_flags = cluster_pcm_own_flags_get(buffer);
		chain_withdraw_kind = reason->decision;
	}
	cluster_wait_probe_native(site, branch, reason, tag, requester, request, session, phase, buffer,
							  own);
}

static void
chain_probe_end(const BufferTag *tag, int site, uint64 request, int requester)
{
	if (chain_watch_withdraw && site == 26)
		chain_withdraw_ends++;
	cluster_wait_probe_end(tag, site, request, requester);
}
#define cluster_wait_probe_native chain_native_probe
#define cluster_wait_probe_end chain_probe_end
#define NATIVE_X_DISK_COMPOSITION
#include "test_cluster_native_resident_fill_fixture.inc"
#undef NATIVE_X_DISK_COMPOSITION
#undef cluster_wait_probe_native
#undef cluster_wait_probe_end
static void
xd_content_release(LWLock *lock)
{
	LWLockRelease(lock);
	if (rx_native_boundary != NULL)
		rx_native_boundary();
}

static ResourceXApplyResult
cluster_bufmgr_pcm_acquire_resident_x(BufferDesc *buf, const BufferTag *expected, uint64 r4,
									  uint64 *deadline, bool *barrier, bool *transient,
									  bool *pass_deferred, ClusterWriterFailure *cause);

#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_xnode_profile.h"
#include "miscadmin.h"

static const char *reported_predicate;
static uint64 reported_request, reported_actual, reported_expected;
static unsigned wc_legacy, wc_failures, wc_waits, wc_object_checks;
static bool wc_object_enabled, wc_object_valid = true;
static uint64 wc_r4 = 77, wc_session_id = 31;
static int32 wc_master;
static unsigned wc_unavailable, wc_pauses;
static bool wc_cancel_pause;
static ResourceXWriterPath wc_path = RESOURCE_X_WRITER_TARGET;
ResourceXWriterPath
cluster_resource_x_writer_path_snapshot(uint64 *r4)
{
	*r4 = wc_r4;
	return wc_path;
}
static void (*rx_after_cached_sample)(void);
static PcmXSessionAuthResult
wc_session(const BufferTag *tag, ResourceXGateSnapshot *gate, int32 *master, uint64 *session)
{
	/* Existing pre-use recheck also samples this local domain under content-X. */
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state) & BM_LOCKED, 0);
	UT_ASSERT(BufferTagsEqual(tag, &request_base.tag));
	if (wc_unavailable != 0) {
		wc_unavailable--;
		return PCM_X_SESSION_AUTH_FRESH_NOT_READY;
	}
	if (!cluster_pcm_lock_resource_x_gate_snapshot(gate) || gate->phase != RESOURCE_X_GATE_OPEN)
		return PCM_X_SESSION_AUTH_INVALID;
	if (rx_after_cached_sample) {
		rx_after_cached_sample();
		rx_after_cached_sample = NULL;
	}
	*master = wc_master;
	*session = wc_session_id;
	return PCM_X_SESSION_AUTH_OK;
}
#ifdef G6_JOIN_DRIVER
static ResourceXApplyResult g6_resume_writer(BufferDesc *buf, const BufferTag *tag, uint64 r4,
											 uint64 *deadline, ResourceXAcquisitionRef *ref);
static bool g6_resume;
#endif
#ifdef SUCCESSOR_CELLS_FIXTURE
static bool resume_joined_writer;
static ResourceXApplyResult cell_resume_writer(BufferDesc *buf, const BufferTag *tag, uint64 r4,
											   uint64 *deadline, ResourceXAcquisitionRef *ref);
#endif
static ResourceXApplyResult
gcs_block_resource_x_target_acquire_internal_trace_impl(BufferDesc *buf, const BufferTag *tag,
														uint64 r4, uint64 native, uint64 token,
														bool join, uint64 *deadline,
														ResourceXAuxiliaryAcquireContext *aux,
														bool *creation, bool *pass_deferred,
														ResourceXAcquisitionRef *ref)
{
#ifdef G6_JOIN_DRIVER
	if (g6_resume)
		return g6_resume_writer(buf, tag, r4, deadline, ref);
#endif
#ifdef SUCCESSOR_CELLS_FIXTURE
	if (resume_joined_writer)
		return cell_resume_writer(buf, tag, r4, deadline, ref);
#endif
	(void)buf;
	(void)tag;
	(void)r4;
	(void)native;
	(void)token;
	(void)join;
	(void)deadline;
	(void)aux;
	(void)creation;
	(void)pass_deferred;
	(void)ref;
	wc_legacy++;
	/* Preserve the original driver's input rejection at this leaf. */
	if (deadline != NULL && *deadline == UINT64_MAX)
		return RESOURCE_X_APPLY_INVALID;
	if (aux != NULL) {
		UT_ASSERT(aux->active && !aux->reobserve);
		UT_ASSERT(BufferTagsEqual(tag, &aux->resource));
		UT_ASSERT(deadline == &aux->absolute_deadline_us);
	}
	return RESOURCE_X_APPLY_RECOVERY_BLOCKED;
}
#define gcs_block_resource_x_gate_session_snapshot_result wc_session
static void
wc_pause(long usecs)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(usecs, 1000);
	if (++wc_pauses > 2 || wc_cancel_pause)
		pg_re_throw();
}
#define pg_usleep wc_pause
#ifdef X_WRITER_PARENT_SOURCE
#include X_WRITER_PARENT_SOURCE
#else
#include "test_cluster_native_x_writer_gcs.inc"
#endif
#undef pg_usleep
#undef gcs_block_resource_x_gate_session_snapshot_result

static ResourceXApplyResult wc_error_result;
static const char *wc_error_operation;
static int wc_error_sqlstate;
static void
wc_fail(ResourceXApplyResult result, BufferDesc *buf, const char *operation)
{
	(void)buf;
	wc_error_result = result;
	wc_error_operation = operation;
	wc_failures++;
	pg_re_throw();
}
/* Exercise the product SQL error mapping; control only diagnostic formatting
 * and PostgreSQL's non-local ERROR delivery in this standalone binary. */
#define cluster_gcs_resource_x_take_acquire_failure_reason(id, result, attempt, cause) "fixture"
#define errcode(code) (wc_error_sqlstate = (code))
#define errmsg(...) ((void)0)
#define errdetail(...)                                                                             \
	((void)reason, (void)attempt, reported_predicate = cause.predicate,                            \
	 reported_actual = cause.actual, reported_expected = cause.expected,                           \
	 reported_request = cause.request.assertion_sequence)
#define ereport(level, rest)                                                                       \
	do {                                                                                           \
		(void)(rest);                                                                              \
		wc_fail(result, buf, operation);                                                           \
	} while (0)
#include "test_cluster_writer_report_failure.inc"
#undef ereport
#undef errdetail
#undef errmsg
#undef errcode
#undef cluster_gcs_resource_x_take_acquire_failure_reason

static void
wc_close(const ResourceXGateSnapshot *gate)
{
	(void)cluster_pcm_lock_resource_x_gate_fail_closed_exact(gate);
}
static bool
wc_wait(LWLock *lock, int32 id, uint32 n, bool *barrier, int branch, const char *predicate,
		uint64 value, uint64 request)
{
	(void)lock;
	(void)id;
	(void)n;
	(void)barrier;
	if (++wc_waits > 2)
		pg_re_throw();
	return true;
}
static bool
wc_object_begin(RelFileLocator locator, uint64 *revision)
{
	(void)locator;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	*revision = 7;
	return true;
}
static bool
wc_object_current(uint64 revision)
{
	UT_ASSERT_EQ(revision, 7);
	wc_object_checks++;
	return wc_object_valid;
}
static bool substitute_old_formation;

static ResourceXApplyResult
observe_writer_authority(BufferDesc *buf, const BufferTag *expected, uint64 r4, uint64 *deadline,
						 bool *deferred, ResourceXAcquisitionRef *ref)
{
	ResourceXApplyResult result = cluster_gcs_resource_x_target_acquire_until_exact(
		buf, expected, r4, deadline, deferred, ref);

	if (substitute_old_formation && result == RESOURCE_X_APPLY_APPLIED)
		ref->formation--;
	return result;
}
#define cluster_gcs_resource_x_target_acquire_until_exact observe_writer_authority
#define cluster_bufmgr_should_pcm_track(buf)                                                       \
	cluster_pcm_x_buffer_tag_tracked(&(buf)->tag, cluster_shared_catalog)
#define LockBufHdr stage_header_lock
#define ereport(level, rest) wc_fail(RESOURCE_X_APPLY_RECOVERY_BLOCKED, NULL, "ledger error report")
#define cluster_bufmgr_writer_acquire_failure(result, buf, operation, resident)                    \
	cluster_bufmgr_writer_failure_at(result, buf, operation, __func__, __LINE__, resident)
#define cluster_bufmgr_resource_x_writer_report_failure(result, buf, operation)                    \
	cluster_bufmgr_writer_failure_at(result, buf, operation, __func__, __LINE__, NULL)
#define cluster_bufmgr_resource_x_fail_closed_exact wc_close
#define cluster_bufmgr_resource_x_wait_retry wc_wait
#define cluster_content_trace_pair_event(...) ((void)0)
#define cluster_enabled wc_object_enabled
#define cluster_shared_config wc_object_enabled
#define cluster_interconnect_tier CLUSTER_IC_TIER_1
#define cluster_smgr_which_for(...) 1
#define cluster_ko_peer_delivery_begin_v3 wc_object_begin
#define cluster_ko_peer_delivery_current_v3 wc_object_current
#ifdef SUCCESSOR_CELLS_FIXTURE
static void (*before_writer_projection)(void);
static ResourceXApplyResult
cell_project_writer(BufferDesc *buf, const BufferTag *tag, uint64 r4, uint64 *deadline,
					bool *pass_deferred, ResourceXAcquisitionRef *ref)
{
	if (before_writer_projection != NULL)
		before_writer_projection();
	return cluster_gcs_resource_x_target_acquire_until_exact(buf, tag, r4, deadline, pass_deferred,
															 ref);
}
#define cluster_gcs_resource_x_target_acquire_until_exact cell_project_writer
#endif
#include "test_cluster_native_x_writer_ledger.inc"
#undef cluster_gcs_resource_x_target_acquire_until_exact
#undef cluster_ko_peer_delivery_current_v3
#undef cluster_ko_peer_delivery_begin_v3
#undef cluster_smgr_which_for
#undef cluster_interconnect_tier
#undef cluster_shared_config
#undef cluster_enabled
#undef cluster_content_trace_pair_event
#undef cluster_bufmgr_resource_x_wait_retry
#undef cluster_bufmgr_resource_x_fail_closed_exact
#undef cluster_bufmgr_resource_x_writer_report_failure
#undef cluster_bufmgr_should_pcm_track
#undef LockBufHdr
#undef ereport


static uint64 issued_request;
static bool replace_master_after_issue;
static bool rx_barrier;
static bool rx_cancel_wait;
static void (*rx_on_wait)(void);
static void
rx_deliver(void)
{
	ordinary_deliver();
	cluster_enabled = cluster_shared_config = true;
}
static void (*chain_before_begin)(void);
/* Controlled producer before dispatch; the native reservation and its cleanup
 * are real. The raw WAL tokens alone never determine the classification. */
static ClusterWriterFailure *rx_injected_failure;

static ResourceXApplyResult
rx_begin_until(BufferDesc *buf, const ClusterPcmOwnSnapshot *base, uint64 token, uint8 path,
			   uint8 mode, uint64 deadline_us, ClusterGcsFirstFill *request)
{
	ResourceXApplyResult result;
	request_base = *base;
	request_token = token;
	ordinary_active = request;
	if (rx_injected_failure) {
		request->failure = *rx_injected_failure;
		rx_injected_failure = NULL;
		return RESOURCE_X_APPLY_RECOVERY_BLOCKED;
	}
	if (chain_before_begin != NULL) {
		void (*hook)(void) = chain_before_begin;
		chain_before_begin = NULL;
		hook();
	}
	result
		= cluster_gcs_block_acquire_begin_until(buf, base, token, path, mode, deadline_us, request);
	if (replace_master_after_issue && result == RESOURCE_X_APPLY_APPLIED) {
		issued_request = request->prepared.common.assertion_sequence;
		ordinary_master_session++;
	}
	if (chain_watch_withdraw && result == RESOURCE_X_APPLY_LOCAL_WAIT && !request->round_prepared)
		cluster_trace_tx_identity = true;
	if (fake_cv_prepare_hook == ordinary_deliver)
		fake_cv_prepare_hook = rx_deliver;
	return result;
}
#ifdef SUCCESSOR_CELLS_FIXTURE
static ResourceXApplyResult
rx_begin(BufferDesc *buf, const ClusterPcmOwnSnapshot *base, uint64 token, uint8 path, uint8 mode,
		 ClusterGcsFirstFill *request)
{
	return rx_begin_until(buf, base, token, path, mode, 0, request);
}
#endif
static bool
rx_wait(LWLock *lock, int32 id, uint32 waits, bool *barrier, int branch, const char *predicate,
		uint64 value, uint64 request)
{
	(void)lock;
	(void)id;
	(void)waits;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	if (++wc_waits > 8 || rx_cancel_wait)
		pg_re_throw();
	if (rx_on_wait != NULL)
		rx_on_wait();
	if (rx_barrier && barrier != NULL) {
		*barrier = true;
		return false;
	}
	return true;
}
static bool (*rx_slot_sleep)(ConditionVariable *, long, uint32);
static void (*rx_slot_publish)(ConditionVariable *);

static void
rx_slot_broadcast(ConditionVariable *cv)
{
	ConditionVariableBroadcast(cv);
	if (rx_slot_publish != NULL)
		rx_slot_publish(cv);
}

static bool
rx_output_sleep(ConditionVariable *cv, long timeout_ms, uint32 event)
{
	if (rx_slot_sleep != NULL)
		return rx_slot_sleep(cv, timeout_ms, event);
	if (rx_cancel_wait) {
		wc_waits++;
		pg_re_throw();
	}
	return ConditionVariableTimedSleep(cv, timeout_ms, event);
}
static ConditionVariable *rx_enrolled_slot;
static void (*rx_before_slot_enroll)(void);
static void
rx_enroll_slot(ConditionVariable *cv)
{
	rx_enrolled_slot = cv;
	if (rx_before_slot_enroll != NULL) {
		void (*hook)(void) = rx_before_slot_enroll;

		rx_before_slot_enroll = NULL;
		hook();
	}
	ConditionVariablePrepareToSleep(cv);
}

static int
rx_wait_slot_latch(int events, long timeout_ms, uint32 event)
{
	UT_ASSERT((events & (WL_LATCH_SET | WL_EXIT_ON_PM_DEATH))
			  == (WL_LATCH_SET | WL_EXIT_ON_PM_DEATH));
	UT_ASSERT_EQ((events & WL_TIMEOUT) != 0, timeout_ms >= 0);
	return rx_output_sleep(rx_enrolled_slot, timeout_ms, event) ? WL_TIMEOUT : WL_LATCH_SET;
}

static bool slot_nested_interrupt;
static unsigned slot_interrupt_checks;

/* An interrupt handler can wait on a different CV, cancelling the process's
 * single CV registration and consuming its latch before it returns. */
static void
rx_slot_check_interrupt(void)
{
	cluster_pcm_lock_check_shutdown_wait();
	if (slot_nested_interrupt) {
		ConditionVariable nested;
		ConditionVariableInit(&nested);
		ConditionVariablePrepareToSleep(&nested);
		ConditionVariableCancelSleep();
		slot_interrupt_checks++;
	}
}

#define ConditionVariablePrepareToSleep rx_enroll_slot
#define WaitLatch(latch, events, timeout, event) rx_wait_slot_latch(events, timeout, event)
#define ResetLatch(latch) ((void)0)
#define ConditionVariableTimedSleep rx_output_sleep
static bool chain_move_reservation;
static unsigned chain_header_count;
static uint64 chain_predecessor_token;

static uint32
chain_writer_header(BufferDesc *buf)
{
	if (chain_move_reservation && ++chain_header_count == 2) {
		uint32 state = stage_header_lock(buf);
		uint64 generation = cluster_pcm_own_gen_get(buf->buf_id);

		chain_move_reservation = false;
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(buf->buf_id, generation,
															 PCM_OWN_FLAG_GRANT_PENDING,
															 &chain_predecessor_token),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(buf->buf_id, generation,
															 chain_predecessor_token,
															 PCM_OWN_FLAG_GRANT_PENDING),
					 CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(buf, state);
	}
	return stage_header_lock(buf);
}
#define cluster_bufmgr_resident_wait_now() (++fake_pcm_clock_us)
#define cluster_bufmgr_resource_x_wait_retry rx_wait
#define cluster_gcs_block_acquire_begin_until rx_begin_until
#define LockBufHdr chain_writer_header
#define GetPrivateRefCount(buffer) request_private_pin(buffer)
#define ereport(level, rest) ordinary_report(level)
static uint64 rx_expire_reserved_at;
static uint64
rx_resident_now(void)
{
	if (rx_expire_reserved_at && cluster_pcm_own_flags_get(0) == PCM_OWN_FLAG_GRANT_PENDING) {
		fake_pcm_clock_us = rx_expire_reserved_at;
		rx_expire_reserved_at = 0;
	}
	return ++fake_pcm_clock_us;
}
#define cluster_bufmgr_resident_x_now_us() rx_resident_now()
#define ConditionVariableBroadcast rx_slot_broadcast
#define cluster_pcm_lock_check_shutdown_wait rx_slot_check_interrupt
#include "test_cluster_native_resident_x_driver.inc"
#undef cluster_pcm_lock_check_shutdown_wait
#undef ConditionVariableBroadcast
#undef cluster_bufmgr_resident_x_now_us
#ifdef RESIDENT_X_PARENT_DRIVER
#include RESIDENT_X_PARENT_DRIVER
#endif
#undef ereport
#undef GetPrivateRefCount
#undef LockBufHdr
#undef cluster_gcs_block_acquire_begin_until
#undef cluster_bufmgr_resource_x_wait_retry
#undef cluster_bufmgr_resident_wait_now
#undef ConditionVariableTimedSleep
#undef ConditionVariablePrepareToSleep
#undef ResetLatch
#undef WaitLatch

static void
rx_writer_start(unsigned native, int source)
{
	ClusterGcsFirstFill scratch;
	resident_start(&scratch, native);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, request_base.generation, request_token,
														 PCM_OWN_FLAG_GRANT_PENDING),
				 CLUSTER_PCM_OWN_OK);
	ordinary_profile = source;
	ordinary_active = NULL;
	cluster_enabled = cluster_shared_config = cluster_gcs_block_local_cache = true;
	cluster_page_wal_shmem_init();
	rf_enlarge_error = false;
	wc_legacy = wc_failures = wc_waits = wc_object_checks = 0;
	wc_object_enabled = false;
	wc_object_valid = true;
	wc_r4 = 77;
	wc_path = RESOURCE_X_WRITER_TARGET;
	wc_session_id = 31;
	wc_master = 0;
	wc_unavailable = wc_pauses = 0;
	wc_cancel_pause = false;
	rx_barrier = rx_cancel_wait = false;
	rx_native_boundary = NULL;
	cluster_xnode_profile_enabled = cluster_update_trace_enabled = false;
	MemSet(cluster_bufmgr_pcm_x_writer_ledger, 0, sizeof(cluster_bufmgr_pcm_x_writer_ledger));
}
static ClusterPcmXWriterLedgerEntry *
rx_prepare_until(bool *barrier, uint64 *deadline)
{
	ClusterPcmXWriterLedgerEntry *volatile entry = NULL;
	PG_TRY();
	{
		entry = cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
														   PCM_LOCK_MODE_X, 77, deadline, barrier,
														   NULL, NULL, NULL, NULL);
	}
	PG_CATCH();
	{}
	PG_END_TRY();
	return entry;
}

static ClusterPcmXWriterLedgerEntry *
rx_prepare(bool *barrier)
{
	uint64 deadline = 0;
	return rx_prepare_until(barrier, &deadline);
}

#define RX_REQUIRE(call)                                                                           \
	do {                                                                                           \
		bool ok = (call);                                                                          \
		UT_ASSERT(ok);                                                                             \
		if (!ok) {                                                                                 \
			complete_idle();                                                                       \
			return;                                                                                \
		}                                                                                          \
	} while (0)

static bool
rx_begin_reserved_writer(ClusterGcsFirstFill *request, unsigned native, int source)
{
	rx_native_boundary = NULL;
	if (native == 0)
		ResourceOwnerRememberBufferIO(CurrentResourceOwner, 1);
	ordinary_profile = source;
	rf_enlarge_error = false;
	cluster_enabled = cluster_shared_config = true;
	cluster_page_wal_shmem_init();
	if (cluster_gcs_block_acquire_begin(&request_buf, &request_base, request_token,
										native == 0 ? RESOURCE_X_ACQUIRE_FIRST_FILL
													: RESOURCE_X_ACQUIRE_RESIDENT,
										PCM_STATE_X, request)
			!= RESOURCE_X_APPLY_APPLIED
		|| cluster_gcs_block_first_fill_wait(request) != RESOURCE_X_APPLY_APPLIED
		|| claim_get() != RESOURCE_X_APPLY_APPLIED)
		return false;
	cluster_enabled = cluster_shared_config = true;
	return cluster_bufmgr_pcm_own_acquire_stage_begin_exact(
			   &request_buf, &request_base, request_token,
			   native == 0 ? RESOURCE_X_ACQUIRE_FIRST_FILL : RESOURCE_X_ACQUIRE_RESIDENT,
			   &request_admission, &acquire_claim, &prepared_claim)
		   == RESOURCE_X_APPLY_APPLIED;
}

static bool
rx_start(ClusterGcsFirstFill *request, unsigned native, int source)
{
	resident_start(request, native);
	return rx_begin_reserved_writer(request, native, source);
}

static void
rx_installed(int source, unsigned io_attempts)
{
	ResourceXAcquisitionRef ref;
	ref.assertion = prepared_claim.observation.request.logical_assertion;
	ref.formation = prepared_claim.observation.request.resource_formation;
	ref.acquisition_generation = prepared_claim.observation.request.assertion_sequence;
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation + 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_XCUR);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.writer_activation_token), 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.resource_x_activation_generation), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state) & CLUSTER_PCM_OWN_SEMANTIC_BUF_STATE_MASK,
				 BM_TAG_VALID | BM_VALID);
	UT_ASSERT(cluster_pcm_lock_resource_x_bootstrap_round_cover_matches_exact(
		&ref, 31, 77, request_base.generation + 1));
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(disk_reads, source == 1 ? 1 : 0);
	UT_ASSERT_EQ(complete_io_calls, io_attempts);
	UT_ASSERT_EQ(complete_broadcasts, 1);
	UT_ASSERT_EQ(ordinary_sends, 1);
}

UT_TEST(test_cleaner_completes_and_settles_first_fill_resident_S_and_resident_X)
{
	for (unsigned path = 0; path < 3; path++) {
		ClusterBufmgrFirstFill fill;
		ClusterGcsFirstFill request;
		ResourceXIntentSlot done;
		int source = path == 2 ? 4 : 2;

		if (path == 0)
			ordinary_start(&fill, source);
		else {
			resident_start(&request, 2);
			ordinary_profile = source;
			rf_enlarge_error = false;
		}
		MyBackendType = B_UNDO_CLEANER;
		MyBackendId = request_proc.backendId = InvalidBackendId;
		request_proc.pgprocno = MaxBackends + 2;
		if (path == 0) {
			RX_REQUIRE(ordinary_run(&fill));
		} else {
			ClusterPcmOwnSnapshot pending;
			uint32 header;

			RESIDENT_REQUIRE_EQ(
				cluster_gcs_block_acquire_begin(&request_buf, &request_base, request_token,
												RESOURCE_X_ACQUIRE_RESIDENT,
												path == 1 ? PCM_STATE_S : PCM_STATE_X, &request),
				RESOURCE_X_APPLY_APPLIED);
			header = stage_header_lock(&request_buf);
			cluster_pcm_own_snapshot_locked(&request_buf, &pending);
			UnlockBufHdr(&request_buf, header);
			UT_ASSERT(cluster_pcm_lock_resource_x_resident_pi_wait_exact(
				request_buf.buf_id, &pending, false, disk_shared.data));
			RESIDENT_REQUIRE_EQ(cluster_gcs_block_first_fill_wait(&request),
								RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT(!cluster_pcm_lock_resource_x_resident_pi_wait_exact(
				request_buf.buf_id, &pending, false, disk_shared.data));
			RESIDENT_REQUIRE_EQ(claim_get(), RESOURCE_X_APPLY_APPLIED);
			cluster_enabled = cluster_shared_config = true;
			RESIDENT_REQUIRE_EQ(cluster_bufmgr_pcm_own_acquire_stage_begin_exact(
									&request_buf, &request_base, request_token,
									RESOURCE_X_ACQUIRE_RESIDENT, &request_admission, &acquire_claim,
									&prepared_claim),
								RESOURCE_X_APPLY_APPLIED);
			RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
			cluster_gcs_block_first_fill_end(&request);
		}
		UT_ASSERT_EQ(prepared_episode.backend_id, 0);
		UT_ASSERT_EQ(prepared_episode.backend_generation, request_proc.cluster_grd_generation);
		UT_ASSERT_EQ(request_buf.pcm_state, path == 2 ? PCM_STATE_X : PCM_STATE_S);
		if (path == 2)
			rx_installed(source, 1);
		else
			UT_ASSERT_EQ(complete_commits, 1);
		cluster_lms_outbound_resource_x_send_complete(&ordinary_material.ticket, true);
		done = qn_stage();
		UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
			&done, true, ++fake_pcm_clock_us));
		RESIDENT_REQUIRE_EQ(rf_ack(false), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
		complete_idle();
	}
}

static uint64 rx_original_deadline;

static void
rx_expire_registered_io_wait(void)
{
	UT_ASSERT(fake_cv_prepared);
	fake_pcm_clock_us = rx_original_deadline;
}

UT_TEST(test_resident_x_original_io_owner_survives_waiter_deadline)
{
	bool retry = false;
	uint64 deadline, generation, token;
	uint32 state, workers;

	rx_writer_start(1, 1);
	state = request_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state | BM_IO_IN_PROGRESS);
	generation = pg_atomic_read_u64(&request_own.write_io_generation);
	token = cluster_pcm_own_reservation_token_get(0);
	deadline = rx_original_deadline = fake_pcm_clock_us + 2000;
	fake_cv_prepare_hook = rx_expire_registered_io_wait;
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
														 PCM_LOCK_MODE_X, 77, &deadline, NULL,
														 &retry, NULL, NULL, NULL)
			  == NULL);
	UT_ASSERT(retry && !fake_cv_prepared && fake_cv_prepare_hook == NULL);
	UT_ASSERT_EQ(deadline, rx_original_deadline);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.write_io_generation), generation);
	UT_ASSERT((pg_atomic_read_u32(&request_buf.state) & BM_IO_IN_PROGRESS) != 0);
	state = request_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_write_io_complete(0, &workers), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state & ~BM_IO_IN_PROGRESS);
}

UT_TEST(test_resident_x_expired_caller_keeps_pin_without_reserving_or_sending)
{
	ClusterPcmXWriterLedgerEntry *writer;
	uint64 deadline, token;
	bool retry = false;

	rx_writer_start(1, 1);
	deadline = fake_pcm_clock_us = 1000;
	token = cluster_pcm_own_reservation_token_get(0);
	writer = cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
														PCM_LOCK_MODE_X, 77, &deadline, NULL,
														&retry, NULL, NULL, NULL);
	UT_ASSERT(writer == NULL && retry);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT(request_private_pin(BufferDescriptorGetBuffer(&request_buf)) > 0);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
}

UT_TEST(test_resident_x_expiry_returns_only_its_unissued_reservation)
{
	uint64 deadline, generation, token;
	bool retry = false;

	rx_writer_start(1, 1);
	generation = cluster_pcm_own_gen_get(0);
	token = cluster_pcm_own_reservation_token_get(0);
	deadline = rx_expire_reserved_at = fake_pcm_clock_us + 100;
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
														 PCM_LOCK_MODE_X, 77, &deadline, NULL,
														 &retry, NULL, NULL, NULL)
			  == NULL);
	UT_ASSERT(retry && rx_expire_reserved_at == 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token + 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT(request_private_pin(BufferDescriptorGetBuffer(&request_buf)) > 0);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
}

static void
rx_keep_ring_full(void)
{
	request_capacity_pending();
}

UT_TEST(test_resident_x_full_ring_expiry_leaves_no_request_or_ledger)
{
	for (int release_at_deadline = 0; release_at_deadline < 2; release_at_deadline++) {
		bool retry = false;
		uint64 deadline, generation, token;
		uint32 pins;

		rx_writer_start(1, 1);
		request_ring_locks[1].tranche = 0;
		request_shared.rings[1].count = PGRAC_LMS_OUTBOUND_CAPACITY;
		request_on_sleep = release_at_deadline ? NULL : rx_keep_ring_full;
		pins = request_private_pin(BufferDescriptorGetBuffer(&request_buf));
		generation = cluster_pcm_own_gen_get(0);
		token = cluster_pcm_own_reservation_token_get(0);
		fake_pcm_clock_us = 10000;
		deadline = request_capacity_deadline = fake_pcm_clock_us + 4500;
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
															 PCM_LOCK_MODE_X, 77, &deadline, NULL,
															 &retry, NULL, NULL, NULL)
				  == NULL);
		UT_ASSERT(retry);
		UT_ASSERT_EQ(deadline, request_capacity_deadline);
		UT_ASSERT_EQ(request_unsent.head_no_progress_deadline_us, deadline);
		UT_ASSERT_EQ(request_sleeps, 1);
		UT_ASSERT_EQ(request_cancels, 1);
		UT_ASSERT(request_waiting == NULL);
		UT_ASSERT_EQ(request_shared.rings[1].count,
					 release_at_deadline ? 0 : PGRAC_LMS_OUTBOUND_CAPACITY);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.send.episode, 0);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.has_acquire_intent, 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token + 1);
		UT_ASSERT_EQ(request_private_pin(BufferDescriptorGetBuffer(&request_buf)), pins);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
		UT_ASSERT_EQ(ordinary_panics, 0);
		UT_ASSERT_EQ(wc_failures, 0);
	}
}

UT_TEST(test_resident_x_io_error_at_deadline_still_fails)
{
	uint64 deadline;
	bool retry = false;
	volatile bool threw = false;

	rx_writer_start(1, 1);
	deadline = fake_pcm_clock_us;
	pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_ERROR);
	PG_TRY();
	{
		(void)cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
														 PCM_LOCK_MODE_X, 77, &deadline, NULL,
														 &retry, NULL, NULL, NULL);
	}
	PG_CATCH();
	{
		threw = true;
	}
	PG_END_TRY();
	UT_ASSERT(threw && !retry);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
}

UT_TEST(test_cleaner_resident_x_pre_dispatch_peer_wait_keeps_work_for_next_pass)
{
	bool deferred = false, barrier = false, transient = false;
	uint64 deadline = 0;
	volatile bool threw = false;
	ClusterPcmXWriterLedgerEntry *entry;

	rx_writer_start(2, 4);
	MyBackendType = B_UNDO_CLEANER;
	MyBackendId = request_proc.backendId = InvalidBackendId;
	request_proc.pgprocno = MaxBackends + 2;
	ordinary_peer_unready_once = true;
	PG_TRY();
	{
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(
					  &request_buf, &request_buf.tag, PCM_LOCK_MODE_X, 77, &deadline, &barrier,
					  &transient, NULL, &deferred, NULL)
				  == NULL);
	}
	PG_CATCH();
	{
		threw = true;
	}
	PG_END_TRY();
	UT_ASSERT(!threw && deferred && !barrier);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(wc_failures, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	if (!threw && deferred) {
		entry = rx_prepare(NULL);
		UT_ASSERT(entry != NULL);
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
		if (entry != NULL)
			cluster_bufmgr_pcm_x_writer_clear(entry);
	}
	complete_idle();
}

/* Exercise the real cleanout entry around the native acquisition. This
 * fixture only reaches refusals, before any content-X can be returned. */
static ClusterCleanerLockAttempt rx_observed;
static void
rx_cleanout_lock_internal(Buffer buffer, int mode, bool *barrier,
						  const ClusterBufferBarrierSiteId *site, bool *replaced, bool *retry,
						  ResourceXAuxiliaryAcquireContext *aux, ClusterCleanerLockAttempt *cleaner)
{
	uint64 deadline = 0;

	UT_ASSERT_EQ(buffer, BufferDescriptorGetBuffer(&request_buf));
	UT_ASSERT_EQ(mode, BUFFER_LOCK_EXCLUSIVE);
	UT_ASSERT(site == NULL && replaced == NULL && aux == NULL);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
														 PCM_LOCK_MODE_X, 77, &deadline, barrier,
														 retry, aux, retry, cleaner)
			  == NULL);
	rx_observed = *cleaner;
}
#define LockBufferInternal rx_cleanout_lock_internal
#define ereport(level, args) UT_ASSERT(false) /* disabled logging must stay quiet */
#define cluster_trace_tx_identity false
#include "test_cluster_cleanout_lock.inc"
#undef cluster_trace_tx_identity
#undef ereport
#undef LockBufferInternal

static void
rx_cleanout_refusal(BlockNumber block, uint64 actual, uint64 expected, ClusterPcmDecisionKind kind,
					bool before_publication)
{
	ClusterWriterFailure failure = { 0 };
	uint64 deferrals = cleaner_deferred_count, finals = cleaner_final_refused_count;
	volatile bool retry = false;
	volatile bool threw = false;
	bool should_defer
		= before_publication
		  && (kind == CLUSTER_PCM_DECISION_WAIT || kind == CLUSTER_PCM_DECISION_RESAMPLE);

	rx_writer_start(2, 4);
	MyBackendType = B_UNDO_CLEANER;
	MyBackendId = request_proc.backendId = InvalidBackendId;
	request_proc.pgprocno = MaxBackends + 2;
	request_buf.tag = (BufferTag){ .spcOid = 1663,
								   .dbOid = 5,
								   .relNumber = 16389,
								   .forkNum = MAIN_FORKNUM,
								   .blockNum = block };
	if (kind == CLUSTER_PCM_DECISION_RESAMPLE)
		cluster_writer_failure_decided(
			&failure, __func__, __LINE__,
			cluster_pcm_decide_resample(0, "first_mutation_equal", actual, expected));
	else if (kind == CLUSTER_PCM_DECISION_WAIT)
		cluster_writer_failure_decided(&failure, __func__, __LINE__,
									   cluster_pcm_decide_wait(0, "owned_observation", actual,
															   expected, "writer", 1, "complete"));
	else {
		/* A new unclassified producer must supersede an older decision. */
		cluster_writer_failure_decided(
			&failure, __func__, __LINE__,
			cluster_pcm_decide_resample(0, "previous_observation", 1, 2));
		cluster_writer_failure_set(&failure, __func__, __LINE__, "first_mutation_equal", actual,
								   expected);
	}
	rx_injected_failure = &failure;
	PG_TRY();
	{
		retry = !ClusterLockBufferForCleanout(BufferDescriptorGetBuffer(&request_buf),
											  before_publication);
	}
	PG_CATCH();
	{
		threw = true;
	}
	PG_END_TRY();
	UT_ASSERT(rx_injected_failure == NULL);
	rx_injected_failure = NULL;
	UT_ASSERT_EQ(threw, !should_defer);
	UT_ASSERT_EQ(retry, should_defer);
	UT_ASSERT_EQ(cleaner_deferred_count, deferrals + should_defer);
	UT_ASSERT_EQ(cleaner_final_refused_count, finals + !before_publication);
	if (threw) {
		UT_ASSERT_EQ(wc_error_result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(wc_error_sqlstate, ERRCODE_DATA_CORRUPTED);
		UT_ASSERT(reported_predicate && strcmp(reported_predicate, failure.predicate) == 0);
		UT_ASSERT_EQ(reported_actual, actual);
	} else {
		UT_ASSERT(rx_observed.predicate && strcmp(rx_observed.predicate, failure.predicate) == 0);
		UT_ASSERT_EQ(rx_observed.actual, actual);
		UT_ASSERT_EQ(rx_observed.expected, expected);
	}
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	complete_idle();
}

UT_TEST(test_cleanout_reobserves_three_unissued_producer_samples)
{
	rx_cleanout_refusal(744, UINT64CONST(216172782114347543), UINT64CONST(72057594038491548),
						CLUSTER_PCM_DECISION_RESAMPLE, true);
	rx_cleanout_refusal(758, UINT64CONST(216172782114349139), UINT64CONST(144115188076420847),
						CLUSTER_PCM_DECISION_RESAMPLE, true);
	rx_cleanout_refusal(765, UINT64CONST(72057594038502714), 574608, CLUSTER_PCM_DECISION_RESAMPLE,
						true);
	rx_cleanout_refusal(765, UINT64CONST(72057594038502714), 574608, CLUSTER_PCM_DECISION_WAIT,
						true);
}

UT_TEST(test_cleanout_keeps_unclassified_and_final_refusals_hard)
{
	rx_cleanout_refusal(744, UINT64CONST(216172782114347543), UINT64CONST(72057594038491548),
						CLUSTER_PCM_DECISION_NONE, true);
	rx_cleanout_refusal(744, UINT64CONST(216172782114347543), UINT64CONST(72057594038491548),
						CLUSTER_PCM_DECISION_RESAMPLE, false);
}

static bool rx_hard_gate;
static void
rx_change_gate_before_round(void)
{
	ResourceXGateSnapshot gate;
	ResourceXReconfigToken token;

	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(gate.phase, RESOURCE_X_GATE_OPEN);
	if (rx_hard_gate)
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
					 RESOURCE_X_APPLY_APPLIED);
	else
		UT_ASSERT(cluster_resource_x_reconfig_freeze(gate.formation, gate.formation + 1, &token));
}

UT_TEST(test_cleaner_resident_x_unissued_freeze_releases_only_original_gp_and_yields_pass)
{
	for (int cut = 0; cut < 3; cut++) {
		volatile bool threw = false;
		bool deferred = false, barrier = false, transient = false;
		uint64 deadline = 0;
		int pins;

		rx_writer_start(2, 4);
		MyBackendType = B_UNDO_CLEANER;
		MyBackendId = request_proc.backendId = InvalidBackendId;
		request_proc.pgprocno = MaxBackends + 2;
		pins = request_private_pin(BufferDescriptorGetBuffer(&request_buf));
		/* GCS sampled master 0. A changed placement cannot defer even under FROZEN. */
		fake_gcs_master_node = cut == 2 ? 2 : 0;
		rx_hard_gate = cut == 1;
		ordinary_on_now = rx_change_gate_before_round;
		PG_TRY();
		{
			UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(
						  &request_buf, &request_buf.tag, PCM_LOCK_MODE_X, 77, &deadline, &barrier,
						  &transient, NULL, &deferred, NULL)
					  == NULL);
		}
		PG_CATCH();
		{
			threw = true;
		}
		PG_END_TRY();
		UT_ASSERT_EQ(threw, cut != 0);
		if (!threw) {
			UT_ASSERT(deferred);
			UT_ASSERT(!barrier);
		}
		UT_ASSERT_EQ(wc_failures, cut == 0 ? 0 : 1);
		UT_ASSERT(ordinary_on_now == NULL);
		UT_ASSERT_EQ(wc_waits, 0);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(wc_legacy, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
		UT_ASSERT_EQ(request_private_pin(BufferDescriptorGetBuffer(&request_buf)), pins);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
		UT_ASSERT(!LWLockHeldByMe(BufferDescriptorGetContentLock(&request_buf)));
		UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
		UT_ASSERT_EQ(ordinary_leaves, 1);
		complete_idle();
	}
}

UT_TEST(test_resident_X_disk_and_remote_S_X_complete_original_native_owners)
{
	for (unsigned native = 1; native <= 2; native++)
		for (int source = 1; source <= 5; source += source == 1 ? 3 : 1) {
			ClusterGcsFirstFill request;
			RX_REQUIRE(rx_start(&request, native, source));
			RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
			rx_installed(source, 1);
			cluster_gcs_block_first_fill_end(&request);
			complete_idle();
		}
}
UT_TEST(test_resident_X_completed_replay_never_copies_or_commits_twice)
{
	for (int source = 1; source <= 5; source += source == 1 ? 3 : 1) {
		ClusterGcsFirstFill request;
		RX_REQUIRE(rx_start(&request, 2, source));
		RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(rf_run(), RESOURCE_X_APPLY_DUPLICATE);
		rx_installed(source, 1);
		cluster_gcs_block_first_fill_end(&request);
		complete_idle();
	}
}
UT_TEST(test_resident_X_ERROR_before_IO_preserves_old_PI_and_quiets_same_E)
{
	ClusterGcsFirstFill request;
	RX_REQUIRE(rx_start(&request, 2, 4));
	rf_enlarge_error = true;
	UT_ASSERT(rf_catches());
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_ERROR | BM_IO_IN_PROGRESS),
				 BM_VALID);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(disk_reads, 0);
	for (int i = 0; i < BLCKSZ; i++)
		UT_ASSERT_EQ((unsigned char)disk_shared.data[i], 0xA7);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
UT_TEST(test_resident_X_storage_error_retires_only_original_input_IO)
{
	ClusterGcsFirstFill request;
	RX_REQUIRE(rx_start(&request, 2, 1));
	disk_read_error = true;
	UT_ASSERT(rf_catches());
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_ERROR | BM_IO_IN_PROGRESS),
				 BM_IO_ERROR);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
UT_TEST(test_resident_X_ERROR_after_native_commit_finishes_same_C)
{
	for (int source = 1; source <= 5; source += source == 1 ? 3 : 1) {
		ClusterGcsFirstFill request;
		RX_REQUIRE(rx_start(&request, 2, source));
		complete_after_io_error = true;
		UT_ASSERT(rf_catches());
		rx_installed(source, 1);
		cluster_gcs_block_first_fill_end(&request);
		complete_idle();
	}
}
UT_TEST(test_writer_refusal_reports_issued_request_on_master_drift)
{
	rx_writer_start(2, 4);
	reported_predicate = NULL;
	reported_request = issued_request = 0;
	replace_master_after_issue = true;
	UT_ASSERT(rx_prepare(NULL) == NULL);
	replace_master_after_issue = false;
	UT_ASSERT_EQ(wc_failures, 1);
	UT_ASSERT(issued_request != 0);
	UT_ASSERT_EQ(reported_request, issued_request);
	UT_ASSERT_NOT_NULL(reported_predicate);
	if (reported_predicate)
		UT_ASSERT_STR_EQ(reported_predicate, "domain_gate_session");
	UT_ASSERT_EQ(reported_actual, RESOURCE_X_APPLY_STALE);
	complete_idle();
}
UT_TEST(test_writer_refusal_reports_this_native_predicate_without_a_request)
{
	rx_writer_start(2, 4);
	pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_ERROR);
	reported_predicate = NULL;
	reported_request = UINT64_MAX;
	reported_actual = 0;
	UT_ASSERT(rx_prepare(NULL) == NULL);
	UT_ASSERT_EQ(wc_failures, 1);
	UT_ASSERT_NOT_NULL(reported_predicate);
	if (reported_predicate != NULL)
		UT_ASSERT_STR_EQ(reported_predicate, "buffer_io_error");
	UT_ASSERT_EQ(reported_actual, BM_IO_ERROR);
	UT_ASSERT_EQ(reported_request, 0);
	complete_idle();
}

UT_TEST(test_resident_X_identity_refusal_keeps_old_bytes_and_no_C)
{
	for (int n = 0; n < 6; n++) {
		ClusterGcsFirstFill request;
		ClusterPcmOwnEntry own;
		uint32 state;
		RX_REQUIRE(rx_start(&request, 2, 4));
		if (n == 0)
			request_pins = 0;
		if (n == 1)
			request_buf.tag.blockNum++;
		if (n == 2)
			pg_atomic_write_u64(&request_own.reservation_token, request_token + 1);
		if (n == 3)
			pg_atomic_write_u64(&request_own.write_io_generation, 1);
		if (n == 4)
			request_proc.cluster_grd_generation++;
		if (n == 5)
			pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_ERROR);
		own = request_own;
		state = pg_atomic_read_u32(&request_buf.state);
		UT_ASSERT(rf_run() != RESOURCE_X_APPLY_APPLIED);
		request_native_unchanged(&own, state);
		for (int i = 0; i < BLCKSZ; i++)
			UT_ASSERT_EQ((unsigned char)disk_shared.data[i], 0xA7);
		UT_ASSERT_EQ(complete_commits, 0);
		cluster_gcs_block_first_fill_end(&request);
		complete_idle();
	}
}


UT_TEST(test_ordinary_N_PI_X_prepare_activate_and_release_uses_one_full_E)
{
	for (unsigned native = 1; native <= 2; native++)
		for (int source = 1; source <= 5; source += source == 1 ? 3 : 1) {
			ClusterPcmXWriterLedgerEntry *entry;
			rx_writer_start(native, source);
			trace_x_enabled = true;
			trace_x_count = 0;
			entry = rx_prepare(NULL);
			trace_x_enabled = false;
			RX_REQUIRE(trace_x_count == 2);
			UT_ASSERT_NOT_NULL(strstr(trace_x_events[0], "event=X_REQUEST "));
			UT_ASSERT_NOT_NULL(strstr(trace_x_events[1], "event=X_INSTALL "));
			UT_ASSERT_NOT_NULL(strstr(trace_x_events[1], " x_grant_mono_us=7654321\n"));
			{
				char *requested = strstr(trace_x_events[0], " node=");
				char *installed = strstr(trace_x_events[1], " node=");
				char *request_time = strstr(trace_x_events[0], " x_grant_mono_us=");
				char *install_time = strstr(trace_x_events[1], " x_grant_mono_us=");

				RX_REQUIRE(requested && installed && request_time && install_time);
				*request_time = *install_time = '\0';
				UT_ASSERT_EQ(strcmp(requested, installed), 0);
			}
			RX_REQUIRE(entry != NULL);
			UT_ASSERT_EQ(wc_legacy, 0);
			UT_ASSERT_EQ(wc_failures, 0);
			UT_ASSERT_EQ(ordinary_sends, 1);
			UT_ASSERT_EQ(disk_reads, source == 1 ? 1 : 0);
			UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
			LWLockAcquire(BufferDescriptorGetContentLock(&request_buf), LW_EXCLUSIVE);
			UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(entry, true));
			cluster_bufmgr_pcm_x_writer_mark_releasing(entry);
			LWLockRelease(BufferDescriptorGetContentLock(&request_buf));
			cluster_bufmgr_pcm_x_writer_release(entry);
			UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
			UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation + 1);
			complete_idle();
		}
}
UT_TEST(test_first_resident_X_on_clean_zero_generation_page)
{
	static const PGIOAlignedBlock zero_page;
	ClusterPcmXWriterLedgerEntry *entry;
	LWLock *content;

	rx_writer_start(1, 1); /* Pinned N/CURRENT, master grants disk. */
	pg_atomic_write_u64(&request_own.generation, 0);
	pg_atomic_write_u64(&request_own.reservation_token, 0);
	memset(disk_shared.data, 0, BLCKSZ);
	memset(disk_bytes.data, 0, BLCKSZ);
	disk_store();
	ordinary_disk_watermark = 0;
	trace_x_count = 0;
	trace_x_enabled = true;
	entry = rx_prepare(NULL);
	trace_x_enabled = false;
	UT_ASSERT_EQ(ordinary_sends, 1);
	RX_REQUIRE(trace_x_count >= 1);
	UT_ASSERT_NOT_NULL(strstr(trace_x_events[0], " generation=0 token=1 "));
	RX_REQUIRE(entry != NULL);
	UT_ASSERT_EQ(trace_x_count, 2);
	UT_ASSERT_EQ(disk_reads, 1);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(complete_broadcasts, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_XCUR);
	UT_ASSERT(memcmp(disk_shared.data, zero_page.data, BLCKSZ) == 0);
	content = BufferDescriptorGetContentLock(&request_buf);
	LWLockAcquire(content, LW_EXCLUSIVE);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(entry, true));
	cluster_bufmgr_pcm_x_writer_mark_releasing(entry);
	LWLockRelease(content);
	cluster_bufmgr_pcm_x_writer_release(entry);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	complete_idle();
}

UT_TEST(test_ordinary_N_PI_X_cancel_before_decision_quiets_same_request)
{
	rx_writer_start(2, 4);
	ordinary_cancel_at = 1;
	UT_ASSERT(rx_prepare(NULL) == NULL);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(wc_legacy, 0);
	if (ordinary_sends != 1) {
		complete_idle();
		return;
	}

	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_ERROR | BM_IO_IN_PROGRESS),
				 BM_VALID);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose, WAIT_QUIET);
	UT_ASSERT_EQ(disk_reads, 0);
	cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
	complete_idle();
}


UT_TEST(test_X_remote_first_fill_uses_same_image_and_native_X_continuation)
{
	for (int source = 4; source <= 5; source++) {
		ClusterGcsFirstFill request;
		RX_REQUIRE(rx_start(&request, 0, source));
		RESIDENT_REQUIRE_EQ(cluster_bufmgr_pcm_own_acquire_fill_image_exact(
								&request_buf, &request_base, &prepared_episode, &request_admission,
								&prepared_claim),
							RESOURCE_X_APPLY_APPLIED);
		rx_installed(source, 1);
		cluster_gcs_block_first_fill_end(&request);
		complete_idle();
	}
}
UT_TEST(test_ordinary_X_ERROR_after_copy_or_IO_keeps_exact_terminal_responsibility)
{
	for (int cut = 0; cut < 2; cut++) {
		rx_writer_start(2, 4);
		if (cut == 0)
			stage_after_content = rf_error_after_copy;
		else
			complete_after_io_error = true;
		UT_ASSERT(rx_prepare(NULL) == NULL);
		UT_ASSERT_EQ(ordinary_panics, 0);
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(wc_legacy, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
		UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation + cut);
		UT_ASSERT_EQ(request_buf.pcm_state, cut ? PCM_STATE_X : PCM_STATE_N);
		UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
						 & (BM_VALID | BM_IO_ERROR | BM_IO_IN_PROGRESS),
					 cut ? BM_VALID : BM_IO_ERROR);
		cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
		complete_idle();
	}
}
static void
rx_cancel_capacity(void)
{
	pg_re_throw();
}
UT_TEST(test_ordinary_X_cancel_before_enqueue_retires_only_unissued_reservation)
{
	rx_writer_start(2, 4);
	request_ring_locks[1].tranche = 0;
	request_shared.rings[1].count = PGRAC_LMS_OUTBOUND_CAPACITY;
	request_on_sleep = rx_cancel_capacity;
	UT_ASSERT(rx_prepare(NULL) == NULL);
	UT_ASSERT_EQ(ordinary_panics, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_ERROR | BM_IO_IN_PROGRESS),
				 BM_VALID);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.has_acquire_intent, 0);
	cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
	complete_idle();
}
static unsigned rx_native_waits;
static uint64 rx_native_deadline;
static ResourceOwner rx_output_owner;

static void
rx_check_native_slot(ConditionVariable *cv, long timeout, uint32 event)
{
	UT_ASSERT(cv == BufferDescriptorGetIOCV(&request_buf));
	UT_ASSERT(fake_cv_prepared_on == cv);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_NATIVE_SLOT);
	UT_ASSERT(fake_pcm_clock_us < rx_native_deadline);
	UT_ASSERT_EQ(timeout, (long)((rx_native_deadline - fake_pcm_clock_us + 999) / 1000));
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
}

static void
rx_start_foreign_output(void)
{
	uint32 state;

	rx_output_owner = ResourceOwnerCreate(original_io_owner, "original physical output");
	ResourceOwnerEnlargeBufferIOs(rx_output_owner);
	state = stage_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state | BM_DIRTY | BM_IO_IN_PROGRESS);
	ResourceOwnerRememberBufferIO(rx_output_owner, 1);
}

static void
rx_finish_foreign_output(void)
{
	ResourceOwner caller = CurrentResourceOwner;

	UT_ASSERT(!ResourceOwnerHasBufferIO(caller, 1));
	UT_ASSERT(ResourceOwnerHasBufferIO(rx_output_owner, 1));
	CurrentResourceOwner = rx_output_owner;
	ordinary_actual_terminate(&request_buf, true, 0);
	CurrentResourceOwner = caller;
	UT_ASSERT(!ResourceOwnerHasBufferIO(rx_output_owner, 1));
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.write_io_generation), 2);
}

static void
rx_cancel_native_sleep(ConditionVariable *cv, long timeout, uint32 event)
{
	rx_check_native_slot(cv, timeout, event);
	rx_native_waits++;
	pg_re_throw();
}

static bool
rx_freeze_native_sleep(ConditionVariable *cv, long timeout, uint32 event)
{
	unsigned wakes = source_drain_latch_wakes;

	rx_check_native_slot(cv, timeout, event);

	rx_native_waits++;
	rx_hard_gate = false;
	rx_change_gate_before_round();
	UT_ASSERT_EQ(source_drain_latch_wakes, wakes + 1);
	UT_ASSERT(source_drain_woken_latch == &request_proc.procLatch);
	return source_drain_latch_wakes != wakes + 1
		   || source_drain_woken_latch != &request_proc.procLatch;
}

static ClusterBufmgrFirstFill rx_other_gp;

/* The full backend installs this leaf in InitBufferPool. The fixture owns
 * one native descriptor and its actual BufferIOCVArray entry. */
static void
rx_gp_published(int id)
{
	UT_ASSERT_EQ(id, request_buf.buf_id);
	UT_ASSERT((pg_atomic_read_u32(&request_buf.state) & BM_LOCKED) == 0);
	ConditionVariableBroadcast(BufferDescriptorGetIOCV(&request_buf));
}

static void
rx_return_gp_during_sleep(ConditionVariable *cv, long timeout, uint32 event)
{
	rx_check_native_slot(cv, timeout, event);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	fake_cv_watch = cv;
	fake_cv_watch_broadcasts = 0;
	rx_other_gp.token++;
	UT_ASSERT(!cluster_bufmgr_first_fill_abort_unissued(&rx_other_gp));
	UT_ASSERT_EQ(fake_cv_watch_broadcasts, 0);
	rx_other_gp.token--;
	UT_ASSERT(cluster_bufmgr_first_fill_abort_unissued(&rx_other_gp));
	UT_ASSERT(fake_cv_watch_broadcasts > 0 && fake_cv_signaled);
	fake_cv_watch = NULL;
	rx_native_waits++;
}

UT_TEST(test_ordinary_X_resumes_on_original_native_GP_abort)
{
	ClusterPcmXWriterLedgerEntry *writer;
	void (*saved_wake)(int) = cluster_pcm_native_wakeup_hook;
	uint64 deadline;

	rx_writer_start(1, 1);
	memset(&rx_other_gp, 0, sizeof(rx_other_gp));
	rx_other_gp.buf = &request_buf;
	rx_other_gp.resident = true;
	rx_other_gp.owner = CurrentResourceOwner;
	rx_other_gp.backend_id = MyBackendId;
	rx_other_gp.backend_generation = MyProc->cluster_grd_generation;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &rx_other_gp.base),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_begin_x_reservation(&request_buf, &rx_other_gp.base,
															&rx_other_gp.token),
				 CLUSTER_PCM_OWN_OK);
	rx_native_waits = wc_waits = 0;
	cluster_pcm_native_wakeup_hook = rx_gp_published;
	fake_cv_sleep_hook = rx_return_gp_during_sleep;
	rx_native_deadline = deadline = fake_pcm_clock_us + 37000;
	writer = rx_prepare_until(NULL, &deadline);
	UT_ASSERT_EQ(deadline, rx_native_deadline);
	cluster_pcm_native_wakeup_hook = saved_wake;
	UT_ASSERT(writer != NULL);
	UT_ASSERT_EQ(rx_native_waits, 1);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	if (writer != NULL)
		cluster_bufmgr_pcm_x_writer_clear(writer);
	complete_idle();
}

UT_TEST(test_ordinary_X_cancel_waiting_for_another_native_IO_never_aborts_it)
{
	ClusterPcmOwnEntry before;
	uint32 state;
	uint64 deadline;
	rx_writer_start(2, 1);
	rx_start_foreign_output();
	before = request_own;
	state = pg_atomic_read_u32(&request_buf.state);
	rx_native_waits = 0;
	fake_cv_sleep_hook = rx_cancel_native_sleep;
	rx_native_deadline = deadline = fake_pcm_clock_us + 23000;
	UT_ASSERT(rx_prepare_until(NULL, &deadline) == NULL);
	UT_ASSERT_EQ(deadline, rx_native_deadline);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(ordinary_panics, 0);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(rx_native_waits, 1);
	request_native_unchanged(&before, state);
	rx_finish_foreign_output();
	cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
	complete_idle();
}
UT_TEST(test_ordinary_X_barrier_refusal_waiting_for_existing_owner_leaves_no_ledger)
{
	bool barrier = false;
	PROC_HDR header = { 0 };
	PROC_HDR *saved_header = ProcGlobal;
	uint32 *saved_event = my_wait_event_info;
	uint64 deadline;

	rx_writer_start(2, 1);
	rx_start_foreign_output();
	header.allProcs = &request_proc;
	header.allProcCount = 1;
	ProcGlobal = &header;
	my_wait_event_info = (uint32 *)&request_proc.wait_event_info;
	rx_native_waits = 0;
	rx_slot_sleep = rx_freeze_native_sleep;
	rx_native_deadline = deadline = fake_pcm_clock_us + 41000;
	UT_ASSERT(rx_prepare_until(&barrier, &deadline) == NULL);
	rx_slot_sleep = NULL;
	ProcGlobal = saved_header;
	my_wait_event_info = saved_event;
	UT_ASSERT(barrier);
	UT_ASSERT_EQ(deadline, rx_native_deadline);
	UT_ASSERT_EQ(rx_native_waits, 1);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.write_io_generation), 1);
	rx_finish_foreign_output();
	complete_idle();
}
/* StartBufferIO publishes the odd generation and BM_IO_IN_PROGRESS in
 * one header unlock. With the bit absent there is no writer to wake us. */
UT_TEST(test_ordinary_X_refuses_orphaned_output_generation_without_wait)
{
	ClusterPcmOwnEntry before;
	uint32 state;

	rx_writer_start(2, 1);
	pg_atomic_write_u64(&request_own.write_io_generation, 1);
	before = request_own;
	state = pg_atomic_read_u32(&request_buf.state);
	reported_predicate = NULL;
	UT_ASSERT(rx_prepare(NULL) == NULL);
	UT_ASSERT_EQ(wc_failures, 1);
	UT_ASSERT_STR_EQ(reported_predicate, "output_io_in_progress");
	UT_ASSERT_EQ(reported_actual, 0);
	UT_ASSERT_EQ(reported_expected, BM_IO_IN_PROGRESS);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	request_native_unchanged(&before, state);
	cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
	complete_idle();
}
UT_TEST(test_resident_X_C_callback_and_authenticated_ACK_retire_independently)
{
	for (int source = 1; source <= 5; source += source == 1 ? 3 : 1)
		for (int order = 0; order < 2; order++) {
			ClusterGcsFirstFill request;
			ResourceXIntentSlot slot;
			RX_REQUIRE(rx_start(&request, 2, source));
			/* Complete the actual REQUEST ticket before testing the independent
			 * installed-notice callback and master-consumption debts. */
			UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.send.pending, 1);
			cluster_lms_outbound_resource_x_send_complete(&ordinary_material.ticket, true);
			UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.send.pending, 0);
			RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
			slot = qn_stage();
			if (order == 0) {
				UT_ASSERT_EQ(rf_ack(false), RESOURCE_X_APPLY_APPLIED);
				UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
					&slot, true, ++fake_pcm_clock_us));
			} else {
				UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
					&slot, true, ++fake_pcm_clock_us));
				UT_ASSERT_EQ(rf_ack(false), RESOURCE_X_APPLY_APPLIED);
			}
			UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
						 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
			UT_ASSERT(!qn_probe(&slot));
			UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
			UT_ASSERT_EQ(ordinary_sends, 1);
			UT_ASSERT_EQ(disk_reads, source == 1 ? 1 : 0);
			cluster_gcs_block_first_fill_end(&request);
			complete_idle();
		}
}


UT_TEST(test_old_completed_X_cleanup_never_revalidates_successor_local_writes)
{
	for (int native = 2; native <= 3; native++)
		for (int settled = 0; settled < 2; settled++) {
			ClusterGcsFirstFill request;
			ClusterPcmXWriterLedgerEntry *entry;
			ClusterPcmOwnEntry own;
			uint32 state;
			PGIOAlignedBlock before;
			volatile bool caught = false;
			RX_REQUIRE(rx_start(&request, native, native == 3 ? 6 : 4));
			if (native == 3)
				rx_local_bytes();
			RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
			if (settled) {
				ResourceXIntentSlot slot = qn_stage();
				UT_ASSERT_EQ(rf_ack(false), RESOURCE_X_APPLY_APPLIED);
				UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
					&slot, true, ++fake_pcm_clock_us));
			}
			wc_r4 = 77;
			wc_path = RESOURCE_X_WRITER_TARGET;
			wc_master = 0;
			wc_session_id = 31;
			wc_unavailable = 0;
			wc_object_enabled = false;
			MemSet(cluster_bufmgr_pcm_x_writer_ledger, 0,
				   sizeof(cluster_bufmgr_pcm_x_writer_ledger));
			entry = rx_prepare(NULL);
			RX_REQUIRE(entry != NULL);
			LWLockAcquire(BufferDescriptorGetContentLock(&request_buf), LW_EXCLUSIVE);
			RX_REQUIRE(cluster_bufmgr_pcm_x_writer_activate(entry, true));
			disk_shared.data[BLCKSZ - 1] ^= 1;
			pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY | BM_JUST_DIRTIED);
			cluster_bufmgr_pcm_x_writer_mark_releasing(entry);
			LWLockRelease(BufferDescriptorGetContentLock(&request_buf));
			cluster_bufmgr_pcm_x_writer_release(entry);
			own = request_own;
			state = pg_atomic_read_u32(&request_buf.state);
			memcpy(before.data, disk_shared.data, BLCKSZ);
			PG_TRY();
			{
				cluster_bufmgr_acquire_resident_scope_cleanup(&request_buf, &request_base,
															  &prepared_episode, &prepared_claim);
			}
			PG_CATCH();
			{
				caught = true;
			}
			PG_END_TRY();
			UT_ASSERT(!caught);
			request_native_unchanged(&own, state);
			UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) == 0);
			UT_ASSERT_EQ(ordinary_sends, 1);
			cluster_gcs_block_first_fill_end(&request);
			complete_idle();
		}
}

UT_TEST(test_X_handoff_observer_requires_original_E_and_existing_shared_handoff)
{
	ClusterGcsFirstFill request;
	ResourceXDeliveryClaim wrong;
	ResourceXDecodedAcquireIntent episode;
	ClusterPcmOwnEntry own;
	uint32 state;
	RX_REQUIRE(rx_start(&request, 2, 4));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_read_handed_off_exact(
					 &prepared_claim, &prepared_episode),
				 RESOURCE_X_APPLY_BAD_STATE);
	RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_read_handed_off_exact(
					 &prepared_claim, &prepared_episode),
				 RESOURCE_X_APPLY_APPLIED);
	own = request_own;
	state = pg_atomic_read_u32(&request_buf.state);
	for (int n = 0; n < 4; n++) {
		wrong = prepared_claim;
		episode = prepared_episode;
		if (n == 0)
			wrong.executor_sequence++;
		if (n == 1)
			wrong.observation.request.master_session_incarnation++;
		if (n == 2)
			episode.backend_generation++;
		if (n == 3)
			wrong.target.reservation_token++;
		UT_ASSERT(
			cluster_pcm_lock_resource_x_requester_acquire_read_handed_off_exact(&wrong, &episode)
			!= RESOURCE_X_APPLY_APPLIED);
		request_native_unchanged(&own, state);
	}
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
UT_TEST(test_resident_X_mismatched_PI_WAL_retains_bytes_carrier_and_same_prepared_E)
{
	ClusterGcsFirstFill request;
	ClusterPageWalBindingV1 wal;
	ClusterPcmOwnEntry own;
	uint32 state;
	wal = local_pi_setup(make_tag(850));
	RX_REQUIRE(rx_start(&request, 2, 4));
	wal.identity.locator = BufTagGetRelFileLocator(&request_base.tag);
	wal.identity.forknum = request_base.tag.forkNum;
	wal.identity.blockno = request_base.tag.blockNum;
	wal.source.claim.identity.origin_node_id = cluster_node_id;
	wal.source.claim.identity.origin_thread_id = cluster_node_id + 1;
	wal.source.claim.identity.origin_owner_incarnation = cluster_qvotec_get_self_incarnation();
	local_pi_writer = wal.source;
	local_pi_writer_ready = true;
	RX_REQUIRE(cluster_pcm_local_pi_record_first_v1(request_base.tag, &wal, &wal));
	own = request_own;
	state = pg_atomic_read_u32(&request_buf.state);
	/* This buffer is filled with 0xA7; its page header disagrees with the
	 * newly recorded local WAL. There is no outstanding transport owner. */
	UT_ASSERT(PageGetLSN((Page)disk_shared.data) != wal.record_start);
	UT_ASSERT_EQ(rf_run(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	request_native_unchanged(&own, state);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_PREPARED);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 0);
	for (int i = 0; i < BLCKSZ; i++)
		UT_ASSERT_EQ((unsigned char)disk_shared.data[i], 0xA7);
	cluster_bufmgr_acquire_resident_scope_cleanup(&request_buf, &request_base, &prepared_episode,
												  &prepared_claim);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
UT_TEST(test_ordinary_X_ERROR_inside_admitted_enqueue_quiets_original_E)
{
	rx_writer_start(2, 4);
	ordinary_send_error = true;
	UT_ASSERT(rx_prepare(NULL) == NULL);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(ordinary_panics, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose, WAIT_QUIET);
	UT_ASSERT_EQ(disk_reads, 0);
	cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
	complete_idle();
}

/* The local current stays in place: the original pinned S is the source,
 * while independently encoded master/other-holder evidence is still real. */
static void
rx_local_bytes(void)
{
	memcpy(disk_shared.data, disk_bytes.data, BLCKSZ);
}
static void
rx_local_installed(uint32 original_state)
{
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_XCUR);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation + 1);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), request_base.reservation_token + 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state) & CLUSTER_PCM_OWN_SEMANTIC_BUF_STATE_MASK,
				 original_state);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.writer_activation_token), 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.resource_x_activation_generation), 0);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_io_calls, 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE);
}
UT_TEST(test_local_S_X_current_completes_without_disk_copy_or_input_IO)
{
	ClusterGcsFirstFill request;
	RX_REQUIRE(rx_start(&request, 3, 6));
	rx_local_bytes();
	RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
	rx_local_installed(BM_TAG_VALID | BM_VALID);
	UT_ASSERT_EQ(rf_run(), RESOURCE_X_APPLY_DUPLICATE);
	rx_local_installed(BM_TAG_VALID | BM_VALID);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}

/* Standalone LOG capture has no backend error stack. */
int
errdetail_log_pending_error(void)
{
	return 0;
}

static void
rx_expect_recycle_debt(const ResourceXAcquisitionRef *ref, uint64 r4,
					   const ClusterPcmOwnSnapshot *pcm, const char *reason)
{
	struct StopPcmEntryLayout *entry = request_entry();
	ResourceXLocalOwnerHandle handle;

	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_itl_recycle_begin_exact(
					 ref, entry->resource_x_bootstrap_round.master_session_incarnation, r4,
					 pcm->generation, pcm->reservation_token, MyProc->pgprocno, fake_pcm_clock_us,
					 &handle),
				 RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_NOT_NULL(strstr(fake_round_detail, reason));
	UT_ASSERT_EQ(handle.owner_generation, 0);
	UT_ASSERT_EQ(entry->resource_x_local_owner.state, 0);
}

enum RxInstallCompletion { RX_REQUEST_SENT, RX_NOTICE_SENT, RX_NOTICE_ACK };

static ClusterPageWalBindingV1 rx_keeper_binding;
static ClusterPcmLocalPiSnapshotV1 rx_keeper;

static void
rx_deliver_registered_keeper(void)
{
	UT_ASSERT(ordinary_evidence_begin(&ordinary_material, 6));
	ordinary_material.decision.body.acquire_decision.pi_holders_bitmap |= UINT32_C(1)
																		  << cluster_node_id;
	UT_ASSERT(evidence_wire(&ordinary_material.decision));
	ordinary_material.witness = evidence_witness(&ordinary_material.decision, 3);
	prepared_episode = ordinary_material.request.body.acquire_intent;
	input_observation = ordinary_active->observation;
	input_grant = ordinary_material.decision;
	input_grant.common.sender_connection_generation = PGRAC_RESOURCE_X_RETAINED_SENDER_GENERATION;
	UT_ASSERT(evidence_wire(&input_grant));
	input_complete(&ordinary_material, 6);
	auth_peer_boot = 31;
}

enum RxKeeperCase { RX_NO_KEEPER, RX_REGISTERED_KEEPER, RX_UNREGISTERED_KEEPER };

static void
rx_test_recycle(const enum RxInstallCompletion completions[3], BlockNumber block, uint64 generation,
				uint64 token, enum RxKeeperCase keeper)
{
	ClusterPcmXWriterLedgerEntry *writer;
	ClusterPcmResourceXBootstrapRound *round;
	ResourceXLocalOwnerHandle handle = { 0 };
	ClusterPcmOwnSnapshot pcm;
	ResourceXDecodedFrame release;
	ResourceXAcquisitionRef ref;
	uint64 r4_generation;
	bool prior_trace = cluster_trace_tx_identity;
	bool prior_capture = fake_capture_round_log;
	ResourceXApplyResult evict;
	ResourceXApplyResult result;
	uint32 hdr;
	struct StopPcmEntryLayout *entry;

	if (keeper != RX_NO_KEEPER)
		rx_keeper_binding = local_pi_setup(make_tag(block));
	rx_writer_start(3, 6);
	rx_local_bytes();
	hdr = stage_header_lock(&request_buf);
	request_buf.tag.spcOid = 1663;
	request_buf.tag.dbOid = 5;
	request_buf.tag.relNumber = 16389;
	request_buf.tag.blockNum = block;
	request_base.tag = request_prepared.common.logical_assertion.resource = request_buf.tag;
	request_base.generation = generation - 1;
	request_base.reservation_token = token - 1;
	pg_atomic_write_u64(&request_own.generation, generation - 1);
	pg_atomic_write_u64(&request_own.reservation_token, token - 1);
	UnlockBufHdr(&request_buf, hdr);
	if (keeper == RX_REGISTERED_KEEPER)
		ordinary_delivery_transport = rx_deliver_registered_keeper;
	writer = rx_prepare(NULL);
	RX_REQUIRE(writer != NULL);
	LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
	RX_REQUIRE(cluster_bufmgr_pcm_x_writer_activate(writer, true));
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &pcm), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(pcm.generation, generation);
	UT_ASSERT_EQ(pcm.reservation_token, token);
	UT_ASSERT_EQ(pcm.flags, 0);
	entry = request_entry();
	round = &entry->resource_x_bootstrap_round;
	ref = writer->authority.ref;
	r4_generation = writer->authority.r4_record_generation;
	/* Release the original writer before running its REQUEST and installation callbacks. */
	result = cluster_pcm_lock_resource_x_itl_recycle_begin_exact(
		&ref, round->master_session_incarnation, r4_generation, pcm.generation,
		pcm.reservation_token, MyProc->pgprocno, fake_pcm_clock_us, &handle);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_BAD_STATE);
	cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
	LWLockRelease(writer->content_lock);
	cluster_bufmgr_pcm_x_writer_release(writer);
	{
		ResourceXIntentSlot notice = qn_stage();

		for (int i = 0; i < 3; i++) {
			switch (completions[i]) {
			case RX_REQUEST_SENT:
				cluster_lms_outbound_resource_x_send_complete(&ordinary_material.ticket, true);
				break;
			case RX_NOTICE_SENT:
				RX_REQUIRE(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
					&notice, true, ++fake_pcm_clock_us));
				break;
			case RX_NOTICE_ACK:
				RX_REQUIRE(rf_ack(false) == RESOURCE_X_APPLY_APPLIED);
				break;
			}
			if (i < 2)
				UT_ASSERT_EQ(cluster_pcm_lock_resource_x_itl_recycle_begin_exact(
								 &ref, round->master_session_incarnation, r4_generation,
								 pcm.generation, pcm.reservation_token, MyProc->pgprocno,
								 fake_pcm_clock_us, &handle),
							 RESOURCE_X_APPLY_BAD_STATE);
		}
		if (completions[2] == RX_REQUEST_SENT) {
			uint64 before = fake_pcm_clock_us;
			uint32 cursor = 0;

			/* The last REQUEST callback releases transport. Its installed
			 * receipt is still CONSUMED until the LMS settles this entry. */
			UT_ASSERT_EQ(round->delivery_executor_purpose,
						 RESOURCE_X_DELIVERY_ACQUIRE_READ_CONSUMED);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_itl_recycle_begin_exact(
							 &ref, round->master_session_incarnation, r4_generation, pcm.generation,
							 pcm.reservation_token, MyProc->pgprocno, fake_pcm_clock_us, &handle),
						 RESOURCE_X_APPLY_BAD_STATE);
			UT_ASSERT_EQ(handle.owner_generation, 0);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_ready_intent_probe_exact(&request_buf.tag,
																			  &cursor, &notice),
						 RESOURCE_X_INTENT_PROBE_COMPLETE);
			UT_ASSERT_EQ(fake_pcm_clock_us, before);
		}
	}
	UT_ASSERT_EQ(round->send.pending, 0);
	UT_ASSERT_EQ(round->delivery_executor_purpose, RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
	if (keeper != RX_NO_KEEPER) {
		uint64 before = fake_pcm_clock_us;

		rx_keeper_binding.identity.locator = BufTagGetRelFileLocator(&pcm.tag);
		rx_keeper_binding.identity.blockno = block;
		rx_keeper_binding.source.claim.identity.origin_node_id = cluster_node_id;
		rx_keeper_binding.source.claim.identity.origin_thread_id = cluster_node_id + 1;
		rx_keeper_binding.source.claim.identity.origin_owner_incarnation
			= cluster_qvotec_get_self_incarnation();
		local_pi_writer = rx_keeper_binding.source;
		local_pi_writer_ready = true;
		RX_REQUIRE(cluster_pcm_local_pi_record_v1(pcm.tag, &rx_keeper_binding));
		RX_REQUIRE(cluster_pcm_local_pi_snapshot_v1(pcm.tag, &rx_keeper));
		pi_receipt_valid = local_pi_covered = true;
		pi_storage_receipt_valid = false;
		pi_ack_available = UINT32_C(1) << cluster_node_id;
		pi_ack_cut = pi_receipt_cut;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_itl_recycle_begin_exact(
						 &ref, round->master_session_incarnation, r4_generation, pcm.generation,
						 pcm.reservation_token, MyProc->pgprocno, before, &handle),
					 RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(handle.owner_generation, 0);
		UT_ASSERT(!cluster_pcm_local_pi_retire_v1(&rx_keeper, (void *)&pi_receipt_fixture, NULL,
												  NULL, 0, NULL));
		UT_ASSERT(cluster_pcm_local_pi_retire_v1(&rx_keeper, (void *)&pi_receipt_fixture, NULL,
												 NULL, 0, pi_acks[cluster_node_id]));
		UT_ASSERT_EQ(fake_pcm_clock_us, before);
	}
	/* Replay each component of a different identity against the settled receipt. */
	{
		static const struct {
			uint8 request, session, r4, generation, token;
		} drift[] = { { .request = 1 },
					  { .session = 1 },
					  { .r4 = 1 },
					  { .generation = 1 },
					  { .token = 1 } };

		for (size_t i = 0; i < lengthof(drift); i++) {
			ResourceXAcquisitionRef other = ref;

			other.acquisition_generation += drift[i].request;
			result = cluster_pcm_lock_resource_x_itl_recycle_begin_exact(
				&other, round->master_session_incarnation + drift[i].session,
				r4_generation + drift[i].r4, pcm.generation + drift[i].generation,
				pcm.reservation_token + drift[i].token, MyProc->pgprocno, fake_pcm_clock_us,
				&handle);
			UT_ASSERT(result != RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(handle.owner_generation, 0);
			UT_ASSERT_EQ(entry->resource_x_local_owner.state, 0);
		}
	}
	fake_capture_round_log = true;
	cluster_trace_tx_identity = true;
	pg_atomic_write_u32(&entry->transport_refcount, 1);
	rx_expect_recycle_debt(&ref, r4_generation, &pcm, "PGRAC_REASON=transport_reference");
	pg_atomic_write_u32(&entry->transport_refcount, 0);
	pg_atomic_write_u32(&entry->pi_holders_bitmap, 1);
	rx_expect_recycle_debt(&ref, r4_generation, &pcm, "PGRAC_REASON=pi_responsibility");
	pg_atomic_write_u32(&entry->pi_holders_bitmap, 0);
	entry->local_pi_first.source_flags = 1;
	rx_expect_recycle_debt(&ref, r4_generation, &pcm, "PGRAC_REASON=pi_responsibility");
	entry->local_pi_first.source_flags = 0;
	entry->pending_x_requester_node = 2;
	rx_expect_recycle_debt(&ref, r4_generation, &pcm, "PGRAC_REASON=directory_work_pending");
	entry->pending_x_requester_node = -1;
	result = cluster_pcm_lock_resource_x_itl_recycle_begin_exact(
		&ref, round->master_session_incarnation, r4_generation, pcm.generation,
		pcm.reservation_token, MyProc->pgprocno, fake_pcm_clock_us, &handle);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_NOT_NULL(strstr(fake_round_detail, "PGRAC_REASON=settled_delivery result=0"));
	{
		char expected_tag[64];

		snprintf(expected_tag, sizeof(expected_tag), "tag=1663/5/16389/0/%u ", block);
		UT_ASSERT_NOT_NULL(strstr(fake_round_detail, expected_tag));
	}
	cluster_trace_tx_identity = prior_trace;
	fake_capture_round_log = prior_capture;
	if (result == RESOURCE_X_APPLY_APPLIED) {
		ResourceXLocalOwnerHandle second;

		UT_ASSERT_EQ(entry->resource_x_local_owner.handle.owner_generation,
					 handle.owner_generation);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_itl_recycle_begin_exact(
						 &ref, round->master_session_incarnation, r4_generation, pcm.generation,
						 pcm.reservation_token, MyProc->pgprocno, fake_pcm_clock_us, &second),
					 RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_itl_recycle_finish_exact(&handle, fake_pcm_clock_us),
			RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(entry->resource_x_local_owner.state, 0);
		UT_ASSERT_EQ(round->delivery_executor_purpose, RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
	}
	/* The control claims the same local owner with the existing settled-X
	 * eviction proof. Return it without emitting a release or changing PCM. */
	evict = cluster_pcm_lock_resource_x_target_evict_prepare_exact(
		&pcm.tag, round->current_master_node, round->resource_formation,
		round->master_session_incarnation, r4_generation, pcm.generation, pcm.reservation_token,
		round->requester_sender_connection_generation, MyProc->pgprocno, &release, &handle);
	UT_ASSERT_EQ(evict, RESOURCE_X_APPLY_APPLIED);
	if (evict == RESOURCE_X_APPLY_APPLIED)
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_target_evict_abort_exact(&handle),
					 RESOURCE_X_APPLY_APPLIED);
	complete_idle();
}

UT_TEST(test_main788_recycle_requires_the_exact_settled_installation)
{
	static const enum RxInstallCompletion orders[][3]
		= { { RX_REQUEST_SENT, RX_NOTICE_ACK, RX_NOTICE_SENT },
			{ RX_REQUEST_SENT, RX_NOTICE_SENT, RX_NOTICE_ACK },
			{ RX_NOTICE_ACK, RX_NOTICE_SENT, RX_REQUEST_SENT } };

	for (size_t i = 0; i < lengthof(orders); i++)
		rx_test_recycle(orders[i], 788, 4, 5, RX_NO_KEEPER);
	/* A15/N0 requester_handoff. */
	rx_test_recycle(orders[2], 10, 17, 25, RX_NO_KEEPER);
	rx_test_recycle(orders[1], 313, 21, 34, RX_REGISTERED_KEEPER);
	rx_test_recycle(orders[1], 313, 21, 34, RX_UNREGISTERED_KEEPER);
	/* A16/N0 PID 6180. The source recorded PI debt, not its bitmap. */
	rx_test_recycle(orders[1], 836, 93, 158, RX_REGISTERED_KEEPER);
	rx_test_recycle(orders[1], 836, 93, 158, RX_UNREGISTERED_KEEPER);
}

UT_TEST(test_ordinary_S_X_uses_original_current_and_one_writer_cover)
{
	bool barrier = false;
	ClusterPcmXWriterLedgerEntry *entry;
	rx_writer_start(3, 6);
	rx_local_bytes();
	entry = rx_prepare(&barrier);
	RX_REQUIRE(entry != NULL);
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT(!barrier);
	rx_local_installed(BM_TAG_VALID | BM_VALID);
	LWLockAcquire(entry->content_lock, LW_EXCLUSIVE);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(entry, true));
	cluster_bufmgr_pcm_x_writer_mark_releasing(entry);
	LWLockRelease(entry->content_lock);
	cluster_bufmgr_pcm_x_writer_release(entry);
	UT_ASSERT_EQ(ordinary_sends, 1);
	complete_idle();
}
UT_TEST(test_ordinary_S_X_cancel_waiting_for_decision_preserves_old_S)
{
	bool barrier = false;
	rx_writer_start(3, 6);
	rx_local_bytes();
	ordinary_cancel_at = 1;
	UT_ASSERT(rx_prepare(&barrier) == NULL);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_io_calls, 0);
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
	complete_idle();
}
UT_TEST(test_local_S_X_native_identity_refusal_keeps_original_current_and_no_C)
{
	ClusterGcsFirstFill request;
	ClusterPcmOwnEntry own;
	uint32 state;
	RX_REQUIRE(rx_start(&request, 3, 6));
	rx_local_bytes();
	request_proc.cluster_grd_generation++;
	own = request_own;
	state = pg_atomic_read_u32(&request_buf.state);
	UT_ASSERT(rf_run() != RESOURCE_X_APPLY_APPLIED);
	request_native_unchanged(&own, state);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_io_calls, 0);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}

static void
rx_local_pre_C_error(void)
{
	if (request_buf.pcm_state == PCM_STATE_S
		&& request_entry()->resource_x_bootstrap_round.delivery_executor_purpose
			   == RESOURCE_X_DELIVERY_ACQUIRE_EXECUTING) {
		stage_after_content = NULL;
		pg_re_throw();
	}
}
static void
rx_local_armed_error(void)
{
	if (request_buf.pcm_state == PCM_STATE_S
		&& request_entry()->resource_x_bootstrap_round.delivery_executor_purpose
			   == RESOURCE_X_DELIVERY_ACQUIRE_READ_ARMED) {
		rx_native_boundary = NULL;
		pg_re_throw();
	}
}
static void
rx_local_post_commit_error(void)
{
	if (request_buf.pcm_state == PCM_STATE_X
		&& cluster_pcm_own_gen_get(0) == prepared_episode.base_generation + 1) {
		rx_native_boundary = NULL;
		pg_re_throw();
	}
}
UT_TEST(test_local_S_X_preserves_dirty_current_and_passive_pins)
{
	ClusterPcmXWriterLedgerEntry *entry;
	rx_writer_start(3, 6);
	rx_local_bytes();
	pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED
												   | (BUF_REFCOUNT_ONE * 2));
	entry = rx_prepare(NULL);
	RX_REQUIRE(entry != NULL);
	rx_local_installed(BM_TAG_VALID | BM_VALID | BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED);
	UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&request_buf.state)), 3);
	cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
	complete_idle();
}
UT_TEST(test_local_S_X_content_reader_wait_precedes_reservation_and_request)
{
	ClusterPcmXWriterLedgerEntry *entry;
	rx_writer_start(3, 6);
	rx_local_bytes();
	fake_lwlock_conditional_fail_once = true;
	entry = rx_prepare(NULL);
	RX_REQUIRE(entry != NULL);
	UT_ASSERT_EQ(wc_waits, 1);
	rx_local_installed(BM_TAG_VALID | BM_VALID);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), request_base.reservation_token + 1);
	cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
	complete_idle();
}
UT_TEST(test_local_S_X_ERROR_before_C_quiets_same_E_without_IO_or_old_S_loss)
{
	ClusterGcsFirstFill request;
	RX_REQUIRE(rx_start(&request, 3, 6));
	rx_local_bytes();
	stage_after_content = rx_local_pre_C_error;
	UT_ASSERT(rf_catches());
	UT_ASSERT_EQ(ordinary_panics, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_SCUR);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_UNARMED_QUIET);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_io_calls, 0);
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
UT_TEST(test_local_S_X_ERROR_after_native_commit_completes_original_X)
{
	ClusterGcsFirstFill request;
	RX_REQUIRE(rx_start(&request, 3, 6));
	rx_local_bytes();
	rx_native_boundary = rx_local_post_commit_error;
	UT_ASSERT(rf_catches());
	UT_ASSERT_EQ(ordinary_panics, 0);
	rx_local_installed(BM_TAG_VALID | BM_VALID);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
UT_TEST(test_ordinary_S_X_nested_ERROR_observes_original_unarmed_armed_or_completed_owner)
{
	for (int cut = 0; cut < 3; cut++) {
		rx_writer_start(3, 6);
		rx_local_bytes();
		if (cut == 0)
			stage_after_content = rx_local_pre_C_error;
		else
			rx_native_boundary = cut == 1 ? rx_local_armed_error : rx_local_post_commit_error;
		UT_ASSERT(rx_prepare(NULL) == NULL);
		UT_ASSERT_EQ(ordinary_panics, 0);
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(wc_legacy, 0);
		if (cut < 2) {
			UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation);
			UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
			UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
			UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
			UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_SCUR);
			UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
						 cut == 0 ? RESOURCE_X_DELIVERY_ACQUIRE_UNARMED_QUIET
								  : RESOURCE_X_DELIVERY_ACQUIRE_READ_QUIET);
		} else
			rx_local_installed(BM_TAG_VALID | BM_VALID);
		UT_ASSERT_EQ(disk_reads, 0);
		UT_ASSERT_EQ(complete_io_calls, 0);
		UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
		cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
		complete_idle();
	}
}
UT_TEST(test_local_S_X_C_callback_and_master_ACK_are_independent_debts)
{
	for (int order = 0; order < 2; order++) {
		ClusterGcsFirstFill request;
		ResourceXIntentSlot slot;
		RX_REQUIRE(rx_start(&request, 3, 6));
		rx_local_bytes();
		/* Complete the actual REQUEST ticket before testing the independent
		 * installed-notice callback and master-consumption debts. */
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.send.pending, 1);
		cluster_lms_outbound_resource_x_send_complete(&ordinary_material.ticket, true);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.send.pending, 0);
		RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
		slot = qn_stage();
		if (order == 0) {
			UT_ASSERT_EQ(rf_ack(false), RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
				&slot, true, ++fake_pcm_clock_us));
		} else {
			UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
				&slot, true, ++fake_pcm_clock_us));
			UT_ASSERT_EQ(rf_ack(false), RESOURCE_X_APPLY_APPLIED);
		}
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
		UT_ASSERT(!qn_probe(&slot));
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
		UT_ASSERT_EQ(ordinary_sends, 1);
		cluster_gcs_block_first_fill_end(&request);
		complete_idle();
	}
}
UT_TEST(test_local_S_X_requires_other_holder_witness_before_preparation)
{
	ClusterGcsFirstFill request;
	ResourceXRequesterJoinSnapshot join;
	resident_start(&request, 3);
	ordinary_profile = 6;
	RESIDENT_REQUIRE_EQ(cluster_gcs_block_acquire_begin(&request_buf, &request_base, request_token,
														RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X,
														&request),
						RESOURCE_X_APPLY_APPLIED);
	fake_cv_prepare_hook = NULL;
	RX_REQUIRE(ordinary_evidence_begin(&ordinary_material, 6));
	prepared_episode = ordinary_material.request.body.acquire_intent;
	input_observation = request.observation;
	input_grant = ordinary_material.decision;
	input_grant.common.sender_connection_generation = PGRAC_RESOURCE_X_RETAINED_SENDER_GENERATION;
	RX_REQUIRE(evidence_wire(&input_grant));
	RX_REQUIRE(evidence_accept(&ordinary_material.decision, &join));
	UT_ASSERT((join.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE) == 0);
	UT_ASSERT(claim_get() != RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	RX_REQUIRE(evidence_accept(&ordinary_material.witness, &join));
	RESIDENT_REQUIRE_EQ(claim_get(), RESOURCE_X_APPLY_APPLIED);
	RESIDENT_REQUIRE_EQ(cluster_bufmgr_pcm_own_acquire_stage_begin_exact(
							&request_buf, &request_base, request_token, RESOURCE_X_ACQUIRE_RESIDENT,
							&request_admission, &acquire_claim, &prepared_claim),
						RESOURCE_X_APPLY_APPLIED);
	cluster_enabled = cluster_shared_config = true;
	cluster_page_wal_shmem_init();
	auth_peer_boot = 31;
	rx_local_bytes();
	RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
	rx_local_installed(BM_TAG_VALID | BM_VALID);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}

UT_TEST(test_local_S_X_cancel_before_or_inside_enqueue_keeps_original_S)
{
	for (int cut = 0; cut < 4; cut++) {
		uint32 semantic = BM_TAG_VALID | BM_VALID;
		rx_writer_start(3, 6);
		rx_local_bytes();
		if (cut >= 2) {
			semantic |= BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED;
			pg_atomic_fetch_or_u32(&request_buf.state, semantic);
		}
		if ((cut & 1) == 0) {
			request_ring_locks[1].tranche = 0;
			request_shared.rings[1].count = PGRAC_LMS_OUTBOUND_CAPACITY;
			request_on_sleep = rx_cancel_capacity;
		} else
			ordinary_send_error = true;
		UT_ASSERT(rx_prepare(NULL) == NULL);
		UT_ASSERT_EQ(ordinary_panics, 0);
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(wc_legacy, 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_SCUR);
		UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
						 & CLUSTER_PCM_OWN_SEMANTIC_BUF_STATE_MASK,
					 semantic);
		UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
		UT_ASSERT_EQ(disk_reads, 0);
		UT_ASSERT_EQ(complete_io_calls, 0);
		cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
		complete_idle();
	}
}
UT_TEST(test_local_S_X_old_sender_observation_cannot_cancel_another_E)
{
	ClusterGcsFirstFill request;
	ResourceXInstallClaimJoinObservation bootstrap, wrong, issued;
	ResourceXDecodedAcquireIntent episode;
	ClusterPcmResourceXBootstrapRound before;

	resident_start(&request, 3);
	ordinary_profile = 6;
	RESIDENT_REQUIRE_EQ(cluster_gcs_block_acquire_begin(&request_buf, &request_base, request_token,
														RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X,
														&request),
						RESOURCE_X_APPLY_APPLIED);
	fake_cv_prepare_hook = NULL;
	bootstrap = request.observation;
	bootstrap.request = request_unsent.request;
	before = request_entry()->resource_x_bootstrap_round;
	for (int n = 0; n < 8; n++) {
		wrong = bootstrap;
		episode = request.episode;
		if (n == 0)
			wrong.entry_binding_generation++;
		if (n == 1)
			wrong.request.assertion_sequence++;
		if (n == 2)
			wrong.request.master_session_incarnation++;
		if (n == 3)
			wrong.request.sender_connection_generation++;
		if (n == 4)
			episode.reservation_token++;
		if (n == 5)
			episode.backend_generation++;
		if (n == 6)
			wrong.request.logical_assertion.resource.blockNum++;
		if (n == 7)
			wrong.request.flags = 0;
		UT_ASSERT(
			cluster_pcm_lock_resource_x_first_fill_retire_unsent_exact(&wrong, &episode, &issued)
			!= RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(memcmp(&before, &request_entry()->resource_x_bootstrap_round, sizeof(before))
				  == 0);
	}
	RESIDENT_REQUIRE_EQ(cluster_pcm_lock_resource_x_first_fill_retire_unsent_exact(
							&bootstrap, &request.episode, &issued),
						RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT(memcmp(&issued.request, &request.observation.request, sizeof(issued.request)) == 0);
	UT_ASSERT(memcmp(&before, &request_entry()->resource_x_bootstrap_round, sizeof(before)) == 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	RESIDENT_REQUIRE_EQ(cluster_bufmgr_pcm_own_acquire_cancel_resident_wait_exact(
							&request_buf, &request_base, &request.episode, &issued),
						RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
UT_TEST(test_local_S_X_retains_exact_local_WAL_binding_and_independent_PI)
{
	ClusterPageWalBindingV1 wal = local_pi_setup(make_tag(851)), observed;
	ClusterPageWalInstallV1 install = { 0 };
	ClusterPcmLocalPiSnapshotV1 before, after;
	ClusterPcmXWriterLedgerEntry *entry;
	LWLock *content;
	rx_writer_start(3, 6);
	rx_local_bytes();
	wal.identity.locator = BufTagGetRelFileLocator(&request_base.tag);
	wal.identity.forknum = request_base.tag.forkNum;
	wal.identity.blockno = request_base.tag.blockNum;
	wal.version.mutation_token = ((PageHeader)disk_shared.data)->pd_block_scn;
	wal.record_end = PageGetLSN(disk_shared.data);
	wal.source.claim.identity.origin_node_id = cluster_node_id;
	wal.source.claim.identity.origin_thread_id = cluster_node_id + 1;
	wal.source.claim.identity.origin_owner_incarnation = cluster_qvotec_get_self_incarnation();
	local_pi_writer = wal.source;
	local_pi_writer_ready = true;
	RX_REQUIRE(PageSetLSNOrigin(disk_shared.data, cluster_node_id));
	memcpy(disk_bytes.data, disk_shared.data, BLCKSZ);
	pg_atomic_fetch_or_u32(&request_buf.state, BM_PERMANENT | BM_DIRTY);
	content = BufferDescriptorGetContentLock(&request_buf);
	LWLockAcquire(content, LW_EXCLUSIVE);
	UT_ASSERT(cluster_page_wal_prepare_install_v1(1, &wal, disk_shared.data, &install));
	UT_ASSERT(cluster_page_wal_publish_install_v1(1, &install));
	cluster_page_wal_release_install_v1(&install);
	UT_ASSERT(cluster_page_wal_snapshot_v1(1, &observed));
	UT_ASSERT(memcmp(&observed, &wal, sizeof(wal)) == 0);
	LWLockRelease(content);
	RX_REQUIRE(cluster_pcm_local_pi_record_v1(request_base.tag, &wal));
	RX_REQUIRE(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &before));
	entry = rx_prepare(NULL);
	RX_REQUIRE(entry != NULL);
	rx_local_installed(BM_TAG_VALID | BM_VALID | BM_DIRTY);
	LWLockAcquire(content, LW_EXCLUSIVE);
	UT_ASSERT(cluster_page_wal_install_matches_v1(1, &wal));
	UT_ASSERT(cluster_page_wal_snapshot_v1(1, &observed));
	UT_ASSERT(memcmp(&observed, &wal, sizeof(wal)) == 0);
	LWLockRelease(content);
	RX_REQUIRE(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &after));
	UT_ASSERT(memcmp(&before, &after, sizeof(before)) == 0);
	cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
	complete_idle();
}

static void
rx_space0_successor_gp(void)
{
	request_buf.pcm_state = PCM_STATE_N;
	request_buf.buffer_type = BUF_TYPE_PI;
	pg_atomic_write_u64(&request_own.generation, 432);
	pg_atomic_write_u64(&request_own.reservation_token, 690);
	pg_atomic_write_u32(&request_own.flags, PCM_OWN_FLAG_GRANT_PENDING);
}

static void
rx_space0_old_x(void)
{
	request_buf.pcm_state = PCM_STATE_X;
	request_buf.buffer_type = BUF_TYPE_XCUR;
	pg_atomic_write_u64(&request_own.generation, 431);
	pg_atomic_write_u64(&request_own.reservation_token, 688);
	pg_atomic_write_u32(&request_own.flags, 0);
}

/* A17: PID 5964 has dispatched SPACE/0 request 2473 after request 2470
 * gave up X. The cleaner sampled the old X before looking in this entry. */
UT_TEST(test_space0_cached_writer_observes_new_dispatched_request)
{
#include "test_cluster_native_cancel_gate.inc"
	const uint64 session = UINT64CONST(849806716189059);
	BufferTag tag = { .spcOid = 1663,
					  .dbOid = 5,
					  .relNumber = 16389,
					  .forkNum = SPACE_FORKNUM,
					  .blockNum = 0 };
	ResourceXAcquisitionRef cached = { 0 };
	ResourceXAssertion assertion;
	ClusterWriterFailure cause = { 0 };
	ClusterPcmResourceXBootstrapRound *round, saved;
	ClusterCleanerLockAttempt cleaner = { .before_publication = true };
	uint64 deadline = 9000000;
	bool transient = false, barrier = false;

	request_start(2, false);
	reset_fake_pcm_runtime(4);
	cluster_node_id = 3;
	ut_master_session = session;
	fake_pcm_clock_us = 101;
	master_durable_admission = true;
	RX_REQUIRE(cluster_pcm_lock_resource_x_gate_bind_formation_exact(2)
			   == RESOURCE_X_APPLY_APPLIED);
	pg_atomic_write_u64(
		&((LegacyCancelGate *)fake_pcm_header.data)->resource_x_bootstrap_next_attempt, 2473);
	request_buf.tag = request_base.tag = tag;
	request_base.generation = 432;
	request_base.reservation_token = 689;
	request_token = 690;
	pg_atomic_write_u64(&request_own.generation, 432);
	pg_atomic_write_u64(&request_own.reservation_token, request_token);
	request_proc.cluster_grd_generation = 14;
	request_admission.record_generation = 6;
	RX_REQUIRE(resource_x_assertion_init(&tag, 3, &assertion));
	RX_REQUIRE(cluster_pcm_lock_resource_x_bootstrap_round_step_exact(
				   &assertion, 3, 2, session, 6, 2, 1, 9000000, 8900000, 100, 10000, false, 0,
				   &request_prepared, &cached)
			   == RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	RX_REQUIRE(request_send(PCM_STATE_X) == CLUSTER_LMS_ENQUEUE_ADMITTED);
	round = &request_entry()->resource_x_bootstrap_round;
	RX_REQUIRE(round->phase == 1); /* REQUEST_DISPATCHED in the original trace. */
	RX_REQUIRE(round->request.assertion_sequence == 2473
			   && round->acquire_intent.reservation_token == 690);
	saved = *round;
	/* The preceding installation used base 430 and committed at 431. */
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(&assertion, 3, 2, session,
																		6, 431, &cached, &cause),
				 RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT_EQ(cached.acquisition_generation, 0);
	UT_ASSERT_EQ(cause.request.assertion_sequence, 2473);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(&assertion, 3, 2, session,
																		6, 432, &cached, &cause),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, 3, 2, session + 1, 6, 431, &cached, &cause),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT(memcmp(&saved, round, sizeof(saved)) == 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), 690);

	wc_r4 = 6;
	wc_master = 3;
	wc_session_id = session;
	wc_path = RESOURCE_X_WRITER_TARGET;
	wc_unavailable = 0;
	wc_legacy = 0;
	cluster_enabled = cluster_shared_config = true;
	rx_space0_old_x();
	/* The GRD request without any matching native progress cannot drop X. */
	UT_ASSERT_EQ(gcs_block_resource_x_acquire_cached_x_ref_exact(&request_buf, &tag, 6, &deadline,
																 false, &cached),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	rx_after_cached_sample = rx_space0_successor_gp;
	UT_ASSERT_EQ(gcs_block_resource_x_acquire_cached_x_ref_exact(&request_buf, &tag, 6, &deadline,
																 false, &cached),
				 RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT(rx_after_cached_sample == NULL);
	rx_space0_old_x();
	MyBackendType = B_UNDO_CLEANER;
	request_proc.backendId = MyBackendId = InvalidBackendId;
	request_proc.pgprocno = MaxBackends + 2;
	rx_after_cached_sample = rx_space0_successor_gp;
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &tag, PCM_LOCK_MODE_X, 6,
														 &deadline, &barrier, &transient, NULL,
														 NULL, &cleaner)
			  == NULL);
	UT_ASSERT(transient && !barrier && rx_after_cached_sample == NULL);
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(deadline, 9000000);
	UT_ASSERT_EQ(cached.acquisition_generation, 0);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), 690);
	UT_ASSERT(memcmp(&saved, round, sizeof(saved)) == 0);
}

typedef struct RxCachedReobsNative {
	uint8 pcm_state;
	uint8 buffer_type;
	uint32 state;
	uint64 generation;
	uint64 reservation_token;
	uint32 flags;
	uint64 delivery_attempt;
	uint64 writer_activation_token;
	uint64 resource_x_activation_generation;
	uint64 write_io_generation;
} RxCachedReobsNative;

static RxCachedReobsNative rx_cached_reobs_live;
static uint64 rx_cached_reobs_expire_at;

static void
rx_cached_reobs_save_live(void)
{
	rx_cached_reobs_live.pcm_state = request_buf.pcm_state;
	rx_cached_reobs_live.buffer_type = request_buf.buffer_type;
	rx_cached_reobs_live.state = pg_atomic_read_u32(&request_buf.state);
	rx_cached_reobs_live.generation = cluster_pcm_own_gen_get(0);
	rx_cached_reobs_live.reservation_token = cluster_pcm_own_reservation_token_get(0);
	rx_cached_reobs_live.flags = cluster_pcm_own_flags_get(0);
	rx_cached_reobs_live.delivery_attempt = cluster_pcm_own_delivery_attempt_get(0);
	rx_cached_reobs_live.writer_activation_token = cluster_pcm_own_writer_activation_token_get(0);
	rx_cached_reobs_live.resource_x_activation_generation
		= cluster_pcm_own_resource_x_activation_generation_get(0);
	rx_cached_reobs_live.write_io_generation = pg_atomic_read_u64(&request_own.write_io_generation);
}

static void
rx_cached_reobs_restore_live(void)
{
	request_buf.pcm_state = rx_cached_reobs_live.pcm_state;
	request_buf.buffer_type = rx_cached_reobs_live.buffer_type;
	pg_atomic_write_u32(&request_buf.state, rx_cached_reobs_live.state);
	pg_atomic_write_u64(&request_own.generation, rx_cached_reobs_live.generation);
	pg_atomic_write_u64(&request_own.reservation_token, rx_cached_reobs_live.reservation_token);
	pg_atomic_write_u32(&request_own.flags, rx_cached_reobs_live.flags);
	pg_atomic_write_u64(&request_own.delivery_attempt, rx_cached_reobs_live.delivery_attempt);
	pg_atomic_write_u64(&request_own.writer_activation_token,
						rx_cached_reobs_live.writer_activation_token);
	pg_atomic_write_u64(&request_own.resource_x_activation_generation,
						rx_cached_reobs_live.resource_x_activation_generation);
	pg_atomic_write_u64(&request_own.write_io_generation, rx_cached_reobs_live.write_io_generation);
}

static void
rx_cached_reobs_restore_live_and_expire(void)
{
	rx_cached_reobs_restore_live();
	fake_pcm_clock_us = rx_cached_reobs_expire_at;
}

static void
rx_cached_reobs_stage_old_x(uint64 old_gen, uint64 old_token)
{
	request_buf.pcm_state = PCM_STATE_X;
	request_buf.buffer_type = BUF_TYPE_XCUR;
	pg_atomic_write_u32(&request_buf.state,
						(rx_cached_reobs_live.state & ~CLUSTER_PCM_OWN_SEMANTIC_BUF_STATE_MASK)
							| BM_TAG_VALID | BM_VALID);
	pg_atomic_write_u64(&request_own.generation, old_gen);
	pg_atomic_write_u64(&request_own.reservation_token, old_token);
	pg_atomic_write_u32(&request_own.flags, 0);
	pg_atomic_write_u64(&request_own.delivery_attempt, 0);
	pg_atomic_write_u64(&request_own.writer_activation_token, 0);
	pg_atomic_write_u64(&request_own.resource_x_activation_generation, 0);
	pg_atomic_write_u64(&request_own.write_io_generation, 0);
}

static void
rx_cached_reobs_sync_domain(const ClusterPcmResourceXBootstrapRound *round)
{
	wc_r4 = round->r4_record_generation;
	wc_master = round->current_master_node;
	wc_session_id = round->master_session_incarnation;
	wc_path = RESOURCE_X_WRITER_TARGET;
	wc_unavailable = 0;
	wc_legacy = 0;
	wc_failures = 0;
	wc_waits = 0;
	cluster_enabled = cluster_shared_config = cluster_gcs_block_local_cache = true;
	MemSet(cluster_bufmgr_pcm_x_writer_ledger, 0, sizeof(cluster_bufmgr_pcm_x_writer_ledger));
}

/* Cached-X fast path observes a strictly newer resident X round in
 * PREPARED or completed TERMINAL_X_CACHED (NOTICE / SETTLED) and re-observes
 * through the pinned writer driver instead of raising RECOVERY_BLOCKED/STALE. */
UT_TEST(test_cached_x_reobserves_newer_resident_x_stages_and_completed_install)
{
	ClusterGcsFirstFill request;
	ClusterPcmResourceXBootstrapRound *round;
	ResourceXAssertion assertion;
	ResourceXAcquisitionRef cached = { 0 };
	ClusterWriterFailure cause = { 0 };
	ResourceXIntentSlot done;
	ClusterPcmXWriterLedgerEntry *writer;
	uint64 old_x_gen, old_x_token, zero_deadline = 0, live_deadline;
	bool retry = false, barrier = false;
	ClusterCleanerLockAttempt cleaner = { .before_publication = true };

	resident_start(&request, 2);
	ordinary_profile = 4;
	rf_enlarge_error = false;
	old_x_gen = request_base.generation - 1;
	old_x_token = request_base.reservation_token > 1 ? request_base.reservation_token - 1 : 1;

	/* Drive a real resident N/PI -> X round to PREPARED (purpose != 0). */
	RESIDENT_REQUIRE_EQ(cluster_gcs_block_acquire_begin(&request_buf, &request_base, request_token,
														RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X,
														&request),
						RESOURCE_X_APPLY_APPLIED);
	RESIDENT_REQUIRE_EQ(cluster_gcs_block_first_fill_wait(&request), RESOURCE_X_APPLY_APPLIED);
	RESIDENT_REQUIRE_EQ(claim_get(), RESOURCE_X_APPLY_APPLIED);
	RESIDENT_REQUIRE_EQ(cluster_bufmgr_pcm_own_acquire_stage_begin_exact(
							&request_buf, &request_base, request_token, RESOURCE_X_ACQUIRE_RESIDENT,
							&request_admission, &acquire_claim, &prepared_claim),
						RESOURCE_X_APPLY_APPLIED);
	round = &request_entry()->resource_x_bootstrap_round;
	RX_REQUIRE(round->delivery_executor_purpose == RESOURCE_X_DELIVERY_ACQUIRE_PREPARED);
	RX_REQUIRE(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	rx_cached_reobs_sync_domain(round);

	/* Lower layer must return REOBSERVE for the older cached-X generation. */
	memset(&cause, 0, sizeof(cause));
	memset(&cached, 0, sizeof(cached));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT_EQ(cached.acquisition_generation, 0);

	/* Upper cached-X path with first-entry *deadline == 0 must return REOBSERVE
	 * (not fall into legacy target_acquire_internal_trace_impl). */
	rx_cached_reobs_save_live();
	rx_cached_reobs_stage_old_x(old_x_gen, old_x_token);
	rx_after_cached_sample = rx_cached_reobs_restore_live;
	zero_deadline = 0;
	UT_ASSERT_EQ(gcs_block_resource_x_acquire_cached_x_ref_exact(&request_buf, &request_buf.tag,
																 round->r4_record_generation,
																 &zero_deadline, false, &cached),
				 RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT(rx_after_cached_sample == NULL);
	UT_ASSERT_EQ(wc_legacy, 0);
	rx_cached_reobs_restore_live();

	/* Complete the real resident X install to TERMINAL_X_CACHED + READ_NOTICE. */
	RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
	cluster_gcs_block_first_fill_end(&request);
	UT_ASSERT_EQ(round->delivery_executor_purpose, RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE);
	UT_ASSERT_EQ(round->cached_ownership_generation, request_base.generation + 1);

	/* Older X generation sampled before replacement must REOBSERVE at READ_NOTICE. */
	memset(&cause, 0, sizeof(cause));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT_EQ(cached.acquisition_generation, 0);

	/* End-to-end prepare_target with *deadline == 0 re-enters and exports the new X(G+2). */
	rx_cached_reobs_sync_domain(round);
	rx_cached_reobs_save_live();
	rx_cached_reobs_stage_old_x(old_x_gen, old_x_token);
	rx_after_cached_sample = rx_cached_reobs_restore_live;
	zero_deadline = 0;
	writer = rx_prepare_until(NULL, &zero_deadline);
	UT_ASSERT(rx_after_cached_sample == NULL);
	UT_ASSERT_NOT_NULL(writer);
	if (writer != NULL) {
		UT_ASSERT_EQ(writer->granted.generation, request_base.generation + 1);
		cluster_bufmgr_pcm_x_writer_clear(writer);
	}
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(wc_failures, 0);

	/* Advance the real round all the way to READ_SETTLED and verify end-to-end again. */
	cluster_lms_outbound_resource_x_send_complete(&ordinary_material.ticket, true);
	done = qn_stage();
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&done, true,
																			++fake_pcm_clock_us));
	RESIDENT_REQUIRE_EQ(rf_ack(false), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(round->delivery_executor_purpose, RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);

	rx_cached_reobs_sync_domain(round);
	rx_cached_reobs_save_live();
	rx_cached_reobs_stage_old_x(old_x_gen, old_x_token);
	rx_after_cached_sample = rx_cached_reobs_restore_live;
	zero_deadline = 0;
	writer = rx_prepare_until(NULL, &zero_deadline);
	UT_ASSERT(rx_after_cached_sample == NULL);
	UT_ASSERT_NOT_NULL(writer);
	if (writer != NULL) {
		UT_ASSERT_EQ(writer->granted.generation, request_base.generation + 1);
		cluster_bufmgr_pcm_x_writer_clear(writer);
	}
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(wc_failures, 0);

	/* Bounded deadline yield for retry-aware caller and pre-publication cleaner. */
	rx_cached_reobs_save_live();
	rx_cached_reobs_stage_old_x(old_x_gen, old_x_token);
	live_deadline = rx_cached_reobs_expire_at = fake_pcm_clock_us + 5000;
	rx_after_cached_sample = rx_cached_reobs_restore_live_and_expire;
	retry = barrier = false;
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(
				  &request_buf, &request_buf.tag, PCM_LOCK_MODE_X, round->r4_record_generation,
				  &live_deadline, &barrier, &retry, NULL, NULL, NULL)
			  == NULL);
	UT_ASSERT(retry && !barrier && rx_after_cached_sample == NULL);
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(wc_failures, 0);

	rx_cached_reobs_save_live();
	rx_cached_reobs_stage_old_x(old_x_gen, old_x_token);
	rx_after_cached_sample = rx_cached_reobs_restore_live;
	zero_deadline = 0;
	retry = barrier = false;
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(
				  &request_buf, &request_buf.tag, PCM_LOCK_MODE_X, round->r4_record_generation,
				  &zero_deadline, &barrier, &retry, NULL, NULL, &cleaner)
			  == NULL);
	UT_ASSERT(retry && !barrier && rx_after_cached_sample == NULL);
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(wc_failures, 0);
	complete_idle();
}

/* Cached-X fast path observes a newer resident S read round across
 * dispatched (purpose == 0), PREPARED, and READ_NOTICE (before READ_SETTLED),
 * and also handles a cancelled/quiet newer resident X round without error. */
UT_TEST(test_cached_x_reobserves_newer_resident_s_read_and_quiet_x_rounds)
{
	ClusterGcsFirstFill request;
	ClusterPcmResourceXBootstrapRound *round;
	ResourceXAssertion assertion;
	ResourceXAcquisitionRef cached = { 0 };
	ClusterWriterFailure cause = { 0 };
	ResourceXIntentSlot done;
	uint64 old_x_gen, old_x_token, zero_deadline = 0;

	/* Part 1: real resident N/PI -> S read round across all retained-intent stages. */
	resident_start(&request, 2);
	ordinary_profile = 2;
	rf_enlarge_error = false;
	old_x_gen = request_base.generation - 1;
	old_x_token = request_base.reservation_token > 1 ? request_base.reservation_token - 1 : 1;

	RESIDENT_REQUIRE_EQ(cluster_gcs_block_acquire_begin(&request_buf, &request_base, request_token,
														RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_S,
														&request),
						RESOURCE_X_APPLY_APPLIED);
	round = &request_entry()->resource_x_bootstrap_round;
	RX_REQUIRE(round->has_acquire_intent == 1);
	RX_REQUIRE(round->request.target_mode == PCM_STATE_S);
	RX_REQUIRE(round->delivery_executor_purpose == 0);
	RX_REQUIRE(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	rx_cached_reobs_sync_domain(round);

	/* Stage 1: resident S dispatched (purpose == 0). */
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_REOBSERVE);
	rx_cached_reobs_save_live();
	rx_cached_reobs_stage_old_x(old_x_gen, old_x_token);
	rx_after_cached_sample = rx_cached_reobs_restore_live;
	zero_deadline = 0;
	UT_ASSERT_EQ(gcs_block_resource_x_acquire_cached_x_ref_exact(&request_buf, &request_buf.tag,
																 round->r4_record_generation,
																 &zero_deadline, false, &cached),
				 RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT(rx_after_cached_sample == NULL);
	UT_ASSERT_EQ(wc_legacy, 0);
	rx_cached_reobs_restore_live();

	/* Stage 2: resident S PREPARED (purpose == 3). */
	RESIDENT_REQUIRE_EQ(cluster_gcs_block_first_fill_wait(&request), RESOURCE_X_APPLY_APPLIED);
	RESIDENT_REQUIRE_EQ(claim_get(), RESOURCE_X_APPLY_APPLIED);
	RESIDENT_REQUIRE_EQ(cluster_bufmgr_pcm_own_acquire_stage_begin_exact(
							&request_buf, &request_base, request_token, RESOURCE_X_ACQUIRE_RESIDENT,
							&request_admission, &acquire_claim, &prepared_claim),
						RESOURCE_X_APPLY_APPLIED);
	RX_REQUIRE(round->delivery_executor_purpose == RESOURCE_X_DELIVERY_ACQUIRE_PREPARED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_REOBSERVE);

	/* Stage 3: resident S installed at READ_NOTICE (completed == true, has_acquire_intent == 1). */
	RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
	cluster_gcs_block_first_fill_end(&request);
	RX_REQUIRE(round->has_acquire_intent == 1);
	RX_REQUIRE(round->delivery_executor_purpose == RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_REOBSERVE);

	rx_cached_reobs_save_live();
	rx_cached_reobs_stage_old_x(old_x_gen, old_x_token);
	rx_after_cached_sample = rx_cached_reobs_restore_live;
	zero_deadline = 0;
	UT_ASSERT_EQ(gcs_block_resource_x_acquire_cached_x_ref_exact(&request_buf, &request_buf.tag,
																 round->r4_record_generation,
																 &zero_deadline, false, &cached),
				 RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT(rx_after_cached_sample == NULL);
	UT_ASSERT_EQ(wc_legacy, 0);
	rx_cached_reobs_restore_live();

	/* Settle the S read cleanly and verify settled resident_s_authorized == 1
	 * also returns REOBSERVE (re-entering full-E acquire_resident_x rather than
	 * falling into the legacy target driver). */
	cluster_lms_outbound_resource_x_send_complete(&ordinary_material.ticket, true);
	done = qn_stage();
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&done, true,
																			++fake_pcm_clock_us));
	RESIDENT_REQUIRE_EQ(rf_ack(false), RESOURCE_X_APPLY_APPLIED);
	RX_REQUIRE(round->resident_s_authorized == 1 && round->has_acquire_intent == 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_REOBSERVE);
	rx_cached_reobs_save_live();
	rx_cached_reobs_stage_old_x(old_x_gen, old_x_token);
	rx_after_cached_sample = rx_cached_reobs_restore_live;
	zero_deadline = 0;
	UT_ASSERT_EQ(gcs_block_resource_x_acquire_cached_x_ref_exact(&request_buf, &request_buf.tag,
																 round->r4_record_generation,
																 &zero_deadline, false, &cached),
				 RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT(rx_after_cached_sample == NULL);
	UT_ASSERT_EQ(wc_legacy, 0);
	rx_cached_reobs_restore_live();
	complete_idle();

	/* Part 2: cancelled/quiet newer resident X round (UNARMED_QUIET, has_acquire_intent == 1). */
	RX_REQUIRE(rx_start(&request, 3, 6));
	rx_local_bytes();
	old_x_gen = request_base.generation - 1;
	stage_after_content = rx_local_pre_C_error;
	UT_ASSERT(rf_catches());
	round = &request_entry()->resource_x_bootstrap_round;
	RX_REQUIRE(round->has_acquire_intent == 1);
	RX_REQUIRE(round->delivery_executor_purpose == RESOURCE_X_DELIVERY_ACQUIRE_UNARMED_QUIET);
	RX_REQUIRE(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_REOBSERVE);
	/* Wrong session on that same quiet round must still be refused. */
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation + 1, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}

/* Negative controls: genuine identity/domain mismatches, closed gate,
 * same-round base generation, and stationary BufferDesc (no native progress)
 * must remain strictly rejected without falling back to legacy acquire. */
UT_TEST(test_cached_x_rejects_identity_domain_and_stationary_mismatches)
{
	ClusterGcsFirstFill request;
	ClusterPcmResourceXBootstrapRound *round;
	ResourceXAssertion assertion, wrong_tag;
	ResourceXAcquisitionRef cached = { 0 };
	ClusterWriterFailure cause = { 0 };
	ResourceXGateSnapshot gate;
	uint64 old_x_gen, old_x_token, deadline;

	resident_start(&request, 2);
	ordinary_profile = 4;
	rf_enlarge_error = false;
	old_x_gen = request_base.generation - 1;
	old_x_token = request_base.reservation_token > 1 ? request_base.reservation_token - 1 : 1;

	RESIDENT_REQUIRE_EQ(cluster_gcs_block_acquire_begin(&request_buf, &request_base, request_token,
														RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X,
														&request),
						RESOURCE_X_APPLY_APPLIED);
	RESIDENT_REQUIRE_EQ(cluster_gcs_block_first_fill_wait(&request), RESOURCE_X_APPLY_APPLIED);
	RESIDENT_REQUIRE_EQ(claim_get(), RESOURCE_X_APPLY_APPLIED);
	RESIDENT_REQUIRE_EQ(cluster_bufmgr_pcm_own_acquire_stage_begin_exact(
							&request_buf, &request_base, request_token, RESOURCE_X_ACQUIRE_RESIDENT,
							&request_admission, &acquire_claim, &prepared_claim),
						RESOURCE_X_APPLY_APPLIED);
	RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
	cluster_gcs_block_first_fill_end(&request);
	round = &request_entry()->resource_x_bootstrap_round;
	RX_REQUIRE(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	wrong_tag = assertion;
	wrong_tag.resource.blockNum++;
	rx_cached_reobs_sync_domain(round);

	/* 1. Same-round base generation (not strictly older) stays STALE. */
	memset(&cause, 0, sizeof(cause));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation,
					 request_base.generation, &cached, &cause),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(cause.predicate && strcmp(cause.predicate, "cached_ownership_generation") == 0);

	/* 2. Domain/identity mismatches stay rejected even with older cached_gen. */
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &wrong_tag, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_NOT_FOUND);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node ^ 1, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation + 1,
					 round->master_session_incarnation, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation + 1, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation + 1, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_STALE);

	/* 3. Stationary BufferDesc (after.generation == own.generation) is rejected. */
	rx_cached_reobs_save_live();
	rx_cached_reobs_stage_old_x(old_x_gen, old_x_token);
	deadline = 0;
	UT_ASSERT_EQ(gcs_block_resource_x_acquire_cached_x_ref_exact(&request_buf, &request_buf.tag,
																 round->r4_record_generation,
																 &deadline, false, &cached),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(wc_legacy, 0);

	/* 4. UINT64_MAX deadline remains INVALID. */
	deadline = UINT64_MAX;
	UT_ASSERT_EQ(gcs_block_resource_x_acquire_cached_x_ref_exact(&request_buf, &request_buf.tag,
																 round->r4_record_generation,
																 &deadline, false, &cached),
				 RESOURCE_X_APPLY_INVALID);
	UT_ASSERT_EQ(wc_legacy, 0);
	rx_cached_reobs_restore_live();

	/* 5. Closed gate rejects even when native_base_generation > old_x_gen. */
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_cached_x_ref_exact(
					 &assertion, round->current_master_node, round->resource_formation,
					 round->master_session_incarnation, round->r4_record_generation, old_x_gen,
					 &cached, &cause),
				 RESOURCE_X_APPLY_STALE);
	complete_idle();
}

/* A completed local S->X install and a later heap page on the same stream.
 * A different delivery hold is a separate negative control. */
static void
rx_completed_heap_handoff(bool foreign_hold)
{
#include "test_cluster_native_cancel_gate.inc"
	ClusterGcsFirstFill request;
	ClusterAcquireDiskGuard guard = { 0 };
	ClusterAcquireHandoffTrace trace = CLUSTER_HANDOFF_TRACE_INIT;
	ResourceXDeliveryClaim current, execution;
	ResourceXAcquireReadReceipt receipt = { 0 };
	ResourceXDecodedFrame grant, image;
	ResourceXRequesterJoinSnapshot join;
	LWLock *content = BufferDescriptorGetContentLock(&request_buf);
	Page page = disk_shared.data;
	BufferTag tag = { .spcOid = 1663,
					  .dbOid = 5,
					  .relNumber = 16389,
					  .forkNum = MAIN_FORKNUM,
					  .blockNum = 744 };
	uint64 hold = 0;

	resident_start(&request, 3);
	request_buf.tag = request_base.tag = request_prepared.common.logical_assertion.resource = tag;
	request_base.generation = 2;
	request_base.reservation_token = 4;
	request_token = 5;
	pg_atomic_write_u64(&request_own.generation, 2);
	pg_atomic_write_u64(&request_own.reservation_token, request_token);
	pg_atomic_write_u64(
		&((LegacyCancelGate *)fake_pcm_header.data)->resource_x_bootstrap_next_attempt, 1433);
	RX_REQUIRE(rx_begin_reserved_writer(&request, 3, 6));
	RX_REQUIRE(prepared_claim.observation.request.assertion_sequence == 1433);
	rx_local_bytes();
	LWLockAcquire(content, LW_EXCLUSIVE);
	PageSetLSNPreserveOrigin(page, 128646544);
	UT_ASSERT(PageSetLSNOrigin(page, cluster_node_id));
	((PageHeader)page)->pd_block_scn = 542387;
	LWLockRelease(content);
	guard = (ClusterAcquireDiskGuard){ &request_buf, CurrentResourceOwner, request_base,
									   prepared_episode, prepared_claim };
	RX_REQUIRE(cluster_pcm_lock_resource_x_requester_acquire_read_close_observe_exact(
				   &prepared_claim, &prepared_episode, &current, &receipt)
			   == RESOURCE_X_APPLY_APPLIED);
	RX_REQUIRE(cluster_bufmgr_acquire_fill_execution(&guard, &request_admission, &current, &grant,
													 &image, &join, &execution)
			   == RESOURCE_X_APPLY_APPLIED);
	RX_REQUIRE(cluster_bufmgr_acquire_local_current_receipt(&guard, &execution, &grant, &receipt));
	RX_REQUIRE(cluster_pcm_lock_resource_x_requester_acquire_read_arm_exact(
				   &execution, &prepared_episode, &receipt)
			   == RESOURCE_X_APPLY_APPLIED);
	RX_REQUIRE(
		cluster_bufmgr_pcm_own_acquire_continue_disk_exact(
			&request_buf, &request_base, &prepared_episode, &request_admission, &prepared_claim)
		== RESOURCE_X_APPLY_APPLIED);
	LWLockAcquire(content, LW_EXCLUSIVE);
	PageSetLSNPreserveOrigin(page, 128683576);
	((PageHeader)page)->pd_block_scn = 563039;
	pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY);
	LWLockRelease(content);
	if (foreign_hold) {
		hold = execution.executor_sequence + 1;
		pg_atomic_write_u64(&request_own.delivery_attempt, hold);
	}
	UT_ASSERT_EQ(cluster_bufmgr_acquire_disk_handoff_observed(&guard, &trace),
				 foreign_hold ? RESOURCE_X_APPLY_RECOVERY_BLOCKED : RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(strcmp(trace.step, foreign_hold ? "recorded_terminal_refused" : "handoff_exact")
			  == 0);
	UT_ASSERT_EQ(trace.terminal_refusal.sampled, foreign_hold);
	if (foreign_hold) {
		UT_ASSERT_EQ(trace.terminal_refusal.hold, hold);
		UT_ASSERT_EQ(trace.terminal_refusal.executor, execution.executor_sequence);
		UT_ASSERT_EQ(trace.terminal_refusal.live.generation, 3);
		UT_ASSERT_EQ(trace.terminal_refusal.expected.reservation_token, 5);
		UT_ASSERT_EQ(trace.terminal_refusal.write_io, receipt.write_io_generation);
	}
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), hold);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff, !foreign_hold);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 3);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), 5);
	UT_ASSERT_EQ(PageGetLSN(page), 128683576);
	UT_ASSERT_EQ(((PageHeader)page)->pd_block_scn, 563039);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}

UT_TEST(test_completed_local_heap_newer_page_keeps_original_receipt)
{
	rx_completed_heap_handoff(false);
}
UT_TEST(test_completed_local_heap_distinguishes_foreign_delivery_hold)
{
	rx_completed_heap_handoff(true);
}

/* Schedule a second writer immediately after the original input IO ends,
 * before its installer publishes C. Both writers use the content lock. */
enum ArmedXWriter { ARMED_FLAGS_ONLY, ARMED_LATER_PAGE, ARMED_FOREIGN_HOLD, ARMED_IO_DRIFT };
static enum ArmedXWriter rx_armed_writer;
static sigjmp_buf rx_armed_panic;

static void
rx_catch_native_panic(void)
{
	siglongjmp(rx_armed_panic, 1);
}

static void
rx_dirty_armed_image(void)
{
	LWLock *content = BufferDescriptorGetContentLock(&request_buf);
	Page page = disk_shared.data;

	if (complete_io_calls == 0)
		return;
	rx_native_boundary = NULL;
	UT_ASSERT(!LWLockHeldByMe(content));
	LWLockAcquire(content, LW_EXCLUSIVE);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_ARMED);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 25);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), 72);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT(!ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	if (rx_armed_writer == ARMED_LATER_PAGE) {
		PageSetLSNPreserveOrigin(page, PageGetLSN(page) + 1);
		((PageHeader)page)->pd_block_scn++;
	}
	if (rx_armed_writer == ARMED_FOREIGN_HOLD)
		pg_atomic_write_u64(&request_own.delivery_attempt, 2);
	if (rx_armed_writer == ARMED_IO_DRIFT)
		pg_atomic_fetch_add_u64(&request_own.write_io_generation, 2);
	pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY | BM_JUST_DIRTIED);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state) & CLUSTER_PCM_OWN_SEMANTIC_BUF_STATE_MASK,
				 0x13800000U);
	LWLockRelease(content);
}

static void
rx_armed_image_handoff(enum ArmedXWriter writer)
{
#include "test_cluster_native_cancel_gate.inc"
	ClusterGcsFirstFill request;
	BufferTag tag = { .spcOid = 1663,
					  .dbOid = 5,
					  .relNumber = 16389,
					  .forkNum = MAIN_FORKNUM,
					  .blockNum = 842 };
	bool complete = writer == ARMED_FLAGS_ONLY || writer == ARMED_LATER_PAGE;
	volatile ResourceXApplyResult result = RESOURCE_X_APPLY_INVALID;
	sigjmp_buf *saved = PG_exception_stack;
	ErrorContextCallback *context = error_context_stack;

	resident_start(&request, 1);
	request_buf.tag = request_base.tag = request_prepared.common.logical_assertion.resource = tag;
	request_base.generation = 24;
	request_base.reservation_token = 71;
	request_token = 72;
	pg_atomic_write_u64(&request_own.generation, 24);
	pg_atomic_write_u64(&request_own.reservation_token, 72);
	pg_atomic_write_u64(
		&((LegacyCancelGate *)fake_pcm_header.data)->resource_x_bootstrap_next_attempt, 9522);
	RX_REQUIRE(PageSetLSNOrigin(disk_bytes.data, cluster_node_id));
	RX_REQUIRE(rx_begin_reserved_writer(&request, 1, 5));
	RX_REQUIRE(prepared_claim.observation.request.assertion_sequence == 9522);
	RX_REQUIRE(prepared_episode.path == RESOURCE_X_ACQUIRE_RESIDENT);
	rx_armed_writer = writer;
	rx_native_boundary = rx_dirty_armed_image;
	ordinary_panic_hook = rx_catch_native_panic;
	if (sigsetjmp(rx_armed_panic, 0) == 0)
		result = rf_run();
	ordinary_panic_hook = NULL;
	PG_exception_stack = saved;
	error_context_stack = context;
	UT_ASSERT(rx_native_boundary == NULL);
	rx_native_boundary = NULL;
	UT_ASSERT_EQ(ordinary_panics, complete ? 0 : 1);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff, complete);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), complete						 ? 0
														  : writer == ARMED_FOREIGN_HOLD ? 2
																						 : 1);
	if (complete) {
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(((PageHeader)disk_shared.data)->pd_block_scn,
					 ((PageHeader)disk_bytes.data)->pd_block_scn + (writer == ARMED_LATER_PAGE));
		cluster_gcs_block_first_fill_end(&request);
	}
	if (ordinary_panics != 0) {
		/* A real PANIC ends the process. Discard only this dead fixture's
		 * outer callback, after checking the actual retained responsibility. */
		UT_ASSERT_EQ(disk_exit_count, ordinary_startup_exit_count + 1);
		UT_ASSERT(disk_exit_callbacks[ordinary_startup_exit_count]
				  == cluster_bufmgr_acquire_resident_cleanup);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 RESOURCE_X_DELIVERY_ACQUIRE_READ_ARMED);
		disk_exit_count = ordinary_startup_exit_count;
	}
	complete_idle();
}

UT_TEST(test_armed_dirty_flags_handoff)
{
	rx_armed_image_handoff(ARMED_FLAGS_ONLY);
}
UT_TEST(test_armed_later_page_handoff)
{
	rx_armed_image_handoff(ARMED_LATER_PAGE);
}
UT_TEST(test_armed_foreign_hold_refused)
{
	rx_armed_image_handoff(ARMED_FOREIGN_HOLD);
}
UT_TEST(test_armed_changed_io_refused)
{
	rx_armed_image_handoff(ARMED_IO_DRIFT);
}

/* A local S-to-X conversion has no input IO. The original terminal cover
 * becomes visible before the installer publishes its READ_COMPLETE receipt.
 * At its first relock a later writer may already have dirtied the same page. */
enum LocalArmedChange {
	LOCAL_ARMED_DIRTY,
	LOCAL_ARMED_NEWER,
	LOCAL_ARMED_OTHER_HOLD,
	LOCAL_ARMED_IO_DRIFT,
	LOCAL_ARMED_EQUAL_TIME,
	LOCAL_ARMED_AFTER_UNLOCK
};
static enum LocalArmedChange local_armed_change;

static void
rx_local_armed_on_relock(void)
{
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;
	Page page = disk_shared.data;

	/* The original wait row sampled the private terminal-X phase (4). */
	if (round->phase != 4 || round->terminal_ref.acquisition_generation != 13697
		|| round->delivery_executor_purpose != RESOURCE_X_DELIVERY_ACQUIRE_READ_ARMED)
		return;
	complete_on_content = NULL;
	UT_ASSERT(LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_EXCLUSIVE));
	UT_ASSERT_EQ(round->request.assertion_sequence, 13697);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 3);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), 7);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 1);
	UT_ASSERT_EQ(cluster_pcm_own_writer_activation_token_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_generation_get(0), 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	if (local_armed_change == LOCAL_ARMED_NEWER || local_armed_change == LOCAL_ARMED_EQUAL_TIME)
		PageSetLSNPreserveOrigin(page, PageGetLSN(page) + 1);
	if (local_armed_change == LOCAL_ARMED_NEWER)
		((PageHeader)page)->pd_block_scn++;
	if (local_armed_change == LOCAL_ARMED_OTHER_HOLD)
		pg_atomic_write_u64(&request_own.delivery_attempt, 2);
	if (local_armed_change == LOCAL_ARMED_IO_DRIFT)
		pg_atomic_fetch_add_u64(&request_own.write_io_generation, 2);
	pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY | BM_JUST_DIRTIED);
}

static void
rx_local_armed_after_unlock(void)
{
	LWLock *content = BufferDescriptorGetContentLock(&request_buf);

	if (request_entry()->resource_x_bootstrap_round.phase != 4)
		return;
	rx_native_boundary = NULL;
	LWLockAcquire(content, LW_EXCLUSIVE);
	rx_local_armed_on_relock();
	LWLockRelease(content);
}

static void
rx_local_armed_handoff(enum LocalArmedChange change)
{
#include "test_cluster_native_cancel_gate.inc"
	ClusterGcsFirstFill request;
	BufferTag tag = { .spcOid = 1663,
					  .dbOid = 5,
					  .relNumber = 16389,
					  .forkNum = MAIN_FORKNUM,
					  .blockNum = 862 };
	bool finish = change == LOCAL_ARMED_DIRTY || change == LOCAL_ARMED_NEWER
				  || change == LOCAL_ARMED_AFTER_UNLOCK;
	volatile ResourceXApplyResult result = RESOURCE_X_APPLY_INVALID;
	sigjmp_buf *saved = PG_exception_stack;
	ErrorContextCallback *context = error_context_stack;

	resident_start(&request, 3);
	request_buf.tag = request_base.tag = request_prepared.common.logical_assertion.resource = tag;
	request_base.generation = 2;
	request_base.reservation_token = 6;
	request_token = 7;
	pg_atomic_write_u64(&request_own.generation, 2);
	pg_atomic_write_u64(&request_own.reservation_token, 7);
	pg_atomic_write_u64(
		&((LegacyCancelGate *)fake_pcm_header.data)->resource_x_bootstrap_next_attempt, 13697);
	RX_REQUIRE(rx_begin_reserved_writer(&request, 3, 6));
	rx_local_bytes();
	RX_REQUIRE(PageSetLSNOrigin(disk_shared.data, cluster_node_id));
	local_armed_change = change;
	if (change == LOCAL_ARMED_AFTER_UNLOCK)
		rx_native_boundary = rx_local_armed_after_unlock;
	else
		complete_on_content = rx_local_armed_on_relock;
	ordinary_panic_hook = rx_catch_native_panic;
	if (sigsetjmp(rx_armed_panic, 0) == 0)
		result = rf_run();
	ordinary_panic_hook = NULL;
	PG_exception_stack = saved;
	error_context_stack = context;
	UT_ASSERT(rx_native_boundary == NULL);
	rx_native_boundary = NULL;
	UT_ASSERT(complete_on_content == NULL);
	complete_on_content = NULL;
	UT_ASSERT_EQ(ordinary_panics, finish ? 0 : 1);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff, finish);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), finish							 ? 0
														  : change == LOCAL_ARMED_OTHER_HOLD ? 2
																							 : 1);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_io_calls, 0);
	if (finish) {
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(PageGetLSN(disk_shared.data),
					 PageGetLSN(disk_bytes.data) + (change == LOCAL_ARMED_NEWER));
		UT_ASSERT_EQ(((PageHeader)disk_shared.data)->pd_block_scn,
					 ((PageHeader)disk_bytes.data)->pd_block_scn + (change == LOCAL_ARMED_NEWER));
	} else {
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 RESOURCE_X_DELIVERY_ACQUIRE_READ_ARMED);
	}
	if (!ordinary_panics)
		cluster_gcs_block_first_fill_end(&request);
	else
		disk_exit_count = ordinary_startup_exit_count;
	complete_idle();
}

UT_TEST(test_local_armed_dirty_page)
{
	rx_local_armed_handoff(LOCAL_ARMED_DIRTY);
}
UT_TEST(test_local_armed_newer_page)
{
	rx_local_armed_handoff(LOCAL_ARMED_NEWER);
}
UT_TEST(test_local_armed_other_hold)
{
	rx_local_armed_handoff(LOCAL_ARMED_OTHER_HOLD);
}
UT_TEST(test_local_armed_changed_io)
{
	rx_local_armed_handoff(LOCAL_ARMED_IO_DRIFT);
}
UT_TEST(test_local_armed_equal_time_change)
{
	rx_local_armed_handoff(LOCAL_ARMED_EQUAL_TIME);
}

UT_TEST(test_local_armed_dirty_after_final_unlock)
{
	rx_local_armed_handoff(LOCAL_ARMED_AFTER_UNLOCK);
}

enum SpaceHandoffCase {
	SPACE_EXACT_WITHOUT_RECORD,
	SPACE_WRITTEN,
	SPACE_REPLACED,
	SPACE_CHANGED_WITHOUT_RECORD
};

static void
rx_space_local_handoff(enum SpaceHandoffCase which)
{
#include "test_cluster_native_cancel_gate.inc"
	ClusterGcsFirstFill request;
	ClusterAcquireDiskGuard guard = { 0 };
	ClusterAcquireHandoffTrace trace = CLUSTER_HANDOFF_TRACE_INIT;
	ResourceXDeliveryClaim current, execution;
	ResourceXAcquireReadReceipt receipt = { 0 };
	ResourceXDecodedFrame grant, image;
	ResourceXRequesterJoinSnapshot join;
	ClusterSpaceIdentity id = { 0 };
	Page page = disk_shared.data;
	LWLock *content = BufferDescriptorGetContentLock(&request_buf);
	BufferTag tag = { .spcOid = 1663,
					  .dbOid = 5,
					  .relNumber = 2608,
					  .forkNum = SPACE_FORKNUM,
					  .blockNum = 0 };

	resident_start(&request, 3);
	cluster_shared_catalog = true;
	request_buf.tag = request_base.tag = tag;
	request_prepared.common.logical_assertion.resource = tag;
	request_base.generation = request_base.reservation_token = 1;
	request_token = 2;
	pg_atomic_write_u64(&request_own.generation, 1);
	pg_atomic_write_u64(&request_own.reservation_token, request_token);
	pg_atomic_write_u64(
		&((LegacyCancelGate *)fake_pcm_header.data)->resource_x_bootstrap_next_attempt, 183);
	RX_REQUIRE(rx_begin_reserved_writer(&request, 3, 6));
	RX_REQUIRE(prepared_claim.observation.request.assertion_sequence == 183);
	RX_REQUIRE(!ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	id.key.system_identifier = 7;
	id.key.database_incarnation = 9;
	id.key.locator = BufTagGetRelFileLocator(&tag);
	memset(id.key.storage_uuid, 0xa7, 16);
	memset(id.incarnation, 0x61, 16);
	id.sequence = id.operation = 1;
	id.state = CLUSTER_SPACE_IDENTITY_LIVE;

	LWLockAcquire(content, LW_EXCLUSIVE);
	UT_ASSERT(cluster_space_identity_page_encode(&id, 3157, page, BLCKSZ));
	PageSetLSNPreserveOrigin(page, 43584504);
	UT_ASSERT(PageSetLSNOrigin(page, cluster_node_id));
	((PageHeader)page)->pd_checksum = pg_checksum_page(page, tag.blockNum);
	LWLockRelease(content);
	guard.buf = &request_buf;
	guard.owner = CurrentResourceOwner;
	guard.base = request_base;
	guard.episode = prepared_episode;
	guard.original = prepared_claim;
	RX_REQUIRE(cluster_pcm_lock_resource_x_requester_acquire_read_close_observe_exact(
				   &prepared_claim, &prepared_episode, &current, &receipt)
			   == RESOURCE_X_APPLY_APPLIED);
	RX_REQUIRE(cluster_bufmgr_acquire_fill_execution(&guard, &request_admission, &current, &grant,
													 &image, &join, &execution)
			   == RESOURCE_X_APPLY_APPLIED);
	RX_REQUIRE(cluster_bufmgr_acquire_local_current_receipt(&guard, &execution, &grant, &receipt));
	RX_REQUIRE(receipt.page_lsn == 43584504 && receipt.page_scn == 3157);
	RX_REQUIRE(cluster_pcm_lock_resource_x_requester_acquire_read_arm_exact(
				   &execution, &prepared_episode, &receipt)
			   == RESOURCE_X_APPLY_APPLIED);
	RX_REQUIRE(
		cluster_bufmgr_pcm_own_acquire_continue_disk_exact(
			&request_buf, &request_base, &prepared_episode, &request_admission, &prepared_claim)
		== RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 2);
	if (which == SPACE_EXACT_WITHOUT_RECORD || which == SPACE_CHANGED_WITHOUT_RECORD)
		guard.has_space_incarnation = false; /* handoff resumed without the producing stack */
	if (which == SPACE_REPLACED) {
		/* Even byte-exact live data cannot override contrary installer evidence. */
		ClusterAcquireDiskGuard other = guard;

		other.has_space_incarnation = true;
		memcpy(other.space_incarnation, id.incarnation, sizeof(other.space_incarnation));
		other.space_incarnation[0] ^= 1;
		UT_ASSERT_EQ(cluster_bufmgr_acquire_disk_handoff_observed(&other, &trace),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(trace.identity_reason && strcmp(trace.identity_reason, "different_segment") == 0);
	}
	if (which == SPACE_WRITTEN || which == SPACE_REPLACED) {
		LWLockAcquire(content, LW_EXCLUSIVE);
		if (which == SPACE_REPLACED)
			id.incarnation[0]++;
		UT_ASSERT(cluster_space_identity_page_encode(&id, 3158, page, BLCKSZ));
		PageSetLSNPreserveOrigin(page, 43584536);
		UT_ASSERT(PageSetLSNOrigin(page, cluster_node_id));
		((PageHeader)page)->pd_checksum = pg_checksum_page(page, tag.blockNum);
		LWLockRelease(content);
	}
	if (which == SPACE_CHANGED_WITHOUT_RECORD) {
		/* Keep both clocks unchanged; the exact CRC is independently required. */
		LWLockAcquire(content, LW_EXCLUSIVE);
		page[BLCKSZ - 1] ^= 1;
		LWLockRelease(content);
		UT_ASSERT_EQ(cluster_bufmgr_acquire_disk_handoff_observed(&guard, &trace),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(trace.identity_reason != NULL
				  && strcmp(trace.identity_reason, "no_private_record") == 0);
		LWLockAcquire(content, LW_EXCLUSIVE);
		page[BLCKSZ - 1] ^= 1;
		LWLockRelease(content);
	}
	if (which == SPACE_REPLACED) {
		UT_ASSERT_EQ(cluster_bufmgr_acquire_disk_handoff_observed(&guard, &trace),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(trace.identity_reason != NULL
				  && strcmp(trace.identity_reason, "different_segment") == 0);
	} else {
		UT_ASSERT_EQ(cluster_bufmgr_acquire_disk_handoff_observed(&guard, &trace),
					 RESOURCE_X_APPLY_APPLIED);
		if (which == SPACE_WRITTEN)
			UT_ASSERT(trace.identity_reason != NULL
					  && strcmp(trace.identity_reason, "same_segment") == 0);
	}
	cluster_gcs_block_first_fill_end(&request);
	cluster_shared_catalog = false;
	complete_idle();
}

UT_TEST(test_space_local_exact_without_private_identity)
{
	rx_space_local_handoff(SPACE_EXACT_WITHOUT_RECORD);
}
UT_TEST(test_space_local_write_with_original_identity)
{
	rx_space_local_handoff(SPACE_WRITTEN);
}
UT_TEST(test_space_local_replaced_identity)
{
	rx_space_local_handoff(SPACE_REPLACED);
}
UT_TEST(test_space_local_missing_identity_requires_exact_crc)
{
	rx_space_local_handoff(SPACE_CHANGED_WITHOUT_RECORD);
}

/* R11 admission is a controlled membership input in this component. The
 * native freeze, zero-residual proof and thaw are all production operations.
 * Finish the switch before bufmgr consumes the closed admission sample. */
static unsigned writer_gate_samples;
static ClusterSemanticAdmissionResult
writer_switch_gate(void)
{
	ResourceXGateSnapshot gate;
	ResourceXReconfigToken token;
	ResourceXReconfigBatch batch;

	writer_gate_samples++;
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(writer_gate_samples, 1);
	if (writer_gate_samples > 1)
		return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
	UT_ASSERT_EQ(gate.phase, RESOURCE_X_GATE_OPEN);
	UT_ASSERT_EQ(gate.formation, 17);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT(!ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	UT_ASSERT(cluster_resource_x_reconfig_freeze(17, 18, &token));
	UT_ASSERT_EQ(cluster_resource_x_reconfig_sweep(&token, 4, &batch), RESOURCE_X_RECONFIG_MORE);
	UT_ASSERT_EQ(cluster_resource_x_reconfig_sweep(&token, 4, &batch), RESOURCE_X_RECONFIG_DONE);
	UT_ASSERT(batch.zero_residual);
	UT_ASSERT(cluster_resource_x_reconfig_thaw_exact(&token));
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_open_exact(18));
	return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
}

UT_TEST(test_writer_preserves_R11_closed_after_R8_thaw)
{
	uint64 deadline = UINT64_C(9000000);
	int pins;

	rx_writer_start(1, 1);
	pins = request_private_pin(1);
	writer_gate_samples = 0;
	reported_predicate = NULL;
	ordinary_admission_sample = writer_switch_gate;
	UT_ASSERT(rx_prepare_until(NULL, &deadline) == NULL);
	ordinary_admission_sample = NULL;
	UT_ASSERT_EQ(writer_gate_samples, 1);
	UT_ASSERT_EQ(wc_failures, 1);
	UT_ASSERT_EQ(wc_error_result, RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_STR_EQ(reported_predicate, "semantic_admission");
	UT_ASSERT_EQ(reported_actual, CLUSTER_SEMANTIC_ADMISSION_CLOSED);
	UT_ASSERT_EQ(reported_expected, CLUSTER_SEMANTIC_ADMISSION_OK);
	UT_ASSERT_EQ(reported_request, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(ordinary_leaves, 0);
	UT_ASSERT_EQ(deadline, UINT64_C(9000000));
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(request_private_pin(1), pins);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	complete_idle();
}

static uint64 writer_unissued_token;

static ClusterSemanticAdmissionResult
writer_changed_admission(void)
{
	uint64 token = cluster_pcm_own_reservation_token_get(0);

	writer_gate_samples++;
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(ordinary_leaves, 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	if (writer_gate_samples == 1) {
		writer_unissued_token = token;
		return CLUSTER_SEMANTIC_ADMISSION_GENERATION_CHANGED;
	}
	UT_ASSERT_EQ(writer_gate_samples, 2);
	UT_ASSERT_EQ(token, writer_unissued_token + 1);
	return CLUSTER_SEMANTIC_ADMISSION_OK;
}

UT_TEST(test_writer_reacquires_after_unissued_R11_generation_change)
{
	ClusterPcmXWriterLedgerEntry *volatile writer = NULL;
	const uint64 original_deadline = UINT64_C(9000000);
	uint64 deadline = original_deadline;
	int pins;

	rx_writer_start(1, 1);
	pins = request_private_pin(1);
	UT_ASSERT(pins > 0);
	writer_gate_samples = 0;
	ordinary_admission_sample = writer_changed_admission;
	writer = rx_prepare_until(NULL, &deadline);
	ordinary_admission_sample = NULL;
	UT_ASSERT(writer != NULL);
	UT_ASSERT_EQ(writer_gate_samples, 2);
	UT_ASSERT_EQ(wc_failures, 0);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(request_private_pin(1), pins);
	UT_ASSERT_EQ(deadline, original_deadline);
	UT_ASSERT(fake_pcm_clock_us < original_deadline);
	if (writer != NULL) {
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(ordinary_material.request.common.resource_formation, 17);
		UT_ASSERT_EQ(writer->authority.ref.formation, 17);
		UT_ASSERT_EQ(writer->authority.ref.acquisition_generation,
					 ordinary_material.request.common.assertion_sequence);
		LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
		UT_ASSERT_EQ(writer->phase, PCM_X_WRITER_LEDGER_ACTIVE);
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
		UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
		cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
		LWLockRelease(writer->content_lock);
		cluster_bufmgr_pcm_x_writer_release(writer);
	}
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	complete_idle();
}

UT_TEST(test_writer_rejects_second_prepare_with_original_ledger)
{
	ClusterPcmXWriterLedgerEntry *first;
	ClusterPcmXWriterLedgerEntry before;
	PGIOAlignedBlock page;
	uint64 generation, token;
	unsigned sends;
	int pins;

	rx_writer_start(1, 1);
	first = rx_prepare(NULL);
	RX_REQUIRE(first != NULL);
	before = *first;
	memcpy(page.data, disk_shared.data, BLCKSZ);
	generation = cluster_pcm_own_gen_get(0);
	token = cluster_pcm_own_reservation_token_get(0);
	sends = ordinary_sends;
	pins = request_private_pin(1);
	UT_ASSERT(rx_prepare(NULL) == NULL);
	UT_ASSERT_EQ(wc_failures, 1);
	UT_ASSERT_EQ(wc_error_result, RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_EQ(wc_error_sqlstate, ERRCODE_OBJECT_IN_USE);
	UT_ASSERT(wc_error_operation && strcmp(wc_error_operation, "reuse target writer ledger") == 0);
	UT_ASSERT_EQ(ordinary_sends, sends);
	UT_ASSERT_EQ(request_private_pin(1), pins);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
	UT_ASSERT(memcmp(page.data, disk_shared.data, BLCKSZ) == 0);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == first);
	UT_ASSERT(memcmp(first, &before, sizeof(before)) == 0);
	LWLockAcquire(first->content_lock, LW_EXCLUSIVE);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(first, true));
	cluster_bufmgr_pcm_x_writer_mark_releasing(first);
	LWLockRelease(first->content_lock);
	cluster_bufmgr_pcm_x_writer_release(first);
	complete_idle();
}

UT_TEST(test_resident_writer_rejects_malformed_reservation_before_wait)
{
	for (int cut = 0; cut < 2; ++cut) {
		const uint32 flags = cut == 0 ? PCM_OWN_FLAG_GRANT_PENDING
									  : PCM_OWN_FLAG_GRANT_PENDING | PCM_OWN_FLAG_REVOKING;
		const uint64 token = cut == 0 ? 0 : 21;
		PGAlignedBlock page;
		uint64 generation;

		rx_writer_start(1, 1);
		generation = cluster_pcm_own_gen_get(0);
		memcpy(page.data, disk_shared.data, BLCKSZ);
		pg_atomic_write_u64(&request_own.reservation_token, token);
		pg_atomic_write_u32(&request_own.flags, flags);
		rx_cancel_wait = true;
		UT_ASSERT(rx_prepare(NULL) == NULL);
		UT_ASSERT_EQ(wc_waits, 0);
		UT_ASSERT_EQ(wc_failures, 1);
		UT_ASSERT_EQ(wc_error_sqlstate, ERRCODE_DATA_CORRUPTED);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), flags);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
		UT_ASSERT_EQ(memcmp(page.data, disk_shared.data, BLCKSZ), 0);
	}
}

UT_TEST(test_retry_aware_writer_rejects_wrong_pinned_resource)
{
	BufferTag expected;
	ClusterPcmXWriterLedgerEntry *volatile writer = NULL;
	volatile bool rejected = false;
	bool transient = false;
	uint64 deadline = 0, generation;
	PGAlignedBlock page;

	rx_writer_start(1, 1);
	expected = request_buf.tag;
	expected.blockNum++;
	generation = cluster_pcm_own_gen_get(0);
	memcpy(page.data, disk_shared.data, BLCKSZ);
	UT_ASSERT(request_private_pin(1) > 0);
	PG_TRY();
	{
		writer = cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &expected,
															PCM_LOCK_MODE_X, 77, &deadline, NULL,
															&transient, NULL, NULL, NULL);
	}
	PG_CATCH();
	{
		rejected = true;
	}
	PG_END_TRY();
	UT_ASSERT(rejected && !transient && writer == NULL);
	UT_ASSERT_EQ(wc_error_result, RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(wc_error_sqlstate, ERRCODE_DATA_CORRUPTED);
	UT_ASSERT_EQ(wc_failures, 1);
	UT_ASSERT_EQ(ordinary_sends + wc_waits, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(memcmp(page.data, disk_shared.data, BLCKSZ), 0);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
}

/* An older result cannot authorize failure of the independently open gate. */
UT_TEST(test_writer_with_wrong_formation_does_not_close_current_gate)
{
	ResourceXGateSnapshot before, after;
	ClusterPcmXWriterLedgerEntry *writer;

	rx_writer_start(1, 1);
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&before));
	substitute_old_formation = true;
	writer = rx_prepare(NULL);
	substitute_old_formation = false;
	UT_ASSERT(writer == NULL && wc_failures == 1);
	UT_ASSERT_EQ(wc_error_result, RESOURCE_X_APPLY_STALE);
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&after));
	UT_ASSERT_EQ(after.formation, before.formation);
	UT_ASSERT_EQ(after.freeze_generation, before.freeze_generation);
	UT_ASSERT_EQ(after.phase, RESOURCE_X_GATE_OPEN);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.writer_activation_token), 0);
}

static bool chain_output_ended;
static void
chain_finish_output(void)
{
	uint32 workers;
	uint32 state;

	UT_ASSERT(fake_cv_prepared);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	state = stage_header_lock(&request_buf);
	UT_ASSERT(state & BM_IO_IN_PROGRESS);
	UT_ASSERT_EQ(cluster_pcm_own_write_io_complete(0, &workers), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state & ~BM_IO_IN_PROGRESS);
	ConditionVariableBroadcast(BufferDescriptorGetIOCV(&request_buf));
	chain_output_ended = true;
}

UT_TEST(test_chain_1509_output_completed_at_registration_needs_no_retry_sleep)
{
	ClusterPcmXWriterLedgerEntry *writer;
	uint32 state;

	rx_writer_start(2, 4);
	state = stage_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state | BM_IO_IN_PROGRESS);
	chain_output_ended = false;
	fake_cv_prepare_hook = chain_finish_output;
	rx_cancel_wait = true; /* A generic polling wait is the old path. */
	writer = rx_prepare(NULL);
	fake_cv_prepare_hook = NULL;
	UT_ASSERT(chain_output_ended);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT(writer != NULL);
	if (writer != NULL) {
		LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
		cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
		LWLockRelease(writer->content_lock);
		cluster_bufmgr_pcm_x_writer_release(writer);
	}
	complete_idle();
}

static void
chain_output_during_conversion(void)
{
	uint32 state = stage_header_lock(&request_buf);

	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state | BM_IO_IN_PROGRESS);
	fake_cv_prepare_hook = chain_finish_output;
}

UT_TEST(test_chain_1510_unissued_S_returns_GP_before_original_output_completion)
{
	ClusterPcmXWriterLedgerEntry *writer;
	uint64 token;

	rx_writer_start(3, 6);
	rx_local_bytes();
	pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY | BM_JUST_DIRTIED);
	token = cluster_pcm_own_reservation_token_get(0);
	chain_output_ended = false;
	chain_before_begin = chain_output_during_conversion;
	rx_cancel_wait = true;
	writer = rx_prepare(NULL);
	chain_before_begin = fake_cv_prepare_hook = NULL;
	UT_ASSERT(chain_output_ended);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token + 2);
	UT_ASSERT(writer != NULL);
	if (writer != NULL) {
		LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
		cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
		LWLockRelease(writer->content_lock);
		cluster_bufmgr_pcm_x_writer_release(writer);
	}
	complete_idle();
}

static uint64 chain_original_deadline;
static void
chain_expire_during_registration(void)
{
	UT_ASSERT(fake_cv_prepared);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	fake_pcm_clock_us = chain_original_deadline;
}

UT_TEST(test_chain_1509_periodic_expiry_at_registration_does_not_sleep_or_abort_output)
{
	uint64 deadline = UINT64_C(5000);
	uint32 state, workers;
	bool deferred = false;
	int sleeps;

	rx_writer_start(2, 4);
	fake_pcm_clock_us = 100;
	chain_original_deadline = deadline;
	state = stage_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state | BM_IO_IN_PROGRESS);
	sleeps = fake_cv_sleep_count;
	fake_cv_prepare_hook = chain_expire_during_registration;
	rx_cancel_wait = true;
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
														 PCM_LOCK_MODE_X, 77, &deadline, NULL, NULL,
														 NULL, &deferred, NULL)
			  == NULL);
	UT_ASSERT(deferred && !fake_cv_prepared);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps);
	UT_ASSERT_EQ(deadline, chain_original_deadline);
	UT_ASSERT_EQ(wc_waits + wc_failures + ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	state = stage_header_lock(&request_buf);
	UT_ASSERT(state & BM_IO_IN_PROGRESS);
	UT_ASSERT_EQ(cluster_pcm_own_write_io_complete(0, &workers), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state & ~BM_IO_IN_PROGRESS);
	complete_idle();
}

UT_TEST(test_chain_1509_periodic_expiry_before_available_GP_does_not_reserve_or_send)
{
	uint64 deadline = UINT64_C(5000);
	uint64 token;
	bool deferred = false;
	ClusterPcmXWriterLedgerEntry *writer;

	rx_writer_start(2, 4);
	token = cluster_pcm_own_reservation_token_get(0);
	fake_pcm_clock_us = deadline;
	/* Stop the old path at the first peer sample, after its forbidden GP. */
	ordinary_peer_unready_once = true;
	writer = cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
														PCM_LOCK_MODE_X, 77, &deadline, NULL, NULL,
														NULL, &deferred, NULL);
	UT_ASSERT(writer == NULL && deferred);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
	UT_ASSERT_EQ(ordinary_sends + wc_waits + wc_failures, 0);
	UT_ASSERT_EQ(deadline, UINT64_C(5000));
	if (writer != NULL) {
		LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
		cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
		LWLockRelease(writer->content_lock);
		cluster_bufmgr_pcm_x_writer_release(writer);
	}
	complete_idle();
}

UT_TEST(test_chain_1509_returns_to_native_begin_after_an_original_GP_was_withdrawn)
{
	ClusterPcmXWriterLedgerEntry *writer;
	uint64 token;

	rx_writer_start(2, 4);
	token = cluster_pcm_own_reservation_token_get(0);
	chain_header_count = 0;
	chain_move_reservation = true;
	rx_cancel_wait = true;
	writer = rx_prepare(NULL);
	UT_ASSERT(!chain_move_reservation);
	chain_move_reservation = false;
	UT_ASSERT_EQ(chain_predecessor_token, token + 1);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token + 2);
	UT_ASSERT(writer != NULL);
	if (writer != NULL) {
		LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
		cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
		LWLockRelease(writer->content_lock);
		cluster_bufmgr_pcm_x_writer_release(writer);
	}
	complete_idle();
}

UT_TEST(test_chain_1509_mismatched_activation_has_no_owner_to_wait_for)
{
	uint64 token;

	rx_writer_start(2, 4);
	token = cluster_pcm_own_reservation_token_get(0);
	pg_atomic_write_u64(&request_own.writer_activation_token, token + 1);
	rx_cancel_wait = true;
	UT_ASSERT(rx_prepare(NULL) == NULL);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(wc_failures, 1);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.writer_activation_token), token + 1);
	complete_idle();
}

UT_TEST(test_chain_2601_records_completed_withdrawal_and_closes_probe)
{
	uint64 deadline = 0;
	bool deferred = false;

	rx_writer_start(2, 4);
	ordinary_peer_unready_once = true;
	chain_watch_withdraw = true;
	chain_withdraw_records = chain_withdraw_ends = 0;
	chain_withdraw_flags = UINT32_MAX;
	chain_withdraw_kind = CLUSTER_PCM_DECISION_NONE;
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
														 PCM_LOCK_MODE_X, 77, &deadline, NULL, NULL,
														 NULL, &deferred, NULL)
			  == NULL);
	chain_watch_withdraw = false;
	cluster_trace_tx_identity = false;
	UT_ASSERT(deferred);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(chain_withdraw_records, 1);
	UT_ASSERT_EQ(chain_withdraw_flags, 0);
	UT_ASSERT_EQ(chain_withdraw_kind, CLUSTER_PCM_DECISION_RESAMPLE);
	UT_ASSERT_EQ(chain_withdraw_ends, 1);
	complete_idle();
}

/* Use the real BufferIO completion body and its existing per-slot publish.
 * The port CV leaf parks the reader on a host condition variable. */
#define LockBufHdr stage_header_lock
#define TerminateBufferIO slot_finish_output
#define ereport(level, rest) ordinary_report(level)
#define ConditionVariableBroadcast rx_slot_broadcast
#include "test_cluster_native_disk_terminate.inc"
#undef ConditionVariableBroadcast
#undef ereport
#undef TerminateBufferIO
#undef LockBufHdr

static pthread_mutex_t slot_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t slot_event = PTHREAD_COND_INITIALIZER;
static ResourceOwner slot_output_owner;
static ClusterPcmOwnSnapshot slot_rv;
static ConditionVariable *slot_target;
static uint64 slot_deadline;
static unsigned slot_sleeps, slot_publishes, slot_timeouts;
static instr_time slot_signal_at;
typedef enum SlotTestOwner {
	SLOT_OUTPUT,
	SLOT_REVOKE,
	SLOT_GRANT,
	SLOT_GATE,
	SLOT_FREEZE
} SlotTestOwner;
static SlotTestOwner slot_owner;
static ClusterBufmgrFirstFill slot_gp;
static bool slot_ack, slot_worker_owns_mutex;

static void
slot_publish(ConditionVariable *cv)
{
	if (!slot_worker_owns_mutex)
		return;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state) & BM_LOCKED, 0);
	UT_ASSERT(cv == slot_target);
	if (cv == slot_target) {
		slot_publishes++;
		slot_ack = true;
		INSTR_TIME_SET_CURRENT(slot_signal_at);
		pthread_cond_signal(&slot_event);
	}
}

static void *
slot_original_owner(void *arg)
{
	/* The reader holds this mutex through pthread_create. The publisher
	 * cannot enter until the reader atomically enrolls and sleeps. */
	pthread_mutex_lock(&slot_mutex);
	slot_worker_owns_mutex = true;
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT(fake_cv_prepared);
	if (slot_owner == SLOT_OUTPUT) {
		ResourceOwner reader = CurrentResourceOwner;

		CurrentResourceOwner = slot_output_owner;
		slot_finish_output(&request_buf, false, 0);
		CurrentResourceOwner = reader;
	} else if (slot_owner == SLOT_GRANT) {
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
		UT_ASSERT(cluster_bufmgr_first_fill_abort_unissued(&slot_gp));
		UT_ASSERT(slot_gp.unissued_quiet);
	} else if (slot_owner == SLOT_GATE || slot_owner == SLOT_FREEZE) {
		ResourceXGateSnapshot gate;
		unsigned prior = source_drain_latch_wakes;

		UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
		if (slot_owner == SLOT_FREEZE) {
			ResourceXReconfigToken token;

			UT_ASSERT(cluster_resource_x_reconfig_freeze_exact(gate.formation, gate.formation + 1,
															   UINT32_C(1) << 1, &token));
		} else
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
						 RESOURCE_X_APPLY_APPLIED);
		/* The host latch leaf records each real SetLatch and its destination. */
		UT_ASSERT_EQ(source_drain_latch_wakes, prior + 1);
		if (source_drain_latch_wakes == prior + 1
			&& source_drain_woken_latch == &request_proc.procLatch) {
			slot_ack = true;
			INSTR_TIME_SET_CURRENT(slot_signal_at);
			pthread_cond_signal(&slot_event);
		}
	} else {
		ClusterPcmOwnSnapshot wrong = slot_rv;

		wrong.reservation_token++;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_s_revoke(&request_buf, &wrong),
					 CLUSTER_PCM_OWN_STALE);
		UT_ASSERT(!slot_ack);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_s_revoke(&request_buf, &slot_rv),
					 CLUSTER_PCM_OWN_OK);
	}
	slot_worker_owns_mutex = false;
	pthread_mutex_unlock(&slot_mutex);
	return NULL;
}

static bool
slot_wait(ConditionVariable *cv, long timeout_ms, uint32 event)
{
	pthread_t thread;
	struct timespec deadline;
	instr_time started, elapsed;
	int rc = 0;

	slot_sleeps++;
	UT_ASSERT(fake_cv_prepared && fake_lwlock_depth == 0);
	UT_ASSERT(cv == BufferDescriptorGetIOCV(&request_buf));
	UT_ASSERT_EQ(slot_sleeps, 1);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_NATIVE_SLOT);
	UT_ASSERT_EQ(*my_wait_event_info, WAIT_EVENT_PCM_NATIVE_SLOT);
	slot_target = cv;
	UT_ASSERT_EQ(timeout_ms, (long)((slot_deadline - fake_pcm_clock_us + 999) / 1000));
	UT_ASSERT(timeout_ms > 32);
	clock_gettime(CLOCK_REALTIME, &deadline);
	deadline.tv_sec += 2; /* Broken publisher watchdog, not the product deadline. */
	INSTR_TIME_SET_CURRENT(started);
	pthread_mutex_lock(&slot_mutex);
	rc = pthread_create(&thread, NULL, slot_original_owner, NULL);
	UT_ASSERT_EQ(rc, 0);
	if (rc != 0) {
		pthread_mutex_unlock(&slot_mutex);
		pg_re_throw();
	}
	while (!slot_ack && rc == 0)
		rc = pthread_cond_timedwait(&slot_event, &slot_mutex, &deadline);
	if (slot_ack) {
		const char *names[] = { "output", "revoke", "grant", "gate", "freeze" };
		instr_time resume;

		INSTR_TIME_SET_CURRENT(resume);
		INSTR_TIME_SUBTRACT(resume, slot_signal_at);
		printf("# 1509 %s publisher signal to parked host waiter resume " UINT64_FORMAT " us\n",
			   names[slot_owner], (uint64)INSTR_TIME_GET_MICROSEC(resume));
	}
	pthread_mutex_unlock(&slot_mutex);
	pthread_join(thread, NULL);
	if (!slot_ack) {
		slot_timeouts++;
		pg_re_throw();
	}
	UT_ASSERT_EQ(rc, 0);
	INSTR_TIME_SET_CURRENT(elapsed);
	INSTR_TIME_SUBTRACT(elapsed, started);
	UT_ASSERT((uint64)INSTR_TIME_GET_MICROSEC(elapsed) < (uint64)timeout_ms * 1000);
	UT_ASSERT(fake_pcm_clock_us < slot_deadline);
	return false;
}

static void
slot_wait_test(SlotTestOwner owner, bool report_error)
{
	ClusterPcmXWriterLedgerEntry *volatile writer = NULL;
	PROC_HDR header = { 0 };
	PROC_HDR *saved_header = ProcGlobal;
	uint32 *saved_wait = my_wait_event_info;
	bool output = owner == SLOT_OUTPUT;
	bool gate = owner == SLOT_GATE || owner == SLOT_FREEZE;
	bool barrier = false;
	ClusterPcmOwnSnapshot before;
	uint64 deadline, generation;
	uint32 state;

	rx_writer_start(output || owner == SLOT_GRANT ? 2 : 3, output || owner == SLOT_GRANT ? 4 : 6);
	if (!output && owner != SLOT_GRANT)
		rx_local_bytes();
	generation = cluster_pcm_own_gen_get(0);
	if (output) {
		slot_output_owner = ResourceOwnerCreate(NULL, "1509 physical writer");
		ResourceOwnerEnlargeBufferIOs(slot_output_owner);
		ResourceOwnerRememberBufferIO(slot_output_owner, BufferDescriptorGetBuffer(&request_buf));
		state = stage_header_lock(&request_buf);
		UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&request_buf, state | BM_IO_IN_PROGRESS);
	} else if (owner == SLOT_GRANT) {
		memset(&slot_gp, 0, sizeof(slot_gp));
		slot_gp.buf = &request_buf;
		slot_gp.owner = CurrentResourceOwner;
		slot_gp.resident = slot_gp.pending = true;
		slot_gp.backend_id = MyBackendId;
		slot_gp.backend_generation = MyProc->cluster_grd_generation;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &slot_gp.base),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(
			cluster_bufmgr_pcm_own_begin_x_reservation(&request_buf, &slot_gp.base, &slot_gp.token),
			CLUSTER_PCM_OWN_OK);
	} else {
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &before), CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_begin_s_revoke(&request_buf, &before, &slot_rv),
					 CLUSTER_PCM_OWN_OK);
	}
	slot_deadline = deadline = fake_pcm_clock_us + UINT64_C(30000000);
	slot_owner = owner;
	if (gate) {
		header.allProcs = &request_proc;
		header.allProcCount = 1;
		ProcGlobal = &header;
		my_wait_event_info = (uint32 *)&request_proc.wait_event_info;
	}
	slot_sleeps = slot_publishes = slot_timeouts = 0;
	slot_ack = false;
	slot_target = NULL;
	rx_slot_publish = slot_publish;
	rx_slot_sleep = slot_wait;
	rx_cancel_wait = true;
	PG_TRY();
	{
		writer = cluster_bufmgr_pcm_x_writer_prepare_target(
			&request_buf, &request_buf.tag, PCM_LOCK_MODE_X, 77, &deadline,
			gate && !report_error ? &barrier : NULL, NULL, NULL, NULL, NULL);
	}
	PG_CATCH();
	{}
	PG_END_TRY();
	rx_slot_publish = NULL;
	rx_slot_sleep = NULL;
	ProcGlobal = saved_header;
	my_wait_event_info = saved_wait;
	UT_ASSERT_EQ(slot_sleeps, 1);
	UT_ASSERT_EQ(slot_publishes, gate ? 0 : 1);
	UT_ASSERT_EQ(slot_timeouts, 0);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(deadline, slot_deadline);
	if (gate) {
		UT_ASSERT(barrier == !report_error && writer == NULL);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(wc_failures, report_error ? 1 : 0);
		if (report_error) {
			UT_ASSERT_NOT_NULL(reported_predicate);
			if (reported_predicate)
				UT_ASSERT_STR_EQ(reported_predicate, "slot_gate_phase");
			UT_ASSERT_EQ(reported_actual, owner == SLOT_FREEZE ? RESOURCE_X_GATE_FROZEN
															   : RESOURCE_X_GATE_RECOVERY_BLOCKED);
			UT_ASSERT_EQ(reported_expected, RESOURCE_X_GATE_OPEN);
			UT_ASSERT_EQ(reported_request, 0);
		}
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_s_revoke(&request_buf, &slot_rv),
					 CLUSTER_PCM_OWN_OK);
		complete_idle();
		return;
	}
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation + 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT(writer != NULL);
	if (writer != NULL) {
		LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
		cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
		LWLockRelease(writer->content_lock);
		cluster_bufmgr_pcm_x_writer_release(writer);
	}
	if (output)
		UT_ASSERT(!ResourceOwnerHasBufferIO(slot_output_owner, 1));
	complete_idle();
}

UT_TEST(test_1509_output_owner_wakes_sleeping_writer_on_its_slot_CV)
{
	slot_wait_test(SLOT_OUTPUT, false);
}

UT_TEST(test_1509_original_revoke_owner_wakes_sleeping_writer_on_its_slot_CV)
{
	slot_wait_test(SLOT_REVOKE, false);
}

UT_TEST(test_1509_original_GP_wakes_sleeping_writer_on_its_slot_CV)
{
	slot_wait_test(SLOT_GRANT, false);
}

UT_TEST(test_1509_gate_closure_wakes_sleeping_writer_without_releasing_original_revoke)
{
	slot_wait_test(SLOT_GATE, false);
}

UT_TEST(test_1509_member_loss_freezes_gate_and_preserves_original_revoke)
{
	reported_predicate = NULL;
	slot_wait_test(SLOT_FREEZE, true);
}

UT_TEST(test_1509_writer_reports_gate_phase_after_wake)
{
	reported_predicate = NULL;
	slot_wait_test(SLOT_GATE, true);
}

static void
slot_release_before_enrollment(void)
{
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_s_revoke(&request_buf, &slot_rv), CLUSTER_PCM_OWN_OK);
}

static bool
slot_finish_after_interrupt(ConditionVariable *cv, long timeout_ms, uint32 event)
{
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_NATIVE_SLOT);
	UT_ASSERT(timeout_ms > 32);
	UT_ASSERT(slot_interrupt_checks > 0);
	UT_ASSERT(fake_cv_prepared_on == cv);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_s_revoke(&request_buf, &slot_rv), CLUSTER_PCM_OWN_OK);
	UT_ASSERT(fake_cv_signaled);
	return !fake_cv_signaled;
}

UT_TEST(test_1509_nested_interrupt_cannot_strand_original_slot_subscription)
{
	ClusterPcmOwnSnapshot before;

	rx_writer_start(3, 6);
	rx_local_bytes();
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &before), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_begin_s_revoke(&request_buf, &before, &slot_rv),
				 CLUSTER_PCM_OWN_OK);
	slot_nested_interrupt = true;
	slot_interrupt_checks = 0;
	rx_slot_sleep = slot_finish_after_interrupt;
	UT_ASSERT_EQ(cluster_bufmgr_wait_native_slot(&request_buf, &slot_rv, 0, 0,
												 fake_pcm_clock_us + 1000000, NULL, 1509, NULL,
												 NULL),
				 RESOURCE_X_APPLY_REOBSERVE);
	rx_slot_sleep = NULL;
	slot_nested_interrupt = false;
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	complete_idle();
}

UT_TEST(test_1509_original_revoke_released_before_enrollment_needs_no_sleep)
{
	ClusterPcmOwnSnapshot before;
	ClusterPcmXWriterLedgerEntry *writer;

	rx_writer_start(3, 6);
	rx_local_bytes();
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &before), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_begin_s_revoke(&request_buf, &before, &slot_rv),
				 CLUSTER_PCM_OWN_OK);
	rx_before_slot_enroll = slot_release_before_enrollment;
	rx_cancel_wait = true;
	writer = rx_prepare(NULL);
	UT_ASSERT(rx_before_slot_enroll == NULL && writer != NULL);
	rx_before_slot_enroll = NULL;
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	if (writer != NULL) {
		LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
		cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
		LWLockRelease(writer->content_lock);
		cluster_bufmgr_pcm_x_writer_release(writer);
	}
	complete_idle();
}

/* A nested frontend wait receives SIGTERM through its latch while the outer
 * content lock still contributes to InterruptHoldoffCount. */
static bool
slot_signal_shutdown(ConditionVariable *cv, long timeout_ms, uint32 event)
{
	UT_ASSERT(fake_cv_prepared && cv == BufferDescriptorGetIOCV(&request_buf));
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_NATIVE_SLOT);
	UT_ASSERT_EQ(*my_wait_event_info, WAIT_EVENT_PCM_NATIVE_SLOT);
	UT_ASSERT_EQ(fake_lwlock_depth, 1);
	UT_ASSERT_EQ(InterruptHoldoffCount, 1);
	UT_ASSERT_EQ(slot_sleeps++, 0);
	ProcDiePending = true;
	SetLatch(MyLatch);
	return false;
}

UT_TEST(test_1509_nested_frontend_shutdown_unwinds_slot_preserving_outer_content_and_RV)
{
	BufferDesc other = { 0 };
	LWLock *outer = BufferDescriptorGetContentLock(&other);
	ClusterPcmOwnSnapshot before, revoking;
	BackendType saved_role = MyBackendType;
	uint32 saved_holdoff = InterruptHoldoffCount;
	volatile bool caught = false;

	rx_writer_start(3, 6);
	rx_local_bytes();
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &before), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_begin_s_revoke(&request_buf, &before, &revoking),
				 CLUSTER_PCM_OWN_OK);
	MyBackendType = B_BACKEND;
	LWLockAcquire(outer, LW_SHARED);
	InterruptHoldoffCount = 1;
	slot_sleeps = 0;
	rx_slot_sleep = slot_signal_shutdown;
	fake_error_use_pg_exception_stack = true;
	PG_TRY();
	{
		(void)cluster_bufmgr_wait_native_slot(
			&request_buf, &revoking, 0,
			pg_atomic_read_u64(&ClusterPcmOwnArray[0].write_io_generation), 0, NULL, 1509, NULL,
			NULL);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	rx_slot_sleep = NULL;
	fake_error_use_pg_exception_stack = false;
	UT_ASSERT(caught && ProcDiePending && !fake_cv_prepared);
	UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_ADMIN_SHUTDOWN);
	UT_ASSERT_EQ(slot_sleeps, 1);
	UT_ASSERT_EQ(*my_wait_event_info, 0);
	UT_ASSERT_EQ(InterruptHoldoffCount, 1);
	UT_ASSERT(LWLockHeldByMeInMode(outer, LW_SHARED));
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), revoking.reservation_token);
	UT_ASSERT_EQ(ordinary_sends + wc_waits, 0);
	ProcDiePending = false;
	InterruptHoldoffCount = saved_holdoff;
	LWLockRelease(outer);
	MyBackendType = saved_role;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_s_revoke(&request_buf, &revoking),
				 CLUSTER_PCM_OWN_OK);
	complete_idle();
}

UT_TEST(test_1509_transient_caller_with_expired_budget_cannot_open_a_new_GP)
{
	uint64 deadline = UINT64_C(5000);
	uint64 token;
	bool transient = false;

	rx_writer_start(2, 4);
	token = cluster_pcm_own_reservation_token_get(0);
	fake_pcm_clock_us = deadline;
	ordinary_peer_unready_once = true;
	PG_TRY();
	{
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
															 PCM_LOCK_MODE_X, 77, &deadline, NULL,
															 &transient, NULL, NULL, NULL)
				  == NULL);
	}
	PG_CATCH();
	{}
	PG_END_TRY();
	ordinary_peer_unready_once = false;
	UT_ASSERT(transient);
	UT_ASSERT_EQ(deadline, UINT64_C(5000));
	UT_ASSERT_EQ(ordinary_sends + wc_waits + wc_failures, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	complete_idle();
}

static int g5_rx_thaw_case;
static void
g5_rx_after_round_fault(ResourceXBootstrapRoundAction action)
{
	g6_after_round = NULL;
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	if (g5_rx_thaw_case == 2) {
		reset_fake_pcm_runtime(4);
		cluster_node_id = 1;
		ut_master_session = 101;
		master_durable_admission = true;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(18),
					 RESOURCE_X_APPLY_APPLIED);
		fake_gcs_master_node = 0;
	}
}

UT_TEST(test_ordinary_resident_x_reobserves_proved_thaw_and_rejects_unthawed_or_forged)
{
	for (g5_rx_thaw_case = 0; g5_rx_thaw_case < 3; g5_rx_thaw_case++) {
		ClusterPcmXWriterLedgerEntry *writer;
		uint64 deadline = UINT64_C(9000000);

		rx_writer_start(1, 4);
		g6_is_first_fill = false;
		g6_did_thaw = false;
		ordinary_on_now = g6_freeze_before_round;
		g6_after_round = g5_rx_thaw_case == 0 ? g6_thaw_after_round : g5_rx_after_round_fault;
		writer = rx_prepare_until(NULL, &deadline);
		ordinary_on_now = NULL;
		g6_after_round = NULL;
		if (g5_rx_thaw_case == 0) {
			UT_ASSERT(writer != NULL);
			UT_ASSERT(g6_did_thaw);
			UT_ASSERT_EQ(wc_failures, 0);
			UT_ASSERT_EQ(ordinary_sends, 1);
			if (writer != NULL) {
				LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
				UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
				cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
				LWLockRelease(writer->content_lock);
				cluster_bufmgr_pcm_x_writer_release(writer);
			}
		} else {
			UT_ASSERT(writer == NULL);
			UT_ASSERT_EQ(wc_failures, 1);
			UT_ASSERT_EQ(ordinary_sends, 0);
			UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
			UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
		}
		complete_idle();
	}
}

static void
rx_mutate_tag_on_wait(void)
{
	rx_on_wait = NULL;
	request_buf.tag.blockNum++;
}

UT_TEST(test_ordinary_resident_x_reobserves_past_diagnostic_deadline_and_keeps_hard_refusals)
{
	/* Positive: ordinary SQL writer past diagnostic deadline still reobserves an
	 * unissued REOBSERVE via wait_retry and succeeds instead of raising
	 * settled_join_target_result. */
	{
		ClusterPcmXWriterLedgerEntry *writer;
		uint64 deadline;

		rx_writer_start(1, 4);
		g6_is_first_fill = false;
		g6_did_thaw = false;
		deadline = UINT64_C(20);
		fake_pcm_clock_us = deadline;
		ordinary_on_now = g6_freeze_before_round;
		g6_after_round = g6_thaw_after_round;
		writer = rx_prepare_until(NULL, &deadline);
		ordinary_on_now = NULL;
		g6_after_round = NULL;
		UT_ASSERT(writer != NULL);
		UT_ASSERT(g6_did_thaw);
		UT_ASSERT_EQ(wc_failures, 0);
		UT_ASSERT_EQ(wc_waits, 1);
		UT_ASSERT_EQ(ordinary_sends, 1);
		if (writer != NULL) {
			LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
			UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
			cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
			LWLockRelease(writer->content_lock);
			cluster_bufmgr_pcm_x_writer_release(writer);
		}
		complete_idle();
	}

	/* Negative 1: resource identity (BufferTag) change during post-deadline retry
	 * fails closed with STALE immediately on reobservation. */
	{
		ClusterPcmXWriterLedgerEntry *writer;
		BufferTag original_tag;
		uint64 deadline;

		rx_writer_start(1, 4);
		original_tag = request_buf.tag;
		g6_is_first_fill = false;
		g6_did_thaw = false;
		deadline = UINT64_C(20);
		fake_pcm_clock_us = deadline;
		ordinary_on_now = g6_freeze_before_round;
		g6_after_round = g6_thaw_after_round;
		rx_on_wait = rx_mutate_tag_on_wait;
		PG_TRY();
		{
			writer = cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &original_tag,
																PCM_LOCK_MODE_X, 77, &deadline,
																NULL, NULL, NULL, NULL, NULL);
		}
		PG_CATCH();
		{
			writer = NULL;
		}
		PG_END_TRY();
		ordinary_on_now = NULL;
		g6_after_round = NULL;
		rx_on_wait = NULL;
		request_buf.tag = original_tag;
		UT_ASSERT(writer == NULL);
		UT_ASSERT_EQ(wc_failures, 1);
		UT_ASSERT_EQ(wc_error_result, RESOURCE_X_APPLY_STALE);
		UT_ASSERT(reported_predicate != NULL
				  && strcmp(reported_predicate, "retained_tag_matches") == 0);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
		complete_idle();
	}

	/* Negative 2: unthawed gate freeze or forged formation past deadline still fails closed. */
	for (g5_rx_thaw_case = 1; g5_rx_thaw_case < 3; g5_rx_thaw_case++) {
		ClusterPcmXWriterLedgerEntry *writer;
		uint64 deadline;

		rx_writer_start(1, 4);
		g6_is_first_fill = false;
		g6_did_thaw = false;
		deadline = UINT64_C(20);
		fake_pcm_clock_us = deadline;
		ordinary_on_now = g6_freeze_before_round;
		g6_after_round = g5_rx_after_round_fault;
		writer = rx_prepare_until(NULL, &deadline);
		ordinary_on_now = NULL;
		g6_after_round = NULL;
		UT_ASSERT(writer == NULL);
		UT_ASSERT_EQ(wc_failures, 1);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
		complete_idle();
	}

	/* Negative 3a: caller cancellation (CHECK_FOR_INTERRUPTS / statement_timeout)
	 * past deadline unwinds wait_retry immediately without reporting a protocol failure. */
	{
		ClusterPcmXWriterLedgerEntry *volatile writer = NULL;
		volatile bool cancelled = false;
		uint64 deadline;

		rx_writer_start(1, 4);
		g6_is_first_fill = false;
		g6_did_thaw = false;
		deadline = UINT64_C(20);
		fake_pcm_clock_us = deadline;
		ordinary_on_now = g6_freeze_before_round;
		g6_after_round = g6_thaw_after_round;
		rx_cancel_wait = true;
		PG_TRY();
		{
			writer = cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
																PCM_LOCK_MODE_X, 77, &deadline,
																NULL, NULL, NULL, NULL, NULL);
		}
		PG_CATCH();
		{
			cancelled = true;
			writer = NULL;
		}
		PG_END_TRY();
		ordinary_on_now = NULL;
		g6_after_round = NULL;
		rx_cancel_wait = false;
		cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
		UT_ASSERT(cancelled);
		UT_ASSERT(writer == NULL);
		UT_ASSERT_EQ(wc_failures, 0);
		UT_ASSERT_EQ(wc_waits, 1);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
		complete_idle();
	}

	/* Negative 3b: membership/gate closure during post-deadline wait_retry ends the wait cleanly. */
	{
		ClusterPcmXWriterLedgerEntry *writer = NULL;
		bool barrier = false;
		uint64 deadline;

		rx_writer_start(1, 4);
		g6_is_first_fill = false;
		g6_did_thaw = false;
		deadline = UINT64_C(20);
		fake_pcm_clock_us = deadline;
		ordinary_on_now = g6_freeze_before_round;
		g6_after_round = g6_thaw_after_round;
		rx_barrier = true;
		PG_TRY();
		{
			writer = cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
																PCM_LOCK_MODE_X, 77, &deadline,
																&barrier, NULL, NULL, NULL, NULL);
		}
		PG_CATCH();
		{
			writer = NULL;
		}
		PG_END_TRY();
		ordinary_on_now = NULL;
		g6_after_round = NULL;
		rx_barrier = false;
		UT_ASSERT(writer == NULL);
		UT_ASSERT(barrier);
		UT_ASSERT_EQ(wc_failures, 0);
		UT_ASSERT_EQ(wc_waits, 1);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
		complete_idle();
	}

	/* Negative 4: yielding (transient) caller still honors its deadline cleanly without retry. */
	{
		ClusterPcmXWriterLedgerEntry *writer = NULL;
		bool transient = false;
		uint64 deadline;

		rx_writer_start(1, 4);
		g6_is_first_fill = false;
		g6_did_thaw = false;
		deadline = UINT64_C(20);
		fake_pcm_clock_us = deadline;
		ordinary_on_now = g6_freeze_before_round;
		g6_after_round = g6_thaw_after_round;
		PG_TRY();
		{
			writer = cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
																PCM_LOCK_MODE_X, 77, &deadline,
																NULL, &transient, NULL, NULL, NULL);
		}
		PG_CATCH();
		{}
		PG_END_TRY();
		ordinary_on_now = NULL;
		g6_after_round = NULL;
		UT_ASSERT(writer == NULL);
		UT_ASSERT(transient);
		UT_ASSERT_EQ(wc_failures + wc_waits + ordinary_sends, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
		complete_idle();
	}
}

int
main(void)
{
	setvbuf(stdout, NULL, _IONBF, 0);
	UT_PLAN(93);
	UT_RUN(test_ordinary_resident_x_reobserves_past_diagnostic_deadline_and_keeps_hard_refusals);
	UT_RUN(test_ordinary_resident_x_reobserves_proved_thaw_and_rejects_unthawed_or_forged);
	UT_RUN(test_1509_member_loss_freezes_gate_and_preserves_original_revoke);
	UT_RUN(test_cleanout_reobserves_three_unissued_producer_samples);
	UT_RUN(test_cleanout_keeps_unclassified_and_final_refusals_hard);
	UT_RUN(test_1509_nested_interrupt_cannot_strand_original_slot_subscription);
	UT_RUN(test_writer_refusal_reports_issued_request_on_master_drift);
	UT_RUN(test_writer_refusal_reports_this_native_predicate_without_a_request);
	UT_RUN(test_1509_nested_frontend_shutdown_unwinds_slot_preserving_outer_content_and_RV);
	UT_RUN(test_1509_transient_caller_with_expired_budget_cannot_open_a_new_GP);
	UT_RUN(test_1509_original_revoke_released_before_enrollment_needs_no_sleep);
	UT_RUN(test_1509_gate_closure_wakes_sleeping_writer_without_releasing_original_revoke);
	UT_RUN(test_1509_writer_reports_gate_phase_after_wake);
	UT_RUN(test_1509_original_GP_wakes_sleeping_writer_on_its_slot_CV);
	UT_RUN(test_1509_output_owner_wakes_sleeping_writer_on_its_slot_CV);
	UT_RUN(test_1509_original_revoke_owner_wakes_sleeping_writer_on_its_slot_CV);
	UT_RUN(test_chain_1509_returns_to_native_begin_after_an_original_GP_was_withdrawn);
	UT_RUN(test_chain_1509_periodic_expiry_before_available_GP_does_not_reserve_or_send);
	UT_RUN(test_chain_1509_periodic_expiry_at_registration_does_not_sleep_or_abort_output);
	UT_RUN(test_chain_1510_unissued_S_returns_GP_before_original_output_completion);
	UT_RUN(test_chain_2601_records_completed_withdrawal_and_closes_probe);
	UT_RUN(test_chain_1509_output_completed_at_registration_needs_no_retry_sleep);
	UT_RUN(test_chain_1509_mismatched_activation_has_no_owner_to_wait_for);
	UT_RUN(test_writer_with_wrong_formation_does_not_close_current_gate);
	UT_RUN(test_retry_aware_writer_rejects_wrong_pinned_resource);
	UT_RUN(test_resident_writer_rejects_malformed_reservation_before_wait);
	UT_RUN(test_writer_preserves_R11_closed_after_R8_thaw);
	UT_RUN(test_writer_rejects_second_prepare_with_original_ledger);
	UT_RUN(test_resident_x_full_ring_expiry_leaves_no_request_or_ledger);
	UT_RUN(test_resident_x_io_error_at_deadline_still_fails);
	UT_RUN(test_resident_x_expiry_returns_only_its_unissued_reservation);
	UT_RUN(test_resident_x_original_io_owner_survives_waiter_deadline);
	UT_RUN(test_resident_x_expired_caller_keeps_pin_without_reserving_or_sending);
	UT_RUN(test_space_local_exact_without_private_identity);
	UT_RUN(test_space_local_write_with_original_identity);
	UT_RUN(test_space_local_replaced_identity);
	UT_RUN(test_space_local_missing_identity_requires_exact_crc);
	UT_RUN(test_cleaner_resident_x_pre_dispatch_peer_wait_keeps_work_for_next_pass);
	UT_RUN(test_cleaner_resident_x_unissued_freeze_releases_only_original_gp_and_yields_pass);
	UT_RUN(test_cleaner_completes_and_settles_first_fill_resident_S_and_resident_X);
	UT_RUN(test_resident_X_disk_and_remote_S_X_complete_original_native_owners);
	UT_RUN(test_resident_X_completed_replay_never_copies_or_commits_twice);
	UT_RUN(test_resident_X_ERROR_before_IO_preserves_old_PI_and_quiets_same_E);
	UT_RUN(test_resident_X_storage_error_retires_only_original_input_IO);
	UT_RUN(test_resident_X_ERROR_after_native_commit_finishes_same_C);
	UT_RUN(test_resident_X_identity_refusal_keeps_old_bytes_and_no_C);
	UT_RUN(test_ordinary_N_PI_X_prepare_activate_and_release_uses_one_full_E);
	UT_RUN(test_first_resident_X_on_clean_zero_generation_page);
	UT_RUN(test_ordinary_N_PI_X_cancel_before_decision_quiets_same_request);
	UT_RUN(test_X_remote_first_fill_uses_same_image_and_native_X_continuation);
	UT_RUN(test_ordinary_X_ERROR_after_copy_or_IO_keeps_exact_terminal_responsibility);
	UT_RUN(test_ordinary_X_cancel_before_enqueue_retires_only_unissued_reservation);
	UT_RUN(test_ordinary_X_resumes_on_original_native_GP_abort);
	UT_RUN(test_ordinary_X_cancel_waiting_for_another_native_IO_never_aborts_it);
	UT_RUN(test_ordinary_X_barrier_refusal_waiting_for_existing_owner_leaves_no_ledger);
	UT_RUN(test_resident_X_C_callback_and_authenticated_ACK_retire_independently);
	UT_RUN(test_old_completed_X_cleanup_never_revalidates_successor_local_writes);
	UT_RUN(test_X_handoff_observer_requires_original_E_and_existing_shared_handoff);
	UT_RUN(test_resident_X_mismatched_PI_WAL_retains_bytes_carrier_and_same_prepared_E);
	UT_RUN(test_ordinary_X_ERROR_inside_admitted_enqueue_quiets_original_E);
	UT_RUN(test_local_S_X_current_completes_without_disk_copy_or_input_IO);
	UT_RUN(test_main788_recycle_requires_the_exact_settled_installation);
	UT_RUN(test_ordinary_S_X_uses_original_current_and_one_writer_cover);
	UT_RUN(test_ordinary_S_X_cancel_waiting_for_decision_preserves_old_S);
	UT_RUN(test_local_S_X_native_identity_refusal_keeps_original_current_and_no_C);
	UT_RUN(test_local_S_X_preserves_dirty_current_and_passive_pins);
	UT_RUN(test_local_S_X_content_reader_wait_precedes_reservation_and_request);
	UT_RUN(test_local_S_X_ERROR_before_C_quiets_same_E_without_IO_or_old_S_loss);
	UT_RUN(test_local_S_X_ERROR_after_native_commit_completes_original_X);
	UT_RUN(test_ordinary_S_X_nested_ERROR_observes_original_unarmed_armed_or_completed_owner);
	UT_RUN(test_local_S_X_C_callback_and_master_ACK_are_independent_debts);
	UT_RUN(test_local_S_X_requires_other_holder_witness_before_preparation);
	UT_RUN(test_local_S_X_cancel_before_or_inside_enqueue_keeps_original_S);
	UT_RUN(test_local_S_X_old_sender_observation_cannot_cancel_another_E);
	UT_RUN(test_local_S_X_retains_exact_local_WAL_binding_and_independent_PI);
	UT_RUN(test_space0_cached_writer_observes_new_dispatched_request);
	UT_RUN(test_cached_x_reobserves_newer_resident_x_stages_and_completed_install);
	UT_RUN(test_cached_x_reobserves_newer_resident_s_read_and_quiet_x_rounds);
	UT_RUN(test_cached_x_rejects_identity_domain_and_stationary_mismatches);
	UT_RUN(test_completed_local_heap_newer_page_keeps_original_receipt);
	UT_RUN(test_completed_local_heap_distinguishes_foreign_delivery_hold);
	UT_RUN(test_writer_reacquires_after_unissued_R11_generation_change);
	UT_RUN(test_ordinary_X_refuses_orphaned_output_generation_without_wait);
	UT_RUN(test_armed_dirty_flags_handoff);
	UT_RUN(test_armed_later_page_handoff);
	UT_RUN(test_armed_foreign_hold_refused);
	UT_RUN(test_armed_changed_io_refused);
	UT_RUN(test_local_armed_dirty_page);
	UT_RUN(test_local_armed_newer_page);
	UT_RUN(test_local_armed_other_hold);
	UT_RUN(test_local_armed_changed_io);
	UT_RUN(test_local_armed_equal_time_change);
	UT_RUN(test_local_armed_dirty_after_final_unlock);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

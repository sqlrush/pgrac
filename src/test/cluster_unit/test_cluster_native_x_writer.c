/* Actual physical disk X, original cached target and writer ledger/use.
 * Authentication, object events and OS process leaves are controlled.
 * The unrelated legacy acquisition is a rejection sentinel, never success.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "test_cluster_native_x_disk_fixture.inc"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_xnode_profile.h"
#include "miscadmin.h"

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
	*master = wc_master;
	*session = wc_session_id;
	return PCM_X_SESSION_AUTH_OK;
}
static ResourceXApplyResult
gcs_block_resource_x_target_acquire_internal_trace_impl(BufferDesc *buf, const BufferTag *tag,
														uint64 r4, uint64 native, uint64 token,
														bool join, uint64 *deadline,
														ResourceXAuxiliaryAcquireContext *aux,
														bool *creation, bool *pass_deferred,
														ResourceXAcquisitionRef *ref)
{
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

static void
wc_fail(ResourceXApplyResult result, BufferDesc *buf, const char *operation)
{
	(void)result;
	(void)buf;
	(void)operation;
	wc_failures++;
	pg_re_throw();
}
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
#define cluster_bufmgr_should_pcm_track(buf)                                                       \
	cluster_pcm_x_buffer_tag_tracked(&(buf)->tag, cluster_shared_catalog)
#define LockBufHdr stage_header_lock
#define ereport(level, rest) wc_fail(RESOURCE_X_APPLY_RECOVERY_BLOCKED, NULL, "ledger error report")
#define cluster_bufmgr_writer_acquire_failure(result, buf, operation, cause)                       \
	cluster_bufmgr_resource_x_writer_report_failure(result, buf, operation)
#define cluster_bufmgr_resource_x_writer_report_failure wc_fail
#define cluster_bufmgr_resource_x_fail_closed_exact wc_close
#define cluster_bufmgr_resource_x_wait_retry wc_wait
#define cluster_content_trace_pair_event(...) ((void)0)
#define cluster_enabled wc_object_enabled
#define cluster_shared_config wc_object_enabled
#define cluster_interconnect_tier CLUSTER_IC_TIER_1
#define cluster_smgr_which_for(...) 1
#define cluster_ko_peer_delivery_begin_v3 wc_object_begin
#define cluster_ko_peer_delivery_current_v3 wc_object_current
/* This component starts after physical C; the resident N entrance is
 * exercised with its real body by test_cluster_native_resident_x. */
#define cluster_bufmgr_pcm_acquire_resident_x(...) RESOURCE_X_APPLY_NOT_FOUND
#include "test_cluster_native_x_writer_ledger.inc"
#undef cluster_bufmgr_pcm_acquire_resident_x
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

static bool
wc_start(EvidenceFixture *f)
{
	if (!xd_start(f) || xd_run() != RESOURCE_X_APPLY_APPLIED)
		return false;
	wc_legacy = wc_failures = wc_waits = wc_object_checks = 0;
	wc_object_enabled = false;
	wc_object_valid = true;
	wc_r4 = 77;
	wc_path = RESOURCE_X_WRITER_TARGET;
	wc_unavailable = wc_pauses = 0;
	wc_cancel_pause = false;
	cluster_xnode_profile_enabled = cluster_update_trace_enabled = false;
	wc_session_id = 31;
	wc_master = request_entry()->resource_x_bootstrap_round.current_master_node;
	MemSet(cluster_bufmgr_pcm_x_writer_ledger, 0, sizeof(cluster_bufmgr_pcm_x_writer_ledger));
	return true;
}
static ResourceXApplyResult
wc_acquire(ResourceXAcquisitionRef *ref)
{
	uint64 deadline = 0;
	return cluster_gcs_resource_x_target_acquire_until_exact(&request_buf, &request_base.tag, 77,
															 &deadline, NULL, ref);
}
static ClusterPcmXWriterLedgerEntry *
wc_prepare(void)
{
	uint64 deadline = 0;
	ClusterPcmXWriterLedgerEntry *volatile entry = NULL;
	PG_TRY();
	{
		entry = cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_base.tag,
														   PCM_LOCK_MODE_X, 77, &deadline, NULL,
														   NULL, NULL, NULL, NULL);
	}
	PG_CATCH();
	{ /* Keep an original ERROR as a failed method, not an abort. */
	}
	PG_END_TRY();
	return entry;
}
static void
wc_unchanged(void)
{
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(wc_failures, 0);
	UT_ASSERT_EQ(disk_reads, 1);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(request_shared.rings[1].count, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation + 1);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE);
	UT_ASSERT_EQ(quiet_aborts + ua_aborts, 0);
	dg_stack_empty();
}

UT_TEST(test_cached_X_reuses_exact_completed_full_E_without_legacy_acquire)
{
	EvidenceFixture f;
	ResourceXAcquisitionRef ref = { 0 };
	XD_REQUIRE(wc_start(&f));
	for (int trace = 0; trace < 2; trace++) {
		/* Exercise both original wrapper branches; no profile region is
		 * attached in this host component. */
		cluster_xnode_profile_enabled = trace;
		UT_ASSERT_EQ(wc_acquire(&ref), RESOURCE_X_APPLY_APPLIED);
	}
	cluster_xnode_profile_enabled = false;
	UT_ASSERT_EQ(ref.acquisition_generation, prepared_claim.observation.request.assertion_sequence);
	UT_ASSERT(resource_x_assertion_equal(&ref.assertion,
										 &prepared_claim.observation.request.logical_assertion));
	wc_unchanged();
}
UT_TEST(test_cached_X_original_ledger_activates_and_unlocks_without_retiring_residency)
{
	EvidenceFixture f;
	ClusterPcmXWriterLedgerEntry *entry;
	XD_REQUIRE(wc_start(&f));
	for (int n = 0; n < 2; n++) {
		/* Resident node authority survives the original executor backend. */
		if (n == 1) {
			request_proc.cluster_grd_generation++;
			/* Protected resident X can contain later dirty bytes, whose disk
			 * checksum is not refreshed until actual writeback. */
			pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY);
			disk_shared.data[256] ^= 1;
		}
		entry = wc_prepare();
		XD_REQUIRE(entry != NULL);
		UT_ASSERT_EQ(entry->phase, PCM_X_WRITER_LEDGER_ACQUIRING);
		LWLockAcquire(entry->content_lock, LW_EXCLUSIVE);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(entry, true));
		UT_ASSERT_EQ(entry->phase, PCM_X_WRITER_LEDGER_ACTIVE);
		cluster_bufmgr_pcm_x_writer_mark_releasing(entry);
		LWLockRelease(entry->content_lock);
		cluster_bufmgr_pcm_x_writer_release(entry);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	}
	wc_unchanged();
}
UT_TEST(test_cached_X_wrong_native_generation_never_exports_or_rearms)
{
	EvidenceFixture f;
	ResourceXAcquisitionRef ref = { 0 };
	XD_REQUIRE(wc_start(&f));
	pg_atomic_fetch_add_u64(&request_own.generation, 1);
	UT_ASSERT(wc_acquire(&ref) != RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(request_shared.rings[1].count, 1);
}
UT_TEST(test_cached_X_domain_loss_never_falls_into_legacy_acquire)
{
	for (int n = 0; n < 3; n++) {
		EvidenceFixture f;
		ResourceXAcquisitionRef ref = { 0 };
		XD_REQUIRE(wc_start(&f));
		if (n == 0)
			wc_r4++;
		if (n == 1)
			wc_session_id++;
		if (n == 2)
			wc_master = (wc_master + 1) % 4;
		UT_ASSERT(wc_acquire(&ref) != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(wc_legacy, 0);
		UT_ASSERT_EQ(request_shared.rings[1].count, 1);
	}
}
UT_TEST(test_cached_X_full_E_receipt_or_phase_mismatch_retains_responsibility)
{
	for (int n = 0; n < 3; n++) {
		EvidenceFixture f;
		ResourceXAcquisitionRef ref = { 0 };
		XD_REQUIRE(wc_start(&f));
		if (n == 0)
			request_entry()->resource_x_bootstrap_round.acquire_read_receipt.authority_generation++;
		if (n == 1)
			request_entry()->resource_x_bootstrap_round.delivery_executor_purpose
				= RESOURCE_X_DELIVERY_ACQUIRE_READ_ARMED;
		if (n == 2)
			request_entry()->resource_x_bootstrap_round.cached_ownership_generation++;
		UT_ASSERT(wc_acquire(&ref) != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(wc_legacy, 0);
		UT_ASSERT_EQ(request_shared.rings[1].count, 1);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation + 1);
	}
}
UT_TEST(test_cached_X_content_boundary_native_drift_clears_only_local_use)
{
	EvidenceFixture f;
	ClusterPcmXWriterLedgerEntry *entry;
	XD_REQUIRE(wc_start(&f));
	entry = wc_prepare();
	XD_REQUIRE(entry != NULL);
	LWLockAcquire(entry->content_lock, LW_EXCLUSIVE);
	pg_atomic_fetch_add_u64(&request_own.generation, 1);
	UT_ASSERT(!cluster_bufmgr_pcm_x_writer_activate(entry, true));
	LWLockRelease(BufferDescriptorGetContentLock(&request_buf));
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation + 2);
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(quiet_aborts + ua_aborts, 0);
}
UT_TEST(test_cached_X_object_revision_loss_keeps_node_cover_and_notification)
{
	EvidenceFixture f;
	ClusterPcmXWriterLedgerEntry *entry;
	XD_REQUIRE(wc_start(&f));
	wc_object_enabled = true;
	entry = wc_prepare();
	XD_REQUIRE(entry != NULL);
	wc_object_valid = false;
	LWLockAcquire(entry->content_lock, LW_EXCLUSIVE);
	UT_ASSERT(!cluster_bufmgr_pcm_x_writer_activate(entry, true));
	LWLockRelease(BufferDescriptorGetContentLock(&request_buf));
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	UT_ASSERT_EQ(wc_object_checks, 1);
	wc_unchanged();
}
UT_TEST(test_cached_X_exception_cleanup_clears_unheld_local_ledger_only)
{
	EvidenceFixture f;
	XD_REQUIRE(wc_start(&f));
	XD_REQUIRE(wc_prepare() != NULL);
	cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	wc_unchanged();
}
UT_TEST(test_cached_X_session_gap_yields_to_ordinary_admission)
{
	EvidenceFixture f;
	ResourceXAcquisitionRef ref = { 0 };
	uint64 deadline = 123456;

	XD_REQUIRE(wc_start(&f));
	wc_unavailable = 1;
	UT_ASSERT_EQ(gcs_block_resource_x_acquire_cached_x_ref_exact(&request_buf, &request_base.tag,
																 77, &deadline, false, &ref),
				 RESOURCE_X_APPLY_NOT_FOUND);
	UT_ASSERT_EQ(wc_unavailable, 0);
	UT_ASSERT_EQ(wc_pauses, 0);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);
	UT_ASSERT_EQ(deadline, 123456);
	wc_unchanged();
}
UT_TEST(test_cached_X_does_not_replace_non_X_or_known_new_owners)
{
	for (int n = 0; n < 2; n++) {
		EvidenceFixture f;
		ResourceXAcquisitionRef ref = { 0 };
		uint64 deadline = 0;
		XD_REQUIRE(wc_start(&f));
		if (n == 0)
			request_buf.pcm_state = PCM_STATE_N;
		UT_ASSERT_EQ(gcs_block_resource_x_target_acquire_internal(
						 &request_buf, &request_base.tag, 77, n ? request_base.generation : 0,
						 n ? prepared_episode.reservation_token : 0, false, &deadline, NULL, NULL,
						 NULL, &ref),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(wc_legacy, 1);
		UT_ASSERT_EQ(request_shared.rings[1].count, 1);
	}
}
UT_TEST(test_cached_X_public_deadline_guard_precedes_cached_success)
{
	for (int trace = 0; trace < 2; trace++) {
		EvidenceFixture f;
		ResourceXAcquisitionRef ref = { 0 };
		uint64 deadline = UINT64_MAX;
		ResourceXAuxiliaryAcquireContext aux = { 0 };
		BufferTag old;
		XD_REQUIRE(wc_start(&f));
		cluster_xnode_profile_enabled = trace;
		UT_ASSERT_EQ(cluster_gcs_resource_x_target_acquire_until_exact(
						 &request_buf, &request_base.tag, 77, &deadline, NULL, &ref),
					 RESOURCE_X_APPLY_INVALID);
		old = request_base.tag;
		old.forkNum = VISIBILITYMAP_FORKNUM;
		aux.active = true;
		aux.resource = old;
		aux.r4_record_generation = 77;
		aux.absolute_deadline_us = UINT64_MAX;
		UT_ASSERT_EQ(cluster_gcs_resource_x_target_acquire_reobserve_exact(&request_buf, &old, 77,
																		   &aux, &ref),
					 RESOURCE_X_APPLY_INVALID);
		UT_ASSERT_EQ(wc_legacy, 0);
		UT_ASSERT_EQ(ref.acquisition_generation, 0);
		UT_ASSERT_EQ(request_shared.rings[1].count, 1);
	}
}
UT_TEST(test_cached_X_auxiliary_retag_returns_to_original_classification_owner)
{
	for (int trace = 0; trace < 2; trace++) {
		EvidenceFixture f;
		ResourceXAcquisitionRef ref = { 0 };
		ResourceXAuxiliaryAcquireContext aux = { 0 };
		BufferTag old;
		XD_REQUIRE(wc_start(&f));
		cluster_xnode_profile_enabled = trace;
		/* The unpinned auxiliary handle is A; this descriptor now caches X
		 * for B. Only the original driver classifies caller-owned repin. */
		old = request_base.tag;
		old.forkNum = FSM_FORKNUM;
		UT_ASSERT_EQ(cluster_gcs_resource_x_target_acquire_reobserve_exact(&request_buf, &old, 77,
																		   &aux, &ref),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(wc_legacy, 1);
		UT_ASSERT_EQ(ref.acquisition_generation, 0);
		UT_ASSERT_EQ(request_shared.rings[1].count, 1);
	}
}
/* Handoff design, lines 134-135: a completed install survives a legal
 * local X write; closing the original receipt must preserve the newer page. */
UT_TEST(test_completed_zero_disk_page_after_first_write)
{
	EvidenceFixture f;
	ClusterAcquireDiskGuard guard;
	ClusterAcquireHandoffTrace trace = CLUSTER_HANDOFF_TRACE_INIT;
	ResourceXDeliveryClaim current;
	ResourceXAcquireReadReceipt receipt;
	Page page = disk_shared.data;
	LWLock *lock = BufferDescriptorGetContentLock(&request_buf);

	XD_REQUIRE(xd_start_watermark(&f, 0));
	memset(&disk_bytes, 0, sizeof(disk_bytes));
	disk_store();
	XD_REQUIRE(de_prepare(&request_buf, &request_base, &prepared_episode, &request_admission,
						  &prepared_claim)
			   == RESOURCE_X_APPLY_APPLIED);
	XD_REQUIRE(de_continue(&request_buf, &request_base, &prepared_episode, &request_admission,
						   &prepared_claim)
			   == RESOURCE_X_APPLY_APPLIED);
	XD_REQUIRE(cluster_pcm_lock_resource_x_requester_acquire_read_close_observe_exact(
				   &prepared_claim, &prepared_episode, &current, &receipt)
			   == RESOURCE_X_APPLY_APPLIED);
	XD_REQUIRE(current.purpose == RESOURCE_X_DELIVERY_ACQUIRE_READ_COMPLETE);
	XD_REQUIRE(receipt.page_lsn == 0 && receipt.page_scn == 0);
	LWLockAcquire(lock, LW_EXCLUSIVE);
	PageInit(page, BLCKSZ, 0);
	PageSetLSNPreserveOrigin(page, 129212696);
	((PageHeader)page)->pd_block_scn = 565318;
	pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY);
	LWLockRelease(lock);
	guard = (ClusterAcquireDiskGuard){ &request_buf, original_io_owner, request_base,
									   prepared_episode, prepared_claim };
	UT_ASSERT_EQ(cluster_bufmgr_acquire_disk_handoff_observed(&guard, &trace),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(PageGetLSN(page), 129212696);
	UT_ASSERT_EQ(((PageHeader)page)->pd_block_scn, 565318);
}

/* Store the fixture page with its local WAL identity before the real install. */
static void
wc_store_local_wal_page(void)
{
	UT_ASSERT(PageSetLSNOrigin(disk_bytes.data, cluster_node_id));
	((PageHeader)disk_bytes.data)->pd_checksum
		= pg_checksum_page(disk_bytes.data, request_base.tag.blockNum);
	disk_store();
}

UT_TEST(test_installer_closes_after_local_x_writer)
{
	EvidenceFixture f;
	ClusterAcquireDiskGuard guard;
	volatile ClusterAcquireHandoffTrace trace = CLUSTER_HANDOFF_TRACE_INIT;
	ResourceXApplyResult result;
	ResourceXAcquisitionRef ref;
	PageHeader page = (PageHeader)disk_shared.data;
	XLogRecPtr lsn;
	uint64 scn;
	PGPROC *installer;
	PGPROC writer;
	ClusterPcmXWriterLedgerEntry *entry;
	bool wrote = false;
	int installer_pid = MyProcPid;
	BackendId installer_backend = MyBackendId;

	XD_REQUIRE(xd_start(&f));
	wc_store_local_wal_page();
	guard = (ClusterAcquireDiskGuard){ &request_buf, original_io_owner, request_base,
									   prepared_episode, prepared_claim };
	XD_REQUIRE(de_prepare_capture(&request_buf, &request_base, &prepared_episode,
								  &request_admission, &prepared_claim, &guard)
			   == RESOURCE_X_APPLY_APPLIED);
	XD_REQUIRE(de_continue(&request_buf, &request_base, &prepared_episode, &request_admission,
						   &prepared_claim)
			   == RESOURCE_X_APPLY_APPLIED);
	ref.assertion = prepared_claim.observation.request.logical_assertion;
	ref.formation = prepared_claim.observation.request.resource_formation;
	ref.acquisition_generation = prepared_claim.observation.request.assertion_sequence;
	XD_REQUIRE(request_buf.pcm_state == PCM_STATE_X && request_buf.buffer_type == BUF_TYPE_XCUR);
	XD_REQUIRE(cluster_pcm_own_gen_get(0) == request_base.generation + 1);
	XD_REQUIRE(cluster_pcm_lock_resource_x_bootstrap_round_cover_matches_exact(
		&ref, 31, 77, cluster_pcm_own_gen_get(0)));
	XD_REQUIRE(!ResourceOwnerHasBufferIO(original_io_owner, 1));

	wc_master = request_entry()->resource_x_bootstrap_round.current_master_node;
	wc_r4 = 77;
	wc_session_id = 31;
	wc_path = RESOURCE_X_WRITER_TARGET;
	wc_object_enabled = false;
	wc_unavailable = wc_pauses = 0;
	wc_cancel_pause = false;
	memset(cluster_bufmgr_pcm_x_writer_ledger, 0, sizeof(cluster_bufmgr_pcm_x_writer_ledger));
	installer = MyProc;
	writer = *installer;
	writer.pgprocno++;
	writer.cluster_grd_generation++;
	writer.pid = MyProcPid + 1;
	writer.backendId = MyBackendId + 1;
	MyProc = &writer;
	MyProcPid = writer.pid;
	MyBackendId = writer.backendId;
	entry = wc_prepare();
	lsn = PageGetLSN((Page)page) + 32;
	scn = page->pd_block_scn + 1;
	if (entry) {
		LWLockAcquire(entry->content_lock, LW_EXCLUSIVE);
		if (cluster_bufmgr_pcm_x_writer_activate(entry, true)) {
			PageXLogRecPtrSet(page->pd_lsn, lsn);
			page->pd_block_scn = scn;
			pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY);
			wrote = true;
			cluster_bufmgr_pcm_x_writer_mark_releasing(entry);
		}
		LWLockRelease(entry->content_lock);
		cluster_bufmgr_pcm_x_writer_release(entry);
	}
	MyBackendId = installer_backend;
	MyProcPid = installer_pid;
	MyProc = installer;
	XD_REQUIRE(wrote);
	result = cluster_bufmgr_acquire_disk_handoff_observed(&guard, &trace);
	if (result == RESOURCE_X_APPLY_RECOVERY_BLOCKED) {
		UT_ASSERT(strcmp(trace.step, "physical_receipt") == 0 && trace.receipt_sampled);
		UT_ASSERT(!trace.owns_io && trace.live_scn > trace.expected_scn
				  && trace.live_lsn > trace.expected_lsn && trace.live_crc != trace.expected_crc);
	}
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(PageGetLSN((Page)page), lsn);
	UT_ASSERT_EQ(page->pd_block_scn, scn);
	if (result == RESOURCE_X_APPLY_APPLIED)
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff, 1);
}

/* Reuse only the completed X of this mapping. Version rollback cannot
 * certify the original request, even when the other clock has advanced. */
UT_TEST(test_installer_rejects_rollback_or_another_incarnation)
{
	for (int fault = 0; fault < 3; fault++) {
		EvidenceFixture f;
		ClusterAcquireDiskGuard guard;
		ClusterAcquireHandoffTrace trace = CLUSTER_HANDOFF_TRACE_INIT;
		Page page = (Page)disk_shared.data;
		XLogRecPtr lsn;
		SCN scn;

		XD_REQUIRE(xd_start(&f));
		wc_store_local_wal_page();
		guard = (ClusterAcquireDiskGuard){ &request_buf, original_io_owner, request_base,
										   prepared_episode, prepared_claim };
		XD_REQUIRE(de_prepare_capture(&request_buf, &request_base, &prepared_episode,
									  &request_admission, &prepared_claim, &guard)
				   == RESOURCE_X_APPLY_APPLIED);
		XD_REQUIRE(de_continue(&request_buf, &request_base, &prepared_episode, &request_admission,
							   &prepared_claim)
				   == RESOURCE_X_APPLY_APPLIED);
		lsn = PageGetLSN(page);
		scn = ((PageHeader)page)->pd_block_scn;
		PageSetLSNPreserveOrigin(page, fault == 0 ? lsn - 1 : lsn + 1);
		((PageHeader)page)->pd_block_scn = fault == 1 ? scn_encode(1, scn_local(scn) - 1) : scn + 1;
		if (fault == 2)
			guard.episode.requester_incarnation++;
		UT_ASSERT_EQ(cluster_bufmgr_acquire_disk_handoff_observed(&guard, &trace),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		if (fault < 2)
			UT_ASSERT_STR_EQ(trace.step, fault == 0 ? "same_origin_lsn_regression"
													: "changed_page_scn_not_newer");
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff, 0);
	}
}

static ClusterSpaceReservation installed_space;
static bool change_space_incarnation;
static bool space_writer_ran;

static void
write_installed_space(LWLock *lock, LWLockMode mode)
{
	Page page = (Page)disk_shared.data;
	if (space_writer_ran || mode != LW_EXCLUSIVE || request_buf.pcm_state != PCM_STATE_X
		|| ResourceOwnerHasBufferIO(original_io_owner, 1))
		return;
	space_writer_ran = true;
	LWLockAcquire(lock, LW_EXCLUSIVE);
	installed_space.next_block++;
	if (change_space_incarnation)
		installed_space.identity.incarnation[0]++;
	UT_ASSERT(cluster_space_reservation_page_encode(&installed_space, 94, page, BLCKSZ));
	UT_ASSERT(PageSetLSNOrigin(page, cluster_node_id));
	PageSetLSNPreserveOrigin(page, 12346);
	pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY);
	LWLockRelease(lock);
}

UT_TEST(test_space_installer_compares_original_segment)
{
	for (int scenario = 0; scenario < 3; scenario++) {
		EvidenceFixture f;
		bool ready;

		request_space_test_block = 1;
		ready = xd_start(&f);
		request_space_test_block = InvalidBlockNumber;
		XD_REQUIRE(ready);
		memset(&installed_space, 0, sizeof(installed_space));
		installed_space.identity.key.system_identifier = 7;
		installed_space.identity.key.database_incarnation = 9;
		memset(installed_space.identity.key.storage_uuid, 0xa7, 16);
		installed_space.identity.key.locator = BufTagGetRelFileLocator(&request_base.tag);
		memset(installed_space.identity.incarnation, 0x61, 16);
		installed_space.identity.sequence = 1;
		installed_space.identity.operation = 1;
		installed_space.identity.state = CLUSTER_SPACE_IDENTITY_LIVE;
		installed_space.next_block = 10;
		XD_REQUIRE(
			cluster_space_reservation_page_encode(&installed_space, 93, disk_bytes.data, BLCKSZ));
		PageSetLSNPreserveOrigin((Page)disk_bytes.data, 12345);
		wc_store_local_wal_page();
		change_space_incarnation = scenario == 1;
		space_writer_ran = false;
		if (scenario == 0) {
			de_handoff_lock_probe = write_installed_space;
			ResourceXApplyResult result = xd_run();
			de_handoff_lock_probe = NULL;
			UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		} else {
			ClusterAcquireDiskGuard guard = { &request_buf, original_io_owner, request_base,
											  prepared_episode, prepared_claim };
			ClusterAcquireHandoffTrace trace = CLUSTER_HANDOFF_TRACE_INIT;

			XD_REQUIRE(de_prepare_capture(&request_buf, &request_base, &prepared_episode,
										  &request_admission, &prepared_claim,
										  scenario == 1 ? &guard : NULL)
					   == RESOURCE_X_APPLY_APPLIED);
			XD_REQUIRE(de_continue(&request_buf, &request_base, &prepared_episode,
								   &request_admission, &prepared_claim)
					   == RESOURCE_X_APPLY_APPLIED);
			write_installed_space(BufferDescriptorGetContentLock(&request_buf), LW_EXCLUSIVE);
			UT_ASSERT_EQ(cluster_bufmgr_acquire_disk_handoff_observed(&guard, &trace),
						 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
			UT_ASSERT(trace.identity_reason
					  && strcmp(trace.identity_reason,
								scenario == 1 ? "different_segment" : "no_private_record")
							 == 0);
		}
		UT_ASSERT(space_writer_ran);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff,
					 scenario == 0);
	}
}

int
main(void)
{
	UT_PLAN(16);
	UT_RUN(test_completed_zero_disk_page_after_first_write);
	UT_RUN(test_space_installer_compares_original_segment);
	UT_RUN(test_installer_rejects_rollback_or_another_incarnation);
	UT_RUN(test_cached_X_reuses_exact_completed_full_E_without_legacy_acquire);
	UT_RUN(test_cached_X_original_ledger_activates_and_unlocks_without_retiring_residency);
	UT_RUN(test_cached_X_wrong_native_generation_never_exports_or_rearms);
	UT_RUN(test_cached_X_domain_loss_never_falls_into_legacy_acquire);
	UT_RUN(test_cached_X_full_E_receipt_or_phase_mismatch_retains_responsibility);
	UT_RUN(test_cached_X_content_boundary_native_drift_clears_only_local_use);
	UT_RUN(test_cached_X_object_revision_loss_keeps_node_cover_and_notification);
	UT_RUN(test_cached_X_exception_cleanup_clears_unheld_local_ledger_only);
	UT_RUN(test_cached_X_session_gap_yields_to_ordinary_admission);
	UT_RUN(test_cached_X_does_not_replace_non_X_or_known_new_owners);
	UT_RUN(test_cached_X_public_deadline_guard_precedes_cached_success);
	UT_RUN(test_cached_X_auxiliary_retag_returns_to_original_classification_owner);
	UT_RUN(test_installer_closes_after_local_x_writer);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

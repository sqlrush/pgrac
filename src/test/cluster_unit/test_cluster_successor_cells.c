/*-------------------------------------------------------------------------
 *
 * test_cluster_successor_cells.c
 *	  Test successor requests across page ownership changes.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_successor_cells.c
 *
 * NOTES
 *	  Each case owns a fresh real request, master entry, installed page
 *	  and requester. The host fixture schedules one successor before the
 *	  observer.
 *
 *-------------------------------------------------------------------------
 */
#define SUCCESSOR_CELLS_FIXTURE
#include "test_cluster_native_local_master.c"
#undef SUCCESSOR_CELLS_FIXTURE
#include "test_cluster_successor_observe.inc"

typedef enum CellCut {
	LOCAL_WRITE,
	SHARED,
	REVOKING,
	REVOKED,
	REMOTE,
	LOST_BINDING,
	NEW_SEGMENT
} CellCut;
typedef enum CellRole { FOLLOW, CAPTURE, JOIN } CellRole;

static ClusterPcmOwnSnapshot cells_request_pending;
static ClusterSpaceReservation cells_segment;
static uint64 cells_joined_at;

/* Write real SPACE pages of two incarnations under the same BufferTag. */
static void
cell_space_page(Page page, bool next)
{
	uint8 incarnation[16];

	if (!next) {
		memset(&cells_segment, 0, sizeof(cells_segment));
		cells_segment.identity.key.system_identifier = 7;
		cells_segment.identity.key.database_incarnation = 9;
		memset(cells_segment.identity.key.storage_uuid, 0xa7, 16);
		cells_segment.identity.key.locator = BufTagGetRelFileLocator(&request_buf.tag);
		memset(cells_segment.identity.incarnation, 0x61, 16);
		cells_segment.identity.operation = 1;
		cells_segment.identity.state = CLUSTER_SPACE_IDENTITY_LIVE;
		cells_segment.identity.sequence = 1;
		cells_segment.next_block = 10;
	} else {
		cells_segment.identity.incarnation[0]++;
		cells_segment.identity.sequence++;
	}
	UT_ASSERT(cluster_space_reservation_page_encode(&cells_segment, next ? 94 : 93, page, BLCKSZ));
	PageSetLSNPreserveOrigin(page, next ? 12346 : 12345);
	((PageHeader)page)->pd_checksum = pg_checksum_page(page, request_buf.tag.blockNum);
	UT_ASSERT(cluster_bufmgr_acquire_space_incarnation(&request_buf.tag, page, incarnation));
	UT_ASSERT(memcmp(incarnation, cells_segment.identity.incarnation, sizeof(incarnation)) == 0);
}

static bool capture_installer_input;
static ClusterPcmOwnSnapshot installer_input;

static void
capture_before_buffer_io_ends(bool completed)
{
	if (!completed)
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &installer_input),
					 CLUSTER_PCM_OWN_OK);
}

static bool
cell_before_master(const ResourceXDecodedFrame *request)
{
	if (request_buf.tag.forkNum == SPACE_FORKNUM) {
		cell_space_page(disk_bytes.data, false);
		disk_store();
	}
	UT_ASSERT(request_private_pin(BufferDescriptorGetBuffer(&request_buf)) > 0);
	UT_ASSERT(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&request_buf.state)) > 0);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &cells_request_pending),
				 CLUSTER_PCM_OWN_OK);
	cells_joined_at = fake_pcm_clock_us;
	if (capture_installer_input)
		complete_io_boundary = capture_before_buffer_io_ends;
	return lm_join_reader(request);
}

static bool
cell_settled(CellCut cut)
{
	bool ready;
	if (cut == NEW_SEGMENT)
		request_space_test_block = CLUSTER_SPACE_RESERVATION_BLOCK;
	memset(&joined_reader, 0, sizeof(joined_reader));
	lm_before_pick = cell_before_master;
	ready = lm_writer(0, false);
	lm_before_pick = NULL;
	request_space_test_block = InvalidBlockNumber;
	UT_ASSERT(ready);
	if (!ready)
		return false;
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff, 1);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
	UT_ASSERT_EQ(joined_reader.joined_request.assertion_sequence,
				 request_entry()->resource_x_bootstrap_round.request.assertion_sequence);
	return !ut_current_failed;
}

static void
cell_successor(CellCut cut)
{
	struct StopPcmEntryLayout *entry = request_entry();
	uint64 generation = cluster_pcm_own_gen_get(0), token, next;
	uint32 state;
	LWLock *content = BufferDescriptorGetContentLock(&request_buf);
	Page page = disk_shared.data;

	if (cut == LOST_BINDING) {
		LWLockAcquire(&entry->entry_lock.lock, LW_EXCLUSIVE);
		entry->binding_generation++;
		LWLockRelease(&entry->entry_lock.lock);
		return;
	}
	if (cut == LOCAL_WRITE || cut == NEW_SEGMENT) {
		/* A settled writer has to prove its current X again before touching
		 * the page. The negative pre-handoff SPACE cut is a controlled
		 * replacement of the storage incarnation, not a second X grant. */
		ClusterPcmXWriterLedgerEntry *writer = NULL;
		if (entry->resource_x_bootstrap_round.acquire_read_handoff) {
			writer = rx_prepare(NULL);
			UT_ASSERT(writer != NULL);
			if (writer == NULL)
				return;
		}
		LWLockAcquire(content, LW_EXCLUSIVE);
		if (writer != NULL)
			UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
		if (cut == NEW_SEGMENT)
			cell_space_page(page, true);
		else {
			PageSetLSNPreserveOrigin(page, PageGetLSN(page) + 1);
			((PageHeader)page)->pd_block_scn++;
			page[256] ^= 1;
		}
		pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY);
		if (writer != NULL)
			cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
		LWLockRelease(content);
		if (writer != NULL)
			cluster_bufmgr_pcm_x_writer_release(writer);
		return;
	}
	lm_x_directory_or_evict(cut == SHARED ? 0 : 1);
	state = request_header_lock(&request_buf);
	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(0, generation, PCM_OWN_FLAG_REVOKING, &token),
		CLUSTER_PCM_OWN_OK);
	if (cut == SHARED) {
		request_buf.pcm_state = PCM_STATE_S;
		request_buf.buffer_type = BUF_TYPE_SCUR;
		UT_ASSERT_EQ(
			cluster_pcm_own_reservation_abort_exact(0, generation, token, PCM_OWN_FLAG_REVOKING),
			CLUSTER_PCM_OWN_OK);
	} else {
		UT_ASSERT_EQ(cluster_pcm_own_revoke_retain_commit_exact(0, generation, token, &next),
					 CLUSTER_PCM_OWN_OK);
		request_buf.pcm_state = PCM_STATE_N;
		request_buf.buffer_type = BUF_TYPE_PI;
		if (cut != REVOKING)
			UT_ASSERT_EQ(cluster_pcm_own_revoke_retain_release_exact(0, next, token),
						 CLUSTER_PCM_OWN_OK);
	}
	UnlockBufHdr(&request_buf, state);
	if (cut == REMOTE) {
		LWLockAcquire(&entry->entry_lock.lock, LW_EXCLUSIVE);
		UT_ASSERT_EQ(cluster_pcm_transition_apply((struct GrdEntry *)entry, PCM_TRANS_N_TO_X,
												  (cluster_node_id + 1) % 4),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(entry->x_holder_node, (cluster_node_id + 1) % 4);
		LWLockRelease(&entry->entry_lock.lock);
	}
}

static ResourceXApplyResult
cell_capture(const ClusterPcmOwnSnapshot *sample, uint64 deadline,
			 ResourceXTargetInstallFollowState *state, ResourceXTargetInstallContinuation *follow)
{
	const ClusterPcmResourceXBootstrapRound *r = &request_entry()->resource_x_bootstrap_round;
	return gcs_block_resource_x_target_install_capture_coherent(
		&request_buf, &r->request.logical_assertion, r->current_master_node, r->resource_formation,
		r->master_session_incarnation, r->r4_record_generation,
		r->requester_sender_connection_generation, r->master_ingress_connection_generation, 10000,
		deadline, sample, false, state, follow);
}

/* Capture while the original cached X has reversible output IO. The old
 * continuation comes from production capture and survives a real IO release. */
static void
cell_capture_waiter(uint64 deadline, ResourceXTargetInstallContinuation *follow)
{
	uint32 state, workers;
	ClusterPcmOwnSnapshot sample;
	ResourceXTargetInstallFollowState result;
	state = request_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state | BM_IO_IN_PROGRESS);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &sample), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cell_capture(&sample, deadline, &result, follow), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(result, RESOURCE_X_TARGET_INSTALL_PREUSE_RETRY);
	UT_ASSERT(follow->valid && follow->caller_absolute_deadline_us == deadline);
	state = request_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_write_io_complete(0, &workers), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state & ~BM_IO_IN_PROGRESS);
}

/* Follow the ordinary resident entry far enough to distinguish a new
 * reservation/request (or its legitimate wait) from an inherited X. */
static void
cell_request_current(ClusterPcmOwnSnapshot *sample, CellCut cut, uint64 attempt)
{
	ClusterGcsFirstFill fresh = { 0 };
	ResourceXApplyResult observe;
	uint64 token = 0;
	uint32 header = request_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, sample->generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, header);
	fresh.s_write_generation = pg_atomic_read_u64(&request_own.write_io_generation);
	observe
		= rx_begin(&request_buf, sample, token, RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X, &fresh);
	UT_ASSERT_EQ(fresh.episode.base_generation, sample->generation);
	UT_ASSERT_EQ(fresh.episode.reservation_token, token);
	if (cut == SHARED && observe == RESOURCE_X_APPLY_LOCAL_WAIT) {
		/* The ordinary S upgrade may wait without issuing a request. */
		UT_ASSERT(!fresh.round_prepared);
		UT_ASSERT_EQ(fresh.prepared.common.assertion_sequence, 0);
		header = request_header_lock(&request_buf);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, sample->generation, token,
															 PCM_OWN_FLAG_GRANT_PENDING),
					 CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&request_buf, header);
	} else {
		UT_ASSERT_EQ(observe, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(fresh.round_prepared);
		UT_ASSERT(fresh.prepared.common.assertion_sequence > attempt);
	}
	UT_ASSERT_EQ(request_buf.pcm_state, sample->pcm_state);
	UT_ASSERT_EQ(cluster_pcm_own_writer_activation_token_get(0), 0);
	cluster_gcs_block_first_fill_end(&fresh);
	ordinary_active = NULL;
}

static void
cell_reacquire_writer(CellCut cut, uint64 deadline)
{
	ClusterPcmXWriterLedgerEntry *volatile writer = NULL;
	uint64 same_deadline = deadline;
	uint8 current[16];
	PG_TRY();
	{
		writer = cluster_bufmgr_pcm_x_writer_prepare_target(&request_buf, &request_buf.tag,
															PCM_LOCK_MODE_X, 77, &same_deadline,
															NULL, NULL, NULL, NULL, NULL);
		UT_ASSERT_EQ(same_deadline, deadline);
	}
	PG_CATCH();
	{
		UT_ASSERT(false);
	}
	PG_END_TRY();
	UT_ASSERT(writer != NULL);
	if (!writer)
		return;
	LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_activate(writer, true));
	if (cut == NEW_SEGMENT) {
		UT_ASSERT(
			cluster_bufmgr_acquire_space_incarnation(&request_buf.tag, disk_shared.data, current));
		UT_ASSERT(memcmp(current, cells_segment.identity.incarnation, sizeof(current)) == 0);
	}
	cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
	LWLockRelease(writer->content_lock);
	cluster_bufmgr_pcm_x_writer_release(writer);
}

static void
cell_observer(CellRole role, CellCut cut)
{
	ClusterPcmOwnSnapshot sample;
	ResourceXTargetInstallContinuation follow = { 0 };
	ResourceXTargetInstallFollowState result;
	ResourceXAcquisitionRef ref = { 0 };
	static const ResourceXAcquisitionRef empty_ref;
	ResourceXApplyResult observe;
	uint64 attempt, deadline;
	ResourceXAssertion assertion;

	if (!cell_settled(cut))
		return;
	attempt = joined_reader.joined_request.assertion_sequence;
	assertion = joined_reader.joined_request.logical_assertion;
	deadline = fake_pcm_clock_us + 900000;
	if (role == FOLLOW)
		cell_capture_waiter(deadline, &follow);
	cell_successor(cut);
	if (ut_current_failed)
		return;
	if (role == CAPTURE) {
		/* The original B was sampled under the live grant reservation, before
		 * master dispatch. A torn B-E-B must not escape as a new grant. */
		UT_ASSERT_EQ(cells_request_pending.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(cells_request_pending.flags, PCM_OWN_FLAG_GRANT_PENDING);
		UT_ASSERT_EQ(cell_capture(&cells_request_pending, deadline, &result, &follow),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(result, RESOURCE_X_TARGET_INSTALL_RESAMPLE);
		UT_ASSERT(!follow.valid);
	}
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &sample), CLUSTER_PCM_OWN_OK);
	if (role == FOLLOW) {
		ref.acquisition_generation = attempt; /* Sentinel for a stale output reference. */
		UT_ASSERT_EQ(gcs_block_resource_x_target_install_classify_coherent(&request_buf, &follow,
																		   &sample, &result, &ref),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(result, cut == LOST_BINDING ? RESOURCE_X_TARGET_INSTALL_STALE
												 : RESOURCE_X_TARGET_INSTALL_RESAMPLE);
		UT_ASSERT(memcmp(&ref, &empty_ref, sizeof(ref)) == 0);
		UT_ASSERT_EQ(follow.caller_absolute_deadline_us, deadline);
	} else if (role == JOIN) {
		observe = cluster_pcm_lock_resource_x_caller_observe_exact(&assertion, 17, 31, 77,
																   &joined_reader);
		UT_ASSERT_EQ(cut, LOST_BINDING);
		UT_ASSERT_EQ(observe, RESOURCE_X_APPLY_STALE);
		UT_ASSERT_EQ(joined_reader.joined_request.assertion_sequence, attempt);
	}
	if (role == CAPTURE || (cut == NEW_SEGMENT && !ut_current_failed)) {
		/* Stable STALE with no continuation falls through the optional
		 * install capture into ordinary acquisition in the real driver. */
		UT_ASSERT_EQ(cell_capture(&sample, deadline, &result, &follow), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(result, RESOURCE_X_TARGET_INSTALL_STALE);
		UT_ASSERT(!follow.valid);
	}
	if (ut_current_failed)
		return;
	if (role == CAPTURE && sample.pcm_state != PCM_STATE_X)
		cell_request_current(&sample, cut, attempt);
	if (cut == NEW_SEGMENT || (role == CAPTURE && cut == LOCAL_WRITE))
		cell_reacquire_writer(cut, deadline);
}

#define OBSERVER_CELL(name, role, cut)                                                             \
	UT_TEST(name)                                                                                  \
	{                                                                                              \
		cell_observer(role, cut);                                                                  \
	}
OBSERVER_CELL(follow_write, FOLLOW, LOCAL_WRITE)
OBSERVER_CELL(follow_shared, FOLLOW, SHARED)
OBSERVER_CELL(follow_remote, FOLLOW, REMOTE)
OBSERVER_CELL(follow_binding, FOLLOW, LOST_BINDING)
OBSERVER_CELL(follow_segment, FOLLOW, NEW_SEGMENT)
OBSERVER_CELL(capture_write, CAPTURE, LOCAL_WRITE)
OBSERVER_CELL(capture_shared, CAPTURE, SHARED)
OBSERVER_CELL(capture_revoked, CAPTURE, REVOKED)
OBSERVER_CELL(capture_remote, CAPTURE, REMOTE)
OBSERVER_CELL(capture_segment, CAPTURE, NEW_SEGMENT)
OBSERVER_CELL(join_binding, JOIN, LOST_BINDING)

/* Stop between actual T3/READ_COMPLETE and the installer's first handoff.
 * Unlike lm_writer(), this leaves acquire_read_handoff clear. */
static bool
cell_disk_complete(ClusterGcsFirstFill *request, bool space, ClusterAcquireDiskGuard *guard)
{
	ResourceXDeliveryClaim current;
	ResourceXAcquireReadReceipt receipt;
	if (space)
		request_space_test_block = CLUSTER_SPACE_RESERVATION_BLOCK;
	resident_start(request, 0);
	request_space_test_block = InvalidBlockNumber;
	ResourceOwnerRememberBufferIO(CurrentResourceOwner, 1);
	cluster_node_id = 0;
	ut_master_session = auth_peer_boot = 31;
	ordinary_connection = ready_connection_generation = 1;
	lm_mode = 0;
	memset(&joined_reader, 0, sizeof(joined_reader));
	lm_before_pick = cell_before_master;
	ordinary_delivery_transport = lm_deliver;
	rf_enlarge_error = false;
	cluster_enabled = cluster_shared_config = true;
	cluster_page_wal_shmem_init();
	UT_ASSERT_EQ(cluster_gcs_block_acquire_begin(&request_buf, &request_base, request_token,
												 RESOURCE_X_ACQUIRE_FIRST_FILL, PCM_STATE_X,
												 request),
				 RESOURCE_X_APPLY_APPLIED);
	if (!ut_current_failed)
		UT_ASSERT_EQ(cluster_gcs_block_first_fill_wait(request), RESOURCE_X_APPLY_APPLIED);
	lm_before_pick = NULL;
	if (ut_current_failed)
		return false;
	UT_ASSERT_EQ(claim_get(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_stage_begin_exact(
					 &request_buf, &request_base, request_token, RESOURCE_X_ACQUIRE_FIRST_FILL,
					 &request_admission, &acquire_claim, &prepared_claim),
				 RESOURCE_X_APPLY_APPLIED);
	if (ut_current_failed)
		return false;
	UT_ASSERT_EQ(
		cluster_bufmgr_pcm_own_acquire_prepare_disk_exact(
			&request_buf, &request_base, &prepared_episode, &request_admission, &prepared_claim),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_bufmgr_pcm_own_acquire_continue_disk_exact(
			&request_buf, &request_base, &prepared_episode, &request_admission, &prepared_claim),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_acquire_read_close_observe_exact(
					 &prepared_claim, &prepared_episode, &current, &receipt),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(current.purpose, RESOURCE_X_DELIVERY_ACQUIRE_READ_COMPLETE);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff, 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	*guard = (ClusterAcquireDiskGuard){ .buf = &request_buf,
										.owner = original_io_owner,
										.base = request_base,
										.episode = prepared_episode,
										.original = prepared_claim };
	return !ut_current_failed;
}

static void
cell_close(bool nested, CellCut cut)
{
	ClusterGcsFirstFill request;
	ClusterAcquireDiskGuard guard;
	ClusterAcquireHandoffTrace trace = CLUSTER_HANDOFF_TRACE_INIT;
	ClusterPcmOwnSnapshot before, after;
	uint32 checksum;
	unsigned panics;
	volatile bool threw = false;
	bool negative = cut == NEW_SEGMENT;

	if (!cell_disk_complete(&request, negative, &guard))
		return;
	if (nested && !negative) {
		UT_ASSERT_EQ(cluster_bufmgr_acquire_disk_handoff_observed(&guard, &trace),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff, 1);
		/* Original DONE and its callbacks retire the master-side work. */
		UT_ASSERT(lm_settle());
	}
	if (ut_current_failed)
		return;
	cell_successor(cut);
	if (ut_current_failed)
		return;
	UT_ASSERT(request_private_pin(BufferDescriptorGetBuffer(&request_buf)) > 0);
	UT_ASSERT(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&request_buf.state)) > 0);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &before), CLUSTER_PCM_OWN_OK);
	checksum = cluster_gcs_block_compute_checksum(disk_shared.data);
	panics = ordinary_panics;
	if (negative) {
		UT_ASSERT(!guard.has_space_incarnation);
		UT_ASSERT_EQ(cluster_bufmgr_acquire_disk_handoff_observed(&guard, &trace),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(trace.receipt_sampled && trace.physical == 0
				  && trace.live_lsn > trace.expected_lsn);
		UT_ASSERT(trace.identity_reason && strcmp(trace.identity_reason, "no_private_record") == 0);
	}
	if (nested) {
		PG_TRY();
		{
			cluster_bufmgr_acquire_first_fill_cleanup(&request_buf, &guard.base, &guard.episode,
													  &guard.original, true);
		}
		PG_CATCH();
		{
			threw = true;
		}
		PG_END_TRY();
		UT_ASSERT_EQ(threw, negative);
		UT_ASSERT_EQ(ordinary_panics, panics + (negative ? 1 : 0));
	} else {
		ResourceXApplyResult result = cluster_bufmgr_acquire_disk_handoff_observed(&guard, &trace);
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		if (result != RESOURCE_X_APPLY_APPLIED)
			printf("# first handoff: step=%s physical=%d close=%d\n", trace.step, trace.physical,
				   trace.close_result);
	}
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.acquire_read_handoff,
				 negative ? 0 : 1);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &after), CLUSTER_PCM_OWN_OK);
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&before, &after));
	UT_ASSERT_EQ(cluster_gcs_block_compute_checksum(disk_shared.data), checksum);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	complete_idle();
}

#define CLOSE_CELL(name, nested, cut)                                                              \
	UT_TEST(name)                                                                                  \
	{                                                                                              \
		cell_close(nested, cut);                                                                   \
	}
CLOSE_CELL(install_revoking, false, REVOKING)
CLOSE_CELL(install_revoked, false, REVOKED)
CLOSE_CELL(install_remote, false, REMOTE)
CLOSE_CELL(cleanup_write, true, LOCAL_WRITE)
CLOSE_CELL(cleanup_shared, true, SHARED)
CLOSE_CELL(cleanup_revoking, true, REVOKING)
CLOSE_CELL(cleanup_revoked, true, REVOKED)
CLOSE_CELL(cleanup_remote, true, REMOTE)
CLOSE_CELL(cleanup_segment, true, NEW_SEGMENT)

static void
cell_regression(bool token)
{
	ClusterPcmOwnSnapshot sample;
	ResourceXTargetInstallContinuation follow;
	ResourceXAcquisitionRef ref;
	ResourceXTargetInstallFollowState result;

	if (!cell_settled(LOCAL_WRITE))
		return;
	cell_capture_waiter(fake_pcm_clock_us + 900000, &follow);
	if (ut_current_failed)
		return;
	if (token)
		pg_atomic_write_u64(&request_own.reservation_token, follow.reservation_token - 1);
	else
		pg_atomic_write_u64(&request_own.generation, follow.pending_ownership_generation - 1);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &sample), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(gcs_block_resource_x_target_install_classify_coherent(&request_buf, &follow,
																	   &sample, &result, &ref),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(result == RESOURCE_X_TARGET_INSTALL_RECOVERY_BLOCKED
			  || result == RESOURCE_X_TARGET_INSTALL_STALE);
	UT_ASSERT_EQ(ref.acquisition_generation, 0);
}

UT_TEST(follow_generation_regression)
{
	cell_regression(false);
}
UT_TEST(follow_token_regression)
{
	cell_regression(true);
}

UT_TEST(join_failed_floor)
{
	ResourceXAssertion assertion;
	uint64 attempt;
	if (!cell_settled(LOCAL_WRITE))
		return;
	assertion = joined_reader.joined_request.logical_assertion;
	attempt = joined_reader.joined_request.assertion_sequence;
	request_entry()->resource_x_bootstrap_round.failed_attempt_floor = attempt;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_caller_observe_exact(&assertion, 17, 31, 77, &joined_reader),
		RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(joined_reader.failed_attempt, attempt);
}

#include "test_cluster_successor_join.h"

/* Replay the writer's B sample across publication of the terminal directory
 * receipt. The IO owner is a different backend in the field. */
typedef enum TerminalIOCut {
	IO_FINISHED_BEFORE_ENROLL,
	IO_FINISHES_IN_SLEEP,
	IO_SOFT_DEADLINE,
	IO_COMPLETION_ERROR,
	IO_MISSING_WITHOUT_OWNER,
	IO_CORRUPT_RECEIPT,
	IO_WRONG_GENERATION
} TerminalIOCut;
static TerminalIOCut io_cut;
static ResourceOwner competing_io_owner;
static uint64 io_deadline, io_completed_at;
static unsigned io_sleeps, io_steps;

static void
finish_competing_io(void)
{
	ResourceOwner saved = CurrentResourceOwner;

	CurrentResourceOwner = competing_io_owner;
	ordinary_actual_terminate(&request_buf, false, BM_VALID);
	CurrentResourceOwner = saved;
	io_completed_at = fake_pcm_clock_us;
}

static void
terminal_io_sleep(ConditionVariable *cv, long timeout, uint32 event)
{
	UT_ASSERT(cv == BufferDescriptorGetIOCV(&request_buf));
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_NATIVE_CHANGE);
	UT_ASSERT(fake_cv_prepared);
	io_sleeps++;
	if (io_cut == IO_SOFT_DEADLINE) {
		UT_ASSERT(timeout > 0);
		UT_ASSERT_EQ(timeout, (io_deadline - fake_pcm_clock_us + 999) / 1000);
		fake_pcm_clock_us = io_deadline;
		return;
	}
	UT_ASSERT_EQ(io_cut, IO_FINISHES_IN_SLEEP);
	fake_cv_watch = cv;
	fake_cv_watch_broadcasts = 0;
	finish_competing_io();
	UT_ASSERT_EQ(fake_cv_watch_broadcasts, 1);
	fake_cv_watch = NULL;
}

static void
terminal_io_after_step(ResourceXBootstrapRoundAction action)
{
	io_steps++;
	if (io_steps == 1 && action != RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED) {
		if (io_cut == IO_FINISHED_BEFORE_ENROLL)
			finish_competing_io();
		else
			fake_cv_sleep_hook = terminal_io_sleep;
	}
}

static void
terminal_io_case(TerminalIOCut cut)
{
	ResourceXAcquisitionRef ref = { 0 };
	ResourceXApplyResult result;
	ClusterPcmResourceXBootstrapRound before;
	ClusterPcmOwnSnapshot native, after;
	uint64 deadline;
	uint32 header;
	bool deferred = false;
	bool soft = cut == IO_SOFT_DEADLINE || cut == IO_FINISHES_IN_SLEEP;

	if (!cell_settled(LOCAL_WRITE))
		return;
	io_cut = cut;
	io_sleeps = io_steps = 0;
	io_completed_at = 0;
	header = request_header_lock(&request_buf);
	header &= ~BM_VALID;
	if (cut != IO_MISSING_WITHOUT_OWNER)
		header |= BM_IO_IN_PROGRESS;
	if (cut == IO_COMPLETION_ERROR)
		header |= BM_IO_ERROR;
	UnlockBufHdr(&request_buf, header);
	if (cut == IO_CORRUPT_RECEIPT)
		request_entry()->resource_x_bootstrap_round.acquire_read_receipt.authority_generation++;
	if (cut == IO_WRONG_GENERATION)
		pg_atomic_fetch_add_u64(&request_own.generation, 1);
	competing_io_owner = ResourceOwnerCreate(NULL, "other native IO owner");
	if (header & BM_IO_IN_PROGRESS) {
		ResourceOwnerEnlargeBufferIOs(competing_io_owner);
		ResourceOwnerRememberBufferIO(competing_io_owner, 1);
	}
	before = request_entry()->resource_x_bootstrap_round;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &native), CLUSTER_PCM_OWN_OK);
	inject_joined_io_witness = true;
	after_io_step = terminal_io_after_step;
	join_iterations = 0;
	deadline = io_deadline = fake_pcm_clock_us + 4321000;
	result = cell_full_driver(&request_buf, &request_buf.tag, 77, 0, 0, false, &deadline, NULL,
							  NULL, soft ? &deferred : NULL, &ref);
	after_io_step = NULL;
	fake_cv_sleep_hook = NULL;
	UT_ASSERT(!inject_joined_io_witness);
	UT_ASSERT_EQ(deadline, io_deadline);
	if (cut == IO_FINISHED_BEFORE_ENROLL || cut == IO_FINISHES_IN_SLEEP) {
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(ref.acquisition_generation, before.request.assertion_sequence);
		UT_ASSERT_EQ(io_sleeps, cut == IO_FINISHES_IN_SLEEP);
		UT_ASSERT_EQ(io_steps, 2);
		/* The fixture charges one microsecond per clock read. No sleep
		 * or retransmit interval may elapse after the physical broadcast. */
		UT_ASSERT(io_completed_at && fake_pcm_clock_us - io_completed_at < 20);
	} else {
		UT_ASSERT_EQ(result, cut == IO_SOFT_DEADLINE ? RESOURCE_X_APPLY_LOCAL_WAIT
													 : RESOURCE_X_APPLY_STALE);
		UT_ASSERT_EQ(ref.acquisition_generation, 0);
		UT_ASSERT_EQ(io_sleeps, cut == IO_SOFT_DEADLINE);
		UT_ASSERT_EQ(io_steps, 1);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &after), CLUSTER_PCM_OWN_OK);
		UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&native, &after));
	}
	UT_ASSERT_EQ(deferred, cut == IO_SOFT_DEADLINE);
	UT_ASSERT(memcmp(&before, &request_entry()->resource_x_bootstrap_round, sizeof(before)) == 0);
	if (ResourceOwnerHasBufferIO(competing_io_owner, 1))
		ResourceOwnerForgetBufferIO(competing_io_owner, 1);
}

/* Retain B across the real installer's TerminateBufferIO and directory
 * handoff. This is the field ordering; the descriptor is never rewound. */
UT_TEST(terminal_io_reobserves_real_precompletion_sample)
{
	ResourceXAcquisitionRef ref = { 0 };
	ResourceXDecodedFrame dispatch;
	ResourceXBootstrapRoundAction action;
	ClusterPcmOwnSnapshot sample;
	const ClusterPcmResourceXBootstrapRound *round;
	uint64 deadline;
	int sleeps;
	bool ready;

	capture_installer_input = true;
	ready = cell_settled(NEW_SEGMENT);
	capture_installer_input = false;
	complete_io_boundary = NULL;
	if (!ready)
		return;
	UT_ASSERT_EQ(installer_input.semantic_buf_state, BM_TAG_VALID | BM_IO_IN_PROGRESS);
	UT_ASSERT_EQ(installer_input.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(installer_input.buffer_type, BUF_TYPE_XCUR);
	UT_ASSERT_EQ(installer_input.writer_activation_token, 0);
	round = &request_entry()->resource_x_bootstrap_round;
	sample = installer_input;
	deadline = fake_pcm_clock_us + 4321000;
	for (int pass = 0; pass < 2; pass++) {
		action = cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
			&round->request.logical_assertion, round->current_master_node,
			round->resource_formation, round->master_session_incarnation,
			round->r4_record_generation, round->requester_sender_connection_generation,
			round->master_ingress_connection_generation, deadline, 10000, fake_pcm_clock_us, 10, 0,
			0, true, false, true, sample.generation, &joined_reader, &sample, &dispatch, &ref);
		if (pass == 0) {
			UT_ASSERT(action == RESOURCE_X_BOOTSTRAP_ROUND_WAIT_BUFFER_IO);
			UT_ASSERT_EQ(ref.acquisition_generation, 0);
			sleeps = fake_cv_sleep_count;
			UT_ASSERT_EQ(cluster_bufmgr_pcm_wait_native_change(&request_buf, &sample, deadline),
						 RESOURCE_X_APPLY_REOBSERVE);
			UT_ASSERT_EQ(fake_cv_sleep_count, sleeps);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &sample),
						 CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(sample.generation, installer_input.generation);
			UT_ASSERT_EQ(sample.reservation_token, installer_input.reservation_token);
			UT_ASSERT(sample.semantic_buf_state & BM_VALID);
		} else {
			UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_TERMINAL);
			UT_ASSERT_EQ(ref.acquisition_generation, round->request.assertion_sequence);
		}
	}
}

#define IO_CASE(name, cut)                                                                         \
	UT_TEST(name)                                                                                  \
	{                                                                                              \
		terminal_io_case(cut);                                                                     \
	}
IO_CASE(terminal_io_completed_before_enrollment, IO_FINISHED_BEFORE_ENROLL)
IO_CASE(terminal_io_returns_on_owner_broadcast, IO_FINISHES_IN_SLEEP)
IO_CASE(terminal_io_preserves_soft_deadline, IO_SOFT_DEADLINE)
IO_CASE(terminal_io_refuses_error, IO_COMPLETION_ERROR)
IO_CASE(terminal_io_refuses_invalid_without_io, IO_MISSING_WITHOUT_OWNER)
IO_CASE(terminal_io_refuses_wrong_receipt, IO_CORRUPT_RECEIPT)
IO_CASE(terminal_io_refuses_wrong_generation, IO_WRONG_GENERATION)

int
main(void)
{
	UT_PLAN(51);
	UT_RUN(terminal_io_reobserves_real_precompletion_sample);
	UT_RUN(terminal_io_completed_before_enrollment);
	UT_RUN(terminal_io_returns_on_owner_broadcast);
	UT_RUN(terminal_io_preserves_soft_deadline);
	UT_RUN(terminal_io_refuses_error);
	UT_RUN(terminal_io_refuses_invalid_without_io);
	UT_RUN(terminal_io_refuses_wrong_receipt);
	UT_RUN(terminal_io_refuses_wrong_generation);
	UT_RUN(follow_write);
	UT_RUN(follow_shared);
	UT_RUN(follow_remote);
	UT_RUN(follow_binding);
	UT_RUN(follow_segment);
	UT_RUN(capture_write);
	UT_RUN(capture_shared);
	UT_RUN(capture_revoked);
	UT_RUN(capture_remote);
	UT_RUN(capture_segment);
	UT_RUN(join_write_s);
	UT_RUN(join_write_x);
	UT_RUN(join_shared_s);
	UT_RUN(join_shared_x);
	UT_RUN(join_revoking_s);
	UT_RUN(join_revoking_x);
	UT_RUN(join_remote_s);
	UT_RUN(join_remote_x);
	UT_RUN(join_binding);
	UT_RUN(join_segment_s);
	UT_RUN(join_segment_x);
	UT_RUN(install_revoking);
	UT_RUN(install_revoked);
	UT_RUN(install_remote);
	UT_RUN(cleanup_write);
	UT_RUN(cleanup_shared);
	UT_RUN(cleanup_revoking);
	UT_RUN(cleanup_revoked);
	UT_RUN(cleanup_remote);
	UT_RUN(cleanup_segment);
	UT_RUN(follow_generation_regression);
	UT_RUN(follow_token_regression);
	UT_RUN(join_failed_floor);
	UT_RUN(join_same_round);
	UT_RUN(retained_settlement_reobserves_pi);
	UT_RUN(retained_settlement_refuses_regressed_pi);
	UT_RUN(retained_settlement_refuses_wrong_page_type);
	UT_RUN(unjoined_settled_x_uses_fresh_grant);
	UT_RUN(settled_writer_has_bounded_terminal_rechecks);
	UT_RUN(join_twice_superseded_x_keeps_original_deadline);
	UT_RUN(fresh_shared_x);
	UT_RUN(fresh_revoked_x);
	UT_RUN(fresh_remote_x);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

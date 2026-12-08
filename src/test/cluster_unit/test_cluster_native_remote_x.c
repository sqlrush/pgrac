/* An independent current writer serves a later ordinary reader/writer.
 * Real requester/master/holder bodies exchange their original frames.
 * Authentication, OS locks and host file handles are controlled leaves.
 * Author: SqlRush <sqlrush@gmail.com> */
#define NATIVE_HOLDER_X_REQUESTER_COMPOSITION
#define NATIVE_HOLDER_WRITEBACK
#include "test_cluster_native_three_role_fixture.inc"
#undef NATIVE_HOLDER_WRITEBACK
#undef NATIVE_HOLDER_X_REQUESTER_COMPOSITION

static bool xt_interrupt_remote_ack;

static bool
xt_notice(int master, ClusterPcmResourceXMasterState *state, bool remote)
{
	ResourceXDecodedFrame done, consumed;
	ResourceXIntentSlot staged;
	ResourceXRequesterJoinSnapshot joined;
	ClusterICEnvelope env = { 0 };
	NM_REQUIRE(nc_decode(
		state->requester_settlement_intent.payload, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE,
		remote ? RESOURCE_X_SOURCE_COMPLETE_V11_BYTES : RESOURCE_X_COMPLETE_V5_BYTES, &done));
	NM_REQUIRE(nc_stage(&state->requester_settlement_intent.slot, &staged));
	NM_REQUIRE(nc_callback(&staged));
	NM_REQUIRE(nm_send(master, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &done));
	NM_REQUIRE(nm_receive(master, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &consumed));
	env.msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE;
	env.source_node_id = 0;
	env.dest_node_id = cluster_node_id;
	env.epoch = 17;
	env.payload_length = consumed.payload_bytes;
	auth_peer_boot = 31;
	if (remote && xt_interrupt_remote_ack) {
		unsigned wakes;

		UT_ASSERT_EQ(consumed.payload_bytes, RESOURCE_X_SOURCE_COMPLETE_V11_BYTES);
		settle_data_env = &env;
		memset(&settle_data_fence, 0, sizeof(settle_data_fence));
		settle_samples = settle_deferrals = 0;
		settle_gap_sample = 2;
		NM_REQUIRE(gcs_block_resource_x_requester_join_ingress(&env, &consumed, 61, &joined)
				   == RESOURCE_X_APPLY_BAD_STATE);
		NM_REQUIRE(settle_deferrals == 1);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE);
		wakes = fake_cv_broadcast_count;
		NM_REQUIRE(gcs_block_resource_x_requester_join_ingress(&env, &consumed, 61, &joined)
				   == RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
		UT_ASSERT(fake_cv_broadcast_count > wakes);
		wakes = fake_cv_broadcast_count;
		UT_ASSERT_EQ(gcs_block_resource_x_requester_join_ingress(&env, &consumed, 61, &joined),
					 RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT_EQ(fake_cv_broadcast_count, wakes);
		UT_ASSERT_EQ(settle_deferrals, 1);
		settle_data_env = NULL;
	} else {
		NM_REQUIRE(gcs_block_resource_x_requester_join_ingress(&env, &consumed, 61, &joined)
				   == RESOURCE_X_APPLY_APPLIED);
	}
	UT_ASSERT_EQ(state->requester_settlement_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.send.pending, 0);
	return true;
}
static bool
xt_use_writer(ClusterPcmXWriterLedgerEntry *entry, bool modify)
{
	NM_REQUIRE(entry != NULL);
	LWLockAcquire(entry->content_lock, LW_EXCLUSIVE);
	NM_REQUIRE(cluster_bufmgr_pcm_x_writer_activate(entry, true));
	if (modify) {
		/* Hint-class change: no invented WAL or DATA-durability receipt. The
		 * checksum stays from the old disk image until the real flush copy. */
		disk_shared.data[BLCKSZ - 16] ^= 0x7a;
		pg_atomic_fetch_or_u32(&request_buf.state,
							   BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED | BM_PERMANENT);
	}
	cluster_bufmgr_pcm_x_writer_mark_releasing(entry);
	LWLockRelease(entry->content_lock);
	cluster_bufmgr_pcm_x_writer_release(entry);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	return true;
}
static bool
xt_seed(int master, int mode, int requester)
{
	ClusterPcmResourceXMasterState *state = NULL;
	ClusterPcmXWriterLedgerEntry *entry;
	(void)mode;
	rx_writer_start(1, 1);
	cluster_node_id = requester;
	nm_fd = master;
	nm_mode = 0;
	auth_observation_hook = NULL;
	input_grant.common.master_session_incarnation = 31;
	fake_gcs_master_node = 0;
	ordinary_delivery_transport = nm_deliver;
	entry = rx_prepare(NULL);
	NM_REQUIRE(entry != NULL);
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(wc_failures, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(complete_broadcasts, 1);
	NM_REQUIRE(nm_requester_notice(&state));
	NM_REQUIRE(xt_notice(master, state, false));
	NM_REQUIRE(xt_use_writer(entry, true));
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) != 0);
	UT_ASSERT_EQ(((PageHeader)disk_shared.data)->pd_checksum,
				 ((PageHeader)disk_bytes.data)->pd_checksum);
	UT_ASSERT((pg_atomic_read_u32(&request_buf.state) & BM_IO_IN_PROGRESS) == 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	holder_writes = holder_write_notes = holder_output_wakes = holder_wal_flushes = 0;
	holder_written_wal_flushes = 0;
	holder_redirty = false;
	local_pi_writer_ready = local_pi_covered = false;
	BufferDescriptorGetContentLock(&request_buf)->tranche = LWTRANCHE_BUFFER_CONTENT;
	return true;
}
static void
xt_source_finished(void)
{
	PGAlignedBlock actual;
	UT_ASSERT_EQ(holder_writes, 1);
	UT_ASSERT_EQ(holder_write_notes, 1);
	/* The installed WAL carrier already proves its source flush. */
	UT_ASSERT_EQ(holder_wal_flushes, nt_install_source_wal ? 0 : 1);
	UT_ASSERT_EQ(holder_written_wal_flushes, holder_wal_flushes);
	UT_ASSERT_EQ(holder_output_wakes, 1);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.write_io_generation), 2);
	UT_ASSERT_EQ(pread(fileno(disk_file), actual.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT(memcmp(actual.data, holder_written.data, BLCKSZ) == 0);
	UT_ASSERT(PageIsVerifiedExtended(actual.data, request_buf.tag.blockNum, 0));
	UT_ASSERT((pg_atomic_read_u32(&request_buf.state) & (BM_DIRTY | BM_IO_IN_PROGRESS)) == 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
}
static void
xt_deliver(void)
{
	nc_deliver();
	input_observation = ordinary_active->observation;
}
static bool
xt_requester_started(int master, int holder, int mode, int source, uint64 boot)
{
	ClusterPcmXWriterLedgerEntry *entry;
	ClusterPcmResourceXMasterState *state = NULL;
	nc_fd = master;
	nc_image_fd = holder;
	nc_mode = mode;
	nc_source_node = source;
	nc_source_boot = boot;
	input_grant.common.master_session_incarnation = 31;
	fake_gcs_master_node = 0;
	auth_observation_hook = nc_auth_peer;
	ordinary_delivery_transport = xt_deliver;
	entry = rx_prepare(NULL);
	NM_REQUIRE(entry != NULL);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(wc_legacy, 0);
	UT_ASSERT_EQ(wc_failures, 0);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(complete_broadcasts, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation + 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT(
		memcmp(disk_shared.data, nc_image.body.acquire_image.original_image.page_bytes, BLCKSZ)
		== 0);
	NM_REQUIRE(xt_use_writer(entry, false));
	NM_REQUIRE(nc_requester_state(&state));
	NM_REQUIRE(xt_notice(master, state, true));
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(complete_broadcasts, 1);
	complete_idle();
	return true;
}
static bool
xt_requester(int master, int holder, int mode, int source, uint64 boot)
{
	rx_writer_start(1, 4);
	return xt_requester_started(master, holder, mode, source, boot);
}
static void
xt_run(int mode, PcmState target)
{
	nt_source_mode = PCM_STATE_X;
	nt_target_mode = target;
	nt_seed_holder = xt_seed;
	nt_source_finished = xt_source_finished;
	nt_keep_seed_bytes = true;
	nt_requester = target == PCM_STATE_X ? xt_requester : nc_parent_from;
	nt_run(mode);
}
UT_TEST(test_remote_X_dirty_to_ordinary_S)
{
	xt_run(0, PCM_STATE_S);
}
UT_TEST(test_remote_X_dirty_to_ordinary_X)
{
	xt_run(0, PCM_STATE_X);
}
UT_TEST(test_remote_X_original_master_ACK_after_DONE_callback)
{
	xt_interrupt_remote_ack = true;
	xt_run(0, PCM_STATE_X);
	xt_interrupt_remote_ack = false;
}
UT_TEST(test_remote_X_DONE_before_holder_ACK)
{
	xt_run(2, PCM_STATE_X);
}
UT_TEST(test_remote_X_cleanup_waits_image_callback)
{
	xt_run(4, PCM_STATE_X);
}
UT_TEST(test_remote_X_content_busy_keeps_original_service)
{
	xt_run(5, PCM_STATE_X);
}
/* M0 orders the original requests. R1 wins, H2 holds a pending S->X.
 * With a real S at R1 the master chooses R1's local current. With R1 at N
 * and only H2 holding S, the very same H2 must supply the winning image. */
static bool
cross_issue(int master, ClusterGcsFirstFill *request, ResourceXDecodedFrame *frame)
{
	ClusterPcmOwnSnapshot base;
	ResourceXIntentSlot ticket;
	uint64 token;

	memset(&request_shared, 0, sizeof(request_shared)); /* exhausted seed transport */
	pg_atomic_init_u64(&request_shared.resource_x_transport_mutation_sequence, 1);
	ordinary_sends = 0;
	MyBackendType = B_BACKEND;
	cluster_enabled = cluster_shared_config = cluster_gcs_block_local_cache = true;
	NM_REQUIRE(cluster_bufmgr_pcm_own_snapshot(&request_buf, &base) == CLUSTER_PCM_OWN_OK);
	NM_REQUIRE((base.pcm_state == PCM_STATE_S
					? cluster_bufmgr_pcm_begin_s_x_reservation(&request_buf, &base, &token, NULL)
					: cluster_bufmgr_pcm_own_begin_x_reservation(&request_buf, &base, &token))
			   == CLUSTER_PCM_OWN_OK);
	request_base = base;
	request_token = token;
	NM_REQUIRE(cluster_gcs_block_acquire_begin(&request_buf, &base, token,
											   RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X, request)
			   == RESOURCE_X_APPLY_APPLIED);
	ticket = request_ticket(frame);
	NM_REQUIRE(nm_send(master, RESOURCE_X_MSG_ASSERT_X, frame));
	cluster_lms_outbound_resource_x_send_complete(&ticket, true);
	UT_ASSERT_EQ(frame->common.observed_mode, base.pcm_state);
	UT_ASSERT_EQ(frame->common.target_mode, PCM_STATE_X);
	UT_ASSERT_EQ(ordinary_sends, 1);
	return true;
}

static bool
cross_master(int winner, int loser, int selected)
{
	PublishFixture first;
	ResourceXDecodedFrame one, two, block, ack;
	ClusterPcmResourceXBootstrapPriority *queued;
	ResourceXMasterSnapshot snapshot;
	ResourceXIntentSlot send;

	if (selected) {
		NM_REQUIRE(nm_master(loser, 0)); /* sole current is H2 */
	} else {
		NM_REQUIRE(nc_master(loser, 0));
		NM_REQUIRE(nc_master_service(winner, 0, true));
	}
	NM_REQUIRE(nm_receive(winner, RESOURCE_X_MSG_ASSERT_X, &one));
	NM_REQUIRE(nm_master_admit(&first, &one));
	NM_REQUIRE(nm_receive(loser, RESOURCE_X_MSG_ASSERT_X, &two));
	NM_REQUIRE(acquire_deliver(&two) == RESOURCE_X_APPLY_APPLIED);
	queued = &first.state->bootstrap_priority[2];
	NM_REQUIRE(queued->has_acquire_intent);
	NM_REQUIRE(queued->enqueue_order > first.work.enqueue_order);
	NM_REQUIRE(
		memcmp(&queued->acquire_intent, &two.body.acquire_intent, sizeof(queued->acquire_intent))
		== 0);
	UT_ASSERT_EQ(two.common.observed_mode, PCM_STATE_S);
	UT_ASSERT_EQ(one.common.observed_mode, selected ? PCM_STATE_N : PCM_STATE_S);
	block = publish_decode(first.state->block_intents[2].payload, true);
	NM_REQUIRE(block.kind == RESOURCE_X_WIRE_BLOCK_TO_N && block.has_acquire_decision);
	NM_REQUIRE(block.body.acquire_decision.source_node == (selected ? 2 : 1));
	NM_REQUIRE(block.body.acquire_decision.required_holders_bitmap & (1u << 2));
	NM_REQUIRE(nc_stage(&first.state->block_intents[2].slot, &send));
	NM_REQUIRE(nm_send(loser, RESOURCE_X_MSG_BLOCK_TO_N, &block));
	NM_REQUIRE(nc_callback(&send));
	NM_REQUIRE(nm_receive(loser, RESOURCE_X_MSG_BLOCKED_TO_N, &ack));
	NM_REQUIRE(cluster_pcm_lock_resource_x_blocked_to_n_exact(&ack, 2, &snapshot)
			   == RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(snapshot.blocked_holders_bitmap & (1u << 2));
	return true;
}

static int cross_cancel_cut;
static HolderFixture *cross_lender;
static uint64 cross_token, cross_generation;
static uint32 cross_interrupt_depth;
static bool cross_finished_during_cancel;

/* Schedule the original LMS after the cancelling backend enrolled on its
 * CV. It still owns REVOKING at this cut and alone may finish that BLOCK. */
static void
cross_finish_during_cancel(void)
{
	/* A second query cancellation at the CV's interrupt check would abandon
	 * this ERROR callback. Deliver it only if the backend still accepts it. */
	UT_ASSERT_EQ(InterruptHoldoffCount, cross_interrupt_depth + 1);
	if (InterruptHoldoffCount == cross_interrupt_depth)
		pg_re_throw();
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), cross_generation);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), cross_token);
	MyBackendType = B_LMS;
	cross_finished_during_cancel = holder_finish(cross_lender) == RESOURCE_X_APPLY_APPLIED;
	MyBackendType = B_BACKEND;
	UT_ASSERT(cross_finished_during_cancel);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), cross_generation + 1);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), cross_token + 1);
}

static bool
cross_cancel_original(HolderFixture *f, const ClusterGcsFirstFill *request,
					  const ClusterPcmOwnSnapshot *before)
{
	volatile ClusterBufmgrFirstFill storage = { 0 };
	ClusterBufmgrFirstFill *read = (ClusterBufmgrFirstFill *)&storage;
	volatile bool caught = false;
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;

	read->buf = &request_buf;
	read->resident = true;
	read->pending = true;
	read->base = request_base;
	read->token = request_token;
	read->request = *request;
	read->owner = CurrentResourceOwner;
	read->backend_id = MyBackendId;
	read->backend_generation = MyProc->cluster_grd_generation;
	MyBackendType = B_BACKEND;
	cross_lender = f;
	cross_token = before->reservation_token;
	cross_generation = before->generation;
	cross_interrupt_depth = InterruptHoldoffCount;
	fake_cv_prepare_hook = NULL;
	if (cross_cancel_cut == 1)
		fake_cv_prepare_hook = cross_finish_during_cancel;
	else {
		NM_REQUIRE(cluster_pcm_own_flags_get(0) == PCM_OWN_FLAG_GRANT_PENDING);
		NM_REQUIRE(cluster_pcm_own_gen_get(0) == cross_generation + 1);
		NM_REQUIRE(cluster_pcm_own_reservation_token_get(0) == cross_token + 1);
	}
	PG_TRY();
	{
		PG_ENSURE_ERROR_CLEANUP(cluster_bufmgr_first_fill_error, PointerGetDatum(read));
		{
			pg_re_throw();
		}
		PG_END_ENSURE_ERROR_CLEANUP(cluster_bufmgr_first_fill_error, PointerGetDatum(read));
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	NM_REQUIRE(caught && !read->pending && !read->request.admission.entered);
	NM_REQUIRE(InterruptHoldoffCount == cross_interrupt_depth);
	NM_REQUIRE(fake_cv_prepare_hook == NULL
			   && (cross_cancel_cut != 1 || cross_finished_during_cancel));
	NM_REQUIRE(round->delivery_executor_purpose == RESOURCE_X_DELIVERY_ACQUIRE_WAIT_QUIET);
	NM_REQUIRE(round->cancelled_attempt_floor == request->observation.request.assertion_sequence);
	NM_REQUIRE(cluster_pcm_own_flags_get(0) == 0 && cluster_pcm_own_delivery_attempt_get(0) == 0);
	NM_REQUIRE(cluster_pcm_own_gen_get(0) == cross_generation + 1);
	NM_REQUIRE(cluster_pcm_own_reservation_token_get(0) == cross_token + 1);
	NM_REQUIRE(request_buf.pcm_state == PCM_STATE_N
			   && !ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	MyBackendType = B_LMS;
	return true;
}

static bool
cross_holder(int master, int winner, int selected)
{
	ClusterGcsFirstFill local = { 0 };
	ResourceXDecodedFrame original, reply, ack;
	HolderFixture f = { 0 };
	ClusterPcmOwnSnapshot before, after;
	ResourceXSourceDrainWork wrong;
	ResourceXAcquireSSourceState phase;
	ResourceXApplyResult result;
	int32 id;

	if (selected) {
		NM_REQUIRE(nm_parent_as(master, 0, 2));
	} else {
		NM_REQUIRE(nc_parent_role(master, master, 0, 0, 31, 2));
	}
	NM_REQUIRE(cross_issue(master, &local, &original));
	NM_REQUIRE(nm_receive(master, RESOURCE_X_MSG_BLOCK_TO_N, &f.block));
	MyBackendType = B_LMS;
	holder_requester_node = 1;
	holder_requester_connection = 61;
	holder_peer_current = true;
	holder_content_busy = false;
	UT_ASSERT_EQ(f.block.common.logical_assertion.requester_node, 1);
	UT_ASSERT_EQ(f.block.common.action_node, 2);
	NM_REQUIRE(cluster_pcm_lock_resource_x_gate_snapshot(&f.gate));
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 0, 77, 61)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(holder_probe(&f.work));
	NM_REQUIRE(cluster_bufmgr_pcm_own_snapshot(&request_buf, &before) == CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(before.flags, PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(before.reservation_token, original.body.acquire_intent.reservation_token);
	UT_ASSERT_EQ(before.generation, original.body.acquire_intent.base_generation);
	wrong = f.work;
	wrong.authenticated_connection_generation++;
	NM_REQUIRE(gcs_block_resource_x_acquire_s_source_capture_owned(&wrong, &f.block,
																   &request_admission, &f.gate)
			   == RESOURCE_X_APPLY_STALE);
	NM_REQUIRE(cluster_bufmgr_pcm_own_snapshot(&request_buf, &after) == CLUSTER_PCM_OWN_OK);
	NM_REQUIRE(cluster_pcm_own_snapshot_equal_exact(&before, &after));

	result = holder_capture(&f);
	printf("# crossing selected=%d original_E=" UINT64_FORMAT " native=" UINT64_FORMAT
		   " token=" UINT64_FORMAT " capture=%d\n",
		   selected, original.common.assertion_sequence, before.generation,
		   before.reservation_token, result);
	NM_REQUIRE(result == RESOURCE_X_APPLY_APPLIED);
	if (cross_cancel_cut == 1)
		NM_REQUIRE(cross_cancel_original(&f, &local, &before));
	else {
		NM_REQUIRE(holder_finish(&f) == RESOURCE_X_APPLY_APPLIED);
		if (cross_cancel_cut == 2)
			NM_REQUIRE(cross_cancel_original(&f, &local, &before));
	}
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED)
		== RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(&f.block, 0, &id, &after,
																		   &reply, &phase)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(reply.kind
			   == (selected ? RESOURCE_X_WIRE_IMAGE_ENVELOPE : RESOURCE_X_WIRE_BLOCKED_TO_N));
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_holder_status_exact(&f.block.common.logical_assertion, &ack)
		== RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(nm_send(
		winner, selected ? RESOURCE_X_MSG_IMAGE_OR_GRANT : RESOURCE_X_MSG_BLOCKED_TO_N, &reply));
	NM_REQUIRE(nm_send(master, RESOURCE_X_MSG_BLOCKED_TO_N, &ack));
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.request.assertion_sequence,
				 original.common.assertion_sequence);
	UT_ASSERT(memcmp(&request_entry()->resource_x_bootstrap_round.acquire_intent,
					 &original.body.acquire_intent, sizeof(original.body.acquire_intent))
			  == 0);
	return true;
}

static bool
cross_winner(int master, int holder, int selected, int source, uint64 boot)
{
	ClusterGcsFirstFill local = { 0 };
	ResourceXDecodedFrame request, reply;
	if (selected) {
		rx_writer_start(1, 4);
	} else {
		NM_REQUIRE(nc_parent_role(master, master, 0, 0, 31, 1));
	}
	NM_REQUIRE(cross_issue(master, &local, &request));
	NM_REQUIRE(nm_receive(
		holder, selected ? RESOURCE_X_MSG_IMAGE_OR_GRANT : RESOURCE_X_MSG_BLOCKED_TO_N, &reply));
	UT_ASSERT_EQ(reply.common.assertion_sequence, request.common.assertion_sequence);
	UT_ASSERT_EQ(reply.common.logical_assertion.requester_node, 1);
	UT_ASSERT_EQ(reply.common.action_node, 2);
	return true;
}

static void
cross_run(bool selected)
{
	nt_master_role = cross_master;
	nt_holder_role = cross_holder;
	nt_requester = cross_winner;
	nt_run(selected);
	nt_master_role = nt_master;
	nt_holder_role = nt_holder;
	nt_requester = nc_parent_from;
}
UT_TEST(test_crossed_S_X_serves_winner_non_source_witness)
{
	cross_run(false);
}
UT_TEST(test_crossed_S_X_serves_winner_selected_source_image)
{
	cross_run(true);
}

/* Use the same published v1 pair as the settlement test. Drive the original
 * backend's ERROR callback while that pair still owns N/PI/REVOKING. */
#include "test_cluster_native_cancel_gate.inc"
static bool legacy_replace_formation;
static ResourceXGateSnapshot legacy_original_gate;

static void
legacy_unexpected_wait(void)
{
	/* Bound a broken candidate that tries to sleep again after gate loss. */
	UT_ASSERT(false);
	pg_re_throw();
}

static void
legacy_replace_on_wait_enrollment(void)
{
	LegacyCancelGate *gate = (void *)fake_pcm_header.data;
	UT_ASSERT_EQ(InterruptHoldoffCount, cross_interrupt_depth + 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&gate->resource_x_gate_phase), RESOURCE_X_GATE_OPEN);
	UT_ASSERT_EQ(pg_atomic_read_u64(&gate->resource_x_gate_formation),
				 legacy_original_gate.formation);
	pg_atomic_write_u64(&gate->resource_x_gate_formation, legacy_original_gate.formation + 1);
	fake_cv_prepare_hook = legacy_unexpected_wait;
}

static void
legacy_cancel_after_publish(const ClusterGcsFirstFill *request,
							const ResourceXDecodedFrame *settlement,
							ClusterPcmResourceXMasterState *state)
{
	struct StopPcmEntryLayout *entry = request_entry();
	ClusterPcmResourceXMasterState debt;
	struct StopPcmEntryLayout before;
	PGAlignedBlock original_page;
	ResourceXSourceSettlementPlan plan;
	ResourceXSourceSettlementCommitObservation observation;
	ClusterPcmOwnSnapshot native, after;
	volatile ClusterBufmgrFirstFill storage = { 0 };
	ClusterBufmgrFirstFill *read = (ClusterBufmgrFirstFill *)&storage;
	volatile bool caught = false;
	int sleeps;

	UT_ASSERT_EQ(state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	UT_ASSERT_EQ(state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &native), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(native.flags, PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(native.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(native.buffer_type, BUF_TYPE_PI);
	UT_ASSERT(entry->resource_x_bootstrap_round.preempting_block.assertion_sequence != 0);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.preempted_base.flags,
				 PCM_OWN_FLAG_GRANT_PENDING);
	debt = *state;
	before = *entry;
	memcpy(original_page.data, disk_shared.data, BLCKSZ);
	MyBackendType = B_BACKEND;
	read->buf = &request_buf;
	read->pending = read->resident = true;
	read->base = request_base;
	read->token = request->episode.reservation_token;
	read->request = *request;
	read->owner = CurrentResourceOwner;
	read->backend_id = MyBackendId;
	read->backend_generation = MyProc->cluster_grd_generation;
	cross_interrupt_depth = InterruptHoldoffCount;
	fake_cv_prepare_hook = NULL;
	sleeps = fake_cv_sleep_count;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_preempted_base_exact(
					 &request->observation, &request->episode, &after),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
	UT_ASSERT_EQ(fake_cv_timed_sleep_timeout, 10);
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&legacy_original_gate));
	if (legacy_replace_formation)
		fake_cv_prepare_hook = legacy_replace_on_wait_enrollment;
	else {
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&legacy_original_gate),
					 RESOURCE_X_APPLY_APPLIED);
		fake_cv_prepare_hook = legacy_unexpected_wait;
	}
	PG_TRY();
	{
		PG_ENSURE_ERROR_CLEANUP(cluster_bufmgr_first_fill_error, PointerGetDatum(read));
		{
			pg_re_throw();
		}
		PG_END_ENSURE_ERROR_CLEANUP(cluster_bufmgr_first_fill_error, PointerGetDatum(read));
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	fake_cv_prepare_hook = NULL;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(ordinary_panics, 1);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
	UT_ASSERT_EQ(InterruptHoldoffCount, cross_interrupt_depth);
	UT_ASSERT(!cluster_pcm_lock_resource_x_gate_open_exact(legacy_original_gate.formation));
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_settlement_prepare_observed_exact(settlement, 0, &plan,
																			 &observation),
		legacy_replace_formation ? RESOURCE_X_APPLY_STALE : RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT(read->pending && read->request.admission.entered);
	if (ordinary_panics == 1)
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_cancel_resident_wait_exact(
						 &request_buf, &request_base, &request->episode, &request->observation),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(memcmp(&before.resource_x_bootstrap_round, &entry->resource_x_bootstrap_round,
						sizeof(before.resource_x_bootstrap_round)),
				 0);
	UT_ASSERT_EQ(entry->local_pi_revision, before.local_pi_revision);
	UT_ASSERT_EQ(
		memcmp(&entry->local_pi_first, &before.local_pi_first, sizeof(before.local_pi_first)), 0);
	UT_ASSERT_EQ(memcmp(&entry->local_pi_last, &before.local_pi_last, sizeof(before.local_pi_last)),
				 0);
	UT_ASSERT_EQ(memcmp(disk_shared.data, original_page.data, BLCKSZ), 0);
	UT_ASSERT_EQ(memcmp(&debt, state, sizeof(debt)), 0);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &after), CLUSTER_PCM_OWN_OK);
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&native, &after));
	UT_ASSERT_EQ(ordinary_leaves, 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT(!fake_cv_prepared);
}

UT_TEST(test_published_control_s_loan_cancel_with_closed_gate)
{
	legacy_replace_formation = false;
	legacy_selected_s_loan(legacy_cancel_after_publish);
}
UT_TEST(test_published_control_s_loan_cancel_with_replaced_formation)
{
	legacy_replace_formation = true;
	legacy_selected_s_loan(legacy_cancel_after_publish);
}
UT_TEST(test_cancel_crossed_S_X_waits_for_borrowed_holder)
{
	cross_cancel_cut = 1;
	cross_run(true);
	cross_cancel_cut = 0;
}
UT_TEST(test_cancel_crossed_S_X_quiets_only_returned_gp)
{
	cross_cancel_cut = 2;
	cross_run(false);
	cross_cancel_cut = 0;
}

/* Exercise the S conversion and abort at the boundary before any directory
 * request. Each foreign BufferIO is registered and closed by its own owner. */
static void
unissued_s_start(ClusterBufmgrFirstFill *read)
{
	rx_writer_start(3, 6);
	pg_atomic_write_u64(&request_own.write_io_generation, 8); /* earlier, unrelated output */
	pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY | BM_JUST_DIRTIED | BM_PERMANENT);
	read->buf = &request_buf;
	read->resident = true;
	read->owner = CurrentResourceOwner;
	read->backend_id = MyBackendId;
	read->backend_generation = MyProc->cluster_grd_generation;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &read->base), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_begin_s_x_reservation(&request_buf, &read->base, &read->token,
														  &read->request.s_write_generation),
				 CLUSTER_PCM_OWN_OK);
	read->pending = true;
}

static void
unissued_s_output(unsigned cut)
{
	ClusterBufmgrFirstFill read = { 0 };
	ResourceOwner output;
	uint32 state;
	uint64 write_generation;

	unissued_s_start(&read);
	output = ResourceOwnerCreate(NULL, "checkpoint-output");
	/* BufferSync tags dirty permanent pages under the header lock even when
	 * no output operation has started yet. */
	state = stage_header_lock(&request_buf);
	UnlockBufHdr(&request_buf, state | BM_CHECKPOINT_NEEDED);
	if (cut != 0) {
		CurrentResourceOwner = output;
		UT_ASSERT(holder_output_start(&request_buf, false));
		if (cut > 1) {
			state = stage_header_lock(&request_buf);
			UnlockBufHdr(&request_buf, state & ~BM_JUST_DIRTIED);
			if (cut == 2)
				holder_output_end(&request_buf, true, 0);
			else if (cut == 3)
				holder_output_abort(1);
		}
		CurrentResourceOwner = read.owner;
	}
	UT_ASSERT_EQ(cluster_gcs_block_acquire_begin(&request_buf, &read.base, read.token,
												 RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X,
												 &read.request),
				 cut == 3 ? RESOURCE_X_APPLY_STALE : RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(!read.request.round_prepared);
	UT_ASSERT_EQ(ordinary_sends, 0);
	state = pg_atomic_read_u32(&request_buf.state);
	write_generation = pg_atomic_read_u64(&request_own.write_io_generation);
	UT_ASSERT(cluster_bufmgr_first_fill_abort_unissued(&read));
	UT_ASSERT(read.unissued_quiet);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), read.base.generation);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), read.token);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_SCUR);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state), state);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.write_io_generation), write_generation);
	UT_ASSERT_EQ(ResourceOwnerHasBufferIO(output, 1), cut == 1 || cut == 4);
	UT_ASSERT(!ResourceOwnerHasBufferIO(read.owner, 1));
	UT_ASSERT_EQ(ordinary_sends, 0);
	if (read.unissued_quiet) {
		cluster_bufmgr_first_fill_cleanup(&request_buf, &read);
		UT_ASSERT(!read.pending);
	}
	if (cut == 1 || cut == 4) {
		CurrentResourceOwner = output;
		holder_output_end(&request_buf, false, 0);
		CurrentResourceOwner = read.owner;
	}
	complete_idle();
}

static void
unissued_s_replace_session(void)
{
	ordinary_master_session++;
}

UT_TEST(test_unissued_S_preserves_checkpoint_marker)
{
	ClusterBufmgrFirstFill read = { 0 };
	unissued_s_output(0);
	/* A new master session observed during native capture takes precedence
	 * over a simultaneous, otherwise retryable checkpoint mark. */
	unissued_s_start(&read);
	pg_atomic_fetch_or_u32(&request_buf.state, BM_CHECKPOINT_NEEDED);
	request_rechecks = 0;
	request_hook = unissued_s_replace_session;
	UT_ASSERT_EQ(cluster_gcs_block_acquire_begin(&request_buf, &read.base, read.token,
												 RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X,
												 &read.request),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(!read.request.round_prepared);
	UT_ASSERT_EQ(ordinary_sends, 0);
	cluster_bufmgr_first_fill_cleanup(&request_buf, &read);
	UT_ASSERT(!read.pending);
	complete_idle();
}
UT_TEST(test_unissued_S_preserves_foreign_output_owner)
{
	unissued_s_output(1);
	unissued_s_output(4);
}
UT_TEST(test_unissued_S_preserves_completed_output)
{
	unissued_s_output(2);
}
UT_TEST(test_unissued_S_preserves_foreign_output_failure)
{
	unissued_s_output(3);
}

UT_TEST(test_unissued_S_rejects_mismatched_owner_and_output)
{
	for (unsigned cut = 0; cut < 17; cut++) {
		ClusterBufmgrFirstFill read = { 0 };
		ClusterPcmOwnEntry before;
		uint32 state;
		unissued_s_start(&read);
		pg_atomic_fetch_or_u32(&request_buf.state, BM_CHECKPOINT_NEEDED);
		switch (cut) {
		case 0:
			request_buf.tag.blockNum++;
			break;
		case 1:
			pg_atomic_fetch_add_u64(&request_own.generation, 1);
			break;
		case 2:
			pg_atomic_fetch_add_u64(&request_own.reservation_token, 1);
			break;
		case 3:
			pg_atomic_write_u64(&request_own.delivery_attempt, 1);
			break;
		case 4:
			pg_atomic_write_u64(&request_own.write_io_generation, 9);
			break;
		case 5:
			pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
			break;
		case 6:
			pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_ERROR);
			break;
		case 7:
			read.base.reservation_token = read.token;
			break;
		case 8:
			read.base.flags = PCM_OWN_FLAG_REVOKING;
			break;
		case 9:
			read.base.semantic_buf_state |= BM_IO_ERROR;
			break;
		case 10:
			read.backend_generation++;
			break;
		case 11:
			pg_atomic_fetch_and_u32(&request_buf.state,
									~(BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED));
			break;
		case 12:
			pg_atomic_write_u64(&request_own.write_io_generation, 6);
			break;
		case 13:
			pg_atomic_write_u64(&request_own.write_io_generation, UINT64_MAX);
			break;
		case 14:
			pg_atomic_write_u64(&request_own.writer_activation_token, 3);
			break;
		case 15:
			pg_atomic_write_u64(&request_own.resource_x_activation_generation, 3);
			break;
		case 16:
			ResourceOwnerEnlargeBufferIOs(read.owner);
			ResourceOwnerRememberBufferIO(read.owner, 1);
			break;
		}
		if (cut != 10 && cut != 16) {
			UT_ASSERT_EQ(cluster_gcs_block_acquire_begin(&request_buf, &read.base, read.token,
														 RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X,
														 &read.request),
						 RESOURCE_X_APPLY_STALE);
			UT_ASSERT(!read.request.round_prepared);
			UT_ASSERT_EQ(ordinary_sends, 0);
			cluster_gcs_block_first_fill_end(&read.request);
		}
		before = request_own;
		state = pg_atomic_read_u32(&request_buf.state);
		UT_ASSERT(!cluster_bufmgr_first_fill_abort_unissued(&read));
		UT_ASSERT(!read.unissued_quiet);
		request_native_unchanged(&before, state);
		if (cut == 16) {
			UT_ASSERT(ResourceOwnerHasBufferIO(read.owner, 1));
			ResourceOwnerForgetBufferIO(read.owner, 1);
		}
		UT_ASSERT_EQ(ordinary_sends, 0);
	}
}

static uint64 predecessor_wait_token;
static int predecessor_cv_visits;

static void
xt_cancel_unissued_wait(ConditionVariable *cv, long timeout, uint32 event)
{
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_PRIOR_ROUND);
	UT_ASSERT(cv != NULL && fake_cv_prepared);
	predecessor_cv_visits++;
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), predecessor_wait_token + 1);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.request.assertion_sequence, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	/* Cancel at the real wait, after the unissued reservation was returned. */
	pg_re_throw();
}

UT_TEST(test_resident_x_releases_unissued_reservation_before_pair_recheck)
{
	HolderFixture f;
	bool ready;

	rx_writer_start(1, 1);
	ready = holder_start_mode(&f, PCM_STATE_S);
	UT_ASSERT(ready);
	if (!ready)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	MyBackendType = B_BACKEND;
	MyProc = &request_proc;
	cluster_shared_catalog = cluster_enabled = cluster_shared_config = true;
	request_prepared.common.logical_assertion.resource = request_buf.tag;
	ordinary_master_session = f.block.common.master_session_incarnation;
	predecessor_wait_token = cluster_pcm_own_reservation_token_get(0);
	predecessor_cv_visits = 0;
	fake_cv_sleep_hook = xt_cancel_unissued_wait;
	UT_ASSERT(rx_prepare(NULL) == NULL);
	UT_ASSERT_EQ(predecessor_cv_visits, 1);
	UT_ASSERT(fake_cv_sleep_hook == NULL && !fake_cv_prepared);
	UT_ASSERT_EQ(wc_waits, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(f.master.state->holder_image.valid, 2);
	UT_ASSERT_EQ(f.master.state->holder_status.valid, 2);
}

static ClusterPcmResourceXBootstrapRound xt_standalone_seed_round;

static bool
xt_seed_standalone_terminal_x(int master, int mode, int requester)
{
	ClusterPcmResourceXBootstrapRound *round;
	ClusterPcmResourceXBootstrapRound old;

	NM_REQUIRE(xt_seed(master, mode, requester));
	round = &request_entry()->resource_x_bootstrap_round;
	UT_ASSERT_EQ(round->phase, TEST_RX_BOOTSTRAP_PHASE_TERMINAL_X_CACHED);
	old = *round;
	/* Convert the seeded full-E X cover into an exact known-new standalone
	 * TERMINAL_X_CACHED cover preserving all real master/grant authority. */
	memset(round, 0, sizeof(*round));
	round->phase = TEST_RX_BOOTSTRAP_PHASE_TERMINAL_X_CACHED;
	round->current_master_node = old.current_master_node;
	round->resource_formation = old.resource_formation;
	round->master_session_incarnation = old.master_session_incarnation;
	round->r4_record_generation = old.r4_record_generation;
	round->requester_sender_connection_generation = old.requester_sender_connection_generation;
	round->master_ingress_connection_generation = old.master_ingress_connection_generation;
	round->highest_attempt_floor = old.highest_attempt_floor;
	round->request = old.request;
	round->accepted_base = old.accepted_base;
	round->terminal_authority_generation = old.terminal_authority_generation;
	round->cached_ownership_generation = old.cached_ownership_generation;
	round->terminal_ref = old.terminal_ref;
	xt_standalone_seed_round = *round;
	return true;
}

static void
xt_standalone_source_finished(void)
{
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;
	ClusterPcmOwnSnapshot observed;
	ResourceXAssertion assertion;
	ResourceXCallerWitness caller = { 0 };
	ResourceXDecodedFrame dispatch;
	ResourceXAcquisitionRef terminal;
	ResourceXBootstrapRoundAction action;
	int sleeps;

	xt_source_finished();
	UT_ASSERT_EQ(round->phase, TEST_RX_BOOTSTRAP_PHASE_TERMINAL_X_CACHED);
	UT_ASSERT_EQ(round->has_acquire_intent, 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &observed), CLUSTER_PCM_OWN_OK);
	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	memset(&dispatch, 0, sizeof(dispatch));
	memset(&terminal, 0, sizeof(terminal));
	action = cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
		&assertion, xt_standalone_seed_round.current_master_node,
		xt_standalone_seed_round.resource_formation,
		xt_standalone_seed_round.master_session_incarnation,
		xt_standalone_seed_round.r4_record_generation,
		xt_standalone_seed_round.requester_sender_connection_generation,
		xt_standalone_seed_round.master_ingress_connection_generation, fake_pcm_clock_us + 5000000,
		5000000, fake_pcm_clock_us, 1000, 0, 0, true, true, false, 0, &caller, &observed, &dispatch,
		&terminal);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
	UT_ASSERT_EQ(round->phase, TEST_RX_BOOTSTRAP_PHASE_TERMINAL_X_CACHED);
	sleeps = fake_cv_sleep_count;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_predecessor_wait_exact(
					 &request_buf.tag, xt_standalone_seed_round.current_master_node,
					 xt_standalone_seed_round.master_session_incarnation,
					 xt_standalone_seed_round.resource_formation, 0, fake_pcm_clock_us + 5000000,
					 2000),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	/* Watch entry->wait_cv across the real Master-generated SOURCE_SETTLEMENT_V2. */
	fake_cv_watch = &request_entry()->wait_cv;
	fake_cv_watch_broadcasts = 0;
}

static bool
xt_standalone_holder_role(int master, int requester, int mode)
{
	ClusterPcmResourceXBootstrapRound *round;
	ClusterPcmOwnSnapshot observed;
	ResourceXAssertion assertion;
	ResourceXCallerWitness caller = { 0 };
	ResourceXDecodedFrame dispatch;
	ResourceXAcquisitionRef terminal;
	int sleeps;
	bool ok = nt_holder(master, requester, mode);

	fake_cv_watch = NULL;
	NM_REQUIRE(ok);
	round = &request_entry()->resource_x_bootstrap_round;
	UT_ASSERT_EQ(round->phase, TEST_RX_BOOTSTRAP_PHASE_EMPTY);
	UT_ASSERT_EQ(round->cancelled_attempt_floor, xt_standalone_seed_round.highest_attempt_floor);
	UT_ASSERT(fake_cv_watch_broadcasts > 0);
	sleeps = fake_cv_sleep_count;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_predecessor_wait_exact(
					 &request_buf.tag, xt_standalone_seed_round.current_master_node,
					 xt_standalone_seed_round.master_session_incarnation,
					 xt_standalone_seed_round.resource_formation, 0, fake_pcm_clock_us + 5000000,
					 2000),
				 RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &observed), CLUSTER_PCM_OWN_OK);
	UT_ASSERT(resource_x_assertion_init(&request_buf.tag, cluster_node_id, &assertion));
	memset(&dispatch, 0, sizeof(dispatch));
	memset(&terminal, 0, sizeof(terminal));
	MyBackendType = B_BACKEND;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
					 &assertion, xt_standalone_seed_round.current_master_node,
					 xt_standalone_seed_round.resource_formation,
					 xt_standalone_seed_round.master_session_incarnation,
					 xt_standalone_seed_round.r4_record_generation,
					 xt_standalone_seed_round.requester_sender_connection_generation,
					 xt_standalone_seed_round.master_ingress_connection_generation,
					 fake_pcm_clock_us + 5000000, 5000000, fake_pcm_clock_us, 1000, 0, 0, true,
					 true, false, 0, &caller, &observed, &dispatch, &terminal),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT_EQ(dispatch.common.assertion_sequence,
				 xt_standalone_seed_round.highest_attempt_floor + 1);
	return true;
}

UT_TEST(test_remote_X_revokes_standalone_terminal_x_wakes_local_waiter)
{
	nt_source_mode = PCM_STATE_X;
	nt_target_mode = PCM_STATE_X;
	nt_seed_holder = xt_seed_standalone_terminal_x;
	nt_source_finished = xt_standalone_source_finished;
	nt_holder_role = xt_standalone_holder_role;
	nt_keep_seed_bytes = true;
	nt_requester = xt_requester;
	/* Mode 4 exercises real Master SOURCE_SETTLEMENT_V2 arriving before the
	 * image send callback completes (LOCAL_WAIT -> settlement_retry -> tick). */
	nt_run(4);
	nt_holder_role = nt_holder;
	nt_seed_holder = nm_parent_as;
	nt_source_finished = NULL;
}

int
main(void)
{
	UT_PLAN(19);
	UT_RUN(test_remote_X_revokes_standalone_terminal_x_wakes_local_waiter);
	UT_RUN(test_resident_x_releases_unissued_reservation_before_pair_recheck);
	UT_RUN(test_published_control_s_loan_cancel_with_closed_gate);
	UT_RUN(test_published_control_s_loan_cancel_with_replaced_formation);
	UT_RUN(test_unissued_S_preserves_checkpoint_marker);
	UT_RUN(test_unissued_S_preserves_foreign_output_owner);
	UT_RUN(test_unissued_S_preserves_completed_output);
	UT_RUN(test_unissued_S_preserves_foreign_output_failure);
	UT_RUN(test_unissued_S_rejects_mismatched_owner_and_output);
	UT_RUN(test_remote_X_dirty_to_ordinary_S);
	UT_RUN(test_remote_X_dirty_to_ordinary_X);
	UT_RUN(test_remote_X_DONE_before_holder_ACK);
	UT_RUN(test_remote_X_original_master_ACK_after_DONE_callback);
	UT_RUN(test_remote_X_cleanup_waits_image_callback);
	UT_RUN(test_remote_X_content_busy_keeps_original_service);
	UT_RUN(test_crossed_S_X_serves_winner_non_source_witness);
	UT_RUN(test_crossed_S_X_serves_winner_selected_source_image);
	UT_RUN(test_cancel_crossed_S_X_waits_for_borrowed_holder);
	UT_RUN(test_cancel_crossed_S_X_quiets_only_returned_gp);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

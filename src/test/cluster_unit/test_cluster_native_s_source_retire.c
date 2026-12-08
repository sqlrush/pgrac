/* Verify full-E settled resident-S lifecycle across complete-A S->X handoff,
 * self-master KO local terminal discard under remote X, eviction retirement,
 * normal-stop protocol debt, and successor fail-closed guards.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "test_cluster_native_remote_x_fixture.inc"
#include "test_cluster_native_local_master_read_fixture.inc"
#define cluster_gcs_block_resource_x_local_s_barrier_active(tag)                                   \
	(cluster_pcm_lock_resource_x_s_barrier_active(&(tag))                                          \
	 || cluster_pcm_lock_resource_x_requester_s_barrier_active_exact(&(tag)))
#define NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#include "test_cluster_native_resident_lock_fixture.inc"
#undef NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#undef cluster_gcs_block_resource_x_local_s_barrier_active

#include "test_cluster_native_mapping_check.inc"

#define S_RETIRE_ROUND_EMPTY UINT8_C(0)
#define S_RETIRE_ROUND_REQUEST_DISPATCHED UINT8_C(1)
#define S_RETIRE_INVALID_MASTER_HOLDER_NODE ((uint32)UINT32_MAX)

typedef struct SRetireContext {
	PublishFixture master;
	ResourceXDecodedFrame release;
	ClusterPcmResourceXBootstrapRound pre_settlement_round;
	uint64 pre_highest_floor;
	uint64 pre_failed_floor;
	uint64 pre_cancelled_floor;
	uint64 pre_s_attempt;
} SRetireContext;

/*
 * Drive self-master node 0 through real native Acquire-S followed by serving a
 * remote requester (node 1) for complete-A target_mode (PCM_STATE_X or
 * PCM_STATE_S) over an AF_UNIX socketpair.
 */
static bool
s_retire_self_master_serve(int fd, PcmState target_mode, bool replay_duplicate, SRetireContext *ctx)
{
	HolderFixture f;
	ResourceXDecodedFrame request, image, ack, done, release, retired;
	ResourceXIntentSlot image_send, master_release, holder_retired;
	ResourceXMasterSnapshot snapshot;
	ClusterICEnvelope env;
	ResourceXSourceDrainWork next;
	struct StopPcmEntryLayout *entry;
	ClusterPcmResourceXBootstrapRound *round;
	uint64 base_gen;

	memset(&f, 0, sizeof(f));
	memset(&env, 0, sizeof(env));
	memset(ctx, 0, sizeof(*ctx));

	MyBackendType = B_BACKEND;
	NM_REQUIRE(lm_read(0));
	if (target_mode == PCM_STATE_S) {
		disk_shared.data[BLCKSZ - 16] ^= 0x7a;
		((PageHeader)disk_shared.data)->pd_checksum
			= pg_checksum_page(disk_shared.data, request_buf.tag.blockNum);
	}
	entry = request_entry();
	round = &entry->resource_x_bootstrap_round;
	UT_ASSERT_EQ(cluster_node_id, 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(round->resident_s_authorized, 1);
	UT_ASSERT_EQ(round->has_acquire_intent, 0);
	UT_ASSERT_EQ(round->phase, S_RETIRE_ROUND_REQUEST_DISPATCHED);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_S);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->s_holders_bitmap), 1u);

	ctx->pre_highest_floor = round->highest_attempt_floor;
	ctx->pre_failed_floor = round->failed_attempt_floor;
	ctx->pre_cancelled_floor = round->cancelled_attempt_floor;
	ctx->pre_s_attempt = round->request.assertion_sequence;

	MyBackendType = B_LMS;
	holder_pins = holder_fuses = 0;
	holder_content_busy = false;
	holder_after_prepare = NULL;
	holder_peer_current = true;
	holder_write_error = false;
	holder_io_enters = holder_io_ends = 0;
	holder_interrupt_repairs = holder_interrupt_releases = 0;
	holder_requester_connection = 61;
	ready_connection_generation = 61;
	BufferDescriptorGetContentLock(&request_buf)->tranche = LWTRANCHE_BUFFER_CONTENT;
	BufferBlocks = disk_shared.data;

	NM_REQUIRE(nm_receive(fd, RESOURCE_X_MSG_ASSERT_X, &request));
	UT_ASSERT_EQ(request.common.target_mode, target_mode);
	UT_ASSERT_EQ(request.common.logical_assertion.requester_node, 1);

	auth_peer_boot = 101;
	base_gen = cluster_pcm_own_gen_get(0);
	NM_REQUIRE(nc_holder_admit(&f, &request, PCM_STATE_S));
	UT_ASSERT_EQ(f.block.has_acquire_decision, true);
	UT_ASSERT_EQ(f.block.common.target_mode, target_mode);
	UT_ASSERT_EQ(f.block.body.acquire_decision.directory_mode, PCM_STATE_S);
	UT_ASSERT_EQ(f.block.body.acquire_decision.source_node, 0);

	NM_REQUIRE(holder_capture(&f) == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(holder_finish(&f) == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED)
		== RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_holder_image_exact(&f.block.common.logical_assertion, &image)
		== RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_holder_status_exact(&f.block.common.logical_assertion, &ack)
		== RESOURCE_X_APPLY_APPLIED);
	if (target_mode == PCM_STATE_X) {
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), base_gen + 1);
	} else {
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_SCUR);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), base_gen);
	}
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);

	NM_REQUIRE(nc_stage(&f.master.state->holder_image_intent, &image_send));
	NM_REQUIRE(nm_send(fd, RESOURCE_X_MSG_IMAGE_OR_GRANT, &image));
	NM_REQUIRE(nc_callback(&image_send));
	NM_REQUIRE(nm_master_callback(&f.master.state->holder_status_intent.slot, true));
	auth_peer_boot = 31;
	NM_REQUIRE(cluster_pcm_lock_resource_x_blocked_to_n_exact(&ack, 0, &snapshot)
			   == RESOURCE_X_APPLY_APPLIED);

	NM_REQUIRE(nm_receive(fd, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &done));
	auth_peer_boot = 101;
	NM_REQUIRE(nm_master_done(&done) == RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.master.state->deferred_settlement.present, 4);
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.master.work)
			   == RESOURCE_X_APPLY_LOCAL_WAIT);

	NM_REQUIRE(nc_decode(f.master.state->source_settlement.intent.payload,
						 RESOURCE_X_MSG_BLOCK_TO_N, RESOURCE_X_SOURCE_COMPLETE_V11_BYTES,
						 &release));
	NM_REQUIRE(nc_stage(&f.master.state->source_settlement.intent.slot, &master_release));

	ctx->master = f.master;
	ctx->release = release;
	ctx->pre_settlement_round = *round;

	env.msg_type = RESOURCE_X_MSG_BLOCK_TO_N;
	env.source_node_id = 0;
	env.dest_node_id = 0;
	env.epoch = 17;
	env.payload_length = release.payload_bytes;
	auth_peer_boot = 31;
	NM_REQUIRE(gcs_block_resource_x_source_settlement_ingress(&env, &release, 61)
			   == RESOURCE_X_APPLY_APPLIED);

	NM_REQUIRE(nc_decode(f.master.state->holder_status_intent.payload, RESOURCE_X_MSG_BLOCKED_TO_N,
						 RESOURCE_X_SOURCE_COMPLETE_V11_BYTES, &retired));
	NM_REQUIRE(nc_stage(&f.master.state->holder_status_intent.slot, &holder_retired));
	NM_REQUIRE(nc_callback(&holder_retired));
	if (replay_duplicate) {
		uint64 retired_auth_before = f.master.state->settlement_retry.retired_authority;
		ResourceXIntentSlot dup_ack_send;

		UT_ASSERT_EQ(gcs_block_resource_x_source_settlement_ingress(&env, &release, 61),
					 RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(memcmp(round, &ctx->pre_settlement_round, sizeof(*round)) == 0);
		UT_ASSERT_EQ(f.master.state->settlement_retry.retired_authority, retired_auth_before);
		UT_ASSERT(nc_stage(&f.master.state->holder_status_intent.slot, &dup_ack_send));
		UT_ASSERT(nc_callback(&dup_ack_send));
	}
	NM_REQUIRE(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&retired, 0, &snapshot)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.master.work)
			   == RESOURCE_X_APPLY_LOCAL_WAIT);
	NM_REQUIRE(nc_callback(&master_release));
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.master.work)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(nc_master_consumed(fd, &f.master));

	UT_ASSERT_EQ(f.master.state->deferred_settlement.present, 0);
	UT_ASSERT_EQ(f.master.state->requests[1].phase, RESOURCE_X_MASTER_NONE);
	UT_ASSERT_EQ(f.master.state->source_settlement.state, RESOURCE_X_SOURCE_SETTLEMENT_ACKED);
	UT_ASSERT_EQ(f.master.state->holder_image.valid, 0);
	UT_ASSERT_EQ(f.master.state->holder_status.valid, 0);
	UT_ASSERT_EQ(f.master.state->settlement_retry.pending, 0);
	UT_ASSERT_EQ(f.master.state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	if (target_mode == PCM_STATE_X) {
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_X);
		UT_ASSERT_EQ(entry->x_holder_node, 1);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->s_holders_bitmap), 0u);
	} else {
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_S);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->s_holders_bitmap), (1u << 0) | (1u << 1));
	}
	NM_REQUIRE(!holder_probe(&next));
	holder_no_debt();
	return !ut_current_failed;
}

static bool
s_retire_run_two_node(PcmState target_mode, bool replay_duplicate,
					  void (*post_check)(SRetireContext *ctx))
{
	int pair[2];
	pid_t child;
	SRetireContext ctx;
	bool ok = false;

	ready_connection_generation = 61;
	auth_observation_hook = NULL;
	nt_source_mode = PCM_STATE_S;
	nt_target_mode = target_mode;
	nt_holder_node = 0;
	nt_requester_node = 1;
	nt_keep_seed_bytes = true;

	if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair) != 0) {
		UT_ASSERT(false);
		return false;
	}
#ifdef SO_NOSIGPIPE
	{
		int one = 1;

		setsockopt(pair[0], SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
		setsockopt(pair[1], SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
	}
#endif
	fflush(NULL);
	child = fork();
	UT_ASSERT(child >= 0);
	if (child == 0) {
		bool rok;

		close(pair[0]);
		if (target_mode == PCM_STATE_X)
			rok = xt_requester(pair[1], pair[1], 0, 0, 31);
		else
			rok = nc_parent_role(pair[1], pair[1], 0, 0, 31, 1);
		close(pair[1]);
		fflush(NULL);
		_exit(rok && !ut_current_failed ? 0 : 1);
	}
	close(pair[1]);
	if (child >= 0) {
		ok = s_retire_self_master_serve(pair[0], target_mode, replay_duplicate, &ctx);
		UT_ASSERT(ok);
		if (ok && post_check != NULL)
			post_check(&ctx);
	}
	close(pair[0]);
	if (child >= 0)
		nm_wait_child(child);
	return ok && !ut_current_failed;
}

static bool
s_retire_self_master_acquire_x(void)
{
	ClusterPcmXWriterLedgerEntry *entry = NULL;
	uint64 previous_generation;

	MemSet(cluster_bufmgr_pcm_x_writer_ledger, 0, sizeof(cluster_bufmgr_pcm_x_writer_ledger));
	rx_writer_start(1, 1);
	cluster_node_id = 0;
	ut_master_session = 31;
	ordinary_connection = ready_connection_generation = 1;
	auth_peer_boot = 31;
	lm_mode = 0;
	previous_generation = cluster_pcm_own_gen_get(0);
	ordinary_delivery_transport = lm_deliver;
	entry = rx_prepare(NULL);
	NM_REQUIRE(entry != NULL);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), previous_generation + 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_XCUR);
	LWLockAcquire(entry->content_lock, LW_EXCLUSIVE);
	NM_REQUIRE(cluster_bufmgr_pcm_x_writer_activate(entry, true));
	cluster_bufmgr_pcm_x_writer_mark_releasing(entry);
	LWLockRelease(entry->content_lock);
	cluster_bufmgr_pcm_x_writer_release(entry);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	NM_REQUIRE(lm_settle());
	complete_idle();
	return !ut_current_failed;
}

static bool
s_retire_holder_status_state(const ResourceXAssertion *assertion,
							 ClusterPcmResourceXMasterState **out)
{
	unsigned char *memory = (unsigned char *)fake_pcm_header.data;
	Size offset = offsetof(ClusterPcmResourceXMasterState, holder_status_intent.slot);
	Size n;
	unsigned matches = 0;

	for (n = offset; n + sizeof(ResourceXIntentSlot) <= fake_pcm_header_requested_size; n += 8) {
		ResourceXIntentSlot *slot = (ResourceXIntentSlot *)(memory + n);

		if (slot->state == RESOURCE_X_INTENT_SLOT_ARMED
			&& slot->body.owner_kind == RESOURCE_X_INTENT_OWNER_HOLDER_STATUS
			&& memcmp(&slot->body.assertion, assertion, sizeof(*assertion)) == 0
			&& n - offset + sizeof(**out) <= fake_pcm_header_requested_size) {
			*out = (ClusterPcmResourceXMasterState *)(memory + n - offset);
			matches++;
		}
	}
	NM_REQUIRE(matches == 1);
	return true;
}

/* 1. Control: self-master holds S without remote X upgrade -> KO discard returns EMPTY. */
UT_TEST(test_control_self_master_s_without_remote_x_ko_discard_empty)
{
	ClusterPcmResourceXBootstrapRound *round;
	struct StopPcmEntryLayout *entry;
	uint64 formation, highest_before, failed_before, attempt_before;
	uint32 cursor = 0;

	MyBackendType = B_BACKEND;
	UT_ASSERT(lm_read(0));
	entry = request_entry();
	round = &entry->resource_x_bootstrap_round;
	formation = round->resource_formation;
	highest_before = round->highest_attempt_floor;
	failed_before = round->failed_attempt_floor;
	attempt_before = round->request.assertion_sequence;
	UT_ASSERT_EQ(round->resident_s_authorized, 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_S);

	object_origin_discard = true;
	object_drop_locator = BufTagGetRelFileLocator(&request_buf.tag);
	UT_ASSERT_EQ(
		cluster_pcm_lock_ko_local_relation_discard_v4(object_drop_locator, formation, 128, &cursor),
		CLUSTER_PCM_PI_RELATION_EMPTY);
	UT_ASSERT_EQ(round->phase, S_RETIRE_ROUND_EMPTY);
	UT_ASSERT_EQ(round->resident_s_authorized, 0);
	UT_ASSERT_EQ(round->highest_attempt_floor, highest_before);
	UT_ASSERT_EQ(round->failed_attempt_floor, failed_before);
	UT_ASSERT_EQ(round->cancelled_attempt_floor, attempt_before);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_N);
}

/* 2. Full-E complete-A S-source S->N/PI intentionally retains settled resident-S
 * history across SOURCE_SETTLEMENT_V2 (and duplicate settlement stays idempotent)
 * until an exact lifecycle boundary (eviction, successor, KO discard, or reconfig). */
static void
check_selected_s_source_retains_resident_s(SRetireContext *ctx)
{
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;

	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(round->resident_s_authorized, 1);
	UT_ASSERT_EQ(round->has_acquire_intent, 0);
	UT_ASSERT_EQ(round->phase, S_RETIRE_ROUND_REQUEST_DISPATCHED);
	UT_ASSERT_EQ(round->delivery_target.buffer_id_plus_one,
				 ctx->pre_settlement_round.delivery_target.buffer_id_plus_one);
	UT_ASSERT_EQ(round->delivery_target.generation,
				 ctx->pre_settlement_round.delivery_target.generation);
	UT_ASSERT(memcmp(round, &ctx->pre_settlement_round, sizeof(*round)) == 0);
}

UT_TEST(test_complete_a_s_source_retains_resident_s_and_duplicate_idempotent)
{
	s_retire_run_two_node(PCM_STATE_X, true, check_selected_s_source_retains_resident_s);
}

/* 3. Complete-A non-source S-holder (source_node != cluster_node_id) intentionally
 * retains resident_s_authorized across SOURCE_SETTLEMENT_V2 (duplicate idempotent)
 * and retires cleanly through KO local relation discard. */
static bool
nonsource_master_process(int fd_holder)
{
	HolderFixture f;
	ResourceXDecodedFrame request, image, ack, done, release, retired;
	ResourceXDecodedFrame x_req, block_to_h2, h2_ack, h2_settlement, h2_done;
	ResourceXIntentSlot image_send, master_release, holder_retired, h2_block_send;
	ResourceXMasterSnapshot snapshot;
	ClusterICEnvelope env;
	uint8 x_bytes[RESOURCE_X_ACQUIRE_V3_BYTES];
	uint16 x_len = 0;
	ResourceXWireReject reject;
	struct StopPcmEntryLayout *entry;
	PublishFixture x_master;

	memset(&f, 0, sizeof(f));
	memset(&env, 0, sizeof(env));
	memset(&x_master, 0, sizeof(x_master));

	MyBackendType = B_BACKEND;
	NM_REQUIRE(lm_read(0));
	disk_shared.data[BLCKSZ - 16] ^= 0x7a;
	((PageHeader)disk_shared.data)->pd_checksum
		= pg_checksum_page(disk_shared.data, request_buf.tag.blockNum);

	MyBackendType = B_LMS;
	holder_pins = holder_fuses = 0;
	holder_content_busy = false;
	holder_after_prepare = NULL;
	holder_peer_current = true;
	holder_write_error = false;
	holder_io_enters = holder_io_ends = 0;
	holder_interrupt_repairs = holder_interrupt_releases = 0;
	holder_requester_connection = 61;
	ready_connection_generation = 61;
	BufferDescriptorGetContentLock(&request_buf)->tranche = LWTRANCHE_BUFFER_CONTENT;
	BufferBlocks = disk_shared.data;

	NM_REQUIRE(nm_receive(fd_holder, RESOURCE_X_MSG_ASSERT_X, &request));
	UT_ASSERT_EQ(request.common.target_mode, PCM_STATE_S);
	UT_ASSERT_EQ(request.common.logical_assertion.requester_node, 2);

	auth_peer_boot = 101;
	NM_REQUIRE(nc_holder_admit(&f, &request, PCM_STATE_S));
	NM_REQUIRE(holder_capture(&f) == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(holder_finish(&f) == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED)
		== RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_holder_image_exact(&f.block.common.logical_assertion, &image)
		== RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_holder_status_exact(&f.block.common.logical_assertion, &ack)
		== RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(nc_stage(&f.master.state->holder_image_intent, &image_send));
	NM_REQUIRE(nm_send(fd_holder, RESOURCE_X_MSG_IMAGE_OR_GRANT, &image));
	NM_REQUIRE(nc_callback(&image_send));
	NM_REQUIRE(nm_master_callback(&f.master.state->holder_status_intent.slot, true));
	auth_peer_boot = 31;
	NM_REQUIRE(cluster_pcm_lock_resource_x_blocked_to_n_exact(&ack, 0, &snapshot)
			   == RESOURCE_X_APPLY_APPLIED);

	NM_REQUIRE(nm_receive(fd_holder, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &done));
	auth_peer_boot = 101;
	NM_REQUIRE(nm_master_done(&done) == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.master.work)
			   == RESOURCE_X_APPLY_LOCAL_WAIT);
	NM_REQUIRE(nc_decode(f.master.state->source_settlement.intent.payload,
						 RESOURCE_X_MSG_BLOCK_TO_N, RESOURCE_X_SOURCE_COMPLETE_V11_BYTES,
						 &release));
	NM_REQUIRE(nc_stage(&f.master.state->source_settlement.intent.slot, &master_release));
	env.msg_type = RESOURCE_X_MSG_BLOCK_TO_N;
	env.source_node_id = 0;
	env.dest_node_id = 0;
	env.epoch = 17;
	env.payload_length = release.payload_bytes;
	auth_peer_boot = 31;
	NM_REQUIRE(gcs_block_resource_x_source_settlement_ingress(&env, &release, 61)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(nc_decode(f.master.state->holder_status_intent.payload, RESOURCE_X_MSG_BLOCKED_TO_N,
						 RESOURCE_X_SOURCE_COMPLETE_V11_BYTES, &retired));
	NM_REQUIRE(nc_stage(&f.master.state->holder_status_intent.slot, &holder_retired));
	NM_REQUIRE(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&retired, 0, &snapshot)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.master.work)
			   == RESOURCE_X_APPLY_LOCAL_WAIT);
	NM_REQUIRE(nc_callback(&master_release));
	NM_REQUIRE(nc_callback(&holder_retired));
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.master.work)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(nc_master_consumed(fd_holder, &f.master));

	entry = request_entry();
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_S);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->s_holders_bitmap), (1u << 0) | (1u << 2));

	x_req = request;
	x_req.common.logical_assertion.requester_node = 1;
	x_req.common.action_node = 1;
	x_req.common.target_mode = PCM_STATE_X;
	x_req.common.observed_mode = PCM_STATE_N;
	x_req.common.assertion_sequence = 1;
	x_req.body.acquire_intent.requester_incarnation = 101;
	x_req.body.acquire_intent.base_generation = 1;
	x_req.body.acquire_intent.reservation_token = 1;
	x_req.body.acquire_intent.buffer_id = 0;
	x_req.body.acquire_intent.path = RESOURCE_X_ACQUIRE_FIRST_FILL;
	NM_REQUIRE(cluster_resource_x_wire_encode(RESOURCE_X_MSG_ASSERT_X, &x_req, x_bytes,
											  sizeof(x_bytes), &x_len, &reject));
	NM_REQUIRE(
		cluster_resource_x_wire_decode(RESOURCE_X_MSG_ASSERT_X, x_bytes, x_len, &x_req, &reject));

	auth_peer_boot = 101;
	NM_REQUIRE(nm_master_admit(&x_master, &x_req));
	block_to_h2 = publish_decode(x_master.state->block_intents[2].payload, true);
	UT_ASSERT_EQ(block_to_h2.kind, RESOURCE_X_WIRE_BLOCK_TO_N);
	UT_ASSERT(block_to_h2.has_acquire_decision);
	UT_ASSERT_EQ(block_to_h2.common.target_mode, PCM_STATE_X);
	UT_ASSERT_EQ(block_to_h2.body.acquire_decision.source_node, 0);
	UT_ASSERT((block_to_h2.body.acquire_decision.required_holders_bitmap & (1u << 2)) != 0);

	NM_REQUIRE(nc_stage(&x_master.state->block_intents[2].slot, &h2_block_send));
	NM_REQUIRE(nm_send(fd_holder, RESOURCE_X_MSG_BLOCK_TO_N, &block_to_h2));
	NM_REQUIRE(nc_callback(&h2_block_send));
	NM_REQUIRE(nm_receive(fd_holder, RESOURCE_X_MSG_BLOCKED_TO_N, &h2_ack));
	UT_ASSERT(!h2_ack.body.acquire_witness.has_source_proof);

	memset(&f, 0, sizeof(f));
	f.block = block_to_h2;
	f.master = x_master;
	cluster_node_id = 2;
	NM_REQUIRE(holder_control_settlement(&f, &h2_settlement, RESOURCE_X_OUTCOME_OK));
	cluster_node_id = 0;
	NM_REQUIRE(nm_send(fd_holder, RESOURCE_X_MSG_BLOCK_TO_N, &h2_settlement));
	NM_REQUIRE(nm_receive(fd_holder, RESOURCE_X_MSG_BLOCKED_TO_N, &h2_done));
	UT_ASSERT_EQ(h2_done.kind, RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	return !ut_current_failed;
}

static bool
nonsource_holder_process(int fd_master)
{
	HolderFixture f;
	ResourceXDecodedFrame ack, settlement, retired;
	ResourceXIntentSlot status_send, image_send, ack_send;
	ClusterICEnvelope env;
	ClusterPcmResourceXBootstrapRound *round;
	ClusterPcmResourceXMasterState *state = NULL;
	uint64 base_gen, pre_highest, pre_failed, pre_attempt, formation;
	uint32 cursor = 0;
	ResourceXSourceDrainWork next;

	memset(&f, 0, sizeof(f));
	memset(&env, 0, sizeof(env));

	NM_REQUIRE(nc_parent_role(fd_master, fd_master, 0, 0, 31, 2));
	round = &request_entry()->resource_x_bootstrap_round;
	UT_ASSERT_EQ(cluster_node_id, 2);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(round->resident_s_authorized, 1);
	UT_ASSERT_EQ(round->has_acquire_intent, 0);
	UT_ASSERT_EQ(round->phase, S_RETIRE_ROUND_REQUEST_DISPATCHED);
	formation = round->resource_formation;
	pre_highest = round->highest_attempt_floor;
	pre_failed = round->failed_attempt_floor;
	pre_attempt = round->request.assertion_sequence;

	MyBackendType = B_LMS;
	holder_pins = holder_fuses = 0;
	holder_content_busy = false;
	holder_after_prepare = NULL;
	holder_peer_current = true;
	holder_write_error = false;
	holder_io_enters = holder_io_ends = 0;
	holder_interrupt_repairs = holder_interrupt_releases = 0;
	holder_requester_node = 1;
	holder_requester_connection = 61;
	ready_connection_generation = 61;
	BufferDescriptorGetContentLock(&request_buf)->tranche = LWTRANCHE_BUFFER_CONTENT;
	BufferBlocks = disk_shared.data;

	NM_REQUIRE(nm_receive(fd_master, RESOURCE_X_MSG_BLOCK_TO_N, &f.block));
	UT_ASSERT_EQ(f.block.common.target_mode, PCM_STATE_X);
	UT_ASSERT_EQ(f.block.body.acquire_decision.source_node, 0);
	UT_ASSERT(f.block.body.acquire_decision.source_node != cluster_node_id);

	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&f.gate));
	base_gen = cluster_pcm_own_gen_get(0);
	auth_peer_boot = 31;
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 0, 77, 61)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(holder_probe(&f.work));
	NM_REQUIRE(holder_capture(&f) == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(holder_finish(&f) == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED)
		== RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), base_gen + 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);

	NM_REQUIRE(s_retire_holder_status_state(&f.block.common.logical_assertion, &state));
	f.master.state = state;
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_holder_status_exact(&f.block.common.logical_assertion, &ack)
		== RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!ack.body.acquire_witness.has_source_proof);
	NM_REQUIRE(nc_stage(&state->holder_status_intent.slot, &status_send));
	NM_REQUIRE(nc_stage(&state->holder_image_intent, &image_send));
	NM_REQUIRE(nc_callback(&status_send));
	NM_REQUIRE(nc_callback(&image_send));
	NM_REQUIRE(nm_send(fd_master, RESOURCE_X_MSG_BLOCKED_TO_N, &ack));

	NM_REQUIRE(nm_receive(fd_master, RESOURCE_X_MSG_BLOCK_TO_N, &settlement));
	env.msg_type = RESOURCE_X_MSG_BLOCK_TO_N;
	env.source_node_id = 0;
	env.dest_node_id = 2;
	env.epoch = 17;
	env.payload_length = settlement.payload_bytes;
	auth_peer_boot = 31;
	NM_REQUIRE(gcs_block_resource_x_source_settlement_ingress(&env, &settlement, 61)
			   == RESOURCE_X_APPLY_APPLIED);

	/* Full-E non-source S holder intentionally retains settled resident-S history
	 * across SOURCE_SETTLEMENT_V2; duplicate replay stays idempotent. */
	UT_ASSERT_EQ(round->resident_s_authorized, 1);
	UT_ASSERT_EQ(round->phase, S_RETIRE_ROUND_REQUEST_DISPATCHED);
	NM_REQUIRE(nc_decode(state->holder_status_intent.payload, RESOURCE_X_MSG_BLOCKED_TO_N,
						 RESOURCE_X_SOURCE_COMPLETE_V11_BYTES, &retired));
	NM_REQUIRE(nc_stage(&state->holder_status_intent.slot, &ack_send));
	NM_REQUIRE(nc_callback(&ack_send));
	NM_REQUIRE(gcs_block_resource_x_source_settlement_ingress(&env, &settlement, 61)
			   == RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(round->resident_s_authorized, 1);
	NM_REQUIRE(nc_stage(&state->holder_status_intent.slot, &ack_send));
	NM_REQUIRE(nc_callback(&ack_send));
	NM_REQUIRE(nm_send(fd_master, RESOURCE_X_MSG_BLOCKED_TO_N, &retired));
	NM_REQUIRE(!holder_probe(&next));
	holder_no_debt();

	/* Committed KO local discard cleanly retires the retained resident-S history. */
	object_origin_discard = true;
	object_drop_locator = BufTagGetRelFileLocator(&request_buf.tag);
	UT_ASSERT_EQ(
		cluster_pcm_lock_ko_local_relation_discard_v4(object_drop_locator, formation, 128, &cursor),
		CLUSTER_PCM_PI_RELATION_EMPTY);
	UT_ASSERT_EQ(round->phase, S_RETIRE_ROUND_EMPTY);
	UT_ASSERT_EQ(round->resident_s_authorized, 0);
	UT_ASSERT_EQ(round->highest_attempt_floor, pre_highest);
	UT_ASSERT_EQ(round->failed_attempt_floor, pre_failed);
	UT_ASSERT_EQ(round->cancelled_attempt_floor, pre_attempt);
	return !ut_current_failed;
}

UT_TEST(test_complete_a_nonsource_s_holder_retains_and_ko_discards_cleanly)
{
	int pair[2];
	pid_t child;
	bool ok = false;

	ready_connection_generation = 61;
	auth_observation_hook = NULL;
	nt_source_mode = PCM_STATE_S;
	nt_target_mode = PCM_STATE_S;
	nt_holder_node = 0;
	nt_requester_node = 2;
	nt_keep_seed_bytes = true;

	if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair) != 0) {
		UT_ASSERT(false);
		return;
	}
#ifdef SO_NOSIGPIPE
	{
		int one = 1;

		setsockopt(pair[0], SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
		setsockopt(pair[1], SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
	}
#endif
	fflush(NULL);
	child = fork();
	UT_ASSERT(child >= 0);
	if (child == 0) {
		bool hok;

		close(pair[0]);
		hok = nonsource_holder_process(pair[1]);
		close(pair[1]);
		fflush(NULL);
		_exit(hok && !ut_current_failed ? 0 : 1);
	}
	close(pair[1]);
	if (child >= 0) {
		ok = nonsource_master_process(pair[0]);
		UT_ASSERT(ok);
	}
	close(pair[0]);
	if (child >= 0)
		nm_wait_child(child);
}

/* 4. Self-master KO local terminal discard under remote X: retires retained
 * resident-S history, returns EMPTY, preserves attempt floors, and leaves
 * master_state, x_holder_node, master_holder and holder_grants[1] untouched. */
static void
check_ko_discard_under_remote_x_preserves_directory(SRetireContext *ctx)
{
	static const ClusterPcmResourceXReadIntent empty_intent;
	static const ClusterPcmResourceXRequesterJoin empty_join;
	struct StopPcmEntryLayout *entry = request_entry();
	ClusterPcmResourceXBootstrapRound *round = &entry->resource_x_bootstrap_round;
	ClusterGrdHolderId saved_master_holder = entry->master_holder;
	ResourceXHolderGrantProvenance saved_remote_grant = ctx->master.state->holder_grants[1];
	uint64 formation = round->resource_formation;
	uint32 cursor = 0;

	UT_ASSERT_EQ(round->resident_s_authorized, 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_X);
	UT_ASSERT_EQ(entry->x_holder_node, 1);
	UT_ASSERT(saved_remote_grant.grant_generation != 0);

	object_origin_discard = true;
	object_drop_locator = BufTagGetRelFileLocator(&request_buf.tag);
	UT_ASSERT_EQ(
		cluster_pcm_lock_ko_local_relation_discard_v4(object_drop_locator, formation, 128, &cursor),
		CLUSTER_PCM_PI_RELATION_EMPTY);
	UT_ASSERT_EQ(round->phase, S_RETIRE_ROUND_EMPTY);
	UT_ASSERT_EQ(round->resident_s_authorized, 0);
	UT_ASSERT_EQ(round->delivery_target.buffer_id_plus_one, 0);
	UT_ASSERT_EQ(round->highest_attempt_floor, ctx->pre_highest_floor);
	UT_ASSERT_EQ(round->failed_attempt_floor, ctx->pre_failed_floor);
	UT_ASSERT_EQ(round->cancelled_attempt_floor, ctx->pre_s_attempt);
	UT_ASSERT(
		memcmp(&ctx->master.state->requester_settlement_intent, &empty_intent, sizeof(empty_intent))
		== 0);
	UT_ASSERT(memcmp(&ctx->master.state->requester_join, &empty_join, sizeof(empty_join)) == 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_X);
	UT_ASSERT_EQ(entry->x_holder_node, 1);
	UT_ASSERT(memcmp(&entry->master_holder, &saved_master_holder, sizeof(saved_master_holder))
			  == 0);
	UT_ASSERT(memcmp(&ctx->master.state->holder_grants[1], &saved_remote_grant,
					 sizeof(saved_remote_grant))
			  == 0);
}

UT_TEST(test_ko_discard_retires_resident_s_under_remote_x_preserves_directory)
{
	s_retire_run_two_node(PCM_STATE_X, false, check_ko_discard_under_remote_x_preserves_directory);
}

/* 5. Full end-to-end chain: self-master Acquire-S -> remote complete-A X ->
 * discard local N/PI buffer -> KO peer discard returns EMPTY on tick 1 and stays
 * EMPTY on tick 2 while preserving remote X directory authority. */
static void
check_full_chain_ko_discard_empty(SRetireContext *ctx)
{
	struct StopPcmEntryLayout *entry = request_entry();
	ClusterPcmResourceXBootstrapRound *round = &entry->resource_x_bootstrap_round;
	ClusterGrdHolderId saved_master_holder = entry->master_holder;
	ResourceXHolderGrantProvenance saved_remote_grant = ctx->master.state->holder_grants[1];
	uint64 formation = ctx->pre_settlement_round.resource_formation;
	int tick;

	pg_atomic_write_u32(&request_buf.state, 0);
	object_origin_discard = true;
	object_drop_locator = BufTagGetRelFileLocator(&request_buf.tag);
	for (tick = 1; tick <= 2; tick++) {
		uint32 cursor = 0;

		UT_ASSERT_EQ(cluster_pcm_lock_ko_local_relation_discard_v4(object_drop_locator, formation,
																   128, &cursor),
					 CLUSTER_PCM_PI_RELATION_EMPTY);
	}
	UT_ASSERT_EQ(round->phase, S_RETIRE_ROUND_EMPTY);
	UT_ASSERT_EQ(round->resident_s_authorized, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_X);
	UT_ASSERT_EQ(entry->x_holder_node, 1);
	UT_ASSERT(memcmp(&entry->master_holder, &saved_master_holder, sizeof(saved_master_holder))
			  == 0);
	UT_ASSERT(memcmp(&ctx->master.state->holder_grants[1], &saved_remote_grant,
					 sizeof(saved_remote_grant))
			  == 0);
}

UT_TEST(test_self_master_s_to_remote_x_ko_discard_chain_green)
{
	s_retire_run_two_node(PCM_STATE_X, false, check_full_chain_ko_discard_empty);
}

/* 6. Complete-A S->S compatible read keeps local S and resident_s_authorized intact. */
static void
check_s_to_s_keeps_resident_s(SRetireContext *ctx)
{
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;

	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(round->resident_s_authorized, 1);
	UT_ASSERT_EQ(round->has_acquire_intent, 0);
	UT_ASSERT_EQ(round->phase, S_RETIRE_ROUND_REQUEST_DISPATCHED);
	UT_ASSERT_EQ(round->delivery_target.buffer_id_plus_one,
				 ctx->pre_settlement_round.delivery_target.buffer_id_plus_one);
	UT_ASSERT_EQ(round->delivery_target.generation,
				 ctx->pre_settlement_round.delivery_target.generation);
}

UT_TEST(test_boundary_complete_a_s_to_s_read_keeps_resident_s_authorized)
{
	s_retire_run_two_node(PCM_STATE_S, false, check_s_to_s_keeps_resident_s);
}

/* 7. Self-held X behavior is unchanged: abnormal residual resident_s_authorized==1
 * stays PENDING (predicate only admits remote-held X), and legitimate self-held X
 * still clears cleanly to PCM_STATE_N via untouched local-holder cleanup. */
UT_TEST(test_boundary_self_held_x_ko_discard_behavior_unchanged)
{
	/* Subcase A: self-held X with residual resident_s_authorized==1 stays PENDING. */
	{
		struct StopPcmEntryLayout *entry;
		ClusterPcmResourceXBootstrapRound *round;
		uint64 formation;
		uint32 cursor = 0;

		MyBackendType = B_BACKEND;
		UT_ASSERT(lm_read(0));
		entry = request_entry();
		round = &entry->resource_x_bootstrap_round;
		formation = round->resource_formation;
		pg_atomic_write_u32(&entry->s_holders_bitmap, 0u);
		pg_atomic_write_u32(&entry->master_state, PCM_STATE_X);
		entry->x_holder_node = 0;
		entry->master_holder.node_id = 0;
		UT_ASSERT_EQ(round->resident_s_authorized, 1);

		object_origin_discard = true;
		object_drop_locator = BufTagGetRelFileLocator(&request_buf.tag);
		UT_ASSERT_EQ(cluster_pcm_lock_ko_local_relation_discard_v4(object_drop_locator, formation,
																   128, &cursor),
					 CLUSTER_PCM_PI_RELATION_PENDING);
		UT_ASSERT_EQ(round->resident_s_authorized, 1);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_X);
		UT_ASSERT_EQ(entry->x_holder_node, 0);
	}

	/* Subcase B: legitimate self-held X still clears cleanly to N. */
	{
		struct StopPcmEntryLayout *entry;
		ClusterPcmResourceXBootstrapRound *round;
		uint64 formation;
		uint32 cursor = 0;

		UT_ASSERT(s_retire_self_master_acquire_x());
		entry = request_entry();
		round = &entry->resource_x_bootstrap_round;
		formation = round->resource_formation;
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_X);
		UT_ASSERT_EQ(entry->x_holder_node, 0);
		UT_ASSERT_EQ(round->resident_s_authorized, 0);

		object_origin_discard = true;
		object_drop_locator = BufTagGetRelFileLocator(&request_buf.tag);
		UT_ASSERT_EQ(cluster_pcm_lock_ko_local_relation_discard_v4(object_drop_locator, formation,
																   128, &cursor),
					 CLUSTER_PCM_PI_RELATION_EMPTY);
		UT_ASSERT_EQ(round->phase, S_RETIRE_ROUND_EMPTY);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_N);
		UT_ASSERT_EQ(entry->x_holder_node, -1);
		UT_ASSERT_EQ(entry->master_holder.node_id, S_RETIRE_INVALID_MASTER_HOLDER_NODE);
	}
}

/* 8. Eviction terminator (cluster_pcm_lock_retire_evicted_s) cleanly retires
 * retained resident-S history under self-master remote X while preserving remote
 * X directory state and rejecting stale eviction generation. */
static void
check_retire_evicted_s_under_remote_x(SRetireContext *ctx)
{
	struct StopPcmEntryLayout *entry = request_entry();
	ClusterPcmResourceXBootstrapRound *round = &entry->resource_x_bootstrap_round;
	ClusterGrdHolderId saved_master_holder = entry->master_holder;
	ResourceXHolderGrantProvenance saved_remote_grant = ctx->master.state->holder_grants[1];
	uint64 old_gen = round->delivery_target.generation;
	uint64 cur_gen = cluster_pcm_own_gen_get(0);
	uint64 token = cluster_pcm_own_reservation_token_get(0);

	UT_ASSERT_EQ(round->resident_s_authorized, 1);
	UT_ASSERT(cur_gen > old_gen);

	/* Stale generation equal to delivery_target.generation must NOT retire. */
	cluster_pcm_lock_retire_evicted_s(&request_buf.tag, 0, PCM_STATE_N, old_gen, token);
	UT_ASSERT_EQ(round->resident_s_authorized, 1);

	/* True eviction generation (> delivery_target.generation) retires round cleanly. */
	cluster_pcm_lock_retire_evicted_s(&request_buf.tag, 0, PCM_STATE_N, cur_gen + 1, token);
	UT_ASSERT_EQ(round->phase, S_RETIRE_ROUND_EMPTY);
	UT_ASSERT_EQ(round->resident_s_authorized, 0);
	UT_ASSERT_EQ(round->highest_attempt_floor, ctx->pre_highest_floor);
	UT_ASSERT_EQ(round->failed_attempt_floor, ctx->pre_failed_floor);
	UT_ASSERT_EQ(round->cancelled_attempt_floor, ctx->pre_s_attempt);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_X);
	UT_ASSERT_EQ(entry->x_holder_node, 1);
	UT_ASSERT(memcmp(&entry->master_holder, &saved_master_holder, sizeof(saved_master_holder))
			  == 0);
	UT_ASSERT(memcmp(&ctx->master.state->holder_grants[1], &saved_remote_grant,
					 sizeof(saved_remote_grant))
			  == 0);
}

UT_TEST(test_lifecycle_retire_evicted_s_under_remote_x_preserves_directory)
{
	s_retire_run_two_node(PCM_STATE_X, false, check_retire_evicted_s_under_remote_x);
}

/* 9. Normal-stop protocol debt snapshot reports zero debt on self-master with
 * retained settled resident-S history under remote X, and S-barrier stays inactive. */
static void
check_normal_stop_zero_debt_under_remote_x(SRetireContext *ctx)
{
	PcmGrdProtocolDebtStats stats;
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;

	(void)ctx;
	UT_ASSERT_EQ(round->resident_s_authorized, 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_entry()->master_state), PCM_STATE_X);
	UT_ASSERT_EQ(request_entry()->x_holder_node, 1);

	cluster_pcm_grd_protocol_debt_snapshot(&stats);
	UT_ASSERT_EQ(stats.active_resource_x_entry_count, 0);
	UT_ASSERT_EQ(stats.retained_entry_count, 0);
	UT_ASSERT_EQ(stats.invalid_entry_count, 0);
	UT_ASSERT_EQ(stats.local_owner_entry_count, 0);
	UT_ASSERT_EQ(stats.wait_refcount, 0);
	UT_ASSERT_EQ(stats.transport_refcount, 0);
	UT_ASSERT(!cluster_pcm_lock_resource_x_requester_s_barrier_active_exact(&request_buf.tag));
}

UT_TEST(test_lifecycle_normal_stop_zero_debt_under_remote_x)
{
	s_retire_run_two_node(PCM_STATE_X, false, check_normal_stop_zero_debt_under_remote_x);
}

/* 10. Full-E fail-closed successor guards stay intact on self-master under remote X:
 * keep_mapping on another slot fails closed, and same-slot stale generation/token/BM_VALID
 * cuts fail closed while a properly remapped slot dispatches cleanly. */
static void
check_keep_mapping_and_same_slot_guards_intact(SRetireContext *ctx)
{
	ClusterPcmResourceXBootstrapRound old = request_entry()->resource_x_bootstrap_round;
	BufferDescPadded *saved_descriptors = BufferDescriptors;
	int saved_nbuffers = NBuffers;
	ClusterPcmOwnEntry *saved_own = ClusterPcmOwnArray;

	(void)ctx;
	UT_ASSERT_EQ(old.resident_s_authorized, 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);

	/* Subcase A: keep_mapping=true on slot 0 -> FIRST_FILL on slot 1 MUST FAIL_CLOSED. */
	{
		BufferDescPadded slots[2];
		ClusterPcmOwnEntry own[2];
		BufferDesc *incoming;
		ClusterPcmOwnSnapshot base;
		ResourceXDecodedAcquireIntent episode;
		ResourceXDecodedFrame prepared;
		ResourceXAcquisitionRef terminal;
		ResourceXBootstrapRoundAction action;
		uint64 token = 0;
		uint32 header;

		memset(slots, 0, sizeof(slots));
		memset(own, 0, sizeof(own));
		BufferDescriptors = slots;
		NBuffers = 2;
		*GetBufferDescriptor(0) = request_buf;
		incoming = GetBufferDescriptor(1);
		incoming->buf_id = request_buf.buf_id = 1;
		incoming->tag = request_buf.tag;
		incoming->buffer_type = BUF_TYPE_CURRENT;
		incoming->pcm_state = PCM_STATE_N;
		pg_atomic_init_u32(&incoming->state, BM_TAG_VALID | BM_IO_IN_PROGRESS | BUF_REFCOUNT_ONE);
		ClusterPcmOwnArray = own;
		header = request_header_lock(incoming);
		cluster_pcm_own_snapshot_locked(incoming, &base);
		UT_ASSERT_EQ(
			cluster_pcm_own_reservation_begin_exact(1, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
			CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(incoming, header);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_intent_exact(
						 incoming, &base, token, RESOURCE_X_ACQUIRE_FIRST_FILL, &request_admission,
						 NULL, &episode),
					 CLUSTER_PCM_OWN_OK);
		action = cluster_pcm_lock_resource_x_acquire_round_step_exact(
			&old.request.logical_assertion, old.current_master_node, old.resource_formation,
			old.master_session_incarnation, old.r4_record_generation,
			old.requester_sender_connection_generation, old.master_ingress_connection_generation,
			9000000, 8900000, ++fake_pcm_clock_us, 10000, &base, &episode, &prepared, &terminal);
		UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT(memcmp(&request_entry()->resource_x_bootstrap_round, &old, sizeof(old)) == 0);
		request_buf.buf_id = 0;
		BufferDescriptors = saved_descriptors;
		NBuffers = saved_nbuffers;
		ClusterPcmOwnArray = saved_own;
	}

	/* Subcase B: same-slot refill fails closed on stale generation/token/BM_VALID (cuts 0..2)
	 * and succeeds cleanly on remapped newer slot (cut 3). */
	{
		ClusterPcmOwnSnapshot base;
		ResourceXDecodedAcquireIntent episode;
		ResourceXDecodedFrame prepared;
		ResourceXAcquisitionRef terminal;
		uint64 token = 0, generation = 0;
		uint32 header;
		int cut;

		header = request_header_lock(&request_buf);
		UT_ASSERT(cluster_pcm_own_gen_bump_checked(request_buf.buf_id, &generation));
		request_buf.buffer_type = BUF_TYPE_CURRENT;
		UnlockBufHdr(&request_buf, BM_TAG_VALID | BM_IO_IN_PROGRESS | BUF_REFCOUNT_ONE);
		header = request_header_lock(&request_buf);
		cluster_pcm_own_snapshot_locked(&request_buf, &base);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(request_buf.buf_id, generation,
															 PCM_OWN_FLAG_GRANT_PENDING, &token),
					 CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&request_buf, header);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_intent_exact(
						 &request_buf, &base, token, RESOURCE_X_ACQUIRE_FIRST_FILL,
						 &request_admission, NULL, &episode),
					 CLUSTER_PCM_OWN_OK);
		for (cut = 0; cut < 4; cut++) {
			ClusterPcmOwnSnapshot observed = base;
			ResourceXDecodedAcquireIntent intent = episode;
			ResourceXBootstrapRoundAction action;

			if (cut == 0)
				observed.generation = intent.base_generation = old.delivery_target.generation;
			else if (cut == 1) {
				observed.reservation_token = old.delivery_target.reservation_token - 1;
				intent.reservation_token = observed.reservation_token + 1;
			} else if (cut == 2)
				observed.semantic_buf_state |= BM_VALID;
			action = cluster_pcm_lock_resource_x_acquire_round_step_exact(
				&old.request.logical_assertion, old.current_master_node, old.resource_formation,
				old.master_session_incarnation, old.r4_record_generation,
				old.requester_sender_connection_generation,
				old.master_ingress_connection_generation, 9000000, 8900000, ++fake_pcm_clock_us,
				10000, &observed, &intent, &prepared, &terminal);
			if (cut < 3) {
				UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
				UT_ASSERT(memcmp(&request_entry()->resource_x_bootstrap_round, &old, sizeof(old))
						  == 0);
			} else {
				UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
				UT_ASSERT(prepared.common.assertion_sequence > old.highest_attempt_floor);
			}
		}
	}
}

UT_TEST(test_lifecycle_keep_mapping_and_same_slot_fail_closed_intact)
{
	s_retire_run_two_node(PCM_STATE_X, false, check_keep_mapping_and_same_slot_guards_intact);
}

int
main(void)
{
	UT_PLAN(10);
	UT_RUN(test_control_self_master_s_without_remote_x_ko_discard_empty);
	UT_RUN(test_complete_a_s_source_retains_resident_s_and_duplicate_idempotent);
	UT_RUN(test_complete_a_nonsource_s_holder_retains_and_ko_discards_cleanly);
	UT_RUN(test_ko_discard_retires_resident_s_under_remote_x_preserves_directory);
	UT_RUN(test_self_master_s_to_remote_x_ko_discard_chain_green);
	UT_RUN(test_boundary_complete_a_s_to_s_read_keeps_resident_s_authorized);
	UT_RUN(test_boundary_self_held_x_ko_discard_behavior_unchanged);
	UT_RUN(test_lifecycle_retire_evicted_s_under_remote_x_preserves_directory);
	UT_RUN(test_lifecycle_normal_stop_zero_debt_under_remote_x);
	UT_RUN(test_lifecycle_keep_mapping_and_same_slot_fail_closed_intact);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

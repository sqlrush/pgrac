/* R0/M0 share one real current/PCM entry; independent H1/H2/H3 acquire S
 * through ordinary reads before the original local writer upgrades to X.
 * Only peer identity, socket scheduling and OS/storage leaves are controlled.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "test_cluster_native_multi_holder_fixture.inc"
static FILE *lh_backing;

static void
lh_seed_start(ClusterBufmgrFirstFill *read, int profile)
{
	ordinary_start(read, profile);
	/* A distinct disk leaf for M's first real read, before any grant/IO.
	 * Peers retain their own different old disk bytes in other processes. */
	disk_bytes.data[BLCKSZ - 16] = 0x7a;
	((PageHeader)disk_bytes.data)->pd_checksum
		= pg_checksum_page(disk_bytes.data, request_buf.tag.blockNum);
	disk_store();
	if (lh_backing != NULL) {
		UT_ASSERT_EQ(pwrite(fileno(lh_backing), disk_bytes.data, BLCKSZ, 0), BLCKSZ);
		UT_ASSERT_EQ(fsync(fileno(lh_backing)), 0);
		fclose(disk_file);
		disk_file = fdopen(dup(fileno(lh_backing)), "r+b");
		UT_ASSERT(disk_file != NULL);
	}
}
#define ordinary_start lh_seed_start
#include "test_cluster_native_local_master_read_fixture.inc"
#undef ordinary_start
#include "test_cluster_native_clean_evict.inc"

static int lh_fds[3], lh_count, lh_mode;
static ResourceXDecodedFrame lh_acks[3];
static unsigned lh_frames;
static bool lh_crossing;
static bool lh_disk;
static ResourceXDecodedFrame lh_second;
static bool lh_resume_second(int fd);
static bool lh_queued_writer(int fd);

static void
lh_auth(int32 node, unsigned sample)
{
	(void)sample;
	UT_ASSERT(node >= 0 && node <= lh_count);
	auth_peer_boot = node == 0 ? 31 : 101;
}

static bool
lh_accept(const ResourceXDecodedFrame *frame, int node, ResourceXRequesterJoinSnapshot *joined)
{
	ClusterICEnvelope env = { 0 };
	env.msg_type = frame->kind == RESOURCE_X_WIRE_BLOCKED_TO_N ? RESOURCE_X_MSG_BLOCKED_TO_N
															   : RESOURCE_X_MSG_IMAGE_OR_GRANT;
	env.source_node_id = node;
	env.dest_node_id = 0;
	env.epoch = 17;
	env.payload_length = frame->payload_bytes;
	auth_peer_boot = 101;
	NM_REQUIRE(gcs_block_resource_x_requester_join_ingress(&env, frame, 61, joined)
			   == RESOURCE_X_APPLY_APPLIED);
	return true;
}
static bool
lh_incomplete(void)
{
	ResourceXDecodedFrame grant, image;
	ResourceXRequesterJoinSnapshot joined;
	ResourceXDeliveryClaim claim = { 0 };
	ClusterPcmOwnEntry before = request_own;
	char bytes[BLCKSZ];
	memcpy(bytes, disk_shared.data, BLCKSZ);
	NM_REQUIRE(cluster_pcm_lock_resource_x_requester_acquire_claim_exact(
				   &input_observation, &prepared_episode, &grant, &image, &joined, &claim)
			   == RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT(memcmp(&before, &request_own, sizeof(before)) == 0);
	UT_ASSERT(memcmp(bytes, disk_shared.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(complete_io_calls, 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	return !ut_current_failed;
}
static bool
lh_deliver_actual(void)
{
	ResourceXDecodedFrame request, decoded, block, witness;
	ResourceXRequesterJoinSnapshot joined;
	ResourceXMasterSnapshot snapshot;
	ResourceXIntentSlot ticket = request_ticket(&request), staged;
	uint32 required = lh_count == 1 ? 2 : lh_count == 2 ? 6 : 14;
	NM_REQUIRE(request.common.logical_assertion.requester_node == 0);
	NM_REQUIRE(request.common.observed_mode == PCM_STATE_S);
	NM_REQUIRE(request.common.target_mode == PCM_STATE_X);
	NM_REQUIRE(lm_wire(RESOURCE_X_MSG_ASSERT_X, &request, &decoded));
	cluster_lms_outbound_resource_x_send_complete(&ticket, true);
	auth_peer_boot = 31;
	NM_REQUIRE(lm_admit(&decoded));
	if (lh_crossing) {
		ClusterPcmResourceXBootstrapPriority *queued = &lm_master.state->bootstrap_priority[1];
		NM_REQUIRE(nm_receive(lh_fds[0], RESOURCE_X_MSG_ASSERT_X, &lh_second));
		NM_REQUIRE(acquire_deliver(&lh_second) == RESOURCE_X_APPLY_APPLIED);
		NM_REQUIRE(queued->has_acquire_intent
				   && queued->enqueue_order > lm_master.work.enqueue_order);
		NM_REQUIRE(lh_second.common.observed_mode == PCM_STATE_S
				   && lh_second.common.target_mode == PCM_STATE_X);
	}
	nm_grant = publish_decode(lm_master.state->grant_intent.payload, false);
	UT_ASSERT_EQ(nm_grant.body.acquire_decision.source_kind,
				 RESOURCE_X_ACQUIRE_SOURCE_LOCAL_CURRENT);
	UT_ASSERT_EQ(nm_grant.body.acquire_decision.source_node, 0);
	UT_ASSERT_EQ(nm_grant.body.acquire_decision.required_holders_bitmap, required);
	UT_ASSERT_EQ(nm_grant.body.acquire_decision.holders_bitmap, required | 1);
	prepared_episode = request.body.acquire_intent;
	input_observation = ordinary_active->observation;
	input_grant = nm_grant;
	NM_REQUIRE(nm_master_callback(&lm_master.state->grant_intent.slot, true));
	if (lh_mode != 1) {
		NM_REQUIRE(lm_wire(RESOURCE_X_MSG_IMAGE_OR_GRANT, &nm_grant, &decoded));
		NM_REQUIRE(lm_receive(RESOURCE_X_MSG_IMAGE_OR_GRANT, &decoded) == RESOURCE_X_APPLY_APPLIED);
		NM_REQUIRE(lh_incomplete());
	}
	for (int n = 0; n < lh_count; n++) {
		block = publish_decode(lm_master.state->block_intents[n + 1].payload, true);
		NM_REQUIRE(nc_stage(&lm_master.state->block_intents[n + 1].slot, &staged));
		NM_REQUIRE(nm_send(lh_fds[n], RESOURCE_X_MSG_BLOCK_TO_N, &block));
		lh_frames++;
		NM_REQUIRE(nc_callback(&staged));
	}
	for (int n = 0; n < lh_count; n++) {
		NM_REQUIRE(nm_receive(lh_fds[n], RESOURCE_X_MSG_BLOCKED_TO_N, &witness));
		lh_frames++;
		NM_REQUIRE(lh_accept(&witness, n + 1, &joined));
		if (n + 1 < lh_count) {
			UT_ASSERT(!(joined.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE));
			NM_REQUIRE(lh_incomplete());
		} else
			UT_ASSERT(joined.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE);
		NM_REQUIRE(nm_receive(lh_fds[n], RESOURCE_X_MSG_BLOCKED_TO_N, &lh_acks[n]));
		lh_frames++;
		if (lh_mode != 3 || n + 1 < lh_count) {
			auth_peer_boot = 101;
			NM_REQUIRE(cluster_pcm_lock_resource_x_blocked_to_n_exact(&lh_acks[n], n + 1, &snapshot)
					   == RESOURCE_X_APPLY_APPLIED);
		}
		UT_ASSERT_EQ(complete_commits, 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), prepared_episode.base_generation);
	}
	if (lh_mode == 1) {
		NM_REQUIRE(lm_wire(RESOURCE_X_MSG_IMAGE_OR_GRANT, &nm_grant, &decoded));
		/* Witnesses already carry the complete master A; a later standalone
		 * copy cannot require another completion or become a second grant. */
		NM_REQUIRE(lm_receive(RESOURCE_X_MSG_IMAGE_OR_GRANT, &decoded)
				   == RESOURCE_X_APPLY_DUPLICATE);
	}
	return !ut_current_failed;
}
static void
lh_deliver(void)
{
	if (!lh_deliver_actual())
		pg_re_throw();
}

static bool
lh_settle(void)
{
	ClusterPcmResourceXMasterState *state = NULL;
	ClusterPcmResourceXMasterRequest empty = { 0 };
	ResourceXDecodedFrame done, decoded, release, retired, consumed;
	ResourceXIntentSlot staged;
	ResourceXMasterSnapshot snapshot;
	ClusterICEnvelope env = { 0 };
	NM_REQUIRE(nm_requester_notice(&state));
	NM_REQUIRE(state == lm_master.state);
	NM_REQUIRE(nc_decode(state->requester_settlement_intent.payload,
						 RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, RESOURCE_X_SOURCE_COMPLETE_V11_BYTES,
						 &done));
	NM_REQUIRE(nm_master_callback(&state->requester_settlement_intent.slot, true));
	NM_REQUIRE(lm_wire(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &done, &decoded));
	env.msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE;
	env.source_node_id = env.dest_node_id = 0;
	env.epoch = 17;
	env.payload_length = decoded.payload_bytes;
	auth_peer_boot = 31;
	NM_REQUIRE(gcs_block_resource_x_acquire_done_ingress(&env, &decoded, 1)
			   == RESOURCE_X_APPLY_APPLIED);
	if (lh_mode == 3) {
		NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&lm_master.work)
				   == RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT_EQ(state->acquire_ack_connections[lh_count], 0);
		UT_ASSERT(state->requests[0].phase != RESOURCE_X_MASTER_NONE);
		UT_ASSERT_EQ(state->source_settlement.intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
		auth_peer_boot = 101;
		NM_REQUIRE(cluster_pcm_lock_resource_x_blocked_to_n_exact(&lh_acks[lh_count - 1], lh_count,
																  &snapshot)
				   == RESOURCE_X_APPLY_APPLIED);
	}
	for (int n = 0; n < lh_count; n++) {
		NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&lm_master.work)
				   == RESOURCE_X_APPLY_LOCAL_WAIT);
		NM_REQUIRE(nc_decode(state->source_settlement.intent.payload, RESOURCE_X_MSG_BLOCK_TO_N,
							 RESOURCE_X_SOURCE_COMPLETE_V11_BYTES, &release));
		UT_ASSERT_EQ(release.common.action_node, n + 1);
		NM_REQUIRE(nc_stage(&state->source_settlement.intent.slot, &staged));
		NM_REQUIRE(nm_send(lh_fds[n], RESOURCE_X_MSG_BLOCK_TO_N, &release));
		lh_frames++;
		NM_REQUIRE(nm_receive(lh_fds[n], RESOURCE_X_MSG_BLOCKED_TO_N, &retired));
		lh_frames++;
		auth_peer_boot = 101;
		NM_REQUIRE(
			cluster_pcm_lock_resource_x_source_settlement_ack_exact(&retired, n + 1, &snapshot)
			== RESOURCE_X_APPLY_APPLIED);
		NM_REQUIRE(nc_callback(&staged));
	}
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&lm_master.work)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(nc_decode(state->grant_intent.payload, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE,
						 RESOURCE_X_SOURCE_COMPLETE_V11_BYTES, &consumed));
	NM_REQUIRE(lm_wire(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &consumed, &decoded));
	NM_REQUIRE(lm_receive(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &decoded)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(nm_master_callback(&state->grant_intent.slot, true));
	UT_ASSERT(memcmp(&state->requests[0], &empty, sizeof(empty)) == 0);
	UT_ASSERT_EQ(state->deferred_settlement.present, 0);
	UT_ASSERT_EQ(state->acquire_settled_holders_bitmap, 0);
	UT_ASSERT_EQ(state->source_settlement.intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT_EQ(state->requester_settlement_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.send.pending, 0);
	UT_ASSERT_EQ(((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])->x_holder_node, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(
					 &((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])->s_holders_bitmap),
				 0);
	return !ut_current_failed;
}
static bool
lh_parent(void)
{
	ClusterPcmXWriterLedgerEntry *entry;
	char previous[BLCKSZ];
	uint64 generation;
	/* The local holder's grant and attempt floor must come from its own
	 * completed REQUEST, rather than the unrelated incumbent seed helper. */
	NM_REQUIRE(lm_read(0));
	ready_connection_generation = 61;
	auth_observation_hook = lh_auth;
	for (int n = 0; n < lh_count; n++) {
		NM_REQUIRE(nc_master_service(lh_fds[n], 0, true));
	}
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	generation = cluster_pcm_own_gen_get(0);
	memcpy(previous, disk_shared.data, BLCKSZ);
	/* Only reuse the exhausted transport leaf. Directory/native state from
	 * the real seed reads remains intact, including all remote grants. */
	memset(&request_shared, 0, sizeof(request_shared));
	pg_atomic_init_u64(&request_shared.resource_x_transport_mutation_sequence, 1);
	ordinary_sends = ordinary_pauses = ordinary_leaves = ordinary_peer_samples
		= ordinary_current_calls = 0;
	disk_reads = complete_commits = complete_io_calls = complete_broadcasts = 0;
	ordinary_active = NULL;
	ordinary_connection = ready_connection_generation = 1;
	cluster_node_id = 0;
	ut_master_session = 31;
	auth_peer_boot = 31;
	wc_object_enabled = false;
	wc_object_valid = true;
	wc_r4 = 77;
	wc_session_id = 31;
	wc_master = 0;
	wc_path = RESOURCE_X_WRITER_TARGET;
	wc_legacy = wc_failures = wc_waits = wc_object_checks = wc_unavailable = wc_pauses = 0;
	wc_cancel_pause = rx_barrier = rx_cancel_wait = false;
	MyBackendType = B_BACKEND;
	auth_observation_hook = lh_auth;
	ordinary_delivery_transport = lh_deliver;
	lh_frames = 0;
	entry = rx_prepare(NULL);
	NM_REQUIRE(entry != NULL);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 0);
	/* Resident S->X commits through the original handoff, not the input-IO
	 * commit helper. Its single native publication is generation+1 below. */
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(complete_io_calls, 0);
	UT_ASSERT_EQ(complete_broadcasts, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation + 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT(memcmp(previous, disk_shared.data, BLCKSZ) == 0);
	LWLockAcquire(entry->content_lock, LW_EXCLUSIVE);
	NM_REQUIRE(cluster_bufmgr_pcm_x_writer_activate(entry, true));
	cluster_bufmgr_pcm_x_writer_mark_releasing(entry);
	LWLockRelease(entry->content_lock);
	cluster_bufmgr_pcm_x_writer_release(entry);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	NM_REQUIRE(lh_settle());
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.writer_activation_token), 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&request_own.resource_x_activation_generation), 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation + 1);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(lh_frames, 5 * lh_count);
	UT_ASSERT(memcmp(previous, disk_shared.data, BLCKSZ) == 0);
	printf("# local master holders=%d mode=%d remote_frames=%u REQUEST=%u generation=%llu->%llu\n",
		   lh_count, lh_mode, lh_frames, ordinary_sends, (unsigned long long)generation,
		   (unsigned long long)cluster_pcm_own_gen_get(0));
	holder_no_debt();
	complete_idle();
	if (lh_crossing)
		return lh_resume_second(lh_fds[0]);
	return !ut_current_failed;
}
static void
lh_run(int count, int mode)
{
	int pairs[3][2];
	pid_t children[3] = { -1, -1, -1 };
	bool ok;
	lh_count = count;
	lh_mode = mode;
	ready_connection_generation = 61;
	auth_observation_hook = NULL;
	for (int n = 0; n < count; n++) {
		int rc = socketpair(AF_UNIX, SOCK_STREAM, 0, pairs[n]);
		UT_ASSERT_EQ(rc, 0);
		if (rc != 0) {
			for (int k = 0; k < n; k++) {
				close(pairs[k][0]);
				close(pairs[k][1]);
			}
			return;
		}
#ifdef SO_NOSIGPIPE
		int one = 1;
		for (int k = 0; k < 2; k++)
			setsockopt(pairs[n][k], SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
	}
	for (int n = 0; n < count; n++) {
		fflush(NULL);
		children[n] = fork();
		UT_ASSERT(children[n] >= 0);
		if (children[n] == 0) {
			for (int j = 0; j < count; j++)
				for (int k = 0; k < 2; k++)
					if (j != n || k != 1)
						close(pairs[j][k]);
			ok = lh_crossing ? lh_queued_writer(pairs[n][1])
							 : mh_holder(pairs[n][1], pairs[n][1], mode, n + 1);
			close(pairs[n][1]);
			fflush(NULL);
			_exit(ok && !ut_current_failed ? 0 : 1);
		}
		if (children[n] < 0) {
			for (int j = 0; j < count; j++)
				for (int k = 0; k < 2; k++)
					close(pairs[j][k]);
			for (int j = 0; j < n; j++)
				nm_wait_child(children[j]);
			return;
		}
	}
	for (int n = 0; n < count; n++) {
		close(pairs[n][1]);
		lh_fds[n] = pairs[n][0];
	}
	ok = lh_parent();
	UT_ASSERT(ok);
	for (int n = 0; n < count; n++)
		close(pairs[n][0]);
	for (int n = 0; n < count; n++)
		nm_wait_child(children[n]);
}
#define LH_CASE(name, count, mode)                                                                 \
	UT_TEST(name)                                                                                  \
	{                                                                                              \
		lh_run(count, mode);                                                                       \
	}
LH_CASE(test_local_one_holder_grant_first, 1, 0)
LH_CASE(test_local_one_holder_witness_first, 1, 1)
LH_CASE(test_local_one_holder_late_send_callback, 1, 2)
LH_CASE(test_local_one_holder_DONE_before_master_ACK, 1, 3)
LH_CASE(test_local_one_holder_busy_resume, 1, 4)
LH_CASE(test_local_two_holders_grant_first, 2, 0)
LH_CASE(test_local_two_holders_witnesses_first, 2, 1)
LH_CASE(test_local_two_holders_late_send_callback, 2, 2)
LH_CASE(test_local_two_holders_DONE_before_master_ACK, 2, 3)
LH_CASE(test_local_two_holders_busy_resume, 2, 4)
LH_CASE(test_local_three_holders_grant_first, 3, 0)
LH_CASE(test_local_three_holders_witnesses_first, 3, 1)
LH_CASE(test_local_three_holders_late_send_callback, 3, 2)
LH_CASE(test_local_three_holders_DONE_before_master_ACK, 3, 3)
LH_CASE(test_local_three_holders_busy_resume, 3, 4)
/* The original remote conversion stays live across the winner's BLOCK, its
 * source settlement, and the later decision on the same E. */
static bool
lh_deliver_second(void)
{
	ClusterPcmOwnSnapshot saved_base = request_base;
	ResourceXIntentSlot ticket = request_ticket(&lh_second);
	ResourceXDecodedFrame material;
	ResourceXRequesterJoinSnapshot joined;
	ClusterICEnvelope env = { 0 };
	int fd = lh_fds[0];

	NM_REQUIRE(nm_send(fd, RESOURCE_X_MSG_ASSERT_X, &lh_second));
	cluster_lms_outbound_resource_x_send_complete(&ticket, true);
	NM_REQUIRE(mh_holder_service(fd, fd, 0, 1, true));
	request_base = saved_base;
	MyBackendType = B_BACKEND;
	NM_REQUIRE(nm_receive(fd, RESOURCE_X_MSG_IMAGE_OR_GRANT, &material));
	NM_REQUIRE(material.kind
			   == (lh_disk ? RESOURCE_X_WIRE_AUTHORITY_GRANT : RESOURCE_X_WIRE_IMAGE_ENVELOPE));
	NM_REQUIRE(material.common.assertion_sequence == lh_second.common.assertion_sequence);
	prepared_episode = lh_second.body.acquire_intent;
	input_observation = ordinary_active->observation;
	nc_request = lh_second;
	if (lh_disk)
		nm_grant = input_grant = material;
	else
		nc_image = material;
	env.msg_type = RESOURCE_X_MSG_IMAGE_OR_GRANT;
	env.source_node_id = 0;
	env.dest_node_id = 1;
	env.epoch = 17;
	env.payload_length = material.payload_bytes;
	auth_peer_boot = 31;
	NM_REQUIRE(gcs_block_resource_x_requester_join_ingress(&env, &material, 61, &joined)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(joined.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE);
	return true;
}
static void
lh_second_transport(void)
{
	if (!lh_deliver_second())
		pg_re_throw();
}

static bool
lh_queued_writer(int fd)
{
	ClusterPcmXWriterLedgerEntry *entry;
	ClusterPcmResourceXMasterState *state;
	ResourceXDecodedFrame done, retired;
	ResourceXIntentSlot slot;
	ResourceXRequesterJoinSnapshot joined;
	ClusterICEnvelope env = { 0 };
	PGIOAlignedBlock old;

	NM_REQUIRE(nc_parent_role(fd, fd, 0, 0, 31, 1));
	memcpy(old.data, disk_shared.data, BLCKSZ);
	/* A resident page's checksum word may be stale. Make it distinct from
	 * the source to detect an executor that leaves the old bytes in place. */
	LWLockAcquire(BufferDescriptorGetContentLock(&request_buf), LW_EXCLUSIVE);
	((PageHeader)disk_shared.data)->pd_checksum ^= UINT16_MAX;
	LWLockRelease(BufferDescriptorGetContentLock(&request_buf));
	NM_REQUIRE(memcmp(old.data, disk_shared.data, BLCKSZ) != 0);
	/* The DISK executor reads the same backing file first populated by M0,
	 * while the two buffer descriptors and their authority remain private. */
	if (lh_disk) {
		fclose(disk_file);
		disk_file = fdopen(dup(fileno(lh_backing)), "r+b");
		NM_REQUIRE(disk_file != NULL);
	}
	memset(&request_shared, 0, sizeof(request_shared));
	pg_atomic_init_u64(&request_shared.resource_x_transport_mutation_sequence, 1);
	ordinary_sends = ordinary_pauses = ordinary_leaves = 0;
	disk_reads = complete_commits = complete_io_calls = complete_broadcasts = 0;
	ordinary_active = NULL;
	cluster_enabled = cluster_shared_config = cluster_gcs_block_local_cache = true;
	wc_object_enabled = false;
	wc_object_valid = true;
	wc_r4 = 77;
	wc_session_id = 31;
	wc_master = 0;
	wc_path = RESOURCE_X_WRITER_TARGET;
	wc_legacy = wc_failures = wc_waits = 0;
	wc_unavailable = wc_pauses = 0;
	wc_cancel_pause = rx_barrier = rx_cancel_wait = false;
	lh_fds[0] = fd;
	MyBackendType = B_BACKEND;
	ordinary_delivery_transport = lh_second_transport;
	entry = rx_prepare(NULL);
	NM_REQUIRE(entry != NULL);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(wc_failures, 0);
	UT_ASSERT_EQ(disk_reads, lh_disk ? 1 : 0);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), lh_second.body.acquire_intent.base_generation + 2);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.cached_ownership_generation,
				 cluster_pcm_own_gen_get(0));
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT(
		memcmp(disk_shared.data,
			   lh_disk ? old.data : (char *)nc_image.body.acquire_image.original_image.page_bytes,
			   BLCKSZ)
		== 0);
	LWLockAcquire(entry->content_lock, LW_EXCLUSIVE);
	NM_REQUIRE(cluster_bufmgr_pcm_x_writer_activate(entry, true));
	cluster_bufmgr_pcm_x_writer_mark_releasing(entry);
	LWLockRelease(entry->content_lock);
	cluster_bufmgr_pcm_x_writer_release(entry);
	NM_REQUIRE(lh_disk ? nm_requester_notice(&state) : nc_requester_state(&state));
	NM_REQUIRE(nc_decode(
		state->requester_settlement_intent.payload, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE,
		lh_disk ? RESOURCE_X_COMPLETE_V5_BYTES : RESOURCE_X_SOURCE_COMPLETE_V11_BYTES, &done));
	NM_REQUIRE(done.common.outcome == RESOURCE_X_OUTCOME_OK);
	NM_REQUIRE(memcmp(&done.body.acquire_completion.decision.episode,
					  &lh_second.body.acquire_intent, sizeof(lh_second.body.acquire_intent))
			   == 0);
	NM_REQUIRE(nc_stage(&state->requester_settlement_intent.slot, &slot));
	NM_REQUIRE(nc_callback(&slot));
	NM_REQUIRE(nm_send(fd, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &done));
	NM_REQUIRE(nm_receive(fd, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &retired));
	env.msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE;
	env.source_node_id = 0;
	env.dest_node_id = 1;
	env.epoch = 17;
	env.payload_length = retired.payload_bytes;
	auth_peer_boot = 31;
	NM_REQUIRE(gcs_block_resource_x_requester_join_ingress(&env, &retired, 61, &joined)
			   == RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
	UT_ASSERT_EQ(state->requester_settlement_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	printf("# original conversion E=" UINT64_FORMAT
		   " source=%s reads=%u IO=%u requests=%u settled\n",
		   lh_second.common.assertion_sequence, lh_disk ? "DISK" : "IMAGE", disk_reads,
		   complete_io_calls, ordinary_sends);
	return !ut_current_failed;
}

static bool
lh_release_clean_winner(void)
{
	ClusterPcmResourceXBootstrapRound round = request_entry()->resource_x_bootstrap_round;
	ResourceXDecodedFrame release;
	ResourceXLocalOwnerHandle owner;
	ResourceXMasterSnapshot snapshot;
	ClusterPcmOwnSnapshot base, revoking, committed;
	ClusterPcmOwnResult result;
	uint32 header;
	uint64 token;

	LWLockAcquire(&holder_mapping_lock, LW_EXCLUSIVE);
	header = request_header_lock(&request_buf);
	UT_ASSERT((header & (BM_TAG_VALID | BM_VALID | BM_DIRTY | BM_IO_IN_PROGRESS))
			  == (BM_TAG_VALID | BM_VALID));
	cluster_pcm_own_snapshot_locked(&request_buf, &base);
	result = cluster_pcm_own_eviction_begin_locked(&request_buf, &base, &token, &revoking);
	UnlockBufHdr(&request_buf, header);
	LWLockRelease(&holder_mapping_lock);
	NM_REQUIRE(result == CLUSTER_PCM_OWN_OK);
	NM_REQUIRE(cluster_pcm_lock_resource_x_target_evict_prepare_exact(
				   &request_buf.tag, 0, round.resource_formation, round.master_session_incarnation,
				   round.r4_record_generation, round.cached_ownership_generation, token,
				   round.requester_sender_connection_generation, MyProc->pgprocno, &release, &owner)
			   == RESOURCE_X_APPLY_APPLIED);
	LWLockAcquire(&holder_mapping_lock, LW_EXCLUSIVE);
	header = request_header_lock(&request_buf);
	result = cluster_pcm_own_eviction_finish_locked(&request_buf, &revoking, &committed);
	UnlockBufHdr(&request_buf, header);
	LWLockRelease(&holder_mapping_lock);
	NM_REQUIRE(result == CLUSTER_PCM_OWN_OK && committed.pcm_state == PCM_STATE_N);
	NM_REQUIRE(cluster_pcm_lock_resource_x_release_x_exact(&release, 0, &snapshot)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_target_evict_commit_exact(
			&release, 0, round.r4_record_generation, round.cached_ownership_generation, &owner)
		== RESOURCE_X_APPLY_APPLIED);
	return true;
}

static bool
lh_resume_second(int fd)
{
	HolderFixture f = { 0 };
	ResourceXDecodedFrame material, ack, done, consumed;
	ResourceXMasterSnapshot snapshot;
	ClusterPcmResourceXMasterState *state = lm_master.state;
	ResourceXIntentSlot slot;
	uint32 header;

	if (lh_disk)
		NM_REQUIRE(lh_release_clean_winner());
	f.master.state = state;
	f.master.request = lh_second;
	f.master.work = bootstrap_next_work();
	NM_REQUIRE(f.master.work.request.assertion_sequence == lh_second.common.assertion_sequence);
	NM_REQUIRE(f.master.work.request.logical_assertion.requester_node == 1);
	NM_REQUIRE(acquire_canonical_resume(&f.master.work) == RESOURCE_X_APPLY_APPLIED);
	if (lh_disk) {
		ResourceXAcquireDecisionPlan unpaid;
		uint32 holders = 0;
		PGIOAlignedBlock durable;
		/* The queued E has no source until the evicted holder's PI is paid.
		 * The outer PCM fixture supplies opaque storage receipt/ACK leaves.
		 * Bind them to the actual clean backing file and the original cut. */
		NM_REQUIRE(
			cluster_pcm_lock_resource_x_acquire_decision_plan_exact(&f.master.work, NULL, &unpaid)
			== RESOURCE_X_APPLY_BAD_STATE);
		NM_REQUIRE(disk_file != NULL && fsync(fileno(disk_file)) == 0);
		NM_REQUIRE(pread(fileno(disk_file), durable.data, BLCKSZ, 0) == BLCKSZ);
		NM_REQUIRE(memcmp(durable.data, disk_shared.data, BLCKSZ) == 0);
		NM_REQUIRE(((PageHeader)durable.data)->pd_checksum
				   == pg_checksum_page(durable.data, request_buf.tag.blockNum));
		NM_REQUIRE(
			cluster_pcm_lock_pi_storage_snapshot_v1(request_buf.tag, &pi_storage_receipt_cut));
		NM_REQUIRE(pi_storage_receipt_cut.pi_holders_bitmap == 1
				   && pi_storage_receipt_cut.authority.state == PCM_STATE_N);
		pi_storage_ack_cut = pi_storage_receipt_cut;
		pi_storage_receipt_valid = true;
		pi_ack_available = UINT32_C(1);
		NM_REQUIRE(cluster_pcm_lock_pi_storage_complete_v1((const void *)&pi_receipt_fixture, NULL,
														   NULL, 0, &pi_acks[0], 1, &holders));
		NM_REQUIRE(holders == 1);
		pi_storage_receipt_valid = false;
	}
	f.master.plan = decision_plan_read(&f.master.work);
	NM_REQUIRE(
		f.master.plan.decision.source_kind
		== (lh_disk ? RESOURCE_X_ACQUIRE_SOURCE_DISK : RESOURCE_X_ACQUIRE_SOURCE_REMOTE_CURRENT));
	publish_apply(&f.master);
	if (lh_disk) {
		material = publish_decode(state->grant_intent.payload, false);
		NM_REQUIRE(nm_master_callback(&state->grant_intent.slot, true));
	} else {
		holder_requester_node = 1;
		holder_requester_connection = 61;
		f.block = publish_decode(state->block_intents[0].payload, true);
		NM_REQUIRE(nm_master_callback(&state->block_intents[0].slot, true));
		NM_REQUIRE(cluster_pcm_lock_resource_x_gate_snapshot(&f.gate));
		NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 0, 77, 61)
				   == RESOURCE_X_APPLY_APPLIED);
		NM_REQUIRE(holder_probe(&f.work));
		MyBackendType = B_LMS;
		header = request_header_lock(&request_buf);
		cluster_pcm_own_snapshot_locked(&request_buf, &request_base);
		UnlockBufHdr(&request_buf, header);
		NM_REQUIRE(holder_capture(&f) == RESOURCE_X_APPLY_APPLIED);
		NM_REQUIRE(holder_finish(&f) == RESOURCE_X_APPLY_APPLIED);
		NM_REQUIRE(cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work,
																		   RESOURCE_X_APPLY_APPLIED)
				   == RESOURCE_X_APPLY_APPLIED);
		NM_REQUIRE(cluster_pcm_lock_resource_x_holder_image_exact(&f.block.common.logical_assertion,
																  &material)
				   == RESOURCE_X_APPLY_APPLIED);
		NM_REQUIRE(
			cluster_pcm_lock_resource_x_holder_status_exact(&f.block.common.logical_assertion, &ack)
			== RESOURCE_X_APPLY_APPLIED);
		NM_REQUIRE(nc_stage(&state->holder_image_intent, &slot));
		NM_REQUIRE(nc_callback(&slot));
		NM_REQUIRE(nm_master_callback(&state->holder_status_intent.slot, true));
		NM_REQUIRE(cluster_pcm_lock_resource_x_blocked_to_n_exact(&ack, 0, &snapshot)
				   == RESOURCE_X_APPLY_APPLIED);
	}
	NM_REQUIRE(nm_send(fd, RESOURCE_X_MSG_IMAGE_OR_GRANT, &material));
	NM_REQUIRE(nm_receive(fd, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &done));
	NM_REQUIRE(nm_master_done(&done) == RESOURCE_X_APPLY_APPLIED);
	if (!lh_disk) {
		NM_REQUIRE(mh_local_cleanup(&f, NULL));
		NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.master.work)
				   == RESOURCE_X_APPLY_APPLIED);
	}
	NM_REQUIRE(nc_decode(
		state->grant_intent.payload, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE,
		lh_disk ? RESOURCE_X_COMPLETE_V5_BYTES : RESOURCE_X_SOURCE_COMPLETE_V11_BYTES, &consumed));
	NM_REQUIRE(nm_send(fd, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &consumed));
	NM_REQUIRE(nm_master_callback(&state->grant_intent.slot, true));
	UT_ASSERT_EQ(state->deferred_settlement.present, 0);
	UT_ASSERT_EQ(state->requests[1].phase, RESOURCE_X_MASTER_NONE);
	UT_ASSERT_EQ(request_entry()->x_holder_node, 1);
	return !ut_current_failed;
}
static void
lh_cross_run(bool disk)
{
	pid_t child;
	fflush(NULL);
	child = fork();
	UT_ASSERT(child >= 0);
	if (child == 0) {
		lh_crossing = true;
		lh_disk = disk;
		if (disk) {
			lh_backing = tmpfile();
			if (lh_backing == NULL)
				_exit(1);
		}
		lh_run(1, 0);
		if (lh_backing != NULL)
			fclose(lh_backing);
		fflush(NULL);
		_exit(ut_current_failed ? 1 : 0);
	}
	if (child > 0)
		nm_wait_child(child);
}
UT_TEST(test_queued_S_X_original_episode_installs_IMAGE_and_settles)
{
	lh_cross_run(false);
}
UT_TEST(test_queued_S_X_original_episode_installs_DISK_and_settles)
{
	lh_cross_run(true);
}

int
main(void)
{
	UT_PLAN(17);
	UT_RUN(test_local_one_holder_grant_first);
	UT_RUN(test_local_one_holder_witness_first);
	UT_RUN(test_local_one_holder_late_send_callback);
	UT_RUN(test_local_one_holder_DONE_before_master_ACK);
	UT_RUN(test_local_one_holder_busy_resume);
	UT_RUN(test_local_two_holders_grant_first);
	UT_RUN(test_local_two_holders_witnesses_first);
	UT_RUN(test_local_two_holders_late_send_callback);
	UT_RUN(test_local_two_holders_DONE_before_master_ACK);
	UT_RUN(test_local_two_holders_busy_resume);
	UT_RUN(test_local_three_holders_grant_first);
	UT_RUN(test_local_three_holders_witnesses_first);
	UT_RUN(test_local_three_holders_late_send_callback);
	UT_RUN(test_local_three_holders_DONE_before_master_ACK);
	UT_RUN(test_local_three_holders_busy_resume);
	UT_RUN(test_queued_S_X_original_episode_installs_IMAGE_and_settles);
	UT_RUN(test_queued_S_X_original_episode_installs_DISK_and_settles);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

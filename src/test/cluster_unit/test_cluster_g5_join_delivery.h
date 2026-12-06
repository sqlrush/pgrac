/*-------------------------------------------------------------------------
 *
 * test_cluster_g5_join_delivery.h
 *	  Deliver requests to independent native buffers.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_g5_join_delivery.h
 *
 * NOTES
 *	  Both requesters use the same backing file and separate native
 *	  buffers.
 *
 *-------------------------------------------------------------------------
 */
#include "test_cluster_native_clean_evict.inc"

static uint64 join_fresh_sequence;
static int join_remote_fd = -1;
static pid_t join_remote_pid;
static LWLock join_remote_mapping;

/* The external storage receipt and ACK-import leaves use the clean backing
 * file and the current directory cut. PCM still validates and retires PI. */
static bool
join_retire_clean_pi(int node)
{
	PGIOAlignedBlock durable;
	uint32 bit = UINT32_C(1) << node;
	uint32 retired = 0;
	bool complete;

	NM_REQUIRE(disk_file != NULL && fsync(fileno(disk_file)) == 0);
	NM_REQUIRE(pread(fileno(disk_file), durable.data, BLCKSZ, 0) == BLCKSZ);
	NM_REQUIRE(memcmp(durable.data, disk_shared.data, BLCKSZ) == 0);
	NM_REQUIRE(((PageHeader)durable.data)->pd_checksum
			   == pg_checksum_page(durable.data, request_buf.tag.blockNum));
	NM_REQUIRE(cluster_pcm_lock_pi_storage_snapshot_v1(request_buf.tag, &pi_storage_receipt_cut));
	NM_REQUIRE(pi_storage_receipt_cut.authority.state == PCM_STATE_N
			   && pi_storage_receipt_cut.pi_holders_bitmap == bit);
	pi_storage_ack_cut = pi_storage_receipt_cut;
	pi_storage_receipt_valid = true;
	pi_ack_available = bit;
	pi_ack_imported = node == cluster_node_id ? 0 : bit;
	complete = cluster_pcm_lock_pi_storage_complete_v1((const void *)&pi_receipt_fixture, NULL,
													   NULL, 0, &pi_acks[node], 1, &retired);
	pi_storage_receipt_valid = false;
	pi_ack_available = pi_ack_imported = 0;
	NM_REQUIRE(complete && retired == bit);
	return true;
}

static bool
join_remote_holder(int fd, int backing)
{
	ClusterPcmXWriterLedgerEntry *writer;
	ClusterPcmResourceXMasterState *state = NULL;
	ClusterPcmResourceXBootstrapRound *round;
	ResourceXDecodedFrame done, notice, release;
	ResourceXRequesterJoinSnapshot joined;
	ClusterICEnvelope env = { 0 };
	ResourceXWireReject reject;
	ResourceXLocalOwnerHandle owner;
	ClusterPcmOwnSnapshot before, revoking, committed;
	PGIOAlignedBlock durable;
	uint64 token;
	uint32 header;
	char signal = 'X';

	resume_joined_writer = false;
	ready_connection_generation = 61;
	rx_writer_start(1, 1);
	fclose(disk_file);
	disk_file = fdopen(backing, "r+b");
	NM_REQUIRE(disk_file != NULL);
	cluster_node_id = 1;
	fake_gcs_master_node = 0;
	input_grant.common.master_session_incarnation = 31;
	ordinary_connection = ready_connection_generation = 61;
	nm_fd = fd;
	nm_mode = 0;
	ordinary_delivery_transport = nm_deliver;
	writer = rx_prepare(NULL);
	NM_REQUIRE(writer != NULL && disk_reads == 1);
	NM_REQUIRE(nm_requester_notice(&state));
	NM_REQUIRE(cluster_resource_x_wire_decode(
		RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, state->requester_settlement_intent.payload,
		state->requester_settlement_intent.slot.payload_bytes, &done, &reject));
	NM_REQUIRE(nm_master_callback(&state->requester_settlement_intent.slot, true));
	NM_REQUIRE(nm_send(fd, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &done));
	NM_REQUIRE(nm_receive(fd, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &notice));
	env.msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE;
	env.source_node_id = 0;
	env.dest_node_id = 1;
	env.epoch = 17;
	env.payload_length = notice.payload_bytes;
	auth_peer_boot = 31;
	NM_REQUIRE(gcs_block_resource_x_requester_join_ingress(&env, &notice, 61, &joined)
			   == RESOURCE_X_APPLY_APPLIED);
	LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
	NM_REQUIRE(cluster_bufmgr_pcm_x_writer_activate(writer, true));
	NM_REQUIRE(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
	LWLockRelease(writer->content_lock);
	cluster_bufmgr_pcm_x_writer_release(writer);
	NM_REQUIRE(request_buf.pcm_state == PCM_STATE_X);
	NM_REQUIRE(nm_transfer(fd, &signal, 1, true));
	/* Hold X until node 0 stages a new request. EOF releases the child
	 * when the original foreground loop times out in a failing test. */
	if (!nm_transfer(fd, &signal, 1, false))
		return true;
	NM_REQUIRE(signal == 'R');
	NM_REQUIRE(pread(fileno(disk_file), durable.data, BLCKSZ, 0) == BLCKSZ);
	NM_REQUIRE(memcmp(durable.data, disk_shared.data, BLCKSZ) == 0);
	round = &request_entry()->resource_x_bootstrap_round;
	LWLockAcquire(&join_remote_mapping, LW_EXCLUSIVE);
	header = request_header_lock(&request_buf);
	NM_REQUIRE((header & (BM_DIRTY | BM_IO_IN_PROGRESS)) == 0);
	cluster_pcm_own_snapshot_locked(&request_buf, &before);
	NM_REQUIRE(cluster_pcm_own_eviction_begin_locked(&request_buf, &before, &token, &revoking)
			   == CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, header);
	LWLockRelease(&join_remote_mapping);
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_target_evict_prepare_exact(
			&request_buf.tag, 0, round->resource_formation, round->master_session_incarnation,
			round->r4_record_generation, round->cached_ownership_generation, token,
			round->requester_sender_connection_generation, MyProc->pgprocno, &release, &owner)
		== RESOURCE_X_APPLY_APPLIED);
	LWLockAcquire(&join_remote_mapping, LW_EXCLUSIVE);
	header = request_header_lock(&request_buf);
	NM_REQUIRE(cluster_pcm_own_eviction_finish_locked(&request_buf, &revoking, &committed)
			   == CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, header);
	LWLockRelease(&join_remote_mapping);
	NM_REQUIRE(committed.pcm_state == PCM_STATE_N);
	NM_REQUIRE(nm_send(fd, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &release));
	NM_REQUIRE(nm_transfer(fd, &signal, 1, false) && signal == 'A');
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_target_evict_commit_exact(
			&release, 0, round->r4_record_generation, round->cached_ownership_generation, &owner)
		== RESOURCE_X_APPLY_APPLIED);
	return !ut_current_failed;
}

static bool
join_grant_remote(void)
{
	PublishFixture remote;
	ResourceXDecodedFrame request, grant, done, notice;
	ResourceXWireReject reject;
	char signal;
	int sockets[2];

	cell_successor(REVOKED);
	NM_REQUIRE(!ut_current_failed && join_retire_clean_pi(0));
	NM_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0);
	fflush(NULL);
	join_remote_pid = fork();
	if (join_remote_pid == 0) {
		int backing = dup(fileno(disk_file));
		bool ok;
		close(sockets[0]);
		alarm(12);
		ok = backing >= 0 && join_remote_holder(sockets[1], backing);
		close(sockets[1]);
		fflush(NULL);
		_exit(ok && !ut_current_failed ? 0 : 1);
	}
	close(sockets[1]);
	if (join_remote_pid < 0) {
		close(sockets[0]);
		return false;
	}
	join_remote_fd = sockets[0];
	NM_REQUIRE(nm_receive(join_remote_fd, RESOURCE_X_MSG_ASSERT_X, &request));
	NM_REQUIRE(request.common.logical_assertion.requester_node == 1
			   && request.common.target_mode == PCM_STATE_X);
	NM_REQUIRE(BufferTagsEqual(&request.common.logical_assertion.resource, &request_buf.tag));
	ready_connection_generation = 61;
	auth_peer_boot = 101;
	NM_REQUIRE(nm_master_admit(&remote, &request));
	NM_REQUIRE(remote.state == lm_master.state);
	grant = publish_decode(remote.state->grant_intent.payload, false);
	NM_REQUIRE(grant.body.acquire_decision.source_kind == RESOURCE_X_ACQUIRE_SOURCE_DISK);
	NM_REQUIRE(nm_master_callback(&remote.state->grant_intent.slot, true));
	NM_REQUIRE(nm_send(join_remote_fd, RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant));
	NM_REQUIRE(nm_receive(join_remote_fd, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &done));
	NM_REQUIRE(nm_master_done(&done) == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(cluster_resource_x_wire_decode(
		RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, remote.state->grant_intent.payload,
		remote.state->grant_intent.slot.payload_bytes, &notice, &reject));
	NM_REQUIRE(nm_master_callback(&remote.state->grant_intent.slot, true));
	NM_REQUIRE(nm_send(join_remote_fd, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &notice));
	NM_REQUIRE(nm_transfer(join_remote_fd, &signal, 1, false) && signal == 'X');
	NM_REQUIRE(request_entry()->x_holder_node == 1
			   && remote.state->holder_grants[1].grant_generation
					  == grant.common.authority_generation);
	ready_connection_generation = 1;
	auth_peer_boot = 31;
	return true;
}

static bool
join_return_remote(void)
{
	ResourceXDecodedFrame release;
	ResourceXMasterSnapshot receipt;
	char signal = 'R';

	NM_REQUIRE(request_entry()->x_holder_node == 1 && join_remote_fd >= 0);
	NM_REQUIRE(nm_transfer(join_remote_fd, &signal, 1, true));
	NM_REQUIRE(nm_receive(join_remote_fd, RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &release));
	NM_REQUIRE(release.kind == RESOURCE_X_WIRE_RELEASE_X
			   && release.common.logical_assertion.requester_node == 1);
	NM_REQUIRE(cluster_pcm_lock_resource_x_release_x_exact(&release, 1, &receipt)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(receipt.phase == RESOURCE_X_MASTER_RELEASED && request_entry()->x_holder_node == -1);
	printf("# remote holder 1 returned X: request=" UINT64_FORMAT " authority=" UINT64_FORMAT "\n",
		   release.common.assertion_sequence, release.common.authority_generation);
	signal = 'A';
	NM_REQUIRE(nm_transfer(join_remote_fd, &signal, 1, true));
	close(join_remote_fd);
	join_remote_fd = -1;
	nm_wait_child(join_remote_pid);
	return !ut_current_failed && join_retire_clean_pi(1);
}

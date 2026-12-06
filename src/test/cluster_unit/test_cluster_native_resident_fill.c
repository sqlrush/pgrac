/*-------------------------------------------------------------------------
 *
 * test_cluster_native_resident_fill.c
 *	  Test filling a resident buffer during native acquisition.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_native_resident_fill.c
 *
 * NOTES
 *	  Full resident read: actual requester, native IO, disk/image and PCM
 *	  C. Transport peers, process interrupts and OS lock events are
 *	  leaves.
 *
 *-------------------------------------------------------------------------
 */
#define NATIVE_RESIDENT_FILL_COMPOSITION
#include "test_cluster_native_resident_fixture.inc"
#undef NATIVE_RESIDENT_FILL_COMPOSITION

static bool rf_enlarge_error;
static void
rf_enlarge(ResourceOwner owner)
{
	ResourceOwnerEnlargeBufferIOs(owner);
	if (rf_enlarge_error) {
		rf_enlarge_error = false;
		pg_re_throw();
	}
}
#ifndef RESIDENT_FILL_PARENT_RED
#define LockBufHdr stage_header_lock
#define GetPrivateRefCount(buffer) request_private_pin(buffer)
#define LWLockAcquire stage_content_acquire
#define LWLockRelease stage_content_release
#define ereport(level, rest) ordinary_report(level)
#define ResourceOwnerEnlargeBufferIOs rf_enlarge
#include "test_cluster_native_resident_fill.inc"
#undef ResourceOwnerEnlargeBufferIOs
#undef ereport
#undef LWLockRelease
#undef LWLockAcquire
#undef GetPrivateRefCount
#undef LockBufHdr
#endif

static bool
rf_prepare(ClusterGcsFirstFill *request, int source)
{
	ordinary_profile = source;
	disk_has_identity = false;
	disk_identity_reads = 0;
	rf_enlarge_error = false;
	/* The request-only prefix resets shared mode after its IO setup.
	 * Physical fill exercises the real shared WAL/KO and image providers. */
	cluster_enabled = cluster_shared_config = true;
	cluster_page_wal_shmem_init();
	if (cluster_gcs_block_resident_read_begin(&request_buf, &request_base, request_token, request)
			!= RESOURCE_X_APPLY_APPLIED
		|| cluster_gcs_block_first_fill_wait(request) != RESOURCE_X_APPLY_APPLIED
		|| claim_get() != RESOURCE_X_APPLY_APPLIED)
		return false;
	/* The independently built authenticated peer resets fixture globals. */
	cluster_enabled = cluster_shared_config = true;
	return cluster_bufmgr_pcm_own_acquire_stage_begin_exact(
			   &request_buf, &request_base, request_token, RESOURCE_X_ACQUIRE_RESIDENT,
			   &request_admission, &acquire_claim, &prepared_claim)
		   == RESOURCE_X_APPLY_APPLIED;
}
static bool
rf_start(ClusterGcsFirstFill *request, unsigned native, int source)
{
	resident_start(request, native);
	return rf_prepare(request, source);
}
static ResourceXApplyResult
rf_run(void)
{
#ifdef RESIDENT_FILL_PARENT_RED
	return cluster_bufmgr_pcm_own_acquire_fill_image_exact(
		&request_buf, &request_base, &prepared_episode, &request_admission, &prepared_claim);
#else
	return cluster_bufmgr_pcm_own_acquire_fill_resident_exact(
		&request_buf, &request_base, &prepared_episode, &request_admission, &prepared_claim);
#endif
}
static bool
rf_catches(void)
{
	volatile bool caught = false;
	PG_TRY();
	{
		(void)rf_run();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	return caught;
}
static void
rf_installed(int source, unsigned io_attempts)
{
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation + 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_SCUR);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_ERROR | BM_IO_IN_PROGRESS),
				 BM_VALID);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(disk_reads, source == 0 || disk_has_identity ? 1 : 0);
	UT_ASSERT_EQ(disk_identity_reads, disk_has_identity ? 1 : 0);
	UT_ASSERT_EQ(complete_io_calls, io_attempts);
	UT_ASSERT_EQ(complete_commits, 1);
	UT_ASSERT_EQ(complete_broadcasts, 1);
	UT_ASSERT_EQ(ordinary_sends, 1);
}

static ResourceXApplyResult
rf_ack(bool quiet)
{
	ResourceXDecodedFrame frame = done_frame();
	ResourceXWireReject reject;
	uint8 bytes[RESOURCE_X_SOURCE_COMPLETE_V11_BYTES];
	uint16 len;
	ClusterICEnvelope env = { 0 };

	frame.payload_bytes
		= input_grant.body.acquire_decision.source_kind == RESOURCE_X_ACQUIRE_SOURCE_DISK
			  ? RESOURCE_X_COMPLETE_V5_BYTES
			  : RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	frame.common.outcome
		= quiet ? RESOURCE_X_OUTCOME_QUIET_NO_IMAGE_RETIRED : RESOURCE_X_OUTCOME_DUPLICATE;
	frame.common.action_node = frame.body.acquire_completion.decision.master_node;
	frame.common.sender_connection_generation = 71;
	if (quiet)
		frame.body.acquire_completion.native_generation = prepared_episode.base_generation;
	if (!cluster_resource_x_wire_encode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, &frame, bytes,
										sizeof(bytes), &len, &reject)
		|| !cluster_resource_x_wire_decode(RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE, bytes, len, &frame,
										   &reject))
		return RESOURCE_X_APPLY_INVALID;
	env.msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE;
	env.source_node_id = 0;
	env.dest_node_id = 1;
	env.epoch = 17;
	env.payload_length = len;
	auth_peer_boot = 31;
	return settle_gcs(&frame, &env);
}

static void
rf_error_after_copy(void)
{
	if ((unsigned char)disk_shared.data[0] != 0xA7
		&& request_entry()->resource_x_bootstrap_round.delivery_executor_purpose
			   == RESOURCE_X_DELIVERY_ACQUIRE_EXECUTING) {
		stage_after_content = NULL;
		pg_re_throw();
	}
}

UT_TEST(test_resident_all_read_sources_complete_current_and_retired_PI_once)
{
	for (unsigned native = 1; native <= 2; native++)
		for (int source = 0; source <= 3; source += source == 0 ? 2 : 1) {
			ClusterGcsFirstFill request;
			UT_ASSERT(rf_start(&request, native, source));
			RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
			rf_installed(source, 1);
			cluster_gcs_block_first_fill_end(&request);
			complete_idle();
		}
}
/* Retain the original sealed WAL/page duty while two independent GP
 * lifetimes finish before REQUEST. The fill must still use the new grant. */
UT_TEST(test_released_unissued_GP_allows_resident_request_wait_and_fill)
{
	for (unsigned releases = 1; releases <= 3; releases += 2) {
		ClusterBufmgrFirstFill read = { 0 };
		ClusterPcmOwnSnapshot pending;
		ClusterPcmLocalPiSnapshotV1 after;
		uint64 sealed_token;
		uint32 header;

		ClusterSpaceIdentity identity = { 0 };
		resident_capacity_valid_page(&read, 2);
		identity.key.system_identifier = resident_capacity_pi.last.identity.system_identifier;
		identity.key.database_incarnation
			= resident_capacity_pi.last.source.claim.database_incarnation;
		memcpy(identity.key.storage_uuid, resident_capacity_pi.last.identity.storage_uuid, 16);
		identity.key.locator = BufTagGetRelFileLocator(&request_base.tag);
		memcpy(identity.incarnation, resident_capacity_pi.last.version.segment_incarnation, 16);
		identity.sequence = identity.operation = 1;
		identity.state = CLUSTER_SPACE_IDENTITY_LIVE;
		UT_ASSERT(cluster_space_identity_page_encode(&identity, 1, disk_identity.data, BLCKSZ));
		((PageHeader)disk_identity.data)->pd_checksum = pg_checksum_page(disk_identity.data, 0);
		disk_has_identity = true;
		disk_identity_reads = 0;
		ordinary_profile = 2;
		sealed_token = request_base.reservation_token;
		RESIDENT_REQUIRE_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(
								&request_base, disk_shared.data),
							RESOURCE_X_APPLY_APPLIED);
		for (unsigned i = 0; i < releases; i++) {
			header = stage_header_lock(&request_buf);
			UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(
							 0, request_base.generation, request_token, PCM_OWN_FLAG_GRANT_PENDING),
						 CLUSTER_PCM_OWN_OK);
			cluster_pcm_own_snapshot_locked(&request_buf, &request_base);
			UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, request_base.generation,
																 PCM_OWN_FLAG_GRANT_PENDING,
																 &request_token),
						 CLUSTER_PCM_OWN_OK);
			cluster_pcm_own_snapshot_locked(&request_buf, &pending);
			UnlockBufHdr(&request_buf, header);
		}
		UT_ASSERT_EQ(request_base.reservation_token, sealed_token + releases);
		UT_ASSERT_EQ(pending.reservation_token, request_base.reservation_token + 1);
		RESIDENT_REQUIRE_EQ(cluster_gcs_block_resident_read_begin(&request_buf, &request_base,
																  request_token, &read.request),
							RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT(cluster_pcm_lock_resource_x_resident_pi_wait_exact(0, &pending, false,
																	 disk_shared.data));
		disk_shared.data[BLCKSZ - 1] ^= 1;
		UT_ASSERT(!cluster_pcm_lock_resource_x_resident_pi_wait_exact(0, &pending, false,
																	  disk_shared.data));
		disk_shared.data[BLCKSZ - 1] ^= 1;
		UT_ASSERT(!cluster_pcm_lock_resource_x_resident_pi_wait_exact(0, &pending, true,
																	  disk_shared.data));
		RESIDENT_REQUIRE_EQ(cluster_gcs_block_first_fill_wait(&read.request),
							RESOURCE_X_APPLY_APPLIED);
		RESIDENT_REQUIRE_EQ(claim_get(), RESOURCE_X_APPLY_APPLIED);
		cluster_enabled = cluster_shared_config = true;
		RESIDENT_REQUIRE_EQ(cluster_bufmgr_pcm_own_acquire_stage_begin_exact(
								&request_buf, &request_base, request_token,
								RESOURCE_X_ACQUIRE_RESIDENT, &request_admission, &acquire_claim,
								&prepared_claim),
							RESOURCE_X_APPLY_APPLIED);
		RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
		rf_installed(2, 1);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_buf.tag, &after));
		UT_ASSERT(memcmp(&after, &resident_capacity_pi, sizeof(after)) == 0);
		cluster_gcs_block_first_fill_end(&read.request);
		complete_idle();
	}
}
UT_TEST(test_resident_completion_replay_never_copies_or_completes_IO_twice)
{
	ClusterGcsFirstFill request;
	UT_ASSERT(rf_start(&request, 2, 2));
	RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(rf_run(), RESOURCE_X_APPLY_DUPLICATE);
	rf_installed(2, 1);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
UT_TEST(test_resident_uncovered_PI_preserves_prepared_owner_and_old_bytes)
{
	ClusterGcsFirstFill request;
	ClusterPageWalBindingV1 wal;
	ClusterPcmOwnEntry own;
	uint32 state;
	PGIOAlignedBlock before;
	wal = local_pi_setup(make_tag(850));
	UT_ASSERT(rf_start(&request, 2, 2));
	wal.identity.locator = BufTagGetRelFileLocator(&request_base.tag);
	wal.identity.forknum = request_base.tag.forkNum;
	wal.identity.blockno = request_base.tag.blockNum;
	wal.source.claim.identity.origin_node_id = cluster_node_id;
	wal.source.claim.identity.origin_thread_id = cluster_node_id + 1;
	wal.source.claim.identity.origin_owner_incarnation = cluster_qvotec_get_self_incarnation();
	local_pi_writer = wal.source;
	local_pi_writer_ready = true;
	if (!cluster_pcm_local_pi_record_first_v1(request_base.tag, &wal, &wal)) {
		UT_ASSERT(false);
		complete_idle();
		return;
	}
	own = request_own;
	state = pg_atomic_read_u32(&request_buf.state);
	memcpy(before.data, disk_shared.data, BLCKSZ);
	UT_ASSERT_EQ(rf_run(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	request_native_unchanged(&own, state);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_PREPARED);
	UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), prepared_claim.executor_sequence);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
UT_TEST(test_resident_storage_error_aborts_only_original_new_input_IO)
{
	ClusterGcsFirstFill request;
	UT_ASSERT(rf_start(&request, 2, 0));
	disk_read_error = true;
	UT_ASSERT(rf_catches());
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_ERROR | BM_IO_IN_PROGRESS),
				 BM_IO_ERROR);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_UNARMED_QUIET);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
UT_TEST(test_resident_ERROR_after_native_C_rolls_forward_without_abort)
{
	ClusterGcsFirstFill request;
	UT_ASSERT(rf_start(&request, 2, 2));
	complete_after_io_error = true;
	UT_ASSERT(rf_catches());
	rf_installed(2, 1);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}
UT_TEST(test_resident_native_refusals_never_change_old_page_or_publish_C)
{
	for (int n = 0; n < 6; n++) {
		ClusterGcsFirstFill request;
		ClusterPcmOwnEntry own;
		uint32 state;
		UT_ASSERT(rf_start(&request, 2, 2));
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

UT_TEST(test_resident_ERROR_before_input_IO_preserves_old_bytes_and_seals_owner)
{
	for (int source = 0; source <= 3; source += source == 0 ? 2 : 1) {
		ClusterGcsFirstFill request;
		UT_ASSERT(rf_start(&request, 2, source));
		rf_enlarge_error = true;
		UT_ASSERT(rf_catches());
		resident_unchanged_bytes();
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 RESOURCE_X_DELIVERY_ACQUIRE_UNARMED_QUIET);
		cluster_gcs_block_first_fill_end(&request);
		complete_idle();
	}
}

UT_TEST(test_resident_ERROR_after_copy_before_I_leaves_unusable_original_IO_error)
{
	for (int source = 0; source <= 3; source += source == 0 ? 2 : 1) {
		ClusterGcsFirstFill request;
		UT_ASSERT(rf_start(&request, 2, source));
		stage_after_content = rf_error_after_copy;
		UT_ASSERT(rf_catches());
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
		UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
						 & (BM_VALID | BM_IO_IN_PROGRESS | BM_IO_ERROR),
					 BM_IO_ERROR);
		UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
		UT_ASSERT_EQ(complete_commits, 0);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 RESOURCE_X_DELIVERY_ACQUIRE_UNARMED_QUIET);
		cluster_gcs_block_first_fill_end(&request);
		complete_idle();
	}
}

UT_TEST(test_resident_ERROR_after_C_before_IO_end_only_rolls_forward)
{
	ClusterGcsFirstFill request;
	UT_ASSERT(rf_start(&request, 2, 0));
	complete_before_io_error = true;
	UT_ASSERT(rf_catches());
	rf_installed(0, 2);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}

UT_TEST(test_resident_C_real_LMS_callback_and_authenticated_ACK_retire_in_either_order)
{
	/* Original REQUEST callback, notification callback and M consumption
	 * are independent prerequisites, not interchangeable completion signals. */
	static const uint8 orders[6][3]
		= { { 0, 1, 2 }, { 0, 2, 1 }, { 1, 0, 2 }, { 1, 2, 0 }, { 2, 0, 1 }, { 2, 1, 0 } };
	for (int source = 0; source <= 3; source += source == 0 ? 2 : 1)
		for (unsigned order = 0; order < lengthof(orders); order++) {
			ClusterGcsFirstFill request;
			ResourceXIntentSlot slot;
			ClusterPcmResourceXBootstrapRound *round;
			ClusterPcmOwnEntry own;
			PGAlignedBlock page;
			ResourceXAcquireReadReceipt receipt;
			ResourceXIntentSlot request_send;
			ResourceXIntentSlot *owned_slot = NULL;
			unsigned matches = 0;
			unsigned char *memory = (void *)fake_pcm_header.data;
			bool request_done = false, notice_done = false, master_done = false;
			UT_ASSERT(rf_start(&request, 2, source));
			RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
			round = &request_entry()->resource_x_bootstrap_round;
			request_send = ordinary_material.ticket;
			UT_ASSERT(cluster_pcm_lock_resource_x_requester_send_current_exact(&request_send));
			UT_ASSERT_EQ(round->send.pending, 1);
			UT_ASSERT_EQ(round->acquire_read_handoff, 1);
			own = request_own;
			memcpy(page.data, disk_shared.data, BLCKSZ);
			receipt = round->acquire_read_receipt;
			slot = qn_stage();
			/* Find the actual owned descriptor by its whole staged identity,
		 * without manufacturing a notice or borrowing another role's state. */
			for (Size n = 0; n + sizeof(slot) <= fake_pcm_header_requested_size;
				 n += sizeof(uint64))
				if (memcmp(memory + n, &slot, sizeof(slot)) == 0) {
					owned_slot = (void *)(memory + n);
					matches++;
				}
			UT_ASSERT_EQ(matches, 1);
			if (matches != 1)
				return;
			for (unsigned step = 0; step < 3; step++) {
				switch (orders[order][step]) {
				case 0:
					UT_ASSERT(cluster_pcm_lock_resource_x_requester_send_complete_exact(
						&request_send, true, ++fake_pcm_clock_us));
					request_done = true;
					break;
				case 1:
					UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
						&slot, true, ++fake_pcm_clock_us));
					notice_done = true;
					break;
				case 2:
					UT_ASSERT_EQ(rf_ack(false), RESOURCE_X_APPLY_APPLIED);
					master_done = true;
					break;
				}
				if (step == 2 && orders[order][step] == 0) {
					/* REQUEST completion wakes the original passive LMS owner;
				 * it does not manufacture a notification send callback. */
					UT_ASSERT_EQ(round->delivery_executor_purpose,
								 RESOURCE_X_DELIVERY_ACQUIRE_READ_CONSUMED);
					UT_ASSERT_EQ(round->has_acquire_intent, 1);
				}
				{
					uint32 cursor = RESOURCE_X_PROTOCOL_NODE_LIMIT + 3;
					ResourceXIntentSlot offered;
					ResourceXIntentProbeResult probe
						= cluster_pcm_lock_resource_x_ready_intent_probe_exact(&request_buf.tag,
																			   &cursor, &offered);
					UT_ASSERT(probe == RESOURCE_X_INTENT_PROBE_COMPLETE
							  || probe == RESOURCE_X_INTENT_PROBE_FOUND);
					if (step == 2)
						UT_ASSERT_EQ(probe, RESOURCE_X_INTENT_PROBE_COMPLETE);
				}
				UT_ASSERT_EQ(round->send.pending, request_done ? 0 : 1);
				UT_ASSERT_EQ(round->has_acquire_intent, step == 2 ? 0 : 1);
				UT_ASSERT_EQ(round->resident_s_authorized, step == 2 ? 1 : 0);
				UT_ASSERT_EQ(round->delivery_executor_purpose,
							 step == 2	   ? RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED
							 : master_done ? RESOURCE_X_DELIVERY_ACQUIRE_READ_CONSUMED
										   : RESOURCE_X_DELIVERY_ACQUIRE_READ_NOTICE);
				if (!notice_done)
					UT_ASSERT(memcmp(owned_slot, &slot, sizeof(slot)) == 0);
				UT_ASSERT(memcmp(&receipt, &round->acquire_read_receipt, sizeof(receipt)) == 0);
				UT_ASSERT(memcmp(&own, &request_own, sizeof(own)) == 0);
				UT_ASSERT(memcmp(page.data, disk_shared.data, BLCKSZ) == 0);
				rf_installed(source, 1);
				if (ut_current_failed)
					printf("# resident settlement source=%d order=%u step=%u\n", source, order,
						   step);
			}
			UT_ASSERT(request_done && notice_done && master_done);
			UT_ASSERT(memcmp(owned_slot, &(ResourceXIntentSlot){ 0 }, sizeof(slot)) == 0);
			/* Retain bounded E/A/I as resident S authorization, never a pending
		 * acquisition; actual release/revoke owns its eventual termination. */
			UT_ASSERT(!qn_probe(&slot));
			rf_installed(source, 1);
			cluster_gcs_block_first_fill_end(&request);
			complete_idle();
		}
}

UT_TEST(test_resident_pre_IO_quiet_never_samples_successor_during_real_retirement)
{
	ClusterGcsFirstFill request;
	ResourceXIntentSlot slot;
	ClusterPcmOwnEntry successor;
	uint32 state;
	UT_ASSERT(rf_start(&request, 2, 0));
	rf_enlarge_error = true;
	UT_ASSERT(rf_catches());
	resident_unchanged_bytes();
	slot = qn_stage();
	pg_atomic_write_u64(&request_own.generation, 100);
	pg_atomic_write_u64(&request_own.reservation_token, 101);
	request_buf.tag.blockNum++;
	successor = request_own;
	state = pg_atomic_read_u32(&request_buf.state);
	UT_ASSERT_EQ(rf_ack(true), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&slot, true,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.has_acquire_intent, 0);
	request_native_unchanged(&successor, state);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}


/* The existing CV fixture runs this competing ResourceOwner at enrollment
 * or inside the sleep. Production TerminateBufferIO owns the sole broadcast. */
static ResourceOwner rf_output_owner;

static void
rf_output_end(void)
{
	ResourceOwner reader = CurrentResourceOwner;

	UT_ASSERT(fake_cv_prepared_on == BufferDescriptorGetIOCV(&request_buf));
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	CurrentResourceOwner = rf_output_owner;
	ordinary_actual_terminate(&request_buf, true, 0);
	CurrentResourceOwner = reader;
}

static void
rf_output_end_asleep(ConditionVariable *cv, long timeout)
{
	UT_ASSERT(cv == BufferDescriptorGetIOCV(&request_buf));
	UT_ASSERT_EQ(timeout, 100);
	native_cv_sleep_hook = NULL;
	rf_output_end();
}

UT_TEST(test_prepared_resident_rechecks_original_completed_output_without_poll)
{
	for (int i = 0; i < 2; i++) {
		ClusterGcsFirstFill request;
		uint32 state;
		ResourceXApplyResult result;

		UT_ASSERT(rf_start(&request, 2, 0));
		rf_output_owner = ResourceOwnerCreate(NULL, "prepared output");
		ResourceOwnerEnlargeBufferIOs(rf_output_owner);
		ResourceOwnerRememberBufferIO(rf_output_owner, 1);
		state = stage_header_lock(&request_buf);
		UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&request_buf, state | BM_DIRTY | BM_IO_IN_PROGRESS);
		if (i == 0)
			fake_cv_prepare_hook = rf_output_end;
		else
			native_cv_sleep_hook = rf_output_end_asleep;
		result = rf_run();
		fake_cv_prepare_hook = NULL;
		native_cv_sleep_hook = NULL;
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(!ResourceOwnerHasBufferIO(rf_output_owner, 1));
		UT_ASSERT(!fake_cv_prepared);
		if (result == RESOURCE_X_APPLY_APPLIED)
			rf_installed(0, 1);
		cluster_gcs_block_first_fill_end(&request);
		complete_idle();
	}
}

static void
rf_unrelated_wake(ConditionVariable *cv, long timeout)
{
	UT_ASSERT_EQ(timeout, 100);
	native_cv_sleep_hook = NULL;
	ConditionVariableBroadcast(cv);
}

UT_TEST(test_prepared_resident_spurious_wake_retains_same_prepared_claim)
{
	ClusterGcsFirstFill request;
	uint32 state;
	UT_ASSERT(rf_start(&request, 2, 0));
	state = stage_header_lock(&request_buf);
	UT_ASSERT_EQ(cluster_pcm_own_write_io_begin(0), CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state | BM_DIRTY | BM_IO_IN_PROGRESS);
	native_cv_sleep_hook = rf_unrelated_wake;
	UT_ASSERT_EQ(rf_run(), RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(native_cv_sleep_hook == NULL && !fake_cv_prepared);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), prepared_claim.executor_sequence);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
				 RESOURCE_X_DELIVERY_ACQUIRE_PREPARED);
	UT_ASSERT(pg_atomic_read_u32(&request_buf.state) & BM_IO_IN_PROGRESS);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	cluster_gcs_block_first_fill_end(&request);
	complete_idle();
}

static ClusterPcmLocalPiSnapshotV1 rf_waiting_pi;
static bool rf_retire_pi;

static void
rf_finish_pi(ConditionVariable *cv, long timeout)
{
	UT_ASSERT(cv == &request_entry()->wait_cv && fake_cv_prepared_on == cv);
	UT_ASSERT_EQ(timeout, 100);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(complete_commits, 0);
	native_cv_sleep_hook = NULL;
	if (rf_retire_pi) {
		local_pi_covered = pi_receipt_valid = true;
		pi_storage_receipt_valid = false;
		memset(&pi_receipt_cut, 0, sizeof(pi_receipt_cut));
		pi_ack_cut = pi_receipt_cut;
		pi_ack_available = UINT32_C(1) << cluster_node_id;
		pi_ack_imported = 0;
		UT_ASSERT(cluster_pcm_local_pi_retire_v1(&rf_waiting_pi, (const void *)&pi_receipt_fixture,
												 NULL, NULL, 0, pi_acks[cluster_node_id]));
	} else
		ConditionVariableBroadcast(cv);
}

UT_TEST(test_prepared_resident_requires_original_entry_PI_retirement)
{
	for (int retire = 0; retire <= 1; retire++) {
		ClusterGcsFirstFill request;
		ClusterPageWalBindingV1 wal = local_pi_setup(make_tag(850));
		ClusterPcmLocalPiSnapshotV1 after;
		ResourceXApplyResult result;
		uint32 state;

		resident_start(&request, 1);
		/* A recycled CURRENT slot has its nonzero generation but no prior
		 * reservation for this new mapping. Seed its first real GP. */
		state = stage_header_lock(&request_buf);
		pg_atomic_write_u32(&request_own.flags, 0);
		pg_atomic_write_u64(&request_own.reservation_token, 0);
		cluster_pcm_own_snapshot_locked(&request_buf, &request_base);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(
						 0, request_base.generation, PCM_OWN_FLAG_GRANT_PENDING, &request_token),
					 CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&request_buf, state);
		UT_ASSERT(rf_prepare(&request, 0));
		wal.identity.locator = BufTagGetRelFileLocator(&request_base.tag);
		wal.identity.forknum = request_base.tag.forkNum;
		wal.identity.blockno = request_base.tag.blockNum;
		wal.source.claim.identity.origin_node_id = cluster_node_id;
		wal.source.claim.identity.origin_thread_id = cluster_node_id + 1;
		wal.source.claim.identity.origin_owner_incarnation = cluster_qvotec_get_self_incarnation();
		local_pi_writer = wal.source;
		local_pi_writer_ready = true;
		UT_ASSERT(cluster_pcm_local_pi_record_first_v1(request_base.tag, &wal, &wal));
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &rf_waiting_pi));
		rf_retire_pi = retire;
		native_cv_sleep_hook = rf_finish_pi;
		result = rf_run();
		UT_ASSERT(native_cv_sleep_hook == NULL && !fake_cv_prepared);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &after));
		UT_ASSERT_EQ(after.binding_generation, rf_waiting_pi.binding_generation);
		UT_ASSERT_EQ(after.revision, rf_waiting_pi.revision + retire);
		UT_ASSERT_EQ(result, retire ? RESOURCE_X_APPLY_APPLIED : RESOURCE_X_APPLY_LOCAL_WAIT);
		if (retire && result == RESOURCE_X_APPLY_APPLIED)
			rf_installed(0, 1);
		else {
			UT_ASSERT_EQ(complete_commits, 0);
			UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
						 RESOURCE_X_DELIVERY_ACQUIRE_PREPARED);
		}
		cluster_gcs_block_first_fill_end(&request);
		complete_idle();
	}
}

UT_TEST(test_resident_completion_replay_after_local_write_remote_and_disk)
{
	for (int source = 0; source <= 2; source += 2) {
		ClusterGcsFirstFill request;
		LWLock *content = BufferDescriptorGetContentLock(&request_buf);
		uint64 unknown_before;
		ResourceXApplyResult replay;
		bool remote = source == 2;

		resident_start(&request, 2);
		UT_ASSERT(PageSetLSNOrigin(disk_bytes.data, 0));
		((PageHeader)disk_bytes.data)->pd_checksum
			= pg_checksum_page(disk_bytes.data, request_base.tag.blockNum);
		disk_store();
		UT_ASSERT(rf_prepare(&request, source));
		RESIDENT_REQUIRE_EQ(rf_run(), RESOURCE_X_APPLY_APPLIED);
		rf_installed(source, 1);
		LWLockAcquire(content, LW_EXCLUSIVE);
		PageSetLSNPreserveOrigin(disk_shared.data, 5000);
		UT_ASSERT(PageSetLSNOrigin(disk_shared.data, 2));
		((PageHeader)disk_shared.data)->pd_block_scn = UINT64CONST(144115188075855992);
		disk_shared.data[BLCKSZ - 1] ^= 1;
		pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY);
		LWLockRelease(content);
		unknown_before = cluster_acquire_unknown_lsn_origin_count;
		replay = rf_run();
		UT_ASSERT_EQ(replay,
					 remote ? RESOURCE_X_APPLY_DUPLICATE : RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(cluster_acquire_unknown_lsn_origin_count > unknown_before, !remote);
		UT_ASSERT_EQ(complete_commits, 1);
		UT_ASSERT_EQ(complete_io_calls, 1);
		UT_ASSERT_EQ(ordinary_sends, 1);
		cluster_gcs_block_first_fill_end(&request);
		complete_idle();
	}
}

int
main(void)
{
	setvbuf(stdout, NULL, _IONBF, 0);
	UT_PLAN(16);
	UT_RUN(test_prepared_resident_requires_original_entry_PI_retirement);
	UT_RUN(test_prepared_resident_rechecks_original_completed_output_without_poll);
	UT_RUN(test_prepared_resident_spurious_wake_retains_same_prepared_claim);
	UT_RUN(test_resident_all_read_sources_complete_current_and_retired_PI_once);
	UT_RUN(test_released_unissued_GP_allows_resident_request_wait_and_fill);
	UT_RUN(test_resident_completion_replay_never_copies_or_completes_IO_twice);
	UT_RUN(test_resident_uncovered_PI_preserves_prepared_owner_and_old_bytes);
	UT_RUN(test_resident_storage_error_aborts_only_original_new_input_IO);
	UT_RUN(test_resident_ERROR_after_native_C_rolls_forward_without_abort);
	UT_RUN(test_resident_native_refusals_never_change_old_page_or_publish_C);
	UT_RUN(test_resident_ERROR_before_input_IO_preserves_old_bytes_and_seals_owner);
	UT_RUN(test_resident_ERROR_after_copy_before_I_leaves_unusable_original_IO_error);
	UT_RUN(test_resident_ERROR_after_C_before_IO_end_only_rolls_forward);
	UT_RUN(test_resident_C_real_LMS_callback_and_authenticated_ACK_retire_in_either_order);
	UT_RUN(test_resident_pre_IO_quiet_never_samples_successor_during_real_retirement);
	UT_RUN(test_resident_completion_replay_after_local_write_remote_and_disk);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

/* An unissued resident PI read must retire only its own native reservation.
 * Execute the original ordinary SHARE and cleanup; OS/process events are
 * controlled leaves. No peer decision or current image is manufactured.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "test_cluster_native_resident_lock_fixture.inc"

static void
up_start(void)
{
	rl_start(2, 2);
	pg_atomic_fetch_and_u32(&request_buf.state, ~BM_VALID);
}
static void
up_read(bool wal)
{
	ClusterPcmOwnSnapshot before;
	ClusterPcmLocalPiSnapshotV1 pi;
	PGIOAlignedBlock bytes;
	uint32 state;
	up_start();
	if (wal) {
		rl_pi = local_pi_setup(make_tag(850));
		rl_preserve_pi();
	}
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &before), CLUSTER_PCM_OWN_OK);
	state = pg_atomic_read_u32(&request_buf.state);
	memcpy(bytes.data, disk_shared.data, BLCKSZ);
	UT_ASSERT(!rl_run(NULL));
	UT_ASSERT_EQ(ordinary_panics, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(complete_io_calls, 0);
	UT_ASSERT_EQ(complete_broadcasts, 0);
	UT_ASSERT_EQ(rl_share_locks, 0);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), before.generation);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), before.reservation_token + 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state), state);
	UT_ASSERT(memcmp(bytes.data, disk_shared.data, BLCKSZ) == 0);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT_EQ(request_shared.rings[1].count, 0);
	if (wal) {
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_base.tag, &pi));
		UT_ASSERT(memcmp(&pi, &rl_pi_before, sizeof(pi)) == 0);
	}
	complete_idle();
}
UT_TEST(test_nonvalid_PI_unissued_read_retires_only_its_reservation)
{
	up_read(false);
}
UT_TEST(test_nonvalid_PI_unissued_read_keeps_original_WAL_and_bytes)
{
	up_read(true);
}

static void
up_guard(unsigned field)
{
	ClusterBufmgrFirstFill read = { 0 };
	ClusterPcmOwnEntry before;
	ResourceOwner original;
	BufferTag tag;
	uint8 type;
	uint32 state;
	bool covered = false;
	volatile bool panicked = false;
	up_start();
	read.buf = &request_buf;
	read.owner = CurrentResourceOwner;
	read.resident = true;
	read.backend_id = MyBackendId;
	read.backend_generation = MyProc->cluster_grd_generation;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_begin_grant_reservation_wait(
					 &request_buf, PCM_LOCK_MODE_S, &read.base, &read.token, &covered, NULL),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT(!covered);
	read.pending = true;
	/* A different native/process owner or producer must never be adopted by
	 * the local cleanup just because no wire request was seen. */
	switch (field) {
	case 0:
		pg_atomic_fetch_add_u64(&request_own.generation, 1);
		break;
	case 1:
		pg_atomic_fetch_add_u64(&request_own.reservation_token, 1);
		break;
	case 2:
		request_buf.tag.blockNum++;
		break;
	case 3:
		request_buf.buffer_type = BUF_TYPE_CURRENT;
		break;
	case 4:
		pg_atomic_fetch_or_u32(&request_own.flags, PCM_OWN_FLAG_REVOKING);
		break;
	case 5:
		pg_atomic_write_u64(&request_own.writer_activation_token, 8);
		break;
	case 6:
		pg_atomic_write_u64(&request_own.resource_x_activation_generation, 8);
		break;
	case 7:
		pg_atomic_write_u64(&request_own.delivery_attempt, 8);
		break;
	case 8:
		pg_atomic_write_u64(&request_own.write_io_generation, 1);
		break;
	case 9:
		pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
		break;
	case 10:
		pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_ERROR);
		break;
	case 11:
		pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY);
		break;
	case 12:
		CurrentResourceOwner = NULL;
		break;
	case 13:
		MyProc->cluster_grd_generation++;
		break;
	case 14:
		MyProc->pid++;
		break;
	case 15:
		request_pins = 0;
		break;
	case 16:
		read.base.reservation_token = read.token;
		break;
	case 17:
		read.base.reservation_token = UINT64_MAX;
		break;
	case 18:
		read.base.flags = PCM_OWN_FLAG_GRANT_PENDING;
		break;
	case 19:
		read.base.generation = UINT64_MAX - 1;
		pg_atomic_write_u64(&request_own.generation, read.base.generation);
		break;
	}
	before = request_own;
	tag = request_buf.tag;
	type = request_buf.buffer_type;
	state = pg_atomic_read_u32(&request_buf.state);
	original = read.owner;
	PG_TRY();
	{
		cluster_bufmgr_first_fill_cleanup(&request_buf, &read);
	}
	PG_CATCH();
	{
		panicked = true;
	}
	PG_END_TRY();
	UT_ASSERT(panicked);
	UT_ASSERT_EQ(ordinary_panics, 1);
	UT_ASSERT(read.pending);
	UT_ASSERT(!read.unissued_quiet);
	UT_ASSERT(memcmp(&before, &request_own, sizeof(before)) == 0);
	UT_ASSERT(BufferTagsEqual(&tag, &request_buf.tag));
	UT_ASSERT_EQ(request_buf.buffer_type, type);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state), state);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_io_calls, 0);
	CurrentResourceOwner = original;
	request_pins = 1;
	printf("# unissued PI guard=%u retained=1 REQUEST=0 IO=0\n", field);
	complete_idle();
}
UT_TEST(test_nonvalid_PI_cleanup_rejects_changed_native_and_process_owners)
{
	for (unsigned field = 0; field < 20; field++)
		up_guard(field);
}
UT_TEST(test_nonvalid_PI_foreign_write_wait_cancel_preserves_original_IO)
{
	ClusterPcmOwnEntry before;
	uint32 state;
	/* Non-valid PI with odd write_io_generation is not a valid physical write;
	 * event-based slot wait fails closed immediately without mutating the slot. */
	up_start();
	pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
	pg_atomic_write_u64(&request_own.write_io_generation, 1);
	before = request_own;
	state = pg_atomic_read_u32(&request_buf.state);
	rl_cancel_wait = true;
	UT_ASSERT(!rl_run(NULL));
	UT_ASSERT_EQ(rl_slot_parks, 0);
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(ordinary_panics, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	request_native_unchanged(&before, state);
	UT_ASSERT_EQ(complete_io_calls, 0);
	complete_idle();

	/* Valid PI with an in-progress foreign write parks on the slot CV and
	 * preserves the original IO unchanged when the wait is canceled. */
	rl_start(2, 2);
	pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
	pg_atomic_write_u64(&request_own.write_io_generation, 1);
	before = request_own;
	state = pg_atomic_read_u32(&request_buf.state);
	rl_cancel_wait = true;
	UT_ASSERT(!rl_run(NULL));
	UT_ASSERT_EQ(rl_slot_parks, 1);
	UT_ASSERT_EQ(rl_waits, 0);
	UT_ASSERT_EQ(ordinary_panics, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	request_native_unchanged(&before, state);
	UT_ASSERT_EQ(complete_io_calls, 0);
	complete_idle();
}
/* Schedule a verified DATA receipt and its original physical ACK during the
 * ordinary reader's retry slice. Local PI accounting, admission and native
 * installation run through their production owners. */
static uint64 up_start_token, up_start_generation;
static PGAlignedBlock up_pi_bytes;
static void
up_retire_covered_pi(void)
{
	ClusterPcmLocalPiSnapshotV1 pi;
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;

	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(round->phase, 0);
	UT_ASSERT_EQ(round->highest_attempt_floor, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	if (rl_waits != 1 || cluster_pcm_own_flags_get(0) != 0) {
		printf("# N/PI pre-dispatch pause flags=%u bufmgr_waits=%u REQUESTs=%u\n",
			   cluster_pcm_own_flags_get(0), rl_waits, ordinary_sends);
		pg_re_throw();
	}
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), up_start_token + 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), up_start_generation);
	UT_ASSERT(request_private_pin(BufferDescriptorGetBuffer(&request_buf)) > 0);
	UT_ASSERT(memcmp(up_pi_bytes.data, disk_shared.data, BLCKSZ) == 0);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_buf.tag, &pi));
	UT_ASSERT(memcmp(&pi, &rl_pi_before, sizeof(pi)) == 0);
	MyBackendType = B_LMS;
	request_entry()->resource_x_source_drain.r4_record_generation = 0;
	local_pi_covered = pi_receipt_valid = true;
	pi_storage_receipt_valid = false;
	memset(&pi_receipt_cut, 0, sizeof(pi_receipt_cut));
	pi_ack_cut = pi_receipt_cut;
	pi_ack_available = UINT32_C(1) << cluster_node_id;
	pi_ack_imported = 0;
	UT_ASSERT(cluster_pcm_local_pi_retire_v1(&pi, (const void *)&pi_receipt_fixture, NULL, NULL, 0,
											 pi_acks[cluster_node_id]));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_buf.tag, &pi));
	UT_ASSERT_EQ(pi.first.record_start, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), up_start_generation);
	UT_ASSERT(memcmp(up_pi_bytes.data, disk_shared.data, BLCKSZ) == 0);
	MyBackendType = B_BACKEND;
	ordinary_on_pause = rl_on_wait = NULL;
}
UT_TEST(test_resident_shared_yields_unissued_PI_and_reacquires_after_retirement)
{
	bool refused = false;
	ClusterPcmLocalPiSnapshotV1 pi;
	rl_pi = local_pi_setup(make_tag(850));
	rl_start(2, 2);
	rl_preserve_pi();
	/* Hold an active local source-drain generation so inline PI sealing
	 * legitimately returns LOCAL_WAIT instead of failing closed on the
	 * synthetic non-matching page bytes before retirement. */
	request_entry()->resource_x_source_drain.r4_record_generation = 1;
	up_start_generation = cluster_pcm_own_gen_get(0);
	up_start_token = cluster_pcm_own_reservation_token_get(0);
	memcpy(up_pi_bytes.data, disk_shared.data, BLCKSZ);
	rl_barrier = true;
	UT_ASSERT(!rl_run(&refused) && refused);
	UT_ASSERT_EQ(rl_waits, 1);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), up_start_generation);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), up_start_token + 1);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_buf.tag, &pi));
	UT_ASSERT(memcmp(&pi, &rl_pi_before, sizeof(pi)) == 0);
	UT_ASSERT(memcmp(up_pi_bytes.data, disk_shared.data, BLCKSZ) == 0);
	rl_barrier = false;
	rl_waits = 0;
	up_start_token = cluster_pcm_own_reservation_token_get(0);
	ordinary_on_pause = rl_on_wait = up_retire_covered_pi;
	UT_ASSERT(rl_run(NULL));
	ordinary_on_pause = rl_on_wait = NULL;
	UT_ASSERT_EQ(rl_waits, 1);
	UT_ASSERT_EQ(ordinary_pauses, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(ordinary_panics, 0);
	UT_ASSERT_EQ(prepared_episode.reservation_token, up_start_token + 2);
	UT_ASSERT_EQ(prepared_episode.base_generation, up_start_generation);
	UT_ASSERT_EQ(prepared_episode.path, RESOURCE_X_ACQUIRE_RESIDENT);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_SCUR);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), up_start_generation + 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(complete_broadcasts, 1);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(rl_share_locks, 1);
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	rl_release();
}
int
main(void)
{
	setvbuf(stdout, NULL, _IONBF, 0);
	UT_PLAN(5);
	UT_RUN(test_nonvalid_PI_unissued_read_retires_only_its_reservation);
	UT_RUN(test_nonvalid_PI_unissued_read_keeps_original_WAL_and_bytes);
	UT_RUN(test_nonvalid_PI_cleanup_rejects_changed_native_and_process_owners);
	UT_RUN(test_nonvalid_PI_foreign_write_wait_cancel_preserves_original_IO);
	UT_RUN(test_resident_shared_yields_unissued_PI_and_reacquires_after_retirement);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

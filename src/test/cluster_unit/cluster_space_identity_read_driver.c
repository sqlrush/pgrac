/*-------------------------------------------------------------------------
 *
 * cluster_space_identity_read_driver.c
 *	  Drive the space identity read from a separate backend.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/cluster_space_identity_read_driver.c
 *
 * NOTES
 *	  The native PCM fixture and the PI holder use independent process
 *	  globals.
 *
 *-------------------------------------------------------------------------
 */
#include <unistd.h>
#include "test_cluster_native_resident_lock_fixture.inc"
#include "cluster/cluster_pcm_direct_init.h"
#include "cluster/cluster_block_recovery.h"
#include "cluster/cluster_space_storage.h"
#include "pg_trace.h"
#include "executor/instrument.h"
#include "postmaster/bgwriter.h"
#include "utils/rel.h"

extern bool ignore_checksum_failure;
BufferUsage pgBufferUsage;
int VacuumCostPageHit, VacuumCostPageMiss, VacuumCostBalance;
int64 VacuumPageHit, VacuumPageMiss;
bool VacuumCostActive;
static Buffer ReadBuffer_common(SMgrRelation, char, ForkNumber, BlockNumber, ReadBufferMode,
								BufferAccessStrategy, bool *);
static bool id_mapped;
static SMgrRelationData id_smgr;
static ClusterSpaceIdentityKey id_key;

static SMgrRelation
id_open(RelFileLocator locator, BackendId backend)
{
	UT_ASSERT(RelFileLocatorEquals(locator, id_key.locator) && backend == InvalidBackendId);
	id_smgr.smgr_rlocator.locator = locator;
	id_smgr.smgr_rlocator.backend = backend;
	return &id_smgr;
}

static BufferDesc *
id_alloc(SMgrRelation rel, char persistence, ForkNumber forknum, BlockNumber blockno,
		 BufferAccessStrategy strategy, bool *found, IOContext context)
{
	UT_ASSERT(rel == &id_smgr && persistence == RELPERSISTENCE_PERMANENT && strategy == NULL);
	UT_ASSERT_EQ(forknum, SPACE_FORKNUM);
	UT_ASSERT_EQ(blockno, 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	*found = id_mapped;
	return &request_buf;
}

static bool
id_begin(BufferDesc *buf, ClusterBufmgrFirstFill *read, IOObject object, IOContext context)
{
	ordinary_active = &read->request;
	return cluster_bufmgr_first_fill_begin(buf, read, object, context);
}

static void
id_share(Buffer buffer, int mode)
{
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT_EQ(mode, BUFFER_LOCK_SHARE);
	if (!cluster_bufmgr_pcm_lock_shared(&request_buf, NULL))
		ordinary_report(ERROR);
}

static void
id_unlock(Buffer buffer)
{
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT(LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
	rl_actual_unlock(&request_buf);
	request_pins--;
}

#define smgropen id_open
#define BufferAlloc id_alloc
#define LocalBufferAlloc(...) (ordinary_report(PANIC), (BufferDesc *)NULL)
#define ExtendBufferedRel(...) (ordinary_report(PANIC), InvalidBuffer)
#define ResourceOwnerEnlargeBuffers(owner) ((void)0)
#define IOContextForStrategy(s) IOCONTEXT_NORMAL
#define cluster_bufmgr_should_pcm_track(buf)                                                       \
	cluster_pcm_x_buffer_tag_tracked(&(buf)->tag, cluster_shared_catalog)
#define BufHdrGetBlock(buf) ((Block)BufferBlocks)
#define LocalBufHdrGetBlock(buf) ((Block)NULL)
#define cluster_catalog_stats_buf_hit_inc() ((void)0)
#define cluster_catalog_stats_buf_miss_inc() ((void)0)
#define pgstat_count_io_op(...) ((void)0)
#define pgstat_count_io_op_time(...) ((void)0)
#define pgstat_prepare_io_time() ((instr_time){ 0 })
#define LockBuffer id_share
#define LockBufferForCleanup(...) ordinary_report(PANIC)
#define cluster_bufmgr_first_fill_begin id_begin
#define cluster_bufmgr_pcm_arm_direct_init(...) (ordinary_report(PANIC), false)
#define cluster_bufmgr_pcm_gate_direct_init(...) (ordinary_report(PANIC), false)
#define cluster_bufmgr_pcm_x_writer_activate_target_direct_init(...) ordinary_report(PANIC)
#define TerminateBufferIO(...) ordinary_report(PANIC)
#define smgrread(...) ordinary_report(PANIC)
#define cluster_block_recovery_on_read(...) (ordinary_report(PANIC), false)
#define cluster_block_recovery_checksum_mismatch(...) false
#define cluster_block_io_trace_failed(...) ordinary_report(PANIC)
#undef ereport
#define ereport(level, rest) ordinary_report(level)
#define ReleaseBuffer(buffer)                                                                      \
	do {                                                                                           \
		UT_ASSERT_EQ((buffer), 1);                                                                 \
		request_pins--;                                                                            \
	} while (0)
#include "test_cluster_page_data_identity_buffer.inc"
#undef ReleaseBuffer

static bool
id_wal_ref(ClusterWalSourceRef *ref)
{
	memset(ref, 0, sizeof(*ref));
	ref->claim.identity.system_identifier = id_key.system_identifier;
	ref->claim.database_incarnation = id_key.database_incarnation;
	memcpy(ref->claim.identity.storage_uuid, id_key.storage_uuid, 16);
	return true;
}
#define cluster_wal_thread_current_v2_ref id_wal_ref
#define cluster_wal_thread_restart_v2_ref(ref) false
#define RecoveryInProgress() false
#define smgrexists(rel, forknum) ((rel) == &id_smgr && (forknum) == SPACE_FORKNUM)
#define smgrnblocks(rel, forknum) 2
#define BufferGetBlockNumber(buf) (request_buf.tag.blockNum)
#define UnlockReleaseBuffer id_unlock
#include "test_cluster_page_data_identity_space.inc"

/* The holder fixture runs the actual notice endpoint while this process
 * owns the ordinary PCM S request. Release the grant only on its ACK. */
static int grant_fd = -1;

static bool
id_before_grant(const BufferTag *tag, bool sleep)
{
	char ack = 0;

	if (!sleep && grant_fd >= 0) {
		UT_ASSERT(tag->forkNum == SPACE_FORKNUM && tag->blockNum == 0);
		UT_ASSERT(RelFileLocatorEquals(BufTagGetRelFileLocator(tag), id_key.locator));
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(complete_commits, 0);
		if (write(grant_fd, "S", 1) != 1 || read(grant_fd, &ack, 1) != 1 || ack != 'A')
			ordinary_report(ERROR);
		close(grant_fd);
		grant_fd = -1;
	}
	return false;
}

/* Publish stop after the original REQUEST is on the ring and the entry CV
 * is enrolled. No clock or asynchronous scheduling is needed. */
static bool entered_material_wait;
enum StopCut { NO_STOP, STOP_AT_ENROLLMENT, STOP_ON_WAKE };
static enum StopCut stop_cut;
static unsigned stop_wakes;
static uint64 issued_attempt;

static void
id_publish_stop(void)
{
	UT_ASSERT(fake_cv_prepared && ordinary_sends == 1);
	issued_attempt = ordinary_active->observation.request.assertion_sequence;
	fixture_normal_stop_requested = stop_cut == STOP_AT_ENROLLMENT;
}

static bool
id_wait_for_missing_material(const BufferTag *tag, bool sleep)
{
	UT_ASSERT(BufferTagsEqual(tag, &request_buf.tag));
	if (sleep) {
		if (stop_cut == STOP_ON_WAKE && !fixture_normal_stop_requested) {
			fixture_normal_stop_requested = true;
			stop_wakes++;
			return true; /* The checkpointer's original latch woke this wait. */
		}
		entered_material_wait = true;
		ordinary_report(ERROR); /* Bound the parent and the mandatory-read control. */
	}
	return true;
}

static void
id_bound_required_wait(ConditionVariable *cv, long timeout, uint32 event)
{
	UT_ASSERT(cv == fake_cv_prepared_on && event == WAIT_EVENT_PCM_ACQUIRE_MATERIAL);
	entered_material_wait = true;
	ordinary_report(ERROR); /* End the negative control without sleeping. */
}

static bool
id_stop_read(RelFileNumber relation, uint64 generation, uint64 token, BackendType role, bool warmup,
			 enum StopCut cut)
{
	ClusterBufmgrFirstFill scratch;
	bool withdraw = role == B_CHECKPOINTER && warmup && cut != NO_STOP;
	volatile bool caught = false;
	volatile Buffer result = InvalidBuffer;

	ut_current_failed = 0;
	ordinary_start(&scratch, 0);
	id_key.locator = (RelFileLocator){ 1663, 5, relation };
	InitBufferTag(&request_buf.tag, &id_key.locator, SPACE_FORKNUM, 0);
	request_prepared.common.logical_assertion.resource = request_base.tag = request_buf.tag;
	request_base.generation = generation;
	request_base.reservation_token = token - 1;
	request_token = token;
	pg_atomic_write_u64(&request_own.generation, generation);
	pg_atomic_write_u64(&request_own.reservation_token, token);
	cluster_shared_catalog = true;
	cluster_gcs_block_local_cache = true;
	object_smgr_route = 1;
	MyBackendType = role;
	stop_cut = cut;
	stop_wakes = 0;
	issued_attempt = 0;
	entered_material_wait = fixture_normal_stop_requested = false;
	cluster_pcm_identity_wait_service = warmup ? id_wait_for_missing_material : NULL;
	if (!warmup)
		fake_cv_sleep_hook = id_bound_required_wait;
	ordinary_delivery_transport = id_publish_stop;
	PG_TRY();
	{
		result
			= ReadBufferWithoutRelcache(id_key.locator, SPACE_FORKNUM, 0, RBM_NORMAL, NULL, true);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	cluster_pcm_identity_wait_service = NULL;
	UT_ASSERT_EQ(fixture_normal_stop_requested, cut != NO_STOP);
	UT_ASSERT_EQ(stop_wakes, cut == STOP_ON_WAKE ? 1 : 0);
	UT_ASSERT_EQ(caught, !withdraw);
	UT_ASSERT_EQ(entered_material_wait, !withdraw);
	UT_ASSERT(!BufferIsValid(result));
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_NOT_NULL(request_entry());
	if (request_entry() != NULL) {
		UT_ASSERT(issued_attempt > 0);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.request.assertion_sequence,
					 issued_attempt);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 WAIT_QUIET);
	}
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	UT_ASSERT_EQ(request_pins, withdraw ? 0 : 1); /* ERROR leaves pin to ResourceOwner. */
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state) & (BM_VALID | BM_IO_IN_PROGRESS), 0);
	UT_ASSERT(!fake_cv_prepared && fake_lwlock_depth == 0);
	fprintf(stderr,
			"# SPACE rel=%u gen=" UINT64_FORMAT " token=" UINT64_FORMAT
			" role=%d warmup=%d stop=%d wait=%d error=%d pin=%d failures=%d\n",
			relation, generation, token, role, warmup, cut, entered_material_wait, caught,
			request_pins, ut_current_failed);
	fixture_normal_stop_requested = false;
	return !ut_current_failed;
}

int
main(int argc, char **argv)
{
	ClusterBufmgrFirstFill scratch;
	ClusterSpaceIdentity identity = { 0 }, decoded = { 0 };
	volatile bool acquired = false;
	PGAlignedBlock input;
	uint32 state;
	uint64 token;

	if (argc == 2 && strcmp(argv[1], "stop-warmup") == 0) {
		bool ok = id_stop_read(1249, 3, 4, B_CHECKPOINTER, true, STOP_AT_ENROLLMENT);

		ok &= id_stop_read(2606, 1, 1, B_CHECKPOINTER, true, STOP_ON_WAKE);
		ok &= id_stop_read(1249, 3, 4, B_CHECKPOINTER, false, STOP_AT_ENROLLMENT);
		ok &= id_stop_read(2606, 1, 1, B_CHECKPOINTER, true, NO_STOP);
		ok &= id_stop_read(1249, 3, 4, B_BACKEND, true, STOP_AT_ENROLLMENT);
		return ok ? 0 : 1;
	}
	if ((argc != 2 && argc != 3) || fread(&id_key, sizeof(id_key), 1, stdin) != 1
		|| fread(input.data, BLCKSZ, 1, stdin) != 1)
		return 1;
	id_mapped = strcmp(argv[1], "cold") != 0;
	if (id_mapped && strcmp(argv[1], "mapped") != 0 && strcmp(argv[1], "revoked") != 0)
		return 1;
	if (id_mapped)
		rl_start(strcmp(argv[1], "revoked") == 0 ? 2 : 1, 0);
	else
		ordinary_start(&scratch, 0);
	InitBufferTag(&request_buf.tag, &id_key.locator, SPACE_FORKNUM, 0);
	request_prepared.common.logical_assertion.resource = request_base.tag = request_buf.tag;
	memcpy(disk_bytes.data, input.data, BLCKSZ);
	((PageHeader)disk_bytes.data)->pd_checksum = pg_checksum_page(disk_bytes.data, 0);
	disk_store();
	ordinary_disk_watermark = ((PageHeader)disk_bytes.data)->pd_block_scn;
	object_smgr_route = 1;
	cluster_gcs_block_local_cache = true;
	if (argc == 3) {
		grant_fd = atoi(argv[2]);
		cluster_pcm_identity_wait_service = id_before_grant;
	}
	PG_TRY();
	{
		acquired = cluster_space_relation_read_identity(id_key.locator, &identity);
	}
	PG_CATCH();
	{
		acquired = false;
	}
	PG_END_TRY();
	UT_ASSERT_EQ(grant_fd, -1);
	state = pg_atomic_read_u32(&request_buf.state);
	UT_ASSERT(acquired && request_buf.pcm_state == PCM_STATE_S
			  && request_buf.buffer_type == BUF_TYPE_SCUR);
	UT_ASSERT_EQ(state & (BM_VALID | BM_IO_IN_PROGRESS | BM_IO_ERROR), BM_VALID);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 1);
	UT_ASSERT_EQ(complete_commits, 1);
	UT_ASSERT_EQ(request_pins, 0);
	UT_ASSERT(memcmp(BufferBlocks, disk_bytes.data, BLCKSZ) == 0);
	UT_ASSERT(cluster_space_identity_page_decode(BufferBlocks, BLCKSZ, SPACE_FORKNUM, 0, &id_key,
												 &decoded, &token));
	UT_ASSERT(cluster_space_identity_equal(&identity, &decoded));
	if (ut_current_failed)
		return 1;
	if (fwrite(&request_buf.pcm_state, sizeof(request_buf.pcm_state), 1, stdout) != 1
		|| fwrite(&request_buf.buffer_type, sizeof(request_buf.buffer_type), 1, stdout) != 1
		|| fwrite(BufferBlocks, BLCKSZ, 1, stdout) != 1)
		return 1;
	return fflush(stdout) == 0 ? 0 : 1;
}

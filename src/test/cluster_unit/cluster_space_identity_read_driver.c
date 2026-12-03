/* The native PCM fixture and the PI holder use independent process globals. */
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
static Buffer ReadBuffer_common(SMgrRelation, char, ForkNumber, BlockNumber,
	ReadBufferMode, BufferAccessStrategy, bool *);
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

static void
id_begin(BufferDesc *buf, ClusterBufmgrFirstFill *read, IOObject object, IOContext context)
{
	ordinary_active = &read->request;
	cluster_bufmgr_first_fill_begin(buf, read, object, context);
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
#define cluster_bufmgr_should_pcm_track(buf) cluster_pcm_x_buffer_tag_tracked(&(buf)->tag, cluster_shared_catalog)
#define BufHdrGetBlock(buf) ((Block)BufferBlocks)
#define LocalBufHdrGetBlock(buf) ((Block)NULL)
#define cluster_catalog_stats_buf_hit_inc() ((void)0)
#define cluster_catalog_stats_buf_miss_inc() ((void)0)
#define pgstat_count_io_op(...) ((void)0)
#define pgstat_count_io_op_time(...) ((void)0)
#define pgstat_prepare_io_time() ((instr_time){0})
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
#include "test_cluster_page_data_identity_buffer.inc"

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

int
main(int argc, char **argv)
{
	ClusterBufmgrFirstFill scratch;
	ClusterSpaceIdentity identity = {0}, decoded = {0};
	volatile bool acquired = false;
	PGAlignedBlock input;
	uint32 state;
	uint64 token;

	if (argc != 2 || fread(&id_key, sizeof(id_key), 1, stdin) != 1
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
	PG_TRY();
	{ acquired = cluster_space_relation_read_identity(id_key.locator, &identity); }
	PG_CATCH();
	{ acquired = false; }
	PG_END_TRY();
	state = pg_atomic_read_u32(&request_buf.state);
	UT_ASSERT(acquired && request_buf.pcm_state == PCM_STATE_S && request_buf.buffer_type == BUF_TYPE_SCUR);
	UT_ASSERT_EQ(state & (BM_VALID | BM_IO_IN_PROGRESS | BM_IO_ERROR), BM_VALID);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 1);
	UT_ASSERT_EQ(complete_commits, 1);
	UT_ASSERT_EQ(request_pins, 0);
	UT_ASSERT(memcmp(BufferBlocks, disk_bytes.data, BLCKSZ) == 0);
	UT_ASSERT(cluster_space_identity_page_decode(BufferBlocks, BLCKSZ, SPACE_FORKNUM,
		0, &id_key, &decoded, &token));
	UT_ASSERT(cluster_space_identity_equal(&identity, &decoded));
	if (ut_current_failed)
		return 1;
	if (fwrite(&request_buf.pcm_state, sizeof(request_buf.pcm_state), 1, stdout) != 1
		|| fwrite(&request_buf.buffer_type, sizeof(request_buf.buffer_type), 1, stdout) != 1
		|| fwrite(BufferBlocks, BLCKSZ, 1, stdout) != 1)
		return 1;
	return fflush(stdout) == 0 ? 0 : 1;
}

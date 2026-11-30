/*-------------------------------------------------------------------------
 *
 * test_cluster_undo_header_durability.c
 *	  Crash model for the undo segment header (block zero) byte writes.
 *
 *	  Includes the real cluster_undo_smgr.c with its file primitives routed to
 *	  a page-cache model: pwrite lands in a volatile cache, fsync copies the
 *	  cache to the durable image, and a crash discards the cache.  Links the
 *	  real undo buffer pool and block-zero resident objects so the product
 *	  checkpoint step (cluster_undo_buf_flush_all) runs unmodified.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_undo_header_durability.c
 *
 * NOTES
 *	  pgrac-original file.
 *	  Spec: spec-s9p2-05-instance-and-cluster-recovery.md
 *
 *-------------------------------------------------------------------------
 */
#define USE_PGRAC_CLUSTER 1

#include "postgres.h"

#include <dirent.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "cluster/cluster_conf.h"
#include "cluster/cluster_inject.h"
#include "cluster/cluster_reconfig.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_undo_record_api.h"
#include "cluster/cluster_undo_recovery.h"
#include "cluster/cluster_undo_segment.h"
#include "cluster/cluster_undo_segment_init.h"
#include "cluster/cluster_undo_smgr.h"
#include "cluster/storage/cluster_undo_alloc.h"
#include "cluster/storage/cluster_undo_block0.h"
#include "cluster/storage/cluster_undo_buf.h"
#include "common/file_perm.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/memutils.h"
#include "utils/resowner.h"

#undef printf
#undef fprintf
#undef snprintf
#undef sprintf
#undef vsnprintf
#undef vfprintf
#undef vprintf
#undef vsprintf
#undef strerror
#undef strerror_r

#include "unit_test.h"

UT_DEFINE_GLOBALS();

/* ----- backend globals ----- */
int cluster_node_id = 0;
bool IsUnderPostmaster = false;
BackendType MyBackendType = B_INVALID;
AuxProcType MyAuxProcType = NotAnAuxProcess;
int MyProcPid = 4321;
pg_time_t MyStartTime = 0;
TimestampTz PgStartTime = 100;
TimestampTz MyStartTimestamp = INT64CONST(0x102030405060);
int pg_file_create_mode = 0600;
int pg_dir_create_mode = 0700;
bool data_sync_retry = false;
ResourceOwner CurrentResourceOwner = (ResourceOwner)(uintptr_t)1;
ResourceOwner CurTransactionResourceOwner = NULL;
ResourceOwner TopTransactionResourceOwner = NULL;
ResourceOwner AuxProcessResourceOwner = NULL;
MemoryContext TopMemoryContext = (MemoryContext)(uintptr_t)1;
ClusterConf *ClusterConfShmem = NULL;
int cluster_undo_buffers = 4;
bool cluster_undo_buffer_writeback = false;
int cluster_undo_writeback_boundary_check = CLUSTER_UNDO_WB_CHECK_ON;
int cluster_injection_armed_count = 0;
static uint32 ut_wait_event_info_storage = 0;
uint32 *my_wait_event_info = &ut_wait_event_info_storage;
volatile uint32 InterruptHoldoffCount = 0;
volatile uint32 CritSectionCount = 0;
sigjmp_buf *PG_exception_stack = NULL;
struct ErrorContextCallback *error_context_stack = NULL;

static int error_reports = 0;
static const char *native_header_path;
static LWLock *native_exclusive_lock;
static XLogRecPtr last_flush_lsn;

/* ----- error reporting: count, never accept an unexpected ERROR silently ----- */
bool
errstart(int elevel, const char *domain pg_attribute_unused())
{
	return elevel >= ERROR;
}
bool
errstart_cold(int elevel, const char *domain)
{
	return errstart(elevel, domain);
}
void
errfinish(const char *filename pg_attribute_unused(), int lineno pg_attribute_unused(),
		  const char *funcname pg_attribute_unused())
{
	error_reports++;
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	abort();
}
int
errcode(int sqlerrcode pg_attribute_unused())
{
	return 0;
}
int
errcode_for_file_access(void)
{
	return 0;
}
int
errmsg(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}
int
errmsg_internal(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}
int
errhint(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}
int
errdetail(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}
void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	abort();
}
void
ExceptionalCondition(const char *conditionName, const char *fileName, int lineNumber)
{
	fprintf(stderr, "assertion failed: %s at %s:%d\n", conditionName, fileName, lineNumber);
	abort();
}
int
data_sync_elevel(int elevel)
{
	return data_sync_retry ? elevel : PANIC;
}

/* ----- memory, shmem, locks (single-threaded fixture) ----- */
void *
MemoryContextAlloc(MemoryContext context pg_attribute_unused(), Size size)
{
	return malloc(size);
}
void
pfree(void *pointer)
{
	free(pointer);
}
void
RegisterResourceReleaseCallback(ResourceReleaseCallback callback pg_attribute_unused(),
								void *arg pg_attribute_unused())
{}

static void *shmem_buf = NULL;

void *
ShmemInitStruct(const char *name pg_attribute_unused(), Size size, bool *foundPtr)
{
	if (shmem_buf == NULL) {
		shmem_buf = malloc(size);
		memset(shmem_buf, 0, size);
		*foundPtr = false;
	} else
		*foundPtr = true;
	return shmem_buf;
}
void
LWLockInitialize(LWLock *lock pg_attribute_unused(), int tranche_id pg_attribute_unused())
{}
bool
LWLockAcquire(LWLock *lock, LWLockMode mode)
{
	if (native_header_path != NULL && mode == LW_EXCLUSIVE)
		native_exclusive_lock = lock;
	return true;
}
void
LWLockRelease(LWLock *lock)
{
	if (native_exclusive_lock == lock)
		native_exclusive_lock = NULL;
}
bool
LWLockConditionalAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	return true;
}
bool
LWLockHeldByMe(LWLock *lock)
{
	return native_exclusive_lock == lock;
}
bool
LWLockHeldByMeInMode(LWLock *lock, LWLockMode mode)
{
	return native_exclusive_lock == lock && mode == LW_EXCLUSIVE;
}
void
cluster_shmem_register_region(const ClusterShmemRegion *region pg_attribute_unused())
{}
Size
add_size(Size s1, Size s2)
{
	return s1 + s2;
}
Size
mul_size(Size s1, Size s2)
{
	return s1 * s2;
}
void
cluster_injection_run(const char *name pg_attribute_unused())
{}
bool
cluster_injection_should_skip(const char *name pg_attribute_unused())
{
	return false;
}
void
before_shmem_exit(pg_on_exit_callback function pg_attribute_unused(),
				  Datum arg pg_attribute_unused())
{}

/* ----- seams of the linked pool and block-zero objects (not reached) ----- */
bool
cluster_semantic_normal_start_closed(void)
{
	return false;
}
uint64
GetSystemIdentifier(void)
{
	abort();
}
ClusterR4PrerequisiteSnapshot
cluster_reconfig_r4_prerequisite_snapshot(void)
{
	ClusterR4PrerequisiteSnapshot snapshot;

	memset(&snapshot, 0, sizeof(snapshot));
	snapshot.status = CLUSTER_R4_PREREQUISITE_RF_DEFERRED;
	snapshot.target_node_id = -1;
	return snapshot;
}
bool
cluster_reconfig_r4_publish_ready(
	const ClusterR4PrerequisiteSnapshot *expected pg_attribute_unused())
{
	return false;
}
bool
cluster_undo_block0_current_startup_fenced_owned(void)
{
	return false;
}
void
XLogFlush(XLogRecPtr record)
{
	last_flush_lsn = record;
}
XLogRecPtr
GetFlushRecPtr(TimeLineID *insertTLI)
{
	if (insertTLI)
		*insertTLI = 0;
	return (XLogRecPtr)UINT64CONST(0x7FFFFFFFFFFFFFFF);
}
XLogRecPtr
GetRedoRecPtr(void)
{
	return InvalidXLogRecPtr;
}

/* ----- seams of cluster_undo_smgr.c ----- */
void
cluster_undo_record_note_smgr_open(void)
{}
void
cluster_undo_record_note_smgr_close(void)
{}
void
cluster_undo_record_note_smgr_pread(void)
{}
void
cluster_undo_record_note_smgr_pwrite(void)
{}
ClusterUndoPathIntent
cluster_undo_recovery_intent_for_owner(uint8 owner pg_attribute_unused())
{
	return CLUSTER_UNDO_PATH_RUNTIME_SHARED;
}
int
cluster_undo_recovery_path_resolve_v1(uint8 owner pg_attribute_unused(), uint32 segment, char *buf,
									  size_t buf_size)
{
	int ret = snprintf(buf, buf_size, "model/seg_%u", (unsigned)segment);

	return ret < 0 || (size_t)ret >= buf_size ? -1 : 0;
}
/*
 * A recovery-scoped path resolves only inside the recoverer's process-private
 * scope (cluster_undo_recovery_path_resolve_v1); every other process, the
 * checkpointer included, fails to resolve it.
 */
static bool recovery_scope_active = false;
static int recovery_resolve_calls = 0;

/* The crash model has no shared filesystem. One owner regression exercises
 * the real resident and smgr against two real, independently opened inodes. */
int
cluster_undo_runtime_shared_path_resolve(uint8 owner, uint32 segment, char *buf, size_t len,
										 bool *selected)
{
	*selected = native_header_path != NULL;
	if (native_header_path == NULL || owner != 1 || segment != 1)
		return -1;
	return strlcpy(buf, native_header_path, len) < len ? 0 : -1;
}

int
cluster_undo_path_resolve(ClusterUndoPathIntent intent, uint8 owner_instance, uint32 segment_id,
						  char *buf, size_t buf_size)
{
	int ret;

	if (native_header_path != NULL && intent == CLUSTER_UNDO_PATH_RUNTIME_SHARED)
		return strlcpy(buf, native_header_path, buf_size) < buf_size ? 0 : -1;
	if (intent == CLUSTER_UNDO_PATH_RECOVERY_SHARED) {
		recovery_resolve_calls++;
		if (!recovery_scope_active)
			return -1;
	}
	ret = snprintf(buf, buf_size, "model/seg_%u", (unsigned)segment_id);
	return ret < 0 || (size_t)ret >= buf_size ? -1 : 0;
}
bool
cluster_undo_segment_header_identity_ok(const char *blockbuf pg_attribute_unused(),
										uint32 segment_id pg_attribute_unused(),
										uint8 owner_instance pg_attribute_unused())
{
	return false;
}
void
cluster_undo_segment_allocate(uint32 segment_id pg_attribute_unused(),
							  uint8 owner_instance pg_attribute_unused())
{
	abort();
}
DIR *
AllocateDir(const char *dirname pg_attribute_unused())
{
	abort();
}
int
FreeDir(DIR *dir pg_attribute_unused())
{
	abort();
}

/*
 * Page-cache model of one segment file's block zero.  Segment s of any owner
 * uses model file (s - 1) % 256 + 1, descriptor MODEL_FD_BASE + that index.
 */
#define MODEL_FD_BASE 1000
#define MODEL_SEGMENTS 8

typedef struct ModelFile {
	char cache[BLCKSZ];
	char durable[BLCKSZ];
	int fsyncs;
} ModelFile;

static ModelFile model_files[MODEL_SEGMENTS];
static bool model_fsync_fails = false;

static ModelFile *
model_file(int fd)
{
	int segment = fd - MODEL_FD_BASE;

	if (segment < 1 || segment >= MODEL_SEGMENTS)
		abort();
	return &model_files[segment];
}

/* Existing files start from native header bytes, before any modeled write. */
static void
model_segment_setup(uint32 segment, uint8 owner)
{
	PGAlignedBlock header;
	ModelFile *file = model_file(MODEL_FD_BASE + (int)((segment - 1) % 256 + 1));

	cluster_undo_segment_make_header_bytes(segment, owner, header.data);
	if (!cluster_undo_segment_header_seal(header.data))
		abort();
	memcpy(file->cache, header.data, BLCKSZ);
	memcpy(file->durable, header.data, BLCKSZ);
}

static void
model_reset(void)
{
	memset(model_files, 0, sizeof(model_files));
	for (int i = 1; i < MODEL_SEGMENTS; i++)
		model_segment_setup(i, 1);
	model_fsync_fails = false;
}

/* A crash discards every page that was not fsynced. */
static void
model_crash(void)
{
	for (int i = 0; i < MODEL_SEGMENTS; i++)
		memcpy(model_files[i].cache, model_files[i].durable, BLCKSZ);
}

int
BasicOpenFile(const char *fileName, int fileFlags)
{
	unsigned segment;

	if (native_header_path != NULL)
		return open(fileName, fileFlags);
	if (sscanf(fileName, "model/seg_%u", &segment) != 1 || segment < 1
		|| (segment - 1) % 256 + 1 >= MODEL_SEGMENTS)
		return -1;
	return MODEL_FD_BASE + (int)((segment - 1) % 256 + 1);
}
int
pg_fsync(int fd)
{
	ModelFile *file;

	if (native_header_path != NULL)
		return fsync(fd);
	file = model_file(fd);

	if (model_fsync_fails) {
		errno = EIO;
		return -1;
	}
	memcpy(file->durable, file->cache, BLCKSZ);
	file->fsyncs++;
	return 0;
}
static ssize_t
model_pwrite(int fd, const void *buf, size_t nbytes, off_t offset)
{
	ModelFile *file;

	if (native_header_path != NULL)
		return pwrite(fd, buf, nbytes, offset);
	file = model_file(fd);

	if (offset < 0 || (size_t)offset + nbytes > BLCKSZ)
		abort();
	memcpy(file->cache + offset, buf, nbytes);
	return (ssize_t)nbytes;
}
static ssize_t
model_pread(int fd, void *buf, size_t nbytes, off_t offset)
{
	ModelFile *file;

	if (native_header_path != NULL)
		return pread(fd, buf, nbytes, offset);
	file = model_file(fd);

	if (offset < 0 || (size_t)offset + nbytes > BLCKSZ)
		abort();
	memcpy(buf, file->cache + offset, nbytes);
	return (ssize_t)nbytes;
}
static int
model_close(int fd)
{
	return native_header_path != NULL ? close(fd) : 0;
}
/* A second descriptor of the same model file shares its page cache. */
static int
model_dup(int fd)
{
	(void)model_file(fd);
	return fd;
}

static int native_stat_error;

static int
native_lstat(const char *path, struct stat *st)
{
	if (native_stat_error != 0) {
		errno = native_stat_error;
		return -1;
	}
	return lstat(path, st);
}

#define lstat native_lstat
#undef pg_pwrite
#define pg_pwrite model_pwrite
#undef pg_pread
#define pg_pread model_pread
#define close model_close
#define dup model_dup
#include "../../backend/cluster/storage/cluster_undo_smgr.c"
#undef lstat
#undef dup
#undef close
#undef pg_pwrite
#undef pg_pread

#define STAMP_OFFSET (112 + 7 * 32)

static void
fresh_instance(void)
{
	if (shmem_buf != NULL) {
		free(shmem_buf);
		shmem_buf = NULL;
	}
	model_reset();
	recovery_scope_active = false;
	recovery_resolve_calls = 0;
	cluster_undo_smgr_fd_cache_reset();
	cluster_undo_buf_shmem_init();
}

/* Run the undo checkpoint step; report whether it raised an error. */
static bool
checkpoint_raises(void)
{
	sigjmp_buf local_sigjmp_buf;
	sigjmp_buf *save_exception_stack = PG_exception_stack;
	volatile bool raised = false;

	error_reports = 0;
	if (sigsetjmp(local_sigjmp_buf, 0) == 0) {
		PG_exception_stack = &local_sigjmp_buf;
		cluster_undo_buf_flush_all(true);
	} else
		raised = true;
	PG_exception_stack = save_exception_stack;
	return raised;
}

static void
stamp_bytes(char stamp[32], unsigned char marker)
{
	memset(stamp, marker, 32);
}

/*
 * A header write whose WAL is older than a completed checkpoint's redo point
 * is never replayed: the checkpoint itself must have made it durable.
 */
UT_TEST(test_checkpoint_makes_prior_header_writes_durable)
{
	char stamp[32];

	fresh_instance();
	stamp_bytes(stamp, 0xc3);
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
												   STAMP_OFFSET, stamp, sizeof(stamp)));

	cluster_undo_buf_flush_all(true);
	model_crash();

	UT_ASSERT_EQ(memcmp(model_files[1].durable + STAMP_OFFSET, stamp, sizeof(stamp)), 0);
}

/* A write after the checkpoint stays volatile; redo, not the checkpoint, owns it. */
UT_TEST(test_write_after_checkpoint_is_left_to_the_next_checkpoint)
{
	char first[32];
	char second[32];

	fresh_instance();
	stamp_bytes(first, 0x11);
	stamp_bytes(second, 0x22);
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 2, 1,
												   STAMP_OFFSET, first, sizeof(first)));
	cluster_undo_buf_flush_all(true);
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 2, 1,
												   STAMP_OFFSET, second, sizeof(second)));
	model_crash();
	UT_ASSERT_EQ(memcmp(model_files[2].durable + STAMP_OFFSET, first, sizeof(first)), 0);

	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 2, 1,
												   STAMP_OFFSET, second, sizeof(second)));
	cluster_undo_buf_flush_all(true);
	model_crash();
	UT_ASSERT_EQ(memcmp(model_files[2].durable + STAMP_OFFSET, second, sizeof(second)), 0);
}

/* Several writes to one segment cost one fsync; untouched segments none. */
UT_TEST(test_checkpoint_fsyncs_each_written_segment_once)
{
	char stamp[32];

	fresh_instance();
	stamp_bytes(stamp, 0x33);
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 3, 1,
												   STAMP_OFFSET, stamp, sizeof(stamp)));
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 3, 1,
												   STAMP_OFFSET + 32, stamp, sizeof(stamp)));
	UT_ASSERT_EQ(model_files[3].fsyncs, 0);
	cluster_undo_buf_flush_all(true);
	UT_ASSERT_EQ(model_files[3].fsyncs, 1);
	UT_ASSERT_EQ(model_files[4].fsyncs, 0);
	cluster_undo_buf_flush_all(true);
	UT_ASSERT_EQ(model_files[3].fsyncs, 1);
}

/* The critical-section writer records its write exactly like the plain one. */
UT_TEST(test_precommit_opened_writer_is_covered_by_checkpoint)
{
	char stamp[32];
	int fd;

	fresh_instance();
	stamp_bytes(stamp, 0x44);
	fd = cluster_undo_smgr_header_writer_open(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 5, 1);
	UT_ASSERT(fd >= 0);
	UT_ASSERT(cluster_undo_smgr_header_writer_write(fd, CLUSTER_UNDO_PATH_RUNTIME_SHARED, 5, 1,
													STAMP_OFFSET, stamp, sizeof(stamp)));
	cluster_undo_smgr_header_writer_close(fd);
	UT_ASSERT_EQ(model_files[5].fsyncs, 0);
	cluster_undo_buf_flush_all(true);
	model_crash();
	UT_ASSERT_EQ(memcmp(model_files[5].durable + STAMP_OFFSET, stamp, sizeof(stamp)), 0);
}

/* A failed checkpoint fsync keeps the write pending for the next checkpoint. */
UT_TEST(test_checkpoint_fsync_failure_errors_and_keeps_the_write_pending)
{
	char stamp[32];
	volatile bool caught = false;
	sigjmp_buf local_sigjmp_buf;
	sigjmp_buf *save_exception_stack = PG_exception_stack;

	fresh_instance();
	stamp_bytes(stamp, 0x55);
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 6, 1,
												   STAMP_OFFSET, stamp, sizeof(stamp)));
	data_sync_retry = true;
	model_fsync_fails = true;
	error_reports = 0;
	if (sigsetjmp(local_sigjmp_buf, 0) == 0) {
		PG_exception_stack = &local_sigjmp_buf;
		cluster_undo_buf_flush_all(true);
	} else
		caught = true;
	PG_exception_stack = save_exception_stack;
	data_sync_retry = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(error_reports, 1);

	model_fsync_fails = false;
	cluster_undo_buf_flush_all(true);
	model_crash();
	UT_ASSERT_EQ(memcmp(model_files[6].durable + STAMP_OFFSET, stamp, sizeof(stamp)), 0);
}

/* Without the shared block-zero region there is nothing to record into. */
UT_TEST(test_header_write_without_shared_region_fsyncs_itself)
{
	char stamp[32];
	int saved_buffers = cluster_undo_buffers;

	cluster_undo_buffers = 0;
	fresh_instance();
	stamp_bytes(stamp, 0x66);
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 7, 1,
												   STAMP_OFFSET, stamp, sizeof(stamp)));
	model_crash();
	UT_ASSERT_EQ(memcmp(model_files[7].durable + STAMP_OFFSET, stamp, sizeof(stamp)), 0);
	cluster_undo_buffers = saved_buffers;
}

/*
 * A recovery-scoped header write is synced inside the recoverer's scope and
 * never left to the checkpointer, which cannot resolve that path: after the
 * scope ends the checkpoint neither asks for it nor fails.
 */
UT_TEST(test_recovery_header_write_is_synced_in_its_scope)
{
	char stamp[32];

	fresh_instance();
	model_segment_setup(260, 2);
	stamp_bytes(stamp, 0x77);
	recovery_scope_active = true;
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RECOVERY_SHARED, 260, 2,
												   STAMP_OFFSET, stamp, sizeof(stamp)));
	UT_ASSERT_EQ(model_files[4].fsyncs, 1);
	UT_ASSERT_EQ(memcmp(model_files[4].durable + STAMP_OFFSET, stamp, sizeof(stamp)), 0);

	recovery_scope_active = false;
	cluster_undo_smgr_fd_cache_reset();
	recovery_resolve_calls = 0;
	UT_ASSERT(!checkpoint_raises());
	UT_ASSERT_EQ(recovery_resolve_calls, 0);
	UT_ASSERT_EQ(model_files[4].fsyncs, 1);
}

/* A failed sync in the recoverer's scope fails the write itself. */
UT_TEST(test_recovery_header_sync_failure_fails_the_write)
{
	char stamp[32];

	fresh_instance();
	model_segment_setup(260, 2);
	stamp_bytes(stamp, 0x78);
	recovery_scope_active = true;
	model_fsync_fails = true;
	UT_ASSERT(!cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RECOVERY_SHARED, 260, 2,
													STAMP_OFFSET, stamp, sizeof(stamp)));
	model_fsync_fails = false;
	recovery_scope_active = false;
	cluster_undo_smgr_fd_cache_reset();
	recovery_resolve_calls = 0;
	UT_ASSERT(!checkpoint_raises());
	UT_ASSERT_EQ(recovery_resolve_calls, 0);
}

/*
 * The checkpointer resolves this node's runtime undo and local materialized
 * copies of other owners itself: their writes stay deferred to it.
 */
UT_TEST(test_owned_and_materialized_header_writes_stay_deferred)
{
	char stamp[32];

	fresh_instance();
	model_segment_setup(261, 2);
	stamp_bytes(stamp, 0x79);
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 3, 1,
												   STAMP_OFFSET, stamp, sizeof(stamp)));
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_MATERIALIZED_LOCAL, 261, 2,
												   STAMP_OFFSET, stamp, sizeof(stamp)));
	UT_ASSERT_EQ(model_files[3].fsyncs, 0);
	UT_ASSERT_EQ(model_files[5].fsyncs, 0);
	UT_ASSERT(!checkpoint_raises());
	UT_ASSERT_EQ(model_files[3].fsyncs, 1);
	UT_ASSERT_EQ(model_files[5].fsyncs, 1);
	model_crash();
	UT_ASSERT_EQ(memcmp(model_files[3].durable + STAMP_OFFSET, stamp, sizeof(stamp)), 0);
	UT_ASSERT_EQ(memcmp(model_files[5].durable + STAMP_OFFSET, stamp, sizeof(stamp)), 0);
}

/* The checkpointer resolves a runtime path only for this node's own undo; a
 * write naming another owner's runtime path is synced by its writer. */
UT_TEST(test_runtime_header_write_of_another_owner_is_not_deferred)
{
	char stamp[32];

	fresh_instance();
	model_segment_setup(262, 2);
	stamp_bytes(stamp, 0x7a);
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 262, 2,
												   STAMP_OFFSET, stamp, sizeof(stamp)));
	UT_ASSERT_EQ(model_files[6].fsyncs, 1);
	UT_ASSERT(!checkpoint_raises());
	UT_ASSERT_EQ(model_files[6].fsyncs, 1);
}

/* A process crash rebuilds shared memory; the kernel page cache survives. */
static void
process_crash_restart(void)
{
	free(shmem_buf);
	shmem_buf = NULL;
	cluster_undo_smgr_fd_cache_reset();
	cluster_undo_buf_shmem_init();
}

/*
 * After a process crash restart the checkpoint has lost its record of the
 * crashed run's unsynced header writes.  Redo that finds a stamp already
 * present makes it durable: recorded for the next checkpoint when the
 * checkpointer can resolve the path, fsynced at once inside the recoverer's
 * scope otherwise.  Without that, the end-of-recovery checkpoint passes the
 * record and a power loss drops the stamp.
 */
UT_TEST(test_present_header_after_restart_is_made_durable)
{
	char stamp[32];

	/* The loss being closed: a checkpoint after the restart skips the stamp. */
	fresh_instance();
	stamp_bytes(stamp, 0x7b);
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 3, 1,
												   STAMP_OFFSET, stamp, sizeof(stamp)));
	process_crash_restart();
	UT_ASSERT(!checkpoint_raises());
	model_crash();
	UT_ASSERT(memcmp(model_files[3].durable + STAMP_OFFSET, stamp, sizeof(stamp)) != 0);

	/* Own runtime undo: recorded, then fsynced by the checkpoint. */
	fresh_instance();
	UT_ASSERT(cluster_undo_smgr_write_header_bytes(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 3, 1,
												   STAMP_OFFSET, stamp, sizeof(stamp)));
	process_crash_restart();
	UT_ASSERT(cluster_undo_smgr_header_unchanged_durable(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 3, 1));
	UT_ASSERT_EQ(model_files[3].fsyncs, 0);
	UT_ASSERT(!checkpoint_raises());
	UT_ASSERT_EQ(model_files[3].fsyncs, 1);
	model_crash();
	UT_ASSERT_EQ(memcmp(model_files[3].durable + STAMP_OFFSET, stamp, sizeof(stamp)), 0);

	/* Recovery scope: fsynced at once, never left to the checkpointer. */
	fresh_instance();
	model_segment_setup(260, 2);
	recovery_scope_active = true;
	model_files[4].cache[STAMP_OFFSET] = 0x7b;
	if (!cluster_undo_segment_header_seal(model_files[4].cache))
		abort();
	UT_ASSERT(
		cluster_undo_smgr_header_unchanged_durable(CLUSTER_UNDO_PATH_RECOVERY_SHARED, 260, 2));
	UT_ASSERT_EQ(model_files[4].fsyncs, 1);
	UT_ASSERT_EQ(model_files[4].durable[STAMP_OFFSET], 0x7b);

	/* A failed sync is reported, not skipped. */
	model_fsync_fails = true;
	UT_ASSERT(
		!cluster_undo_smgr_header_unchanged_durable(CLUSTER_UNDO_PATH_RECOVERY_SHARED, 260, 2));
	model_fsync_fails = false;
	recovery_scope_active = false;
}

static bool
resident_flush_refused(ClusterUndoBlock0Pin *pin, const PGAlignedBlock *successor,
					   ClusterTTInventoryFlush *flush)
{
	volatile bool refused = false;

	PG_TRY();
	{
		cluster_undo_block0_flush_sync_inventory(pin, successor->data, 85, false, flush);
	}
	PG_CATCH();
	{
		refused = true;
	}
	PG_END_TRY();
	return refused;
}

typedef enum NativeHeaderFault { REPLACED, DENIED, IO_FAILED, SHORT_FILE } NativeHeaderFault;

static void
check_resident_flush_refusal(NativeHeaderFault fault)
{
	char directory[] = "/tmp/pgrac-undo-header-XXXXXX";
	char path[MAXPGPATH], saved[MAXPGPATH];
	const ClusterUndoBlock0LogicalKey logical = { .owner_instance = 1, .segment_id = 1 };
	const ClusterUndoBlock0ResolvedRoot root
		= { .intent = CLUSTER_UNDO_PATH_RUNTIME_SHARED, .root_id = 1, .root_generation = 7 };
	const ClusterUndoBlock0AuthorityProof proof = { .kind = CLUSTER_UNDO_BLOCK0_LIVE_OWNER,
													.owner_instance = 1,
													.cluster_epoch_present = true,
													.cluster_epoch = 1 };
	ClusterUndoBlock0FrameToken token = { 0 };
	ClusterUndoBlock0Pin pin;
	ClusterTTInventoryFlush flush = { 0 };
	PGAlignedBlock before, replacement, successor, readback;
	char *resident;
	int original_fd, named_fd;

	fresh_instance();
	UT_ASSERT_NOT_NULL(mkdtemp(directory));
	snprintf(path, sizeof(path), "%s/segment", directory);
	snprintf(saved, sizeof(saved), "%s/old", directory);
	cluster_undo_segment_make_header_bytes(1, 1, before.data);
	UT_ASSERT(cluster_undo_segment_header_seal(before.data));
	original_fd = open(path, O_CREAT | O_EXCL | O_RDWR, 0600);
	UT_ASSERT(original_fd >= 0);
	UT_ASSERT_EQ(ftruncate(original_fd, UNDO_SEGMENT_SIZE_BYTES), 0);
	UT_ASSERT_EQ(pwrite(original_fd, before.data, BLCKSZ, 0), BLCKSZ);
	native_header_path = path;
	UT_ASSERT_EQ(cluster_undo_block0_frame_reserve_batch(1, &token), CLUSTER_UNDO_BLOCK0_OK);
	UT_ASSERT_EQ(
		cluster_undo_block0_admit_runtime(&logical, &root, &proof, &token, &pin, &resident),
		CLUSTER_UNDO_BLOCK0_OK);
	cluster_undo_block0_mark_wal_dirty(&pin, 90);
	successor = before;
	((UndoSegmentHeaderData *)successor.data)->wrap_count = 1;
	flush.write.expected.scope.root = root;
	flush.write.expected.scope.owner_instance = 1;
	flush.write.expected.segment_id = 1;
	flush.write.expected.generation = (ClusterUndoBlock0Generation){ true, 1 };
	UT_ASSERT_NOT_NULL(cluster_undo_block0_inventory_pin_image(&pin, &flush.write.expected));

	replacement = before;
	if (fault == REPLACED) {
		UT_ASSERT_EQ(rename(path, saved), 0);
		((UndoSegmentHeaderData *)replacement.data)->tail_block = 17;
		UT_ASSERT(cluster_undo_segment_header_seal(replacement.data));
		named_fd = open(path, O_CREAT | O_EXCL | O_RDWR, 0600);
		UT_ASSERT(named_fd >= 0);
		UT_ASSERT_EQ(ftruncate(named_fd, UNDO_SEGMENT_SIZE_BYTES), 0);
		UT_ASSERT_EQ(pwrite(named_fd, replacement.data, BLCKSZ, 0), BLCKSZ);
		UT_ASSERT_EQ(close(named_fd), 0);
	} else if (fault == SHORT_FILE)
		UT_ASSERT_EQ(ftruncate(original_fd, BLCKSZ), 0);
	else
		native_stat_error = fault == DENIED ? EACCES : EIO;
	UT_ASSERT(resident_flush_refused(&pin, &successor, &flush));
	native_stat_error = 0;
	UT_ASSERT(!flush.written);
	UT_ASSERT_EQ(memcmp(resident, before.data, BLCKSZ), 0);
	UT_ASSERT(pin.observed_generation.known && pin.observed_generation.value == 0);
	UT_ASSERT_EQ(pread(original_fd, readback.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT_EQ(memcmp(before.data, readback.data, BLCKSZ), 0);
	named_fd = open(path, O_RDONLY);
	UT_ASSERT(named_fd >= 0);
	UT_ASSERT_EQ(pread(named_fd, readback.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT_EQ(memcmp(replacement.data, readback.data, BLCKSZ), 0);
	UT_ASSERT_EQ(close(named_fd), 0);

	/* Restore the original inode. A lower requested LSN must still flush
	 * the dirty predecessor's outstanding WAL before installing generation 1. */
	if (fault == REPLACED)
		UT_ASSERT_EQ(rename(saved, path), 0);
	else if (fault == SHORT_FILE)
		UT_ASSERT_EQ(ftruncate(original_fd, UNDO_SEGMENT_SIZE_BYTES), 0);
	last_flush_lsn = InvalidXLogRecPtr;
	cluster_undo_block0_flush_sync(&pin, successor.data, 85, false);
	UT_ASSERT_EQ(last_flush_lsn, 90);
	UT_ASSERT_EQ(pin.observed_generation.value, 1);
	cluster_undo_block0_unpin(&pin);
	UT_ASSERT_NULL(native_exclusive_lock);
	cluster_undo_smgr_fd_cache_reset();
	native_header_path = NULL;
	UT_ASSERT_EQ(close(original_fd), 0);
	UT_ASSERT_EQ(unlink(path), 0);
	UT_ASSERT_EQ(rmdir(directory), 0);
}

UT_TEST(test_replaced_file_refuses_resident_flush_and_keeps_wal_debt)
{
	check_resident_flush_refusal(REPLACED);
}

UT_TEST(test_unverified_file_refuses_resident_flush_and_keeps_wal_debt)
{
	check_resident_flush_refusal(DENIED);
	check_resident_flush_refusal(IO_FAILED);
	check_resident_flush_refusal(SHORT_FILE);
}

int
main(void)
{
	UT_PLAN(13);
	UT_RUN(test_unverified_file_refuses_resident_flush_and_keeps_wal_debt);
	UT_RUN(test_replaced_file_refuses_resident_flush_and_keeps_wal_debt);
	UT_RUN(test_checkpoint_makes_prior_header_writes_durable);
	UT_RUN(test_write_after_checkpoint_is_left_to_the_next_checkpoint);
	UT_RUN(test_checkpoint_fsyncs_each_written_segment_once);
	UT_RUN(test_precommit_opened_writer_is_covered_by_checkpoint);
	UT_RUN(test_checkpoint_fsync_failure_errors_and_keeps_the_write_pending);
	UT_RUN(test_header_write_without_shared_region_fsyncs_itself);
	UT_RUN(test_recovery_header_write_is_synced_in_its_scope);
	UT_RUN(test_recovery_header_sync_failure_fails_the_write);
	UT_RUN(test_owned_and_materialized_header_writes_stay_deferred);
	UT_RUN(test_runtime_header_write_of_another_owner_is_not_deferred);
	UT_RUN(test_present_header_after_restart_is_made_durable);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

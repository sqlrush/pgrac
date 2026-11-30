/* The replay caller and the allocator share one actual cluster_fs namespace. */
#include "postgres.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/transam.h"
#include "access/xlog.h"
#include "catalog/catalog.h"
#include "catalog/pg_class.h"
#include "catalog/pg_tablespace_d.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_cold_recovery.h"
#include "cluster/cluster_inject.h"
#include "cluster/cluster_mrp.h"
#include "cluster/cluster_write_fence.h"
#include "cluster/storage/cluster_drop_witness.h"
#include "cluster/storage/cluster_shared_fs.h"
#include "cluster/storage/cluster_smgr.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "storage/sync.h"
#include "utils/memutils.h"
#include "test_cluster_drop_crash_files.h"

static char drop_root[MAXPGPATH];
static RelFileLocator next_candidate;
static bool coupled_candidate;
static volatile uint32 drop_interrupt_holdoff, drop_cancel_holdoff, drop_crit_section;
static const char *failed_unlink_path;
unsigned drop_files_unlink_attempts;

void
drop_files_set_unlink_fault(const char *path)
{
	failed_unlink_path = path;
}

static int
drop_unlink(const char *path)
{
	drop_files_unlink_attempts++;
	if (failed_unlink_path != NULL && strcmp(path, failed_unlink_path) == 0) {
		errno = EACCES;
		return -1;
	}
	return unlink(path);
}

/* All temporary allocations here use libc or the frontend allocator. */
static MemoryContext
drop_switch_context(MemoryContext context)
{
	return context;
}

static void
drop_report(int level)
{
	if (level >= ERROR)
		pg_re_throw();
}

/* The fixture is the exclusive cold writer. A checkpoint unlink request
 * would let a later allocation reuse MAIN while the failed thread can replay. */
static bool
drop_forget(const FileTag *tag, SyncRequestType type, bool retry)
{
	if (type != SYNC_FORGET_REQUEST || !retry || tag->forknum == MAIN_FORKNUM)
		abort();
	return true;
}

/* Standalone VFDs are POSIX descriptors. Memory uses the frontend library's
 * allocator, and the caller owns the error stack as in the SIDE fixtures. */
#undef ereport
#define ereport(level, ...) drop_report(level)
#define cluster_shared_data_dir drop_root_pointer
static char *drop_root_pointer = drop_root;
#define pg_fsync fsync
#define PathNameOpenFile(path, flags) open(path, flags, 0600)
#define FileTruncate(fd, size, event) ftruncate(fd, size)
#define FileClose(fd) ((void) close(fd))
#define CurrentMemoryContext NULL
#define TopMemoryContext NULL
#define MemoryContextSwitchTo drop_switch_context
#define palloc0(size) calloc(1, size)
#define pfree free
#define pstrdup strdup
#define io_direct_flags 0
#define enableFsync true
#define cluster_cold_replay_window_active_v1() true
#define cluster_shared_catalog true
#define cluster_shared_config true
#undef CLUSTER_INJECTION_POINT
#define CLUSTER_INJECTION_POINT(name) ((void) 0)

#define unlink(path) drop_unlink(path)
#include "../../backend/cluster/storage/cluster_shared_fs_sharedfs.c"
#undef unlink

/* Run the witness storage owner on the same root and original checksummed
 * SPACE pages as the recovery subprocess. */
#include "storage/bufpage.h"
#include "storage/checksum.h"
#include "storage/checksum_impl.h"
#define cluster_shared_fs_get_active_ops() (&cluster_shared_fs_sharedfs_ops)
#define DataChecksumsEnabled() true
#include "../../backend/cluster/storage/cluster_drop_witness.c"
#undef DataChecksumsEnabled

/* Bind the original smgr's dispatch to its actual cluster_fs implementations.
 * No normal-commit owner or open-handle cache exists on this cold restart. */
#define InterruptHoldoffCount drop_interrupt_holdoff
#define QueryCancelHoldoffCount drop_cancel_holdoff
#define CritSectionCount drop_crit_section
#define CopyErrorData() ((ErrorData *) (abort(), NULL))
#define FlushErrorState() abort()
#define ThrowErrorData(data) abort()
#define FreeErrorData(data) abort()
#define cluster_shared_fs_exists cluster_shared_fs_sharedfs_exists
#define cluster_shared_fs_open_existing cluster_shared_fs_sharedfs_open_existing
#define cluster_shared_fs_truncate cluster_shared_fs_sharedfs_truncate
#define cluster_shared_fs_unlink cluster_shared_fs_sharedfs_unlink
#define cluster_shared_fs_close cluster_shared_fs_sharedfs_close
#define RegisterSyncRequest drop_forget
#define cluster_smgr_user_relations true
#define cluster_shared_storage_backend CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS
#define cluster_write_fence_reject_if_fenced(op) ((void) 0)
#define cluster_mrp_standby_shared_write_gate(op) ((void) 0)
#define IsBinaryUpgrade false
#define cluster_ko_shared_pending_drop_v2(loc, completion) (abort(), false)
#define cluster_ko_shared_native_drop_deferred_v2(loc) (abort(), false)
#include "../../backend/cluster/storage/cluster_smgr.c"

/* Force consecutive candidates through the actual catalog allocation loop.
 * The coupled case represents a pg_class index miss at the supplied OID. */
static Oid
drop_candidate(bool coupled)
{
	if (coupled != coupled_candidate || next_candidate.relNumber == InvalidRelFileNumber)
		abort();
	return next_candidate.relNumber++;
}

#undef BackendIdForTempRelations
#define BackendIdForTempRelations() (abort(), InvalidBackendId)
#undef CHECK_FOR_INTERRUPTS
#define CHECK_FOR_INTERRUPTS() ((void) 0)
#define MyDatabaseId next_candidate.dbOid
#define MyDatabaseTableSpace next_candidate.spcOid
#define GetNewOidWithIndex(rel, idx, att) drop_candidate(true)
#define GetNewObjectId() drop_candidate(false)
#include "test_cluster_drop_crash_allocator.inc"

bool
drop_files_setup(const char *root)
{
	struct stat st;

	return root != NULL && root[0] == '/' && stat(root, &st) == 0 && S_ISDIR(st.st_mode)
		&& strlcpy(drop_root, root, sizeof(drop_root)) < sizeof(drop_root);
}

bool
drop_files_path(RelFileLocator locator, ForkNumber fork, char path[MAXPGPATH])
{
	char *full = cluster_shared_fs_sharedfs_relpath(locator, fork);
	bool fits = strlcpy(path, full, MAXPGPATH) < MAXPGPATH;

	free(full);
	return fits;
}

bool
drop_files_seed(RelFileLocator locator)
{
	for (ForkNumber fork = MAIN_FORKNUM; fork <= MAX_FORKNUM; fork++) {
		char path[MAXPGPATH];
		int fd;
		bool ok;
		uint32 marker[2] = { locator.relNumber, (uint32)fork };

		if (!drop_files_path(locator, fork, path))
			return false;
		cluster_shared_fs_sharedfs_ensure_parent(path);
		fd = open(path, O_CREAT | O_EXCL | O_RDWR, 0600);
		if (fd < 0)
			return false;
		ok = ftruncate(fd, (fork == SPACE_FORKNUM ? 2 : 1) * (off_t) BLCKSZ) == 0
			&& pwrite(fd, marker, sizeof(marker), 0) == sizeof(marker) && fsync(fd) == 0;
		if (close(fd) != 0 || !ok)
			return false;
	}
	return true;
}

bool
drop_files_exists(RelFileLocator locator, ForkNumber fork)
{
	return cluster_shared_fs_sharedfs_exists(locator, fork);
}

bool
drop_files_sync(RelFileLocator locator)
{
	return cluster_shared_fs_sharedfs_sync_drop_result(locator);
}

RelFileNumber
drop_files_allocate(RelFileLocator start, bool coupled)
{
	RelationData catalog;

	next_candidate = start;
	coupled_candidate = coupled;
	return GetNewRelFileNumber(start.spcOid, coupled ? &catalog : NULL, RELPERSISTENCE_PERMANENT);
}

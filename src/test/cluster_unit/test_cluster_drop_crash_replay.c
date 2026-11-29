/* The selected XACT calls the original foreign SPACE and native delete entries.
 * Standalone backend handles point at the same files as the SPACE installer
 * and the catalog allocator. The regular (non-cold) redo path is unreachable.
 */
#include "postgres.h"

#include <sys/stat.h>
#include "access/xact.h"
#include "access/xlogutils.h"
#include "cluster/cluster_cold_recovery.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_ko.h"
#include "cluster/cluster_space_storage.h"
#include "cluster/cluster_space_recovery.h"
#include "cluster/cluster_undo_recovery.h"
#include "cluster/cluster_wal_thread.h"
#include "cluster/storage/cluster_shared_fs.h"
#include "cluster/storage/cluster_smgr.h"
#include "storage/md.h"
#include "storage/smgr.h"
#include "utils/memutils.h"
#include "test_cluster_drop_crash_replay.h"
#include "test_cluster_drop_crash_files.h"
#include "test_cluster_drop_crash_space.h"

static ClusterSpaceIdentityKey restart_key;
static SMgrRelationData handle;
unsigned drop_crash_native_calls, drop_crash_sync_calls;

void
drop_crash_replay_begin(const ClusterSpaceIdentityKey *key)
{
	restart_key = *key;
	drop_crash_native_calls = drop_crash_sync_calls = 0;
}

static bool
restart_source(ClusterWalSourceRef *ref)
{
	memset(ref, 0, sizeof(*ref));
	ref->claim.identity.origin_thread_id = 1;
	ref->claim.identity.system_identifier = restart_key.system_identifier;
	ref->claim.database_incarnation = restart_key.database_incarnation;
	memcpy(ref->claim.identity.storage_uuid, restart_key.storage_uuid, 16);
	return true;
}

static SMgrRelation
open_target(RelFileLocator locator, BackendId backend)
{
	if (backend != InvalidBackendId || !RelFileLocatorEquals(locator, restart_key.locator))
		abort();
	handle.smgr_rlocator = (RelFileLocatorBackend){locator, backend};
	return &handle;
}

static BlockNumber
target_blocks(SMgrRelation rel, ForkNumber fork)
{
	char path[MAXPGPATH];
	struct stat st;

	if (!drop_files_path(rel->smgr_rlocator.locator, fork, path) || stat(path, &st) != 0)
		return InvalidBlockNumber;
	/* A partial last page must not read as an empty reservation. */
	return (st.st_size + BLCKSZ - 1) / BLCKSZ;
}

static void
unlink_targets(SMgrRelation *rels, int count, bool redo)
{
	drop_crash_before_delete();
	if (count != 1 || !redo || rels[0] != &handle)
		abort();
	drop_crash_native_calls++;
	if (!drop_files_remove(rels[0]->smgr_rlocator.locator))
		pg_re_throw();
}

static bool
sync_target(RelFileLocator locator)
{
	if (!drop_files_sync(locator))
		return false;
	drop_crash_sync_calls++;
	return true;
}

static const ClusterSharedFsOps storage_ops = { .id = CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS };
#define cluster_shared_fs_get_active_ops() (&storage_ops)
#define cluster_shared_fs_sharedfs_sync_drop_result sync_target
#define cluster_space_recovery_cold_drop_already_v1 drop_crash_space_already
#define cluster_enabled true
#define cluster_shared_config true
#define cluster_node_id 0
#define cluster_recmerge_apply_foreign true
#define RecoveryInProgress() true
#define cluster_cold_replay_window_active_v1() true
#define cluster_wal_thread_restart_v2_ref restart_source
#define cluster_wal_thread_current_v2_ref(ref) (abort(), false)
#define smgropen open_target
#define smgrrelease(rel) ((void)(rel))
#define smgrclose(rel) ((void)(rel))
#define smgrexists(rel, fork) drop_files_exists((rel)->smgr_rlocator.locator, fork)
#define smgrnblocks target_blocks
#define smgrdounlinkall unlink_targets
#define XLogDropRelation(loc, fork) ((void)(loc), (void)(fork))
#define palloc malloc
#define palloc0(bytes) calloc(1, bytes)
#define pfree free

/* Cold ALREADY owns no live buffer or cached prepared entry. */
#define cluster_space_drop_finish(state) do { \
	if ((state)->count != 0 || (state)->published) abort(); \
	free(state); \
} while (0)
#define space_drop_prepare_replay(change, key) (abort(), (ClusterSpaceTruncateState *)NULL)
#define space_structure_publish(entry, end) abort()
#define MarkBufferDirty(buffer) abort()
#define XLogFlush(end) abort()
#include "test_cluster_drop_crash_native.inc"

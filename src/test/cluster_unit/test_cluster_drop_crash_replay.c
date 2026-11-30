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
#include "cluster/storage/cluster_drop_witness.h"
#include "cluster/storage/cluster_shared_fs.h"
#include "cluster/storage/cluster_smgr.h"
#include "storage/md.h"
#include "storage/smgr.h"
#include "utils/memutils.h"
#include "test_cluster_drop_crash_replay.h"
#include "test_cluster_drop_crash_files.h"
#include "test_cluster_drop_crash_space.h"

static ClusterSpaceIdentityKey restart_key;
static SMgrRelationData handles[2];
static unsigned handle_count, sync_mask, live_space_mask;
unsigned drop_crash_native_calls, drop_crash_sync_calls;

void
drop_crash_replay_begin(const ClusterSpaceIdentityKey *key, const RelFileLocator *targets,
						unsigned count)
{
	if (!count || count > lengthof(handles))
		abort();
	restart_key = *key;
	handle_count = count;
	sync_mask = live_space_mask = 0;
	memset(handles, 0, sizeof(handles));
	for (unsigned i = 0; i < count; i++) {
		handles[i].smgr_rlocator = (RelFileLocatorBackend){targets[i], InvalidBackendId};
		handles[i].smgr_which = CLUSTER_SMGR_SMGRSW_INDEX;
		if (drop_files_exists(targets[i], SPACE_FORKNUM))
			live_space_mask |= 1u << i;
	}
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
	if (backend == InvalidBackendId)
		for (unsigned i = 0; i < handle_count; i++)
			if (RelFileLocatorEquals(locator, handles[i].smgr_rlocator.locator))
				return &handles[i];
	abort();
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
drop_buffers(SMgrRelation *rels, int count)
{
	int found = 0;

	drop_crash_before_delete();
	for (unsigned i = 0; i < handle_count; i++)
		if (live_space_mask & (1u << i)) {
			if (found >= count || rels[found++] != &handles[i])
				abort();
		}
	if (found == 0 || found != count)
		abort();
	drop_crash_native_calls++;
}

static bool
sync_target(RelFileLocator locator)
{
	unsigned index = open_target(locator, InvalidBackendId) - handles;

	if ((sync_mask & (1u << index)) != 0 || !drop_files_sync(locator))
		return false;
	sync_mask |= 1u << index;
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
#define XLogDropRelation(loc, fork) ((void)(loc), (void)(fork))
#define palloc malloc
#define palloc0(bytes) calloc(1, bytes)
#define pfree free

/* Execute smgr.c's complete dispatcher. The cold fixture has no cached
 * descriptors, resident relation buffers, online KO handoff or CR pool. */
static void
close_fork(SMgrRelation rel, ForkNumber fork)
{
	if (rel != open_target(rel->smgr_rlocator.locator, InvalidBackendId)
		|| fork < MAIN_FORKNUM || fork > MAX_FORKNUM)
		abort();
}

static const struct {
	void (*smgr_close)(SMgrRelation, ForkNumber);
	void (*smgr_unlink)(RelFileLocatorBackend, ForkNumber, bool);
} smgrsw[] = { [CLUSTER_SMGR_SMGRSW_INDEX] = { close_fork, cluster_smgr_unlink } };

#define smgrdounlinkall drop_crash_smgrdounlinkall
#define DropRelationsAllBuffers drop_buffers
#define CacheInvalidateSmgr(loc) ((void)(loc))
#define cluster_ko_shared_native_prepare_drop_v2(loc) false
#define cluster_ko_shared_native_drop_buffers_released_v2(loc) ((void)(loc))
#define cluster_ko_shared_native_drop_deferred_v2(loc) (abort(), false)
#define cluster_smgr_invalidate_unlink_pending(loc) ((void)(loc))
#define CLUSTER_INJECTION_POINT(name) ((void)0)
#define cluster_injection_should_skip(name) false
#define cluster_cr_pool_rel_generation_enabled() false
#define cluster_cr_pool_unlink_locator(loc) ((void)(loc))
#define cluster_cr_pool_bump_epoch() ((void)0)
#include "test_cluster_ko_unlink.inc"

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

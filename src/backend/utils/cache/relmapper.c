/*-------------------------------------------------------------------------
 *
 * relmapper.c
 *	  Catalog-to-filenumber mapping
 *
 * For most tables, the physical file underlying the table is specified by
 * pg_class.relfilenode.  However, that obviously won't work for pg_class
 * itself, nor for the other "nailed" catalogs for which we have to be able
 * to set up working Relation entries without access to pg_class.  It also
 * does not work for shared catalogs, since there is no practical way to
 * update other databases' pg_class entries when relocating a shared catalog.
 * Therefore, for these special catalogs (henceforth referred to as "mapped
 * catalogs") we rely on a separately maintained file that shows the mapping
 * from catalog OIDs to filenumbers.  Each database has a map file for
 * its local mapped catalogs, and there is a separate map file for shared
 * catalogs.  Mapped catalogs have zero in their pg_class.relfilenode entries.
 *
 * Relocation of a normal table is committed (ie, the new physical file becomes
 * authoritative) when the pg_class row update commits.  For mapped catalogs,
 * the act of updating the map file is effectively commit of the relocation.
 * We postpone the file update till just before commit of the transaction
 * doing the rewrite, but there is necessarily a window between.  Therefore
 * mapped catalogs can only be relocated by operations such as VACUUM FULL
 * and CLUSTER, which make no transactionally-significant changes: it must be
 * safe for the new file to replace the old, even if the transaction itself
 * aborts.  An important factor here is that the indexes and toast table of
 * a mapped catalog must also be mapped, so that the rewrites/relocations of
 * all these files commit in a single map file update rather than being tied
 * to transaction commit.
 *
 * Portions Copyright (c) 1996-2023, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/backend/utils/cache/relmapper.c
 *
 *-------------------------------------------------------------------------
 */

/*
 * ============================================================
 * PGRAC MODIFICATIONS
 *
 * Modified by: SqlRush <sqlrush@gmail.com>
 *
 * What changed:
 *   - Added a single hook call inside write_relmap_file() (the
 *     SOURCE side, alongside CacheInvalidateRelmap()) to mirror
 *     relation-map updates across cluster instances.  The hook body
 *     itself is a stub at Stage 2.7 (only bumps the cross-instance
 *     broadcast STUB counter); spec-2.27 SI Broadcaster will turn
 *     it into a real wire send.
 *
 *   - perform_relmap_update() commits through the shared relmap
 *     AUTHORITY under cluster.shared_catalog=on (the pending/publish
 *     protocol: cluster_perform_relmap_update stages pre-commit,
 *     AtEOXact_ClusterRelmapPublish publishes + invalidates
 *     post-commit, AtAbort_ClusterRelmapPending discards on abort).
 *     The earlier interim fail-closed gate in RelationMapUpdateMap()
 *     is gone: mapped-catalog rewrites (VACUUM FULL / CLUSTER /
 *     REINDEX of mapped rels) are supported cluster-wide.
 *     Spec: spec-6.14-shared-catalog-single-authority.md (D5, §3.2).
 *
 *   - read_relmap_file() reads the shared relmap AUTHORITY instead of
 *     the local pg_filenode.map under cluster.shared_catalog=on
 *     (cluster_read_relmap_from_authority below): readers adopt the
 *     authority's COMMITTED image only (INV-14-7), fail-closed 53RB0
 *     when no trustworthy authority exists — never the stale local
 *     file.  Local map files are no longer read (AD-001: no local
 *     persistent map); relmap_redo still writes them (harmless, and
 *     keeps off-mode/PITR semantics byte-identical).
 *     Spec: spec-6.14-shared-catalog-single-authority.md (D5, §3.2).
 *
 *   - History note: Hardening v1.0.0 (2026-05-09 pre-ship F3) moved
 *     the hook from RelationMapInvalidate() (the sinval RECEIVE
 *     callback) to write_relmap_file() source side to avoid
 *     cross-instance re-broadcast amplification when peers receive
 *     a relmap inval and run the local reload callback.  Hardening
 *     v1.0.1 (2026-05-09 post-ship F4) refreshed this header text
 *     after v1.0.0 amend — earlier copy still said
 *     "inside RelationMapInvalidate()" by mistake.
 *
 * Why:
 *   - PG sinval is process-local on its own.  When two cluster
 *     instances each have a backend with shared / per-database map
 *     files cached, the local RelationMapInvalidate path only
 *     reloads the calling backend's copy.  spec-2.7 §2.4 wires the
 *     boundary now so that spec-2.27 can flip the stub to real
 *     without touching this PG-original file again (per AD-001
 *     Option C "wire boundaries early, activate late" pattern).
 *
 * IMPORTANT — critical section forward-contract (Hardening v1.0.1 F2 / L93):
 *   write_relmap_file() enters START_CRIT_SECTION() at line ~1012;
 *   the hook call sits inside that critical section (line ~1048,
 *   right after CacheInvalidateRelmap()).  The current stub body
 *   is nofail (atomic counter add only) — safe inside crit section.
 *   spec-2.27 ACTIVATION CONSTRAINT: hook body must remain
 *   nofail/nonblocking inside START_CRIT_SECTION;the actual SI
 *   Broadcaster send + peer ack MUST happen outside the critical
 *   section (post-commit callback / aux process drain shmem queue).
 *   ANY ereport(ERROR) / palloc-failure / wait inside crit section
 *   is upgraded to PANIC by PG core (CLAUDE.md rule 16).  spec-2.27
 *   drafter MUST design queue+drain pattern, not "just change hook
 *   body to call SI Broadcaster directly".
 *
 * Spec: spec-2.7-smgr-cluster-2node-concurrent-open.md (v0.2 frozen
 *       2026-05-09;Q2 v0.2 `bool shared` sig + Hardening v1.0.0 F3
 *       source-side relocation + Hardening v1.0.1 F4 stale text fix
 *       + L93 critical-section-hook-must-nofail-enqueue forward-contract).
 * ============================================================
 */
#include "postgres.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/xact.h"
#include "access/xlog.h"
#include "access/xloginsert.h"
#include "catalog/catalog.h"
#include "catalog/pg_tablespace.h"
#include "catalog/storage.h"
#include "common/relmap.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "storage/fd.h"
#include "storage/lwlock.h"
#include "utils/inval.h"
#include "utils/relmapper.h"

#ifdef USE_PGRAC_CLUSTER
#include "cluster/cluster_control_native_files.h"
#include "cluster/cluster_guc.h"		  /* cluster_enabled + cluster_smgr_user_relations */
#include "cluster/cluster_inject.h"	  /* crash-window test levers (D5) */
#include "cluster/cluster_mode.h"		  /* cluster_peer_mode_enabled (D5) */
#include "cluster/cluster_relmap_authority.h" /* shared relmap authority (D5) */
#include "cluster/cluster_relmap_control.h"
#include "cluster/cluster_cf_enqueue.h"
#include "cluster/cluster_relmap_lock.h"  /* singleton relmap X lock (D5) */
#include "cluster/cluster_relmap_owner.h" /* immutable producer identity */
#include "cluster/cluster_relmap_retention_runtime.h"
#include "cluster/cluster_sinval.h"		  /* cross-node inval ack barrier (2.39) */
#include "cluster/storage/cluster_smgr.h" /* cluster_smgr_invalidate_relmap */
#include "postmaster/interrupt.h"
#include "storage/sinval.h"				  /* SendSharedInvalidMessages */
#include "utils/memutils.h"
#endif


/*
 * The map file is critical data: we have no automatic method for recovering
 * from loss or corruption of it.  We use a CRC so that we can detect
 * corruption.  Since the file might be more than one standard-size disk
 * sector in size, we cannot rely on overwrite-in-place. Instead, we generate
 * a new file and rename it into place, atomically replacing the original file.
 *
 * Entries in the mappings[] array are in no particular order.  We could
 * speed searching by insisting on OID order, but it really shouldn't be
 * worth the trouble given the intended size of the mapping sets.
 */
#define RELMAPPER_FILENAME		"pg_filenode.map"
#define RELMAPPER_TEMP_FILENAME	"pg_filenode.map.tmp"

/*
 * State for serializing local and shared relmappings for parallel workers
 * (active states only).  See notes on active_* and pending_* updates state.
 */
typedef struct SerializedActiveRelMaps
{
	RelMapFile	active_shared_updates;
	RelMapFile	active_local_updates;
} SerializedActiveRelMaps;

/*
 * The currently known contents of the shared map file and our database's
 * local map file are stored here.  These can be reloaded from disk
 * immediately whenever we receive an update sinval message.
 */
static RelMapFile shared_map;
static RelMapFile local_map;

/*
 * We use the same RelMapFile data structure to track uncommitted local
 * changes in the mappings (but note the magic and crc fields are not made
 * valid in these variables).  Currently, map updates are not allowed within
 * subtransactions, so one set of transaction-level changes is sufficient.
 *
 * The active_xxx variables contain updates that are valid in our transaction
 * and should be honored by RelationMapOidToFilenumber.  The pending_xxx
 * variables contain updates we have been told about that aren't active yet;
 * they will become active at the next CommandCounterIncrement.  This setup
 * lets map updates act similarly to updates of pg_class rows, ie, they
 * become visible only at the next CommandCounterIncrement boundary.
 *
 * Active shared and active local updates are serialized by the parallel
 * infrastructure, and deserialized within parallel workers.
 */
static RelMapFile active_shared_updates;
static RelMapFile active_local_updates;
static RelMapFile pending_shared_updates;
static RelMapFile pending_local_updates;


/* non-export function prototypes */
static void apply_map_update(RelMapFile *map, Oid relationId,
							 RelFileNumber fileNumber, bool add_okay);
static void merge_map_updates(RelMapFile *map, const RelMapFile *updates,
							  bool add_okay);
static void load_relmap_file(bool shared, bool lock_held);
static void read_relmap_file(RelMapFile *map, char *dbpath, bool lock_held,
							 int elevel, Oid dbid, Oid tsid);
static void write_relmap_file(RelMapFile *newmap, bool write_wal,
							  bool send_sinval, bool preserve_files,
							  Oid dbid, Oid tsid, const char *dbpath);
static void perform_relmap_update(bool shared, const RelMapFile *updates);
#ifdef USE_PGRAC_CLUSTER
static void cluster_copy_relmap_from_control(Oid dbid, Oid tsid, char *srcdbpath, char *dstdbpath,
											 Oid srcdbid, Oid srctsid);
static bool relmap_control_update_batch_v2(bool is_parallel_worker);
#endif


/*
 * RelationMapOidToFilenumber
 *
 * The raison d' etre ... given a relation OID, look up its filenumber.
 *
 * Although shared and local relation OIDs should never overlap, the caller
 * always knows which we need --- so pass that information to avoid useless
 * searching.
 *
 * Returns InvalidRelFileNumber if the OID is not known (which should never
 * happen, but the caller is in a better position to report a meaningful
 * error).
 */
RelFileNumber
RelationMapOidToFilenumber(Oid relationId, bool shared)
{
	const RelMapFile *map;
	int32		i;

	/* If there are active updates, believe those over the main maps */
	if (shared)
	{
		map = &active_shared_updates;
		for (i = 0; i < map->num_mappings; i++)
		{
			if (relationId == map->mappings[i].mapoid)
				return map->mappings[i].mapfilenumber;
		}
		map = &shared_map;
		for (i = 0; i < map->num_mappings; i++)
		{
			if (relationId == map->mappings[i].mapoid)
				return map->mappings[i].mapfilenumber;
		}
	}
	else
	{
		map = &active_local_updates;
		for (i = 0; i < map->num_mappings; i++)
		{
			if (relationId == map->mappings[i].mapoid)
				return map->mappings[i].mapfilenumber;
		}
		map = &local_map;
		for (i = 0; i < map->num_mappings; i++)
		{
			if (relationId == map->mappings[i].mapoid)
				return map->mappings[i].mapfilenumber;
		}
	}

	return InvalidRelFileNumber;
}

/*
 * RelationMapFilenumberToOid
 *
 * Do the reverse of the normal direction of mapping done in
 * RelationMapOidToFilenumber.
 *
 * This is not supposed to be used during normal running but rather for
 * information purposes when looking at the filesystem or xlog.
 *
 * Returns InvalidOid if the OID is not known; this can easily happen if the
 * relfilenumber doesn't pertain to a mapped relation.
 */
Oid
RelationMapFilenumberToOid(RelFileNumber filenumber, bool shared)
{
	const RelMapFile *map;
	int32		i;

	/* If there are active updates, believe those over the main maps */
	if (shared)
	{
		map = &active_shared_updates;
		for (i = 0; i < map->num_mappings; i++)
		{
			if (filenumber == map->mappings[i].mapfilenumber)
				return map->mappings[i].mapoid;
		}
		map = &shared_map;
		for (i = 0; i < map->num_mappings; i++)
		{
			if (filenumber == map->mappings[i].mapfilenumber)
				return map->mappings[i].mapoid;
		}
	}
	else
	{
		map = &active_local_updates;
		for (i = 0; i < map->num_mappings; i++)
		{
			if (filenumber == map->mappings[i].mapfilenumber)
				return map->mappings[i].mapoid;
		}
		map = &local_map;
		for (i = 0; i < map->num_mappings; i++)
		{
			if (filenumber == map->mappings[i].mapfilenumber)
				return map->mappings[i].mapoid;
		}
	}

	return InvalidOid;
}

/*
 * RelationMapOidToFilenumberForDatabase
 *
 * Like RelationMapOidToFilenumber, but reads the mapping from the indicated
 * path instead of using the one for the current database.
 */
RelFileNumber
RelationMapOidToFilenumberForDatabase(char *dbpath, Oid relationId, Oid dbid, Oid tsid)
{
	RelMapFile	map;
	int			i;

	/* Read the relmap file from the source database. */
	read_relmap_file(&map, dbpath, false, ERROR, dbid, tsid);

	/* Iterate over the relmap entries to find the input relation OID. */
	for (i = 0; i < map.num_mappings; i++)
	{
		if (relationId == map.mappings[i].mapoid)
			return map.mappings[i].mapfilenumber;
	}

	return InvalidRelFileNumber;
}

/*
 * RelationMapCopy
 *
 * Copy relmapfile from source db path to the destination db path and WAL log
 * the operation. This is intended for use in creating a new relmap file
 * for a database that doesn't have one yet, not for replacing an existing
 * relmap file.
 */
void
RelationMapCopy(Oid dbid, Oid tsid, char *srcdbpath, char *dstdbpath,
				Oid srcdbid, Oid srctsid)
{
	RelMapFile	map;

#ifdef USE_PGRAC_CLUSTER
	/* A managed source cannot be copied into a legacy target. Select the
	 * format before even reading the source, under X -> CF -> MappingLock. */
	if (cluster_shared_config && !IsBootstrapProcessingMode()) {
		cluster_copy_relmap_from_control(dbid, tsid, srcdbpath, dstdbpath, srcdbid, srctsid);
		return;
	}
#endif

	/*
	 * Read the relmap file from the source database.
	 */
	read_relmap_file(&map, srcdbpath, false, ERROR, srcdbid, srctsid);

	/*
	 * Write the same data into the destination database's relmap file.
	 *
	 * No sinval is needed because no one can be connected to the destination
	 * database yet.
	 *
	 * There's no point in trying to preserve files here. The new database
	 * isn't usable yet anyway, and won't ever be if we can't install a relmap
	 * file.
	 */
	LWLockAcquire(RelationMappingLock, LW_EXCLUSIVE);
	write_relmap_file(&map, true, false, false, dbid, tsid, dstdbpath);
	LWLockRelease(RelationMappingLock);
}

/*
 * RelationMapUpdateMap
 *
 * Install a new relfilenumber mapping for the specified relation.
 *
 * If immediate is true (or we're bootstrapping), the mapping is activated
 * immediately.  Otherwise it is made pending until CommandCounterIncrement.
 */
void
RelationMapUpdateMap(Oid relationId, RelFileNumber fileNumber, bool shared,
					 bool immediate)
{
	RelMapFile *map;

	if (IsBootstrapProcessingMode())
	{
		/*
		 * In bootstrap mode, the mapping gets installed in permanent map.
		 */
		if (shared)
			map = &shared_map;
		else
			map = &local_map;
	}
	else
	{
		/*
		 * We don't currently support map changes within subtransactions, or
		 * when in parallel mode.  This could be done with more bookkeeping
		 * infrastructure, but it doesn't presently seem worth it.
		 */
		if (GetCurrentTransactionNestLevel() > 1)
		{
#ifdef USE_PGRAC_CLUSTER
			if (cluster_shared_catalog)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("cannot change relation mapping within subtransaction"),
						 errhint("Execute this operation in a top-level transaction. "
								 "SAVEPOINT and PL/pgSQL EXCEPTION blocks create subtransactions.")));
#endif
			elog(ERROR, "cannot change relation mapping within subtransaction");
		}

		if (IsInParallelMode())
			elog(ERROR, "cannot change relation mapping in parallel mode");

		if (immediate)
		{
			/* Make it active, but only locally */
			if (shared)
				map = &active_shared_updates;
			else
				map = &active_local_updates;
		}
		else
		{
			/* Make it pending */
			if (shared)
				map = &pending_shared_updates;
			else
				map = &pending_local_updates;
		}
	}
	apply_map_update(map, relationId, fileNumber, true);
}

/*
 * apply_map_update
 *
 * Insert a new mapping into the given map variable, replacing any existing
 * mapping for the same relation.
 *
 * In some cases the caller knows there must be an existing mapping; pass
 * add_okay = false to draw an error if not.
 */
static void
apply_map_update(RelMapFile *map, Oid relationId, RelFileNumber fileNumber,
				 bool add_okay)
{
	int32		i;

	/* Replace any existing mapping */
	for (i = 0; i < map->num_mappings; i++)
	{
		if (relationId == map->mappings[i].mapoid)
		{
			map->mappings[i].mapfilenumber = fileNumber;
			return;
		}
	}

	/* Nope, need to add a new mapping */
	if (!add_okay)
		elog(ERROR, "attempt to apply a mapping to unmapped relation %u",
			 relationId);
	if (map->num_mappings >= MAX_MAPPINGS)
		elog(ERROR, "ran out of space in relation map");
	map->mappings[map->num_mappings].mapoid = relationId;
	map->mappings[map->num_mappings].mapfilenumber = fileNumber;
	map->num_mappings++;
}

/*
 * merge_map_updates
 *
 * Merge all the updates in the given pending-update map into the target map.
 * This is just a bulk form of apply_map_update.
 */
static void
merge_map_updates(RelMapFile *map, const RelMapFile *updates, bool add_okay)
{
	int32		i;

	for (i = 0; i < updates->num_mappings; i++)
	{
		apply_map_update(map,
						 updates->mappings[i].mapoid,
						 updates->mappings[i].mapfilenumber,
						 add_okay);
	}
}

/*
 * RelationMapRemoveMapping
 *
 * Remove a relation's entry in the map.  This is only allowed for "active"
 * (but not committed) local mappings.  We need it so we can back out the
 * entry for the transient target file when doing VACUUM FULL/CLUSTER on
 * a mapped relation.
 */
void
RelationMapRemoveMapping(Oid relationId)
{
	RelMapFile *map = &active_local_updates;
	int32		i;

	for (i = 0; i < map->num_mappings; i++)
	{
		if (relationId == map->mappings[i].mapoid)
		{
			/* Found it, collapse it out */
			map->mappings[i] = map->mappings[map->num_mappings - 1];
			map->num_mappings--;
			return;
		}
	}
	elog(ERROR, "could not find temporary mapping for relation %u",
		 relationId);
}

/*
 * RelationMapInvalidate
 *
 * This routine is invoked for SI cache flush messages.  We must re-read
 * the indicated map file.  However, we might receive a SI message in a
 * process that hasn't yet, and might never, load the mapping files;
 * for example the autovacuum launcher, which *must not* try to read
 * a local map since it is attached to no particular database.
 * So, re-read only if the map is valid now.
 */
void
RelationMapInvalidate(bool shared)
{
	if (shared)
	{
		if (shared_map.magic == RELMAPPER_FILEMAGIC)
			load_relmap_file(true, false);
	}
	else
	{
		if (local_map.magic == RELMAPPER_FILEMAGIC)
			load_relmap_file(false, false);
	}

	/*
	 * PGRAC MODIFICATIONS by SqlRush:
	 * Hardening F3 (2026-05-09):  the cluster_smgr_invalidate_relmap
	 * hook used to fire here, but RelationMapInvalidate is the sinval
	 * RECEIVE side -- every backend that gets a relmap inval ran this
	 * callback to reload its own map.  Hooking the broadcast here
	 * meant every peer that received an inval would re-broadcast,
	 * which once spec-2.27 SI Broadcaster goes live would form a
	 * cross-instance loop with no origin suppression.
	 *
	 * The hook moved to the SOURCE side -- write_relmap_file()
	 * alongside the CacheInvalidateRelmap() call -- where it fires
	 * exactly once per relmap update with no origin amplification.
	 */
}

/*
 * RelationMapInvalidateAll
 *
 * Reload all map files.  This is used to recover from SI message buffer
 * overflow: we can't be sure if we missed an inval message.
 * Again, reload only currently-valid maps.
 */
void
RelationMapInvalidateAll(void)
{
	if (shared_map.magic == RELMAPPER_FILEMAGIC)
		load_relmap_file(true, false);
	if (local_map.magic == RELMAPPER_FILEMAGIC)
		load_relmap_file(false, false);
}

/*
 * AtCCI_RelationMap
 *
 * Activate any "pending" relation map updates at CommandCounterIncrement time.
 */
void
AtCCI_RelationMap(void)
{
	if (pending_shared_updates.num_mappings != 0)
	{
		merge_map_updates(&active_shared_updates,
						  &pending_shared_updates,
						  true);
		pending_shared_updates.num_mappings = 0;
	}
	if (pending_local_updates.num_mappings != 0)
	{
		merge_map_updates(&active_local_updates,
						  &pending_local_updates,
						  true);
		pending_local_updates.num_mappings = 0;
	}
}

/*
 * AtEOXact_RelationMap
 *
 * Handle relation mapping at main-transaction commit or abort.
 *
 * During commit, this must be called as late as possible before the actual
 * transaction commit, so as to minimize the window where the transaction
 * could still roll back after committing map changes.  Although nothing
 * critically bad happens in such a case, we still would prefer that it
 * not happen, since we'd possibly be losing useful updates to the relations'
 * pg_class row(s).
 *
 * During abort, we just have to throw away any pending map changes.
 * Normal post-abort cleanup will take care of fixing relcache entries.
 * Parallel worker commit/abort is handled by resetting active mappings
 * that may have been received from the leader process.  (There should be
 * no pending updates in parallel workers.)
 */
void
AtEOXact_RelationMap(bool isCommit, bool isParallelWorker)
{
	if (isCommit && !isParallelWorker)
	{
		/*
		 * We should not get here with any "pending" updates.  (We could
		 * logically choose to treat such as committed, but in the current
		 * code this should never happen.)
		 */
		Assert(pending_shared_updates.num_mappings == 0);
		Assert(pending_local_updates.num_mappings == 0);

#ifdef USE_PGRAC_CLUSTER
		/* PGRAC: select the complete registered batch before any map write.
		 * Managed refusal never reaches the original legacy writer. */
		if (cluster_shared_catalog && relmap_control_update_batch_v2(isParallelWorker))
			return;
#endif

		/*
		 * Write any active updates to the actual map files, then reset them.
		 */
		if (active_shared_updates.num_mappings != 0)
		{
			perform_relmap_update(true, &active_shared_updates);
			active_shared_updates.num_mappings = 0;
		}
		if (active_local_updates.num_mappings != 0)
		{
			perform_relmap_update(false, &active_local_updates);
			active_local_updates.num_mappings = 0;
		}
	}
	else
	{
		/* Abort or parallel worker --- drop all local and pending updates */
		Assert(!isParallelWorker || pending_shared_updates.num_mappings == 0);
		Assert(!isParallelWorker || pending_local_updates.num_mappings == 0);

		active_shared_updates.num_mappings = 0;
		active_local_updates.num_mappings = 0;
		pending_shared_updates.num_mappings = 0;
		pending_local_updates.num_mappings = 0;
	}
}

/*
 * AtPrepare_RelationMap
 *
 * Handle relation mapping at PREPARE.
 *
 * Currently, we don't support preparing any transaction that changes the map.
 */
void
AtPrepare_RelationMap(void)
{
	if (active_shared_updates.num_mappings != 0 ||
		active_local_updates.num_mappings != 0 ||
		pending_shared_updates.num_mappings != 0 ||
		pending_local_updates.num_mappings != 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot PREPARE a transaction that modified relation mapping")));
}

/*
 * CheckPointRelationMap
 *
 * This is called during a checkpoint.  It must ensure that any relation map
 * updates that were WAL-logged before the start of the checkpoint are
 * securely flushed to disk and will not need to be replayed later.  This
 * seems unlikely to be a performance-critical issue, so we use a simple
 * method: we just take and release the RelationMappingLock.  This ensures
 * that any already-logged map update is complete, because write_relmap_file
 * will fsync the map file before the lock is released.
 */
void
CheckPointRelationMap(void)
{
	LWLockAcquire(RelationMappingLock, LW_SHARED);
	LWLockRelease(RelationMappingLock);
}

/*
 * RelationMapFinishBootstrap
 *
 * Write out the initial relation mapping files at the completion of
 * bootstrap.  All the mapped files should have been made known to us
 * via RelationMapUpdateMap calls.
 */
void
RelationMapFinishBootstrap(void)
{
	Assert(IsBootstrapProcessingMode());

	/* Shouldn't be anything "pending" ... */
	Assert(active_shared_updates.num_mappings == 0);
	Assert(active_local_updates.num_mappings == 0);
	Assert(pending_shared_updates.num_mappings == 0);
	Assert(pending_local_updates.num_mappings == 0);

	/* Write the files; no WAL or sinval needed */
	LWLockAcquire(RelationMappingLock, LW_EXCLUSIVE);
	write_relmap_file(&shared_map, false, false, false,
					  InvalidOid, GLOBALTABLESPACE_OID, "global");
	write_relmap_file(&local_map, false, false, false,
					  MyDatabaseId, MyDatabaseTableSpace, DatabasePath);
	LWLockRelease(RelationMappingLock);
}

/*
 * RelationMapInitialize
 *
 * This initializes the mapper module at process startup.  We can't access the
 * database yet, so just make sure the maps are empty.
 */
void
RelationMapInitialize(void)
{
	/* The static variables should initialize to zeroes, but let's be sure */
	shared_map.magic = 0;		/* mark it not loaded */
	local_map.magic = 0;
	shared_map.num_mappings = 0;
	local_map.num_mappings = 0;
	active_shared_updates.num_mappings = 0;
	active_local_updates.num_mappings = 0;
	pending_shared_updates.num_mappings = 0;
	pending_local_updates.num_mappings = 0;
}

/*
 * RelationMapInitializePhase2
 *
 * This is called to prepare for access to pg_database during startup.
 * We should be able to read the shared map file now.
 */
void
RelationMapInitializePhase2(void)
{
	/*
	 * In bootstrap mode, the map file isn't there yet, so do nothing.
	 */
	if (IsBootstrapProcessingMode())
		return;

	/*
	 * Load the shared map file, die on error.
	 */
	load_relmap_file(true, false);
}

/*
 * RelationMapInitializePhase3
 *
 * This is called as soon as we have determined MyDatabaseId and set up
 * DatabasePath.  At this point we should be able to read the local map file.
 */
void
RelationMapInitializePhase3(void)
{
	/*
	 * In bootstrap mode, the map file isn't there yet, so do nothing.
	 */
	if (IsBootstrapProcessingMode())
		return;

	/*
	 * Load the local map file, die on error.
	 */
	load_relmap_file(false, false);
}

/*
 * EstimateRelationMapSpace
 *
 * Estimate space needed to pass active shared and local relmaps to parallel
 * workers.
 */
Size
EstimateRelationMapSpace(void)
{
	return sizeof(SerializedActiveRelMaps);
}

/*
 * SerializeRelationMap
 *
 * Serialize active shared and local relmap state for parallel workers.
 */
void
SerializeRelationMap(Size maxSize, char *startAddress)
{
	SerializedActiveRelMaps *relmaps;

	Assert(maxSize >= EstimateRelationMapSpace());

	relmaps = (SerializedActiveRelMaps *) startAddress;
	relmaps->active_shared_updates = active_shared_updates;
	relmaps->active_local_updates = active_local_updates;
}

/*
 * RestoreRelationMap
 *
 * Restore active shared and local relmap state within a parallel worker.
 */
void
RestoreRelationMap(char *startAddress)
{
	SerializedActiveRelMaps *relmaps;

	if (active_shared_updates.num_mappings != 0 ||
		active_local_updates.num_mappings != 0 ||
		pending_shared_updates.num_mappings != 0 ||
		pending_local_updates.num_mappings != 0)
		elog(ERROR, "parallel worker has existing mappings");

	relmaps = (SerializedActiveRelMaps *) startAddress;
	active_shared_updates = relmaps->active_shared_updates;
	active_local_updates = relmaps->active_local_updates;
}

#ifdef USE_PGRAC_CLUSTER
/* Explicit control-selected companions. The original control owner chooses
 * this format and holds CF before entry; managed refusal has no legacy route. */
bool
RelationMapReadManagedV2(const ClusterSharedConfigRef *expected, Size registry_budget,
	Oid database_oid, Oid tablespace_oid, RelMapFile *out)
{
	return cluster_relmap_control_read_v2(expected, registry_budget,
	database_oid, tablespace_oid, out);
}

bool
CheckPointRelationMapManagedV2(const ClusterSharedConfigRef *expected,
	Size registry_budget, Size receipt_budget,
	ClusterRelmapCheckpointReceiptV2 **fresh)
{
	return cluster_relmap_control_checkpoint_v2(expected, registry_budget, receipt_budget, fresh);
}
#endif

/*
 * load_relmap_file -- load the shared or local map file
 *
 * Because these files are essential for access to core system catalogs,
 * failure to load either of them is a fatal error.
 *
 * Note that the local case requires DatabasePath to be set up.
 */
static void
load_relmap_file(bool shared, bool lock_held)
{
	if (shared)
		read_relmap_file(&shared_map, "global", lock_held, FATAL, InvalidOid, GLOBALTABLESPACE_OID);
	else
		read_relmap_file(&local_map, DatabasePath, lock_held, FATAL, MyDatabaseId, MyDatabaseTableSpace);
}

#ifdef USE_PGRAC_CLUSTER
/*
 * PGRAC MODIFICATIONS by SqlRush (spec-6.14 D5-activation):
 *
 * cluster_read_relmap_from_authority -- on-mode replacement for the local
 * pg_filenode.map read: adopt the COMMITTED image of the shared relmap
 * authority (INV-14-7; a staged-but-unpublished pending image is never
 * readable).  dbpath identifies the map: "global" is the shared map, any
 * database path resolves through its trailing <dbid> component (the
 * authority is keyed by database OID, not by physical location).
 *
 * Fail-closed: no trustworthy authority, an unresolvable dbpath, or a
 * corrupt inner image all raise 53RB0 at the caller's elevel -- the stale
 * local file is never used as a fallback (INV-14-6).
 *
 * Lock discipline mirrors the vanilla read: RelationMappingLock SHARED
 * unless already held, interlocking against the in-memory map updates the
 * on-mode write path makes under the EXCLUSIVE lock.
 */
static void
cluster_read_relmap_from_authority(RelMapFile *map, const char *dbpath,
								   bool lock_held, int elevel)
{
	bool		shared_authority = (strcmp(dbpath, "global") == 0);
	Oid			dbid = InvalidOid;
	char		image[CLUSTER_RELMAP_IMAGE_MAX];
	uint32		image_len = 0;
	bool		ok;
	pg_crc32c	crc;

	Assert(elevel >= ERROR);

	if (!shared_authority)
	{
		const char *comp = strrchr(dbpath, '/');
		unsigned long parsed;
		char	   *endp;

		comp = (comp != NULL) ? comp + 1 : dbpath;
		errno = 0;
		parsed = strtoul(comp, &endp, 10);
		if (errno != 0 || endp == comp || *endp != '\0' ||
			parsed == 0 || parsed > PG_UINT32_MAX)
			ereport(elevel,
					(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
					 errmsg("cannot resolve database path \"%s\" to a relmap authority",
							dbpath)));
		dbid = (Oid) parsed;
	}

	if (!lock_held)
		LWLockAcquire(RelationMappingLock, LW_SHARED);

	pgstat_report_wait_start(WAIT_EVENT_RELATION_MAP_READ);
	ok = cluster_relmap_authority_read_committed(shared_authority, dbid,
												 image, &image_len);
	pgstat_report_wait_end();

	if (!lock_held)
		LWLockRelease(RelationMappingLock);

	if (!ok)
		ereport(elevel,
				(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				 errmsg("cluster relmap authority for \"%s\" is unavailable or not trustworthy",
						dbpath),
				 errhint("Check cluster.shared_data_dir; the node-local relation "
						 "map is never used while cluster.shared_catalog is on.")));

	if (image_len != sizeof(RelMapFile))
		ereport(elevel,
				(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				 errmsg("cluster relmap authority image for \"%s\" has wrong size %u",
						dbpath, image_len)));

	memcpy(map, image, sizeof(RelMapFile));

	/* Same content validation as the vanilla file read below. */
	if (map->magic != RELMAPPER_FILEMAGIC ||
		map->num_mappings < 0 ||
		map->num_mappings > MAX_MAPPINGS)
		ereport(elevel,
				(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				 errmsg("cluster relmap authority image for \"%s\" contains invalid data",
						dbpath)));

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, (char *) map, offsetof(RelMapFile, crc));
	FIN_CRC32C(crc);
	if (!EQ_CRC32C(crc, map->crc))
		ereport(elevel,
				(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				 errmsg("cluster relmap authority image for \"%s\" contains incorrect checksum",
						dbpath)));
}
#endif							/* USE_PGRAC_CLUSTER */

#ifdef USE_PGRAC_CLUSTER
/* The ordinary managed cache borrows only the unique selected address under
 * its ORIGINAL MappingLock. Creation origin is returned, never guessed. */
static void
cluster_read_relmap_from_native(RelMapFile *out, bool lock_held, Oid dbid, Oid tsid, int elevel)
{
	static ClusterControlNativeFileBorrowV2 borrow;
	ClusterRelmapFilePairV2 pair;
	volatile bool owned_mapping = false;
	volatile bool borrowed = false;
	volatile bool ok = false;
	ClusterControlNativeResultV2 result = CLUSTER_NATIVE_FILES_REFUSED_V2;
	uintptr_t output = (uintptr_t)out;
	uintptr_t saved = (uintptr_t)&borrow;
	if (!out || output > UINTPTR_MAX - sizeof(*out)
		|| (output < saved + sizeof(borrow) && saved < output + sizeof(*out)) || borrow.private_self
		|| CritSectionCount || LWLockHeldByMe(ControlFileLock) || LWLockHeldByMe(XidGenLock)
		|| lock_held != LWLockHeldByMe(RelationMappingLock))
		ereport(
			elevel,
			(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
			 errmsg(
				 "relation map cache requires its original lock and no unfinished file borrow")));
	PG_TRY();
	{
		if (!lock_held) {
			LWLockAcquire(RelationMappingLock, LW_SHARED);
			owned_mapping = true;
		}
		result = cluster_control_native_file_borrow_by_address_v2(CLUSTER_RECOVERY_FILE_RELMAP_V2,
																  dbid, tsid, 0, &borrow);
		if (result == CLUSTER_NATIVE_FILES_OK_V2) {
			borrowed = true;
			ok = cluster_control_native_file_current_v2(&borrow)
				&& cluster_relmap_authority_managed_read_v2(&borrow.expected, &pair)
				&& pair.view.pending_complete
				&& cluster_control_native_file_current_v2(&borrow);
			/* Do not raise the caller's FATAL before retiring local duty:
			 * FATAL exits without running PG_CATCH. A refused release keeps
			 * its stable handle and is never retried in ERROR cleanup. */
			borrowed = false;
			if (!cluster_control_native_file_release_v2(&borrow))
				ok = false;
		}
		if (owned_mapping) {
			owned_mapping = false;
			LWLockRelease(RelationMappingLock);
		}
	}
	PG_CATCH();
	{
		HOLD_INTERRUPTS();
		PG_TRY();
		{
			if (borrowed) {
				borrowed = false;
				(void)cluster_control_native_file_release_v2(&borrow);
			}
		}
		PG_FINALLY();
		{
			PG_TRY();
			{
				if (owned_mapping) {
					owned_mapping = false;
					/* ERROR reset the acquisition holdoff. Replace the one
					 * consumed by release, as LWLockReleaseAll does. */
					HOLD_INTERRUPTS();
					LWLockRelease(RelationMappingLock);
				}
			}
			PG_FINALLY();
			{
				/* Borrow or lock cleanup can itself ERROR and reset it. */
				if (InterruptHoldoffCount > 0)
					RESUME_INTERRUPTS();
			}
			PG_END_TRY();
		}
		PG_END_TRY();
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (!ok)
		ereport(elevel, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
						 errmsg("relation map cache registered file is unavailable, changed or not unique"),
						 errdetail_internal("lookup_reason=%d", (int)result)));
	*out = pair.view.committed;
}

/* Same original CF across format selection, mapping I/O and control recheck.
 * Copy only after confirmed release; inherited CF stays with its original owner. */
static void
cluster_read_relmap_from_control(RelMapFile *out, const char *path, Oid dbid, Oid tsid, int elevel)
{
	ClusterControlRelmapFormatV2 before, after;
	RelMapFile map;
	volatile bool owned = false;
	if (CritSectionCount || LWLockHeldByMe(ControlFileLock) || LWLockHeldByMe(RelationMappingLock))
		ereport(elevel, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
			errmsg("relation map control read requires CF before MappingLock")));
	if (!cluster_cf_held_is_clusterwide(ShareLock) && !cluster_cf_held_is_clusterwide(ExclusiveLock)) {
		if (!cluster_cf_lock(ShareLock))
			ereport(elevel, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				errmsg("could not acquire relation map control input")));
		owned = true;
	}
	PG_TRY();
	{
		if (cluster_control_root_relmap_format_locked_v2(MaxAllocSize, &before) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			ereport(elevel, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				errmsg("relation map format is not selected by complete control inputs")));
		if (before.root_version == 4) {
			cluster_read_relmap_from_native(&map, false, dbid, tsid, elevel);
		} else
			cluster_read_relmap_from_authority(&map, path, false, elevel);
		if (cluster_control_root_relmap_format_locked_v2(MaxAllocSize, &after) != CLUSTER_CONTROL_ROOT_OK_PRIMARY ||
			memcmp(&before, &after, sizeof(before)))
			ereport(elevel, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				errmsg("relation map control input changed during read")));
		if (owned) {
			owned = false;
			if (cluster_cf_unlock_confirmed(ShareLock) != CLUSTER_CF_RELEASE_CONFIRMED)
				ereport(elevel, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
					errmsg("relation map control release is unconfirmed")));
		}
	}
	PG_CATCH();
	{
		HOLD_INTERRUPTS();
		if (owned) (void)cluster_cf_unlock_confirmed(ShareLock);
		RESUME_INTERRUPTS();
		PG_RE_THROW();
	}
	PG_END_TRY();
	*out = map;
}

bool
CheckPointRelationMapControlV2(ClusterRelmapCheckpointReceiptV2 **out)
{
	ClusterControlRelmapFormatV2 before, after;
	ClusterRelmapCheckpointReceiptV2 *volatile receipt = NULL;
	volatile bool owned = false;
	volatile bool ok = false;
	if (!out || *out || CritSectionCount || LWLockHeldByMe(ControlFileLock) || LWLockHeldByMe(RelationMappingLock))
		return false;
	if (!cluster_cf_held_is_clusterwide(ShareLock) && !cluster_cf_held_is_clusterwide(ExclusiveLock)) {
		if (!cluster_cf_lock(ShareLock)) return false;
		owned = true;
	}
	PG_TRY();
	{
		ok = cluster_control_root_relmap_format_locked_v2(MaxAllocSize, &before) == CLUSTER_CONTROL_ROOT_OK_PRIMARY;
		if (ok && before.root_version == 4)
			ok = CheckPointRelationMapManagedV2(&before.config, MaxAllocSize, MaxAllocSize,
				(ClusterRelmapCheckpointReceiptV2 **)&receipt);
		else if (ok) CheckPointRelationMap();
		if (ok) ok = cluster_control_root_relmap_format_locked_v2(MaxAllocSize, &after) == CLUSTER_CONTROL_ROOT_OK_PRIMARY &&
			!memcmp(&before, &after, sizeof(before));
		if (owned) {
			owned = false;
			if (cluster_cf_unlock_confirmed(ShareLock) != CLUSTER_CF_RELEASE_CONFIRMED) ok = false;
		}
	}
	PG_CATCH();
	{
		HOLD_INTERRUPTS();
		cluster_relmap_checkpoint_destroy_v2((ClusterRelmapCheckpointReceiptV2 **)&receipt);
		if (owned) (void)cluster_cf_unlock_confirmed(ShareLock);
		RESUME_INTERRUPTS();
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (ok) *out = receipt;
	else cluster_relmap_checkpoint_destroy_v2((ClusterRelmapCheckpointReceiptV2 **)&receipt);
	return ok;
}
#endif

/*
 * read_relmap_file -- load data from any relation mapper file
 *
 * dbpath must be the relevant database path, or "global" for shared relations.
 *
 * RelationMappingLock will be acquired released unless lock_held = true.
 *
 * Errors will be reported at the indicated elevel, which should be at least
 * ERROR.
 */
static void
read_relmap_file(RelMapFile *map, char *dbpath, bool lock_held, int elevel, Oid dbid, Oid tsid)
{
	char		mapfilename[MAXPGPATH];
	pg_crc32c	crc;
	int			fd;
	int			r;

	Assert(elevel >= ERROR);

#ifdef USE_PGRAC_CLUSTER
	/* PGRAC: control-selected shared files do not depend on the catalog GUC.
	 * Keep bootstrap and explicit nonshared configurations on their original
	 * paths; a managed or unknown registration must never select a local map. */
	if ((cluster_shared_config || cluster_shared_catalog) && !IsBootstrapProcessingMode())
	{
		if (cluster_shared_config && (lock_held ||
			cluster_control_native_files_mode_v2() == CLUSTER_NATIVE_FILES_MANAGED_V2))
			cluster_read_relmap_from_native(map, lock_held, dbid, tsid, elevel);
		else if (cluster_shared_config)
			/* Preserve only explicit original ROOTv3 format selection. A ROOTv4
			 * with an unavailable table reaches the same native refusal, never raw. */
			cluster_read_relmap_from_control(map, dbpath, dbid, tsid, elevel);
		else
			/* Strict legacy writer reader; managed files cannot satisfy it.
			 * Never acquire CF below an inherited MappingLock. */
			cluster_read_relmap_from_authority(map, dbpath, lock_held, elevel);
		return;
	}
#endif

	/*
	 * Grab the lock to prevent the file from being updated while we read it,
	 * unless the caller is already holding the lock.  If the file is updated
	 * shortly after we look, the sinval signaling mechanism will make us
	 * re-read it before we are able to access any relation that's affected by
	 * the change.
	 */
	if (!lock_held)
		LWLockAcquire(RelationMappingLock, LW_SHARED);

	/*
	 * Open the target file.
	 *
	 * Because Windows isn't happy about the idea of renaming over a file that
	 * someone has open, we only open this file after acquiring the lock, and
	 * for the same reason, we close it before releasing the lock. That way,
	 * by the time write_relmap_file() acquires an exclusive lock, no one else
	 * will have it open.
	 */
	snprintf(mapfilename, sizeof(mapfilename), "%s/%s", dbpath,
			 RELMAPPER_FILENAME);
	fd = OpenTransientFile(mapfilename, O_RDONLY | PG_BINARY);
	if (fd < 0)
		ereport(elevel,
				(errcode_for_file_access(),
				 errmsg("could not open file \"%s\": %m",
						mapfilename)));

	/* Now read the data. */
	pgstat_report_wait_start(WAIT_EVENT_RELATION_MAP_READ);
	r = read(fd, map, sizeof(RelMapFile));
	if (r != sizeof(RelMapFile))
	{
		if (r < 0)
			ereport(elevel,
					(errcode_for_file_access(),
					 errmsg("could not read file \"%s\": %m", mapfilename)));
		else
			ereport(elevel,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("could not read file \"%s\": read %d of %zu",
							mapfilename, r, sizeof(RelMapFile))));
	}
	pgstat_report_wait_end();

	if (CloseTransientFile(fd) != 0)
		ereport(elevel,
				(errcode_for_file_access(),
				 errmsg("could not close file \"%s\": %m",
						mapfilename)));

	if (!lock_held)
		LWLockRelease(RelationMappingLock);

	/* check for correct magic number, etc */
	if (map->magic != RELMAPPER_FILEMAGIC ||
		map->num_mappings < 0 ||
		map->num_mappings > MAX_MAPPINGS)
		ereport(elevel,
				(errmsg("relation mapping file \"%s\" contains invalid data",
						mapfilename)));

	/* verify the CRC */
	INIT_CRC32C(crc);
	COMP_CRC32C(crc, (char *) map, offsetof(RelMapFile, crc));
	FIN_CRC32C(crc);

	if (!EQ_CRC32C(crc, map->crc))
		ereport(elevel,
				(errmsg("relation mapping file \"%s\" contains incorrect checksum",
						mapfilename)));
}

/*
 * Write out a new shared or local map file with the given contents.
 *
 * The magic number and CRC are automatically updated in *newmap.  On
 * success, we copy the data to the appropriate permanent static variable.
 *
 * If write_wal is true then an appropriate WAL message is emitted.
 * (It will be false for bootstrap and WAL replay cases.)
 *
 * If send_sinval is true then a SI invalidation message is sent.
 * (This should be true except in bootstrap case.)
 *
 * If preserve_files is true then the storage manager is warned not to
 * delete the files listed in the map.
 *
 * Because this may be called during WAL replay when MyDatabaseId,
 * DatabasePath, etc aren't valid, we require the caller to pass in suitable
 * values. Pass dbpath as "global" for the shared map.
 *
 * The caller is also responsible for being sure no concurrent map update
 * could be happening.
 */
static void
write_relmap_file(RelMapFile *newmap, bool write_wal, bool send_sinval,
				  bool preserve_files, Oid dbid, Oid tsid, const char *dbpath)
{
	int			fd;
	char		mapfilename[MAXPGPATH];
	char		maptempfilename[MAXPGPATH];

	/*
	 * Even without concurrent use of this map, CheckPointRelationMap() relies
	 * on this locking.  Without it, a restore of a base backup taken after
	 * this function's XLogInsert() and before its durable_rename() would not
	 * have the changes.  wal_level=minimal doesn't need the lock, but this
	 * isn't performance-critical enough for such a micro-optimization.
	 */
	Assert(LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE));

	/*
	 * Fill in the overhead fields and update CRC.
	 */
	newmap->magic = RELMAPPER_FILEMAGIC;
	if (newmap->num_mappings < 0 || newmap->num_mappings > MAX_MAPPINGS)
		elog(ERROR, "attempt to write bogus relation mapping");

	INIT_CRC32C(newmap->crc);
	COMP_CRC32C(newmap->crc, (char *) newmap, offsetof(RelMapFile, crc));
	FIN_CRC32C(newmap->crc);

	/*
	 * Construct filenames -- a temporary file that we'll create to write the
	 * data initially, and then the permanent name to which we will rename it.
	 */
	snprintf(mapfilename, sizeof(mapfilename), "%s/%s",
			 dbpath, RELMAPPER_FILENAME);
	snprintf(maptempfilename, sizeof(maptempfilename), "%s/%s",
			 dbpath, RELMAPPER_TEMP_FILENAME);

	/*
	 * Open a temporary file. If a file already exists with this name, it must
	 * be left over from a previous crash, so we can overwrite it. Concurrent
	 * calls to this function are not allowed.
	 */
	fd = OpenTransientFile(maptempfilename,
						   O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY);
	if (fd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not open file \"%s\": %m",
						maptempfilename)));

	/* Write new data to the file. */
	pgstat_report_wait_start(WAIT_EVENT_RELATION_MAP_WRITE);
	if (write(fd, newmap, sizeof(RelMapFile)) != sizeof(RelMapFile))
	{
		/* if write didn't set errno, assume problem is no disk space */
		if (errno == 0)
			errno = ENOSPC;
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not write file \"%s\": %m",
						maptempfilename)));
	}
	pgstat_report_wait_end();

	/* And close the file. */
	if (CloseTransientFile(fd) != 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not close file \"%s\": %m",
						maptempfilename)));

	if (write_wal)
	{
		xl_relmap_update xlrec;
		XLogRecPtr	lsn;

		/* now errors are fatal ... */
		START_CRIT_SECTION();

		xlrec.dbid = dbid;
		xlrec.tsid = tsid;
		xlrec.nbytes = sizeof(RelMapFile);

		XLogBeginInsert();
		XLogRegisterData((char *) (&xlrec), MinSizeOfRelmapUpdate);
		XLogRegisterData((char *) newmap, sizeof(RelMapFile));

		lsn = XLogInsert(RM_RELMAP_ID, XLOG_RELMAP_UPDATE);

		/* As always, WAL must hit the disk before the data update does */
		XLogFlush(lsn);
	}

	/*
	 * durable_rename() does all the hard work of making sure that we rename
	 * the temporary file into place in a crash-safe manner.
	 *
	 * NB: Although we instruct durable_rename() to use ERROR, we will often
	 * be in a critical section at this point; if so, ERROR will become PANIC.
	 */
	pgstat_report_wait_start(WAIT_EVENT_RELATION_MAP_REPLACE);
	durable_rename(maptempfilename, mapfilename, ERROR);
	pgstat_report_wait_end();

	/*
	 * Now that the file is safely on disk, send sinval message to let other
	 * backends know to re-read it.  We must do this inside the critical
	 * section: if for some reason we fail to send the message, we have to
	 * force a database-wide PANIC.  Otherwise other backends might continue
	 * execution with stale mapping information, which would be catastrophic
	 * as soon as others began to use the now-committed data.
	 */
	if (send_sinval)
	{
		CacheInvalidateRelmap(dbid);

		/* PGRAC MODIFICATIONS by SqlRush (hardening F3 2026-05-09 +
		 * F2/L93 2026-05-09 critical section forward-contract):
		 *
		 * cluster_smgr_invalidate_relmap fires HERE -- the source
		 * side of the relmap inval -- not in RelationMapInvalidate
		 * (the receive side).  Sourcing here gives spec-2.27 SI
		 * Broadcaster a single per-update broadcast point with no
		 * origin amplification when peer instances receive +
		 * RelationMapInvalidate-callback the inval locally.
		 *
		 * Q4 v0.2 also requires `cluster.smgr_user_relations` gate
		 * because relmap has no smgr_which routing -- when the GUC
		 * is off the default md.c path covers all permanent rels and
		 * cross-instance map sync isn't part of the contract.
		 *
		 * ⚠ CRITICAL SECTION CONSTRAINT (Hardening v1.0.1 F2 / L93):
		 * write_relmap_file() entered START_CRIT_SECTION() ~1012;
		 * this hook executes INSIDE the critical section.  The current
		 * stub (atomic counter add only via cluster_smgr_remote_invalidation_inc)
		 * is nofail and therefore safe.  spec-2.27 ACTIVATION
		 * CONSTRAINT:  the hook body must remain nofail/nonblocking
		 * inside the critical section (e.g. atomic add, shmem queue
		 * enqueue, flag set).  ACTUAL SI Broadcaster send + peer ack
		 * MUST occur OUTSIDE this critical section -- e.g. via a
		 * post-commit callback, or by spec-2.18 SI Broadcaster aux
		 * process draining the shmem queue from its own loop.
		 * ANY ereport(ERROR) / palloc / wait inside this critical
		 * section will be upgraded to PANIC by PG core (CLAUDE.md
		 * rule 16) and crash the entire postmaster -- catastrophic.
		 * spec-2.27 drafter MUST NOT replace this hook body with a
		 * direct synchronous wire-send;design the queue+drain pattern
		 * first. */
#ifdef USE_PGRAC_CLUSTER
		if (cluster_enabled && cluster_smgr_user_relations)
			cluster_smgr_invalidate_relmap(dbid == InvalidOid);
#endif
	}

	/*
	 * Make sure that the files listed in the map are not deleted if the outer
	 * transaction aborts.  This had better be within the critical section
	 * too: it's not likely to fail, but if it did, we'd arrive at transaction
	 * abort with the files still vulnerable.  PANICing will leave things in a
	 * good state on-disk.
	 *
	 * Note: we're cheating a little bit here by assuming that mapped files
	 * are either in pg_global or the database's default tablespace.
	 */
	if (preserve_files)
	{
		int32		i;

		for (i = 0; i < newmap->num_mappings; i++)
		{
			RelFileLocator rlocator;

			rlocator.spcOid = tsid;
			rlocator.dbOid = dbid;
			rlocator.relNumber = newmap->mappings[i].mapfilenumber;
			RelationPreserveStorage(rlocator, false);
		}
	}

	/* Critical section done */
	if (write_wal)
		END_CRIT_SECTION();
}

#ifdef USE_PGRAC_CLUSTER
/*
 * PGRAC MODIFICATIONS by SqlRush (spec-6.14 D5-activation, §3.2):
 *
 * On-mode relmap write path.  A mapped-catalog rewrite commits its new map
 * through the shared authority, never through the local pg_filenode.map:
 *
 *   pre-commit  (cluster_perform_relmap_update, from AtEOXact_RelationMap):
 *     singleton relmap X lock (GES, cluster-wide) -> unresolved-pending
 *     guard (53RB) -> merge updates over the authority's committed image ->
 *     XLOG_RELMAP_UPDATE (WAL-before-data, arbitration breadcrumb) ->
 *     stage the image as PENDING with the owner identity header ->
 *     ForceSyncCommit().  Readers keep adopting the old committed image
 *     (INV-14-7); no invalidation is sent yet (INV-14-8).
 *
 *   post-commit (AtEOXact_ClusterRelmapPublish, from CommitTransaction
 *     right after ProcArrayEndTransaction):  publish (pending->committed,
 *     atomic+durable) -> local relmap sinval -> cross-node relmap sinval
 *     with the spec-2.39 all-alive-peer ack barrier -> release the relmap
 *     lock.  Failures here must never take the ordinary ERROR path (the
 *     owning transaction is durably committed): bounded retries, then
 *     PANIC (r4-P1) -- fail-stop degenerates into the crash-arbitration
 *     path, which publishes by the committed owner_xid.
 *
 *   abort       (AtAbort_ClusterRelmapPending, from AbortTransaction):
 *     discard the staged pending (it can never be published; leaving it
 *     would keep every cluster relmap write 53RB until arbitration) and
 *     let cluster_relmap_lock_abort_release drop the lock.
 *
 * The map-before-content ordering comes from locking (spec §3.2): the
 * mapped rel's AEL and the relmap lock are both held until the post-publish
 * invalidation is acknowledged by every live peer, and the old physical
 * files are unlinked later still (smgrDoPendingDeletes).  A peer that
 * next locks the rel processes the queued invalidation at AIM and reloads
 * the new committed image before it can touch any content.
 */

/* One staged-publish arm per map flavour: [0] = shared, [1] = per-db. */
typedef struct ClusterRelmapPublishArm
{
	bool		armed;
	bool		shared;
	Oid			dbid;
	uint64		generation;
} ClusterRelmapPublishArm;

static ClusterRelmapPublishArm cluster_relmap_publish_arms[2];

typedef struct ClusterRelmapProducerArmV2
{
	bool native_borrowed;
	ClusterControlNativeFileBorrowV2 native_file;
	bool managed;
	ClusterRecoveryFileIdentityV2 file;
	ClusterSharedConfigRef config;
	bool armed;
	ClusterRelmapOwnerSampleV2 sample;
	ClusterRelmapV2Image staged;
} ClusterRelmapProducerArmV2;

static ClusterRelmapProducerArmV2 cluster_relmap_v2_arms[2];
static bool cluster_relmap_v2_finish_entered;
static bool cluster_relmap_v2_prepare_unfinished;

/* PGRAC: local control selection is borrowed only during this precommit
 * interval. Terminal custody stores independent file/config values, never a
 * pointer or a revived CF observation. Spec: 2026-11-01-pre2-e1-format-closure-v1.2-path-c.md */
typedef struct RelmapManagedWriterV2 {
	ClusterControlRelmapSelectionV2 *selection;
	ClusterControlRelmapFormatV2 format;
	ClusterRecoveryFileIdentityV2 files[2];
} RelmapManagedWriterV2;
static RelmapManagedWriterV2 *relmap_managed_writer;

/* Keep each live handle at its original static address through terminal I/O
 * and notification; no cleanup copies or clears an outstanding borrow. */
static bool
relmap_writer_has_borrows_v2(void)
{
	return cluster_relmap_v2_arms[0].native_borrowed || cluster_relmap_v2_arms[1].native_borrowed;
}
static bool
relmap_writer_borrows_current_v2(void)
{
	for (int slot = 0; slot < 2; slot++) {
		const ClusterRelmapProducerArmV2 *arm = &cluster_relmap_v2_arms[slot];
		if (arm->native_borrowed && !cluster_control_native_file_current_v2(&arm->native_file))
			return false;
		if (arm->managed && !arm->native_borrowed)
			return false;
	}
	return true;
}
static bool
relmap_writer_release_borrows_v2(void)
{
	if (!relmap_writer_borrows_current_v2())
		return false;
	for (int slot = 0; slot < 2; slot++) {
		ClusterRelmapProducerArmV2 *arm = &cluster_relmap_v2_arms[slot];
		if (arm->native_borrowed) {
			if (!cluster_control_native_file_release_v2(&arm->native_file))
				return false;
			arm->native_borrowed = false;
		}
	}
	return true;
}

static ClusterRelmapV2PairResult
relmap_producer_read_v2(const ClusterRelmapV2Namespace *identity, ClusterRelmapV2View *out)
{
	ClusterRelmapFilePairV2 pair;
	volatile bool owned = false;
	volatile bool ok = false;
	if (relmap_managed_writer == NULL)
		return cluster_relmap_authority_v2_read(identity, out);
	/* Native capture precedes this baseline read. Do not hold the local lock
	 * through the later retention begin or FullXid assignment. */
	PG_TRY();
	{
		if (!LWLockHeldByMe(RelationMappingLock)) {
			LWLockAcquire(RelationMappingLock, LW_SHARED);
			owned = true;
		}
		ok = cluster_relmap_authority_managed_read_v2(
			&relmap_managed_writer->files[identity->shared ? 0 : 1], &pair);
		if (owned) {
			owned = false;
			LWLockRelease(RelationMappingLock);
		}
	}
	PG_CATCH();
	{
		HOLD_INTERRUPTS();
		if (owned)
			LWLockRelease(RelationMappingLock);
		RESUME_INTERRUPTS();
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (!ok)
		return CLUSTER_RELMAP_V2_PAIR_INVALID;
	*out = pair.view;
	return CLUSTER_RELMAP_V2_PAIR_VALID;
}

static bool
relmap_producer_staged_v2(const ClusterRelmapV2Image *staged)
{
	ClusterRelmapFilePairV2 pair;
	unsigned char bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
	const ClusterRecoveryFileIdentityV2 *file;
	if (relmap_managed_writer == NULL)
		return cluster_relmap_authority_v2_check_staged(staged);
	file = &relmap_managed_writer->files[staged->identity.shared ? 0 : 1];
	return enableFsync && cluster_relmap_authority_x_held()
		   && LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE)
		   && cluster_relmap_file_encode_v2(file, staged, bytes, sizeof(bytes))
		   && cluster_relmap_authority_managed_read_v2(file, &pair)
		   && memcmp(pair.bytes[0], bytes, sizeof(bytes)) == 0
		   && memcmp(pair.bytes[1], bytes, sizeof(bytes)) == 0;
}

/* Bounded post-commit retries before fail-stop (r4-P1). */
#define CLUSTER_RELMAP_PUBLISH_RETRIES 10

static bool
relmap_producer_stage_v2(bool shared, const RelMapFile *updates,
	ClusterRelmapOwnerSampleV2 *owner_out, ClusterRelmapV2Image *staged_out,
	bool *unfinished)
{
	ClusterRelmapOwnerSampleV2 sample;
	ClusterRelmapV2Namespace identity = { 0 };
	ClusterRelmapV2View base, checked;
	ClusterRelmapV2Image staged = { 0 };
	ClusterRelmapRetentionResult begin_result;
	XLogRecPtr end;

	/* The original caller owns global X and every eventual terminal duty.
	 * Capture can assign the top xid, so it precedes local locking and WAL. */
	if (updates == NULL || owner_out == NULL || staged_out == NULL
		|| updates->num_mappings < 0 || updates->num_mappings > MAX_MAPPINGS
		|| LWLockHeldByMe(RelationMappingLock) || LWLockHeldByMe(XidGenLock)
		|| (!shared && (!OidIsValid(MyDatabaseTableSpace)
			|| MyDatabaseTableSpace == GLOBALTABLESPACE_OID))
		|| !cluster_relmap_owner_capture_retained_v2(&sample))
		return false;
	identity.system_identifier = sample.writer.ref.claim.identity.system_identifier;
	identity.database_incarnation = sample.writer.ref.claim.database_incarnation;
	identity.shared = shared;
	identity.dbid = shared ? InvalidOid : MyDatabaseId;

	/* A committed-only/fallback read cannot prove the pending set empty. */
	if (relmap_producer_read_v2(&identity, &base) != CLUSTER_RELMAP_V2_PAIR_VALID
		|| !base.pending_complete || base.has_pending || base.committed_generation == 0
		|| base.committed_generation == UINT64_MAX || !cluster_relmap_owner_matches_v2(&sample))
		return false;
	/* Begin may reserve a pin, and ERROR can unwind after that mutation.
	 * A normally returned non-OK result is nonmutating in the original
	 * retention begin; only that result can undo this preliminary guard. */
	if (unfinished != NULL)
		*unfinished = true;
	begin_result = cluster_relmap_retention_runtime_begin_v2(&sample, &identity,
		base.committed_generation + 1);
	if (begin_result != CLUSTER_RELMAP_RETENTION_OK)
	{
		if (unfinished != NULL)
			*unfinished = false;
		return false;
	}

	LWLockAcquire(RelationMappingLock, LW_EXCLUSIVE);
	/* Keep the exact originally prepared generation and complete native base.
	 * A changed pair is a refusal, never permission to adopt a newer base. */
	if (relmap_producer_read_v2(&identity, &checked) != CLUSTER_RELMAP_V2_PAIR_VALID
		|| !checked.pending_complete || checked.has_pending
		|| checked.committed_generation != base.committed_generation
		|| memcmp(&checked.committed, &base.committed, sizeof(RelMapFile)) != 0
		|| !cluster_relmap_owner_matches_v2(&sample))
		goto refused;
	staged.identity = identity;
	staged.committed_generation = base.committed_generation;
	staged.pending_generation = base.committed_generation + 1;
	staged.committed = base.committed;
	staged.pending = base.committed;
	merge_map_updates(&staged.pending, updates, allowSystemTableMods);
	staged.pending.magic = RELMAPPER_FILEMAGIC;
	if (staged.pending.num_mappings < 0 || staged.pending.num_mappings > MAX_MAPPINGS)
		elog(ERROR, "attempt to write bogus relation mapping");
	INIT_CRC32C(staged.pending.crc);
	COMP_CRC32C(staged.pending.crc, (char *) &staged.pending, offsetof(RelMapFile, crc));
	FIN_CRC32C(staged.pending.crc);

	/* Existing native insertion flushes its actual returned end before the
	 * original dual-copy writer can mark/stage. No caller-supplied WAL end. */
	if (relmap_managed_writer != NULL) {
		staged.pending_owner = sample.owner;
		end = cluster_relmap_retention_runtime_insert_managed_v2(
			&sample, &relmap_managed_writer->files[shared ? 0 : 1], &staged);
	} else
		end = cluster_relmap_retention_runtime_insert_pending_v2(
			&sample, &identity, staged.pending_generation, &staged.pending);
	if (end == InvalidXLogRecPtr)
		goto refused;
	staged.pending_owner = sample.owner;
	staged.pending_owner.wal_end = end;
	LWLockRelease(RelationMappingLock);
	if (!cluster_relmap_owner_matches_v2(&sample))
		return false;
	*owner_out = sample;
	*staged_out = staged;
	return true;

refused:
	/* Even an unstaged preparation remains the original caller's obligation.
	 * False can follow durable writes; do not cancel, retry or clear pins. */
	LWLockRelease(RelationMappingLock);
	return false;
}

bool
cluster_relmap_producer_stage_v2(bool shared, const RelMapFile *updates,
	ClusterRelmapOwnerSampleV2 *owner_out, ClusterRelmapV2Image *staged_out)
{
	return relmap_producer_stage_v2(shared, updates, owner_out, staged_out, NULL);
}

static bool
relmap_producer_prepare_v2(bool shared, const RelMapFile *updates,
	ClusterRelmapOwnerSampleV2 *owner_out, ClusterRelmapV2Image *staged_out,
	bool *unfinished)
{
	ClusterRelmapOwnerSampleV2 sample;
	ClusterRelmapV2Image staged;
	Oid tsid = shared ? GLOBALTABLESPACE_OID : MyDatabaseTableSpace;

	if (owner_out == NULL || staged_out == NULL
		|| cluster_relmap_publish_arms[0].armed || cluster_relmap_publish_arms[1].armed
		|| !relmap_producer_stage_v2(shared, updates, &sample, &staged, unfinished))
		return false;
	/* Only this call's successful original stage can reach installation.
	 * A caller-supplied image or a failed stage cannot be rehabilitated. */
	LWLockAcquire(RelationMappingLock, LW_EXCLUSIVE);
	if ((!shared && MyDatabaseTableSpace != tsid)
		|| !cluster_relmap_retention_runtime_check_staged_v2(&sample, &staged)
		|| !relmap_producer_staged_v2(&staged)
		|| !cluster_relmap_retention_runtime_check_staged_v2(&sample, &staged))
		goto refused;

	/* Same original preservation as the live producer: keep mapped files
	 * across a later abort, including when a subsequent check refuses. */
	for (int32 i = 0; i < staged.pending.num_mappings; i++)
	{
		RelFileLocator locator;

		locator.spcOid = tsid;
		locator.dbOid = staged.identity.dbid;
		locator.relNumber = staged.pending.mappings[i].mapfilenumber;
		RelationPreserveStorage(locator, false);
	}
	if ((!shared && MyDatabaseTableSpace != tsid) || !relmap_producer_staged_v2(&staged)
		|| !cluster_relmap_retention_runtime_check_staged_v2(&sample, &staged))
		goto refused;

	/* No fallible work after adoption. Terminal publication remains separate. */
	memcpy(shared ? &shared_map : &local_map, &staged.pending, sizeof(RelMapFile));
	LWLockRelease(RelationMappingLock);
	ForceSyncCommit();
	*owner_out = sample;
	*staged_out = staged;
	return true;

refused:
	LWLockRelease(RelationMappingLock);
	return false;
}

bool
cluster_relmap_producer_prepare_v2(bool shared, const RelMapFile *updates,
	ClusterRelmapOwnerSampleV2 *owner_out, ClusterRelmapV2Image *staged_out)
{
	return relmap_producer_prepare_v2(shared, updates, owner_out, staged_out, NULL);
}

bool
cluster_relmap_producer_arm_v2(bool shared, const RelMapFile *updates)
{
	ClusterRelmapProducerArmV2 *arm = &cluster_relmap_v2_arms[shared ? 0 : 1];
	ClusterRelmapOwnerSampleV2 sample;
	ClusterRelmapV2Image staged;

	if ((!relmap_managed_writer && relmap_writer_has_borrows_v2())
		|| !relmap_writer_borrows_current_v2()
		|| arm->armed || cluster_relmap_v2_finish_entered || cluster_relmap_v2_prepare_unfinished
		|| cluster_relmap_publish_arms[0].armed || cluster_relmap_publish_arms[1].armed)
		return false;
	for (int slot = 0; slot < 2; slot++)
	{
		const ClusterRelmapProducerArmV2 *previous = &cluster_relmap_v2_arms[slot];

		if (previous->armed && (!cluster_relmap_owner_matches_v2(&previous->sample)
			|| (!previous->staged.identity.shared && MyDatabaseId != previous->staged.identity.dbid)))
			return false;
	}
	if (!relmap_producer_prepare_v2(shared, updates, &sample, &staged,
		&cluster_relmap_v2_prepare_unfinished) || !relmap_writer_borrows_current_v2())
		return false;
	/* Only nofail stores follow the original successful prepare. */
	arm->managed = relmap_managed_writer != NULL;
	if (arm->managed) {
		arm->file = relmap_managed_writer->files[shared ? 0 : 1];
		arm->config = relmap_managed_writer->format.config;
	}
	arm->sample = sample;
	arm->staged = staged;
	arm->armed = true;
	cluster_relmap_v2_prepare_unfinished = false;
	return true;
}

void
cluster_relmap_producer_precommit_v2(bool is_parallel_worker)
{
	if (active_shared_updates.num_mappings == 0 && active_local_updates.num_mappings == 0
		&& pending_shared_updates.num_mappings == 0 && pending_local_updates.num_mappings == 0)
		return;
	/* Check the original backend context and the whole activated batch before
	 * the singleton acquisition can wait or its first flavour can stage. */
	if (!cluster_enabled || !cluster_shared_config
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES
		|| MyBackendType != B_BACKEND || MyProcPid <= 0 || CritSectionCount != 0
		|| ShutdownRequestPending || !IsTransactionState() || RecoveryInProgress()
		|| LWLockHeldByMe(RelationMappingLock) || LWLockHeldByMe(XidGenLock)
		|| is_parallel_worker || pending_shared_updates.num_mappings != 0
		|| pending_local_updates.num_mappings != 0
		|| active_shared_updates.num_mappings < 0 || active_shared_updates.num_mappings > MAX_MAPPINGS
		|| active_local_updates.num_mappings < 0 || active_local_updates.num_mappings > MAX_MAPPINGS
		|| (active_local_updates.num_mappings != 0 && (!OidIsValid(MyDatabaseTableSpace)
			|| MyDatabaseTableSpace == GLOBALTABLESPACE_OID))
		|| cluster_relmap_publish_arms[0].armed || cluster_relmap_publish_arms[1].armed
		|| cluster_relmap_v2_arms[0].armed || cluster_relmap_v2_arms[1].armed
		|| cluster_relmap_v2_finish_entered || cluster_relmap_v2_prepare_unfinished)
		ereport(ERROR,
			(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
			 errmsg("cluster relation map preparation cannot consume the current update batch")));

	/* Both flavours share the original singleton, as in the original writer.
	 * Capture/assignment, retention begin and local MappingLock follow it. */
	if (!cluster_relmap_authority_x_held() && !cluster_relmap_authority_x_lock())
		ereport(ERROR,
			(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
			 errmsg("could not acquire the cluster relation map authority lock")));

	/* The caller retains original abort-lock and failure/terminal duties.
	 * A refusal may follow durable effects, including the other flavour;
	 * propagate ERROR without clearing either queued input or old custody. */
	if ((active_shared_updates.num_mappings != 0
			&& !cluster_relmap_producer_arm_v2(true, &active_shared_updates))
		|| (active_local_updates.num_mappings != 0
			&& !cluster_relmap_producer_arm_v2(false, &active_local_updates)))
		ereport(ERROR,
			(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
			 errmsg("cluster relation map preparation could not complete before commit")));

	/* A later flavour's preparation can outlive an earlier owner check.
	 * Keep the whole input batch until every saved owner is current again. */
	for (int slot = 0; slot < 2; slot++)
	{
		const ClusterRelmapProducerArmV2 *arm = &cluster_relmap_v2_arms[slot];

		if (arm->armed && (!cluster_relmap_owner_matches_v2(&arm->sample)
			|| (!arm->staged.identity.shared && MyDatabaseId != arm->staged.identity.dbid)))
			ereport(ERROR,
				(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				 errmsg("cluster relation map preparation lost its original update batch owner")));
	}
	/* The managed owner also needs the final control reread and confirmed
	 * CF release. It retires the whole queue only after those checks. */
	if (relmap_managed_writer != NULL)
		return;
	/* Only nofail queue retirement follows the final original-owner checks. */
	active_shared_updates.num_mappings = 0;
	active_local_updates.num_mappings = 0;
}

/* CF is always acquired after the original singleton, before MappingLock.
 * No wait for that singleton is allowed beneath an inherited CF. */
static bool
relmap_writer_cf_enter_v2(bool *owned)
{
	*owned = false;
	if (CritSectionCount || LWLockHeldByMe(RelationMappingLock) || LWLockHeldByMe(ControlFileLock)
		|| LWLockHeldByMe(XidGenLock))
		return false;
	if (!cluster_relmap_authority_x_held()) {
		if (cluster_cf_held_is_clusterwide(ShareLock)
			|| cluster_cf_held_is_clusterwide(ExclusiveLock) || !cluster_relmap_authority_x_lock())
			return false;
	}
	if (!cluster_cf_held_is_clusterwide(ShareLock)
		&& !cluster_cf_held_is_clusterwide(ExclusiveLock)) {
		if (!cluster_cf_lock(ShareLock))
			return false;
		*owned = true;
	}
	return true;
}

/* PGRAC: keep the original creation operation under one selected control
 * format. Managed targets require the original owner's independent creation
 * batch; without that input, refuse before source I/O or a legacy target effect.
 * Spec: 2026-11-01-pre2-e1-format-closure-v1.2-path-c.md */
static void
cluster_copy_relmap_from_control(Oid dbid, Oid tsid, char *srcdbpath, char *dstdbpath, Oid srcdbid,
								 Oid srctsid)
{
	ClusterControlRelmapFormatV2 before, after;
	RelMapFile map;
	volatile bool owned_cf = false;
	volatile bool local_operation = false;
	bool owned_x = !cluster_relmap_authority_x_held();

	PG_TRY();
	{
		if (!relmap_writer_cf_enter_v2((bool *)&owned_cf))
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
							errmsg("relation map copy requires X then CF before MappingLock")));
		if (cluster_control_root_relmap_format_locked_v2(MaxAllocSize, &before)
			!= CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
							errmsg("relation map copy has no complete control-selected format")));
		if (before.root_version != 3)
			ereport(ERROR,
					(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
					 errmsg("relation map copy requires the registered target creation batch")));

		/* Exact legacy ROOT only; the unchanged reader borrows this CF.
		 * Never release/reselect control between source and target. */
		local_operation = true;
		read_relmap_file(&map, srcdbpath, false, ERROR, srcdbid, srctsid);
		LWLockAcquire(RelationMappingLock, LW_EXCLUSIVE);
		write_relmap_file(&map, true, false, false, dbid, tsid, dstdbpath);
		LWLockRelease(RelationMappingLock);
		if (cluster_control_root_relmap_format_locked_v2(MaxAllocSize, &after)
				!= CLUSTER_CONTROL_ROOT_OK_PRIMARY
			|| memcmp(&before, &after, sizeof(before)))
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
							errmsg("relation map control input changed during copy")));
		if (owned_cf) {
			/* Latch before the fallible release: an unconfirmed S6 is not
			 * retried from ERROR cleanup. Original X/creation debt remains. */
			owned_cf = false;
			if (cluster_cf_unlock_confirmed(ShareLock) != CLUSTER_CF_RELEASE_CONFIRMED)
				ereport(ERROR, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
								errmsg("relation map copy control release is unconfirmed")));
		}
		if (owned_x)
			cluster_relmap_authority_x_unlock();
	}
	PG_CATCH();
	{
		/* Entry forbids an inherited MappingLock. The original reader or
		 * writer can leave ours held on ERROR; release it before CF. Keep
		 * singleton X for the original abort/creation owner, never cancel
		 * registration or release another owner's inherited CF. */
		HOLD_INTERRUPTS();
		PG_TRY();
		{
			if (local_operation && LWLockHeldByMe(RelationMappingLock)) {
				/* ERROR reset the acquisition holdoff; replace the one
				 * consumed by release, as LWLockReleaseAll does. */
				HOLD_INTERRUPTS();
				LWLockRelease(RelationMappingLock);
			}
			if (owned_cf) {
				owned_cf = false;
				(void)cluster_cf_unlock_confirmed(ShareLock);
			}
		}
		PG_FINALLY();
		{
			/* A second ERROR in CF cleanup resets the count again. */
			if (InterruptHoldoffCount > 0)
				RESUME_INTERRUPTS();
		}
		PG_END_TRY();
		PG_RE_THROW();
	}
	PG_END_TRY();
}

static bool
relmap_writer_selection_v2(RelmapManagedWriterV2 *w, bool finishing)
{
	if ((finishing
		 && cluster_control_root_relmap_format_locked_v2(MaxAllocSize, &w->format)
				!= CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		|| w->format.root_version != 4
		|| cluster_control_root_relmap_selection_read_locked_v4(&w->format.config, MaxAllocSize,
																&w->selection)
			   != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return false;
	for (int slot = 0; slot < 2; slot++) {
		const ClusterRelmapProducerArmV2 *arm = &cluster_relmap_v2_arms[slot];
		bool needed = finishing ? arm->armed
								: (slot == 0 ? active_shared_updates.num_mappings
											 : active_local_updates.num_mappings)
									  != 0;
		unsigned char reference[128];
		if (!needed)
			continue;
		if (!cluster_control_root_relmap_selection_lookup_v4(
				w->selection, slot == 0 ? InvalidOid : MyDatabaseId,
				slot == 0 ? GLOBALTABLESPACE_OID : MyDatabaseTableSpace, 0, &w->files[slot]))
			return false;
		if (finishing
			&& (!arm->managed || memcmp(&arm->config, &w->format.config, sizeof(arm->config))
				|| !cluster_recovery_file_identity_encode_v2(&arm->file, reference,
															 sizeof(reference))
				|| !cluster_recovery_file_identity_matches_v2(reference, sizeof(reference),
															  &w->files[slot])))
			return false;
	}
	return cluster_control_root_relmap_selection_recheck_locked_v4(w->selection)
		   == CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static bool
relmap_writer_acquire_borrows_v2(RelmapManagedWriterV2 *w)
{
	ClusterControlNativeTableInfoV2 info;
	ClusterControlRelmapReferenceV2 reference;
	if (relmap_writer_has_borrows_v2() || cluster_relmap_v2_prepare_unfinished
		|| cluster_relmap_v2_finish_entered || !cluster_control_native_files_info_v2(&info)
		|| info.mode != CLUSTER_NATIVE_FILES_MANAGED_V2
		|| !cluster_control_root_relmap_selection_reference_v4(w->selection, &reference)
		|| memcmp(&info.control, &reference, sizeof(reference)))
		return false;
	for (int slot = 0; slot < 2; slot++) {
		ClusterRelmapProducerArmV2 *arm = &cluster_relmap_v2_arms[slot];
		ClusterControlFileKeyV2 key = { 0 };
		uint8 wire[128];
		if (!(slot ? active_local_updates.num_mappings : active_shared_updates.num_mappings))
			continue;
		key.kind = w->files[slot].kind;
		key.origin = w->files[slot].origin;
		key.database_oid = w->files[slot].database_oid;
		key.tablespace_oid = w->files[slot].tablespace_oid;
		key.object_id = w->files[slot].object_id;
		if (arm->armed || !cluster_control_native_file_acquire_v2(&key, &arm->native_file))
			return false;
		/* No fallible operation between acquisition and retaining its duty. */
		arm->native_borrowed = true;
		if (!cluster_recovery_file_identity_encode_v2(&w->files[slot], wire, sizeof(wire))
			|| !cluster_recovery_file_identity_matches_v2(wire, sizeof(wire),
														  &arm->native_file.expected)
			|| arm->native_file.table_generation != info.table_generation
			|| arm->native_file.startup_generation != info.startup_generation)
			return false;
	}
	return relmap_writer_borrows_current_v2();
}

static void
relmap_writer_cleanup_v2(RelmapManagedWriterV2 *w, bool owned)
{
	HOLD_INTERRUPTS();
	relmap_managed_writer = NULL;
	/* Entry excluded an inherited MappingLock; an ERROR from our stage can
	 * leave this local lock held until native abort cleanup, which is too late
	 * for releasing the outer control interval. */
	if (LWLockHeldByMe(RelationMappingLock))
		LWLockRelease(RelationMappingLock);
	cluster_control_root_relmap_selection_destroy_v4(&w->selection);
	if (owned)
		(void)cluster_cf_unlock_confirmed(ShareLock);
	RESUME_INTERRUPTS();
}

static bool
relmap_control_update_batch_v2(bool is_parallel_worker)
{
	RelmapManagedWriterV2 *w;
	ClusterControlRelmapFormatV2 after;
	volatile bool owned = false;
	volatile bool managed = false;
	if (!active_shared_updates.num_mappings && !active_local_updates.num_mappings
		&& !pending_shared_updates.num_mappings && !pending_local_updates.num_mappings) {
		return false;
	}
	/* An entered managed attempt cannot fall back to raw after any later
	 * format change, even if no namespace obtained a prepare receipt. */
	if (relmap_writer_has_borrows_v2())
		ereport(ERROR, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
			errmsg("relation map writer retains an unfinished native file borrow")));
	/* The common no-update commit does not allocate or acquire any lock. */
	if (CritSectionCount || LWLockHeldByMe(RelationMappingLock) || LWLockHeldByMe(ControlFileLock)
		|| LWLockHeldByMe(XidGenLock))
		ereport(ERROR, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
						errmsg("relation map writer requires an unlocked original transaction"),
						errhint("Enter before local mapping and transaction allocation locks.")));
	w = palloc0(sizeof(*w));
	if (!relmap_writer_cf_enter_v2((bool *)&owned))
		ereport(ERROR,
				(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				 errmsg("relation map writer requires original authority before control selection"),
				 errhint("Keep the original transaction and file protections until recovery.")));
	PG_TRY();
	{
		if (cluster_control_root_relmap_format_locked_v2(MaxAllocSize, &w->format)
			!= CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
							errmsg("relation map writer has no complete control format"),
							errhint("Restore the original complete control registration before "
									"retrying the transaction.")));
		managed = w->format.root_version == 4;
		if (managed) {
			if (!relmap_writer_selection_v2(w, false) || !relmap_writer_acquire_borrows_v2(w))
				ereport(ERROR,
						(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
						 errmsg("managed relation map writer has no complete file registration"),
						 errhint("Preserve the original transaction and registered files.")));
			relmap_managed_writer = w;
			cluster_relmap_producer_precommit_v2(is_parallel_worker);
			relmap_managed_writer = NULL;
			if (!relmap_writer_borrows_current_v2()
				|| cluster_control_root_relmap_selection_recheck_locked_v4(w->selection)
				!= CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				ereport(ERROR,
						(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
						 errmsg("managed relation map registration changed during preparation"),
						 errhint("Preserve the pending files and original retention debt.")));
		}
		if (cluster_control_root_relmap_format_locked_v2(MaxAllocSize, &after)
				!= CLUSTER_CONTROL_ROOT_OK_PRIMARY
			|| memcmp(&w->format, &after, sizeof(after)))
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
							errmsg("relation map format changed during preparation"),
							errhint("Preserve the original transaction and file protections.")));
		cluster_control_root_relmap_selection_destroy_v4(&w->selection);
		if (owned) {
			owned = false;
			if (cluster_cf_unlock_confirmed(ShareLock) != CLUSTER_CF_RELEASE_CONFIRMED)
				ereport(ERROR,
						(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
						 errmsg("relation map control release is unconfirmed"),
						 errhint("Preserve all original pending files and retention debt.")));
		}
	}
	PG_CATCH();
	{
		if (managed && (cluster_relmap_v2_arms[0].armed || cluster_relmap_v2_arms[1].armed
					|| relmap_writer_has_borrows_v2()))
			cluster_relmap_v2_prepare_unfinished = true;
		relmap_writer_cleanup_v2(w, owned);
		pfree(w);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(w);
	if (managed)
		active_shared_updates.num_mappings = active_local_updates.num_mappings = 0;
	return managed;
}

static bool
relmap_writer_finish_managed_v2(bool is_commit)
{
	RelmapManagedWriterV2 *w = palloc0(sizeof(*w));
	ClusterControlRelmapFormatV2 after;
	volatile bool owned = false;
	volatile bool ok = false;
	if (!relmap_writer_cf_enter_v2((bool *)&owned)) {
		pfree(w);
		return false;
	}
	PG_TRY();
	{
		ok = relmap_writer_selection_v2(w, true) && relmap_writer_borrows_current_v2();
		for (int slot = 0; ok && slot < 2; slot++) {
			const ClusterRelmapProducerArmV2 *arm = &cluster_relmap_v2_arms[slot];
			if (!arm->armed)
				continue;
			ok = (is_commit ? cluster_relmap_retention_runtime_publish_managed_v2(
								  &arm->sample, &arm->file, &arm->staged)
							: cluster_relmap_retention_runtime_discard_pending_managed_v2(
								  &arm->sample, &arm->file, &arm->staged))
				 == CLUSTER_RELMAP_V2_CLEARED_POSTREAD;
			/* Recheck even a normal unsuccessful terminal result. */
			{
				bool current = relmap_writer_borrows_current_v2();
				ok = ok && current;
			}
			if (ok)
				ok = cluster_control_root_relmap_selection_recheck_locked_v4(w->selection)
					 == CLUSTER_CONTROL_ROOT_OK_PRIMARY;
		}
		if (ok)
			ok = cluster_control_root_relmap_format_locked_v2(MaxAllocSize, &after)
					 == CLUSTER_CONTROL_ROOT_OK_PRIMARY
				 && !memcmp(&w->format, &after, sizeof(after));
		cluster_control_root_relmap_selection_destroy_v4(&w->selection);
		if (owned) {
			owned = false;
			if (cluster_cf_unlock_confirmed(ShareLock) != CLUSTER_CF_RELEASE_CONFIRMED)
				ok = false;
		}
	}
	PG_CATCH();
	{
		relmap_writer_cleanup_v2(w, owned);
		pfree(w);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(w);
	return ok;
}

static bool
relmap_producer_finish_v2(bool is_commit, bool keep_custody)
{
	if (cluster_relmap_v2_finish_entered || cluster_relmap_v2_prepare_unfinished
		|| (!cluster_relmap_v2_arms[0].armed && !cluster_relmap_v2_arms[1].armed))
		return false;
	/* Latch before any fallible check or I/O. Even a partial cleanup must not
	 * be retried here, including by switching to the other terminal polarity. */
	cluster_relmap_v2_finish_entered = true;
	if (!relmap_writer_borrows_current_v2()
		|| cluster_relmap_publish_arms[0].armed || cluster_relmap_publish_arms[1].armed
		|| LWLockHeldByMe(RelationMappingLock) || LWLockHeldByMe(XidGenLock)
		|| (is_commit && keep_custody && IsTransactionState()))
		return false;
	for (int slot = 0; slot < 2; slot++)
	{
		const ClusterRelmapProducerArmV2 *arm = &cluster_relmap_v2_arms[slot];

		if (arm->armed && (!cluster_relmap_owner_terminal_matches_v2(&arm->sample)
			|| (!arm->staged.identity.shared && MyDatabaseId != arm->staged.identity.dbid)))
			return false;
	}
	if (cluster_relmap_v2_arms[0].managed || cluster_relmap_v2_arms[1].managed) {
		if (!relmap_writer_finish_managed_v2(is_commit))
			return false;
	} else
		for (int slot = 0; slot < 2; slot++) {
			const ClusterRelmapProducerArmV2 *arm = &cluster_relmap_v2_arms[slot];
			ClusterRelmapV2ClearResult result;

			if (!arm->armed)
				continue;
			result = is_commit
						 ? cluster_relmap_retention_runtime_publish_v2(&arm->sample, &arm->staged)
						 : cluster_relmap_retention_runtime_discard_pending_v2(&arm->sample,
																			   &arm->staged);
			if (result != CLUSTER_RELMAP_V2_CLEARED_POSTREAD)
				return false;
		}
	for (int slot = 0; slot < 2; slot++)
	{
		const ClusterRelmapProducerArmV2 *arm = &cluster_relmap_v2_arms[slot];

		if (arm->armed && (!cluster_relmap_owner_terminal_matches_v2(&arm->sample)
			|| (!arm->staged.identity.shared && MyDatabaseId != arm->staged.identity.dbid)))
			return false;
	}
	/* Retire local custody only. Original pins and all caller duties remain. */
	if (!keep_custody)
	{
		if (!relmap_writer_release_borrows_v2())
			return false;
		memset(cluster_relmap_v2_arms, 0, sizeof(cluster_relmap_v2_arms));
		cluster_relmap_v2_finish_entered = false;
	}
	return true;
}

bool
cluster_relmap_producer_finish_v2(bool is_commit)
{
	return relmap_producer_finish_v2(is_commit, false);
}

static void relmap_producer_postcommit_failed_v2(const char *stage) pg_attribute_noreturn();

static void
relmap_producer_postcommit_failed_v2(const char *stage)
{
	error_context_stack = NULL;
	MemoryContextSwitchTo(ErrorContext);
	ereport(PANIC,
		(errcode(ERRCODE_INTERNAL_ERROR),
		 errmsg("cluster relation map publication could not complete after commit"),
		 errdetail_internal("stage=%s", stage),
		 errhidecontext(true), errhidestmt(true)));
	pg_unreachable();
}

static bool
relmap_producer_postcommit_current_v2(void)
{
	if (!relmap_writer_borrows_current_v2() || !cluster_relmap_v2_finish_entered
		|| (!cluster_relmap_v2_arms[0].armed && !cluster_relmap_v2_arms[1].armed))
		return false;
	for (int slot = 0; slot < 2; slot++)
	{
		const ClusterRelmapProducerArmV2 *arm = &cluster_relmap_v2_arms[slot];

		if (arm->armed && (!cluster_relmap_owner_terminal_matches_v2(&arm->sample)
			|| (!arm->staged.identity.shared && MyDatabaseId != arm->staged.identity.dbid)))
			return false;
	}
	return true;
}

void
cluster_relmap_producer_postcommit_v2(void)
{
	if (!cluster_relmap_v2_arms[0].armed && !cluster_relmap_v2_arms[1].armed
		&& !cluster_relmap_v2_prepare_unfinished)
		return;

	PG_TRY();
	{
		if (!relmap_producer_finish_v2(true, true))
			relmap_producer_postcommit_failed_v2("CLEANUP");
		for (int slot = 0; slot < 2; slot++)
		{
			const ClusterRelmapProducerArmV2 *arm = &cluster_relmap_v2_arms[slot];
			SharedInvalidationMessage msg;

			if (!arm->armed)
				continue;
			/* Both original pairs are clean before any backend-visible inval. */
			msg.rm.id = SHAREDINVALRELMAP_ID;
			msg.rm.dbId = arm->staged.identity.dbid;
			SendSharedInvalidMessages(&msg, 1);
			if (!relmap_producer_postcommit_current_v2())
				relmap_producer_postcommit_failed_v2("INVALIDATION_SOURCE");
			if (cluster_peer_mode_enabled())
			{
				ClusterSinvalAckResult result = CLUSTER_SINVAL_ACK_TIMEOUT;

				/* Only the original notification policy retries, never storage. */
				for (int attempt = 0; attempt < CLUSTER_RELMAP_PUBLISH_RETRIES; attempt++)
				{
					result = cluster_sinval_enqueue_and_wait_ack(&msg, 1);
					if (!relmap_producer_postcommit_current_v2())
						relmap_producer_postcommit_failed_v2("ACK_SOURCE");
					if (result == CLUSTER_SINVAL_ACK_DONE)
						break;
					ereport(WARNING,
						(errmsg("cluster relmap invalidation not acknowledged "
							"(attempt %d of %d), retrying",
							attempt + 1, CLUSTER_RELMAP_PUBLISH_RETRIES)));
				}
				if (result != CLUSTER_SINVAL_ACK_DONE)
					relmap_producer_postcommit_failed_v2("ACK");
			}
		}
		if (!relmap_producer_postcommit_current_v2())
			relmap_producer_postcommit_failed_v2("RELEASE_SOURCE");
		/* Storage and notifications are complete. Retire each borrow once
		 * before X; a refusal retains all remaining duty. */
		if (!relmap_writer_release_borrows_v2())
			relmap_producer_postcommit_failed_v2("NATIVE_BORROW_RELEASE");
		cluster_relmap_authority_x_unlock();
		memset(cluster_relmap_v2_arms, 0, sizeof(cluster_relmap_v2_arms));
		cluster_relmap_v2_finish_entered = false;
	}
	PG_CATCH();
	{
		/* A committed transaction must not reach ordinary abort cleanup. */
		error_context_stack = NULL;
		MemoryContextSwitchTo(ErrorContext);
		EmitErrorReport();
		relmap_producer_postcommit_failed_v2("ERROR");
	}
	PG_END_TRY();
}

static void relmap_producer_abort_failed_v2(const char *stage) pg_attribute_noreturn();

static void
relmap_producer_abort_failed_v2(const char *stage)
{
	error_context_stack = NULL;
	MemoryContextSwitchTo(ErrorContext);
	ereport(PANIC,
		(errcode(ERRCODE_INTERNAL_ERROR),
		 errmsg("cluster relation map discard could not complete during abort"),
		 errdetail_internal("stage=%s", stage),
		 errhidecontext(true), errhidestmt(true)));
	pg_unreachable();
}

void
cluster_relmap_producer_abort_v2(void)
{
	if (!cluster_relmap_v2_arms[0].armed && !cluster_relmap_v2_arms[1].armed
		&& !cluster_relmap_v2_prepare_unfinished)
		return;

	PG_TRY();
	{
		/* The original abort decision can precede TRANS_ABORT. It is the
		 * caller's decision, never inferred from transaction-state tests. */
		if (!relmap_producer_finish_v2(false, true))
			relmap_producer_abort_failed_v2("DISCARD");
		/* Storage is complete; X stays held until all borrows retire. */
		if (!relmap_writer_release_borrows_v2())
			relmap_producer_abort_failed_v2("NATIVE_BORROW_RELEASE");
		cluster_relmap_authority_x_unlock();
		memset(cluster_relmap_v2_arms, 0, sizeof(cluster_relmap_v2_arms));
		cluster_relmap_v2_finish_entered = false;
	}
	PG_CATCH();
	{
		/* Never continue native abort cleanup after an uncertain discard. */
		error_context_stack = NULL;
		MemoryContextSwitchTo(ErrorContext);
		EmitErrorReport();
		relmap_producer_abort_failed_v2("ERROR");
	}
	PG_END_TRY();
}

static void
cluster_perform_relmap_update(bool shared, const RelMapFile *updates)
{
	Oid			dbid = shared ? InvalidOid : MyDatabaseId;
	Oid			tsid = shared ? GLOBALTABLESPACE_OID : MyDatabaseTableSpace;
	RelMapFile	newmap;
	ClusterRelmapAuthorityHeader hdr;
	ClusterRelmapOwner owner;
	ClusterRelmapPublishArm *arm = &cluster_relmap_publish_arms[shared ? 0 : 1];
	ClusterRelmapOwnerSampleV2 owner_sample;
	uint64		newgen;
	XLogRecPtr	lsn;
	xl_relmap_update xlrec;
	int32		i;

	Assert(!arm->armed);

	/*
	 * Singleton cluster X lock.  One transaction can commit both a shared
	 * and a per-db map update; both stage under a single hold, released
	 * after the post-commit publish round (or by abort).
	 */
	if (!cluster_relmap_authority_x_held() &&
		!cluster_relmap_authority_x_lock())
		ereport(ERROR,
				(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				 errmsg("could not acquire the cluster relation map authority lock"),
				 errhint("The cluster lock service is unreachable; retry once the "
						 "cluster is healthy.")));

	/*
	 * Unresolved-pending guard (r4-P1): while any staged pending image is
	 * awaiting publish or arbitration, every other relmap write in the
	 * cluster fails closed.  Our own lock hold guarantees no LIVE writer
	 * races us, so a pending here is a dead writer's residue.
	 */
	if (!cluster_relmap_authority_read_header(shared, dbid, &hdr))
		ereport(ERROR,
				(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				 errmsg("cluster relmap authority for %s map is unavailable",
						shared ? "the shared" : "this database's"),
				 errhint("Check cluster.shared_data_dir.")));
	if (hdr.pending_generation != 0)
		ereport(ERROR,
				(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				 errmsg("cluster relmap write is blocked by an unresolved pending "
						"image (owner node %d, xid %u)",
						(int) hdr.owner_node, hdr.owner_xid),
				 errhint("A relation-map writer died before publishing; recovery "
						 "arbitration resolves the pending image.")));

	/* Fix the WAL owner before taking the local lock or writing relmap WAL. */
	if (!cluster_relmap_owner_capture_v2(&owner_sample))
		ereport(ERROR,
				(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				 errmsg("could not capture the cluster relation map writer identity")));

	LWLockAcquire(RelationMappingLock, LW_EXCLUSIVE);

	/* This legacy producer already holds its original authority header and
	 * MappingLock. Keep its strict legacy reader; ordinary managed cache
	 * admission is a separate registered-address path. */
	cluster_read_relmap_from_authority(shared ? &shared_map : &local_map,
		shared ? "global" : DatabasePath, true, FATAL);
	if (shared)
		memcpy(&newmap, &shared_map, sizeof(RelMapFile));
	else
		memcpy(&newmap, &local_map, sizeof(RelMapFile));
	merge_map_updates(&newmap, updates, allowSystemTableMods);

	newgen = hdr.committed_generation + 1;

	/* Finalize the image exactly as write_relmap_file would. */
	newmap.magic = RELMAPPER_FILEMAGIC;
	if (newmap.num_mappings < 0 || newmap.num_mappings > MAX_MAPPINGS)
		elog(ERROR, "attempt to write bogus relation mapping");
	INIT_CRC32C(newmap.crc);
	COMP_CRC32C(newmap.crc, (char *) &newmap, offsetof(RelMapFile, crc));
	FIN_CRC32C(newmap.crc);

	if (!cluster_relmap_owner_matches_v2(&owner_sample))
		ereport(ERROR,
				(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				 errmsg("cluster relation map writer identity changed before WAL insertion")));

	/*
	 * WAL first (same record as the vanilla path, so off-mode PITR and the
	 * per-thread merged replay see identical history); the record LSN goes
	 * into the owner header as the arbitration breadcrumb.
	 */
	START_CRIT_SECTION();
	xlrec.dbid = dbid;
	xlrec.tsid = tsid;
	xlrec.nbytes = sizeof(RelMapFile);
	XLogBeginInsert();
	XLogRegisterData((char *) (&xlrec), MinSizeOfRelmapUpdate);
	XLogRegisterData((char *) &newmap, sizeof(RelMapFile));
	lsn = XLogInsert(RM_RELMAP_ID, XLOG_RELMAP_UPDATE);
	XLogFlush(lsn);
	END_CRIT_SECTION();

	if (!cluster_relmap_owner_matches_v2(&owner_sample))
		ereport(ERROR,
				(errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
				 errmsg("cluster relation map writer identity changed before staging")));

	/*
	 * Stage the pending image (durable, torn-safe; the substrate PANICs on
	 * I/O failure -- fail-stop, same posture as the CF authority write).
	 * WAL precedes pending precedes commit: a crash at any point in
	 * between leaves an unpublished pending whose owner never committed,
	 * which arbitration discards.
	 */
	owner.owner_node = (int16) owner_sample.owner.node;
	owner.owner_xid = XidFromFullTransactionId(FullTransactionIdFromU64(owner_sample.owner.top_full_xid));
	owner.owner_epoch = owner_sample.owner.membership_epoch;
	owner.relmap_lsn = (uint64) lsn;
	cluster_relmap_authority_write_pending(shared, dbid, (const char *) &newmap,
										   (uint32) sizeof(RelMapFile),
										   newgen, &owner);

	/*
	 * Keep the new physical files across a later abort (same cheat as the
	 * vanilla path: mapped files live in pg_global or the database's
	 * default tablespace).
	 */
	for (i = 0; i < newmap.num_mappings; i++)
	{
		RelFileLocator rlocator;

		rlocator.spcOid = tsid;
		rlocator.dbOid = dbid;
		rlocator.relNumber = newmap.mappings[i].mapfilenumber;
		RelationPreserveStorage(rlocator, false);
	}

	/* Our own process adopts the new map now (vanilla semantics). */
	if (shared)
		memcpy(&shared_map, &newmap, sizeof(RelMapFile));
	else
		memcpy(&local_map, &newmap, sizeof(RelMapFile));

	LWLockRelease(RelationMappingLock);

	/* Arm the post-commit publish; the commit record must be durable. */
	arm->armed = true;
	arm->shared = shared;
	arm->dbid = dbid;
	arm->generation = newgen;
	ForceSyncCommit();

	/*
	 * Test-only crash lever (t/344): die AFTER the pending image is durable
	 * but BEFORE the commit record -- arbitration must DISCARD (the owner
	 * xid never committed).  SKIP-armed => designed fail-stop.
	 */
	CLUSTER_INJECTION_POINT("cluster-relmap-crash-after-stage");
	if (cluster_injection_should_skip("cluster-relmap-crash-after-stage"))
		ereport(PANIC,
				(errmsg("cluster-relmap-crash-after-stage injection: dying with a "
						"staged, uncommitted relmap pending image")));
}

/*
 * AtEOXact_ClusterRelmapPublish
 *
 * Post-commit half of the on-mode relmap write (see the block comment
 * above).  Called from CommitTransaction after ProcArrayEndTransaction,
 * with the relmap lock and the mapped rel's AEL still held.  No-op unless
 * this transaction staged a pending image.
 */
void
AtEOXact_ClusterRelmapPublish(void)
{
	int			slot;

	/*
	 * The original native caller has committed; consume v2 custody first.
	 * Empty v2 custody is a no-op and leaves the original v1 path intact.
	 */
	cluster_relmap_producer_postcommit_v2();

	if (!cluster_relmap_publish_arms[0].armed &&
		!cluster_relmap_publish_arms[1].armed)
		return;

	/*
	 * Test-only crash lever (t/344): die AFTER the commit record is durable
	 * but BEFORE the publish -- arbitration must PUBLISH (the owner xid
	 * committed).  Checked only when this transaction actually staged
	 * (after the fast no-op return above), so arming never touches
	 * unrelated commits.
	 */
	CLUSTER_INJECTION_POINT("cluster-relmap-crash-before-publish");
	if (cluster_injection_should_skip("cluster-relmap-crash-before-publish"))
		ereport(PANIC,
				(errmsg("cluster-relmap-crash-before-publish injection: dying with "
						"a committed, unpublished relmap pending image")));

	for (slot = 0; slot < 2; slot++)
	{
		ClusterRelmapPublishArm *arm = &cluster_relmap_publish_arms[slot];
		SharedInvalidationMessage msg;

		if (!arm->armed)
			continue;

		/* Atomic durable flip; readers now adopt the new image. */
		cluster_relmap_authority_publish(arm->shared, arm->dbid, arm->generation);

		/*
		 * Invalidations strictly AFTER the publish (INV-14-8): any reload
		 * they trigger reads the new committed image.  Local ring first,
		 * then the cross-node fanout with the all-alive-peer ack barrier.
		 */
		msg.rm.id = SHAREDINVALRELMAP_ID;
		msg.rm.dbId = arm->dbid;
		SendSharedInvalidMessages(&msg, 1);

		if (cluster_peer_mode_enabled())
		{
			int			attempt;
			ClusterSinvalAckResult r = CLUSTER_SINVAL_ACK_TIMEOUT;

			for (attempt = 0; attempt < CLUSTER_RELMAP_PUBLISH_RETRIES; attempt++)
			{
				r = cluster_sinval_enqueue_and_wait_ack(&msg, 1);
				if (r == CLUSTER_SINVAL_ACK_DONE)
					break;
				ereport(WARNING,
						(errmsg("cluster relmap invalidation not acknowledged "
								"(attempt %d of %d), retrying",
								attempt + 1, CLUSTER_RELMAP_PUBLISH_RETRIES)));
			}
			if (r != CLUSTER_SINVAL_ACK_DONE)
				ereport(PANIC,
						(errmsg("cluster relmap invalidation was not acknowledged "
								"by all live peers"),
						 errdetail("The relation map authority was already "
								   "published; a peer serving the stale map would "
								   "read the wrong relation file."),
						 errhint("Fail-stop: recovery arbitration and reconfig "
								 "RESET-all restore coherence.")));
		}

		arm->armed = false;
	}

	cluster_relmap_authority_x_unlock();
}

/*
 * AtAbort_ClusterRelmapPending
 *
 * Abort half: a transaction that staged a pending image and then failed
 * before its commit record discards the staging (still under the relmap
 * lock; cluster_relmap_lock_abort_release drops the lock right after).
 * A post-commit failure never comes through here -- the publish path
 * PANICs instead (r4-P1).
 */
void
AtAbort_ClusterRelmapPending(void)
{
	int			slot;

	/*
	 * Native abort can also follow an ERROR in TRANS_COMMIT. Its later
	 * RecordTransactionAbort guard cannot protect relmap IO here. Reject
	 * transition states with v2 custody; this does not prove an abort terminal.
	 */
	if ((cluster_relmap_v2_arms[0].armed || cluster_relmap_v2_arms[1].armed
		 || cluster_relmap_v2_prepare_unfinished) && !IsTransactionState())
		relmap_producer_abort_failed_v2("NATIVE_ABORT_CONTEXT");

	/*
	 * Refusal must stop the original caller before its unconditional unlock.
	 * Empty v2 custody leaves pre-effect lock cleanup to that caller.
	 */
	cluster_relmap_producer_abort_v2();

	for (slot = 0; slot < 2; slot++)
	{
		ClusterRelmapPublishArm *arm = &cluster_relmap_publish_arms[slot];

		if (!arm->armed)
			continue;
		cluster_relmap_authority_discard_pending(arm->shared, arm->dbid,
												 arm->generation);
		arm->armed = false;
	}
}
#endif							/* USE_PGRAC_CLUSTER */

/*
 * Merge the specified updates into the appropriate "real" map,
 * and write out the changes.  This function must be used for committing
 * updates during normal multiuser operation.
 */
static void
perform_relmap_update(bool shared, const RelMapFile *updates)
{
	RelMapFile	newmap;

#ifdef USE_PGRAC_CLUSTER
	/* PGRAC: on-mode commits go through the shared authority (D5, §3.2). */
	if (cluster_shared_catalog)
	{
		cluster_perform_relmap_update(shared, updates);
		return;
	}
#endif

	/*
	 * Anyone updating a relation's mapping info should take exclusive lock on
	 * that rel and hold it until commit.  This ensures that there will not be
	 * concurrent updates on the same mapping value; but there could easily be
	 * concurrent updates on different values in the same file. We cover that
	 * by acquiring the RelationMappingLock, re-reading the target file to
	 * ensure it's up to date, applying the updates, and writing the data
	 * before releasing RelationMappingLock.
	 *
	 * There is only one RelationMappingLock.  In principle we could try to
	 * have one per mapping file, but it seems unlikely to be worth the
	 * trouble.
	 */
	LWLockAcquire(RelationMappingLock, LW_EXCLUSIVE);

	/* Be certain we see any other updates just made */
	load_relmap_file(shared, true);

	/* Prepare updated data in a local variable */
	if (shared)
		memcpy(&newmap, &shared_map, sizeof(RelMapFile));
	else
		memcpy(&newmap, &local_map, sizeof(RelMapFile));

	/*
	 * Apply the updates to newmap.  No new mappings should appear, unless
	 * somebody is adding indexes to system catalogs.
	 */
	merge_map_updates(&newmap, updates, allowSystemTableMods);

	/* Write out the updated map and do other necessary tasks */
	write_relmap_file(&newmap, true, true, true,
					  (shared ? InvalidOid : MyDatabaseId),
					  (shared ? GLOBALTABLESPACE_OID : MyDatabaseTableSpace),
					  (shared ? "global" : DatabasePath));

	/*
	 * We successfully wrote the updated file, so it's now safe to rely on the
	 * new values in this process, too.
	 */
	if (shared)
		memcpy(&shared_map, &newmap, sizeof(RelMapFile));
	else
		memcpy(&local_map, &newmap, sizeof(RelMapFile));

	/* Now we can release the lock */
	LWLockRelease(RelationMappingLock);
}

/*
 * RELMAP resource manager's routines
 */
static void
relmap_redo_apply(xl_relmap_update *xlrec, RelMapFile *newmap)
{
	char *dbpath;

	/* We need to construct the pathname for this database */
	dbpath = GetDatabasePath(xlrec->dbid, xlrec->tsid);

	/*
	 * Write out the new map and send sinval, but of course don't write a
	 * new WAL entry.  There's no surrounding transaction to tell to
	 * preserve files, either.
	 *
	 * There shouldn't be anyone else updating relmaps during WAL replay,
	 * but grab the lock to interlock against load_relmap_file().
	 *
	 * Note that we use the same WAL record for updating the relmap of an
	 * existing database as we do for creating a new database. In the
	 * latter case, taking the relmap log and sending sinval messages is
	 * unnecessary, but harmless. If we wanted to avoid it, we could add a
	 * flag to the WAL record to indicate which operation is being
	 * performed.
	 */
	LWLockAcquire(RelationMappingLock, LW_EXCLUSIVE);
	write_relmap_file(newmap, false, true, false,
					  xlrec->dbid, xlrec->tsid, dbpath);
	LWLockRelease(RelationMappingLock);

	pfree(dbpath);
}

#ifdef USE_PGRAC_CLUSTER
/* Legacy WAL has no managed creation identity. Only an explicitly selected
 * original ROOTv3 may use its unchanged writer. Keep CF before MappingLock,
 * and retain the original recovery owner/protections on every refusal.
 * Spec: 2026-11-01-pre2-e1-format-closure-v1.2-path-c.md */
static bool
cluster_redo_relmap_from_control(xl_relmap_update *xlrec, RelMapFile *newmap)
{
	ClusterControlRelmapFormatV2 before, after;
	volatile bool owned_cf = false;
	volatile bool entered_io = false;
	volatile bool ok = false;

	if (CritSectionCount || LWLockHeldByMe(RelationMappingLock)
		|| LWLockHeldByMe(ControlFileLock) || LWLockHeldByMe(XidGenLock))
		return false;
	if (!cluster_cf_held_is_clusterwide(ShareLock)
		&& !cluster_cf_held_is_clusterwide(ExclusiveLock)) {
		if (!cluster_cf_lock(ShareLock)) return false;
		owned_cf = true;
	}
	PG_TRY();
	{
		ok = cluster_control_root_relmap_format_locked_v2(MaxAllocSize, &before)
			== CLUSTER_CONTROL_ROOT_OK_PRIMARY && before.root_version == 3;
		if (ok) {
			entered_io = true;
			relmap_redo_apply(xlrec, newmap);
			ok = cluster_control_root_relmap_format_locked_v2(MaxAllocSize, &after)
				== CLUSTER_CONTROL_ROOT_OK_PRIMARY && !memcmp(&before, &after, sizeof(before));
		}
		if (owned_cf) {
			owned_cf = false; /* Never retry an unconfirmed/error release. */
			if (cluster_cf_unlock_confirmed(ShareLock) != CLUSTER_CF_RELEASE_CONFIRMED)
				ok = false;
		}
	}
	PG_CATCH();
	{
		HOLD_INTERRUPTS();
		PG_TRY();
		{
			if (entered_io && LWLockHeldByMe(RelationMappingLock)) {
				/* ERROR reset the acquisition holdoff; replace the one
				 * consumed by release, as LWLockReleaseAll does. */
				HOLD_INTERRUPTS();
				LWLockRelease(RelationMappingLock);
			}
			if (owned_cf) {
				owned_cf = false;
				(void)cluster_cf_unlock_confirmed(ShareLock);
			}
		}
		PG_FINALLY();
		{
			/* A second ERROR in CF cleanup resets the count again. */
			if (InterruptHoldoffCount > 0)
				RESUME_INTERRUPTS();
		}
		PG_END_TRY();
		PG_RE_THROW();
	}
	PG_END_TRY();
	return ok;
}
#endif

void
relmap_redo(XLogReaderState *record)
{
	uint8 info = XLogRecGetInfo(record) & ~XLR_INFO_MASK;
	xl_relmap_update header;
	RelMapFile newmap;

	if (info != XLOG_RELMAP_UPDATE)
		elog(PANIC, "relmap_redo: unknown op code %u", info);
	/* WAL lengths and backup-block refusal must hold in release builds too,
	 * before dereferencing the header or selecting any target/control input. */
	if (XLogRecHasAnyBlockRefs(record) || XLogRecGetData(record) == NULL
		|| XLogRecGetDataLen(record) != MinSizeOfRelmapUpdate + sizeof(RelMapFile))
		elog(PANIC, "relmap_redo: invalid relmap update record shape");
	memcpy(&header, XLogRecGetData(record), MinSizeOfRelmapUpdate);
	if (header.nbytes != sizeof(RelMapFile))
		elog(PANIC, "relmap_redo: wrong size %u in relmap update record", header.nbytes);
	memcpy(&newmap, XLogRecGetData(record) + MinSizeOfRelmapUpdate, sizeof(newmap));
#ifdef USE_PGRAC_CLUSTER
	/* The catalog GUC cannot bypass independently selected managed format.
	 * A managed WAL intent still requires the original episode's bound consumer;
	 * this legacy entry neither infers that input nor falls back to raw files. */
	if (cluster_shared_config) {
		if (!cluster_redo_relmap_from_control(&header, &newmap))
			ereport(PANIC, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
						 errmsg("relation map WAL has no unchanged legacy control selection")));
		return;
	}
#endif
	relmap_redo_apply(&header, &newmap);
}

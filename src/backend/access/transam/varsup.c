/*-------------------------------------------------------------------------
 *
 * varsup.c
 *	  postgres OID & XID variables support routines
 *
 * Copyright (c) 2000-2023, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *	  src/backend/access/transam/varsup.c
 *
 *-------------------------------------------------------------------------
 *
 * PGRAC MODIFICATIONS (spec-6.15 D1)
 *
 *	Modified by: SqlRush <sqlrush@gmail.com>
 *	Spec: spec-6.15-xid-space-segmentation.md
 *
 *	What changed:
 *	  - Add an explicit dormant FullXid CLOG entry while keeping the ordinary
 *	    allocator on its raw path. No production caller is activated.
 *	  - GetNewTransactionId(): when cluster.xid_striping is enabled the
 *	    issued xid is the striped candidate -- the smallest value at or
 *	    above nextXid whose 32-bit form lies in this node's congruence
 *	    class (xid mod 16 == node slot).  The wraparound limit checks
 *	    and the CLOG / commit_ts / subtrans extension all operate on
 *	    the candidate, and nextXid advances to candidate + 1 so the
 *	    native "one past last assigned" invariant is preserved for
 *	    GetSnapshotData / oldestXid consumers.  With the GUC off (the
 *	    default) the candidate equals nextXid and behaviour is
 *	    byte-identical to vanilla PostgreSQL.  D5e adds the durable
 *	    per-slot floor clamp: a candidate below this node's claimed
 *	    stripe floor (possible only through external nextXid rewinds
 *	    such as pg_resetwal) is pulled up to the first in-class value
 *	    at or above the floor, so a rewound allocator can never re-
 *	    issue values under the activation floor (D0-F2).  D3 adds the
 *	    herding-floor clamp (the observe-and-jump landing point: a
 *	    lagging node's next allocation jumps to its durably published
 *	    hwm promise) and the window hard-limit refusal (SQLSTATE 53RB2
 *	    when the candidate runs ahead of the slowest active slot by
 *	    more than 64x the herding slack — fail-closed, never tears the
 *	    single global xid window).
 *
 *	Why: striping makes the 32-bit xid value space globally unique
 *	across cluster nodes so a raw xid is self-describing about its
 *	origin node.  All candidate arithmetic lives in
 *	cluster/cluster_xid_stripe.c; this file only consumes it under
 *	XidGenLock.
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/clog.h"
#include "access/commit_ts.h"
#include "access/subtrans.h"
#include "access/transam.h"
#include "access/xact.h"
#include "access/xlogutils.h"
#include "cluster/cluster_guc.h"				/* PGRAC: spec-6.15 D3 cluster_xid_herding_slack */
#include "cluster/cluster_inject.h"			/* PGRAC: spec-6.15 D3 hard-limit injection */
#include "cluster/cluster_xid_stripe.h"		/* PGRAC: spec-6.15 D1 striped candidate */
#include "cluster/cluster_xid_stripe_boot.h"	/* PGRAC: spec-6.15 D3/D5e floor clamps + 53RB2 */
#include "commands/dbcommands.h"
#include "miscadmin.h"
#include "postmaster/autovacuum.h"
#include "storage/pmsignal.h"
#include "storage/proc.h"
#include "utils/syscache.h"
#ifdef USE_PGRAC_CLUSTER
#include "access/xlog.h"
/* PGRAC (spec-6.14 D6): shared-catalog OID lease path for GetNewObjectId. */
#include "cluster/cluster_guc.h"
#include "cluster/cluster_oid_lease.h"
#include "cluster/cluster_control_native_files.h"
#include "cluster/cluster_relmap_recovery.h"
#include "cluster/cluster_relmap_retention_runtime.h"
#endif


/* Number of OIDs to prefetch (preallocate) per XLOG write */
#define VAR_OID_PREFETCH		8192

/* pointer to "variable cache" in shared memory (set up by shmem.c) */
VariableCache ShmemVariableCache = NULL;


#ifdef USE_PGRAC_CLUSTER
/* Read-only prediction. Both initial selection and reentry after dropping
 * XidGenLock use the original counter and the same durable stripe floors.
 * The caller retains all window, epoch, finite-identity and lease gates. */
static FullTransactionId
GetNewTransactionIdCandidate(FullTransactionId next_xid, bool *striped)
{
	int			stripe_slot = cluster_xid_allocation_slot();

	*striped = stripe_slot >= 0;
	if (*striped)
	{
		FullTransactionId slot_floor = cluster_xid_stripe_my_slot_floor();
		FullTransactionId herd_floor = cluster_xid_stripe_herding_floor();

		next_xid = cluster_xid_next_striped_full(next_xid, stripe_slot);
		if (FullTransactionIdIsValid(slot_floor)
			&& FullTransactionIdPrecedes(next_xid, slot_floor))
			next_xid = cluster_xid_next_striped_full(slot_floor, stripe_slot);
		if (FullTransactionIdIsValid(herd_floor)
			&& FullTransactionIdPrecedes(next_xid, herd_floor))
			next_xid = cluster_xid_next_striped_full(herd_floor, stripe_slot);
	}
	return next_xid;
}
#endif

/* PGRAC: private request for the dormant original allocator entry. */
typedef struct RelmapXidAllocationV2 {
	uint64 system_identifier;
	uint64 database_incarnation;
	uint16 origin;
	FullTransactionId full_xid;
	bool isSubXact;
} RelmapXidAllocationV2;

/* PGRAC: one original nofail publication after all fallible extension.
 * Caller retains XidGenLock EXCLUSIVE through these stores and barriers.
 * Keep the actual-issued receipt after ProcArray publication.
 * Author: SqlRush <sqlrush@gmail.com>
 * Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md */
static void
publish_new_transaction_id(FullTransactionId full_xid, bool isSubXact)
{
	TransactionId xid = XidFromFullTransactionId(full_xid);

	/*
	 * Now advance the nextXid counter.  This must not happen until after we
	 * have successfully completed ExtendCLOG() --- if that routine fails, we
	 * want the next incoming transaction to try it again.  We cannot assign
	 * more XIDs until there is CLOG space for them.
	 */
#ifdef USE_PGRAC_CLUSTER

	/*
	 * PGRAC: spec-6.15 D1 -- republish the striped candidate (which may
	 * lie ahead of the stored nextXid) so the advance below lands at
	 * candidate + 1.  With striping off full_xid still equals nextXid
	 * and this store is a no-op.
	 */
	ShmemVariableCache->nextXid = full_xid;
#endif
	FullTransactionIdAdvance(&ShmemVariableCache->nextXid);

	/*
	 * We must store the new XID into the shared ProcArray before releasing
	 * XidGenLock.  This ensures that every active XID older than
	 * latestCompletedXid is present in the ProcArray, which is essential for
	 * correct OldestXmin tracking; see src/backend/access/transam/README.
	 *
	 * Note that readers of ProcGlobal->xids/PGPROC->xid should be careful to
	 * fetch the value for each proc only once, rather than assume they can
	 * read a value multiple times and get the same answer each time.  Note we
	 * are assuming that TransactionId and int fetch/store are atomic.
	 *
	 * The same comments apply to the subxact xid count and overflow fields.
	 *
	 * Use of a write barrier prevents dangerous code rearrangement in this
	 * function; other backends could otherwise e.g. be examining my subxids
	 * info concurrently, and we don't want them to see an invalid
	 * intermediate state, such as an incremented nxids before the array entry
	 * is filled.
	 *
	 * Other processes that read nxids should do so before reading xids
	 * elements with a pg_read_barrier() in between, so that they can be sure
	 * not to read an uninitialized array element; see
	 * src/backend/storage/lmgr/README.barrier.
	 *
	 * If there's no room to fit a subtransaction XID into PGPROC, set the
	 * cache-overflowed flag instead.  This forces readers to look in
	 * pg_subtrans to map subtransaction XIDs up to top-level XIDs. There is a
	 * race-condition window, in that the new XID will not appear as running
	 * until its parent link has been placed into pg_subtrans. However, that
	 * will happen before anyone could possibly have a reason to inquire about
	 * the status of the XID, so it seems OK.  (Snapshots taken during this
	 * window *will* include the parent XID, so they will deliver the correct
	 * answer later on when someone does have a reason to inquire.)
	 */
	if (!isSubXact)
	{
		Assert(ProcGlobal->subxidStates[MyProc->pgxactoff].count == 0);
		Assert(!ProcGlobal->subxidStates[MyProc->pgxactoff].overflowed);
		Assert(MyProc->subxidStatus.count == 0);
		Assert(!MyProc->subxidStatus.overflowed);

#ifdef USE_PGRAC_CLUSTER
		/* Keep the actual assignment, before either raw-XID publication.
		 * ProcArray readers need not also hold XidGenLock. */
		pg_atomic_write_u64(&MyProc->cluster_top_full_xid_atomic,
							U64FromFullTransactionId(full_xid));
		pg_write_barrier();
#endif
		/* LWLockRelease acts as barrier */
		MyProc->xid = xid;
		ProcGlobal->xids[MyProc->pgxactoff] = xid;
	}
	else
	{
		XidCacheStatus *substat = &ProcGlobal->subxidStates[MyProc->pgxactoff];
		int			nxids = MyProc->subxidStatus.count;

		Assert(substat->count == MyProc->subxidStatus.count);
		Assert(substat->overflowed == MyProc->subxidStatus.overflowed);

		if (nxids < PGPROC_MAX_CACHED_SUBXIDS)
		{
			MyProc->subxids.xids[nxids] = xid;
			pg_write_barrier();
			MyProc->subxidStatus.count = substat->count = nxids + 1;
		}
		else
			MyProc->subxidStatus.overflowed = substat->overflowed = true;
	}

#ifdef USE_PGRAC_CLUSTER
	/* Actual native publication only. A reserved stripe candidate, legal
	 * future ceiling or replay endpoint must never populate this receipt. */
	if (cluster_enabled && cluster_shared_config)
		cluster_relmap_recovery_issued_publish(full_xid);
#endif

}

#ifdef USE_PGRAC_CLUSTER
/* These callbacks do not acquire any additional native lock or perform I/O.
 * The original caller keeps XidGenLock; runtime owns its lexical retention
 * acquisition through the original nofail stores, including actual issuance.
 * Author: SqlRush <sqlrush@gmail.com>
 * Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md */
static void
relmap_xid_publication(void *argument)
{
	const RelmapXidAllocationV2 *allocation = argument;

	publish_new_transaction_id(allocation->full_xid, allocation->isSubXact);
}

static void
relmap_xid_candidate_check(const RelmapXidAllocationV2 *allocation,
	FullTransactionId full_xid)
{
	if (allocation != NULL
		&& cluster_relmap_retention_runtime_allocation_check_v2(
			allocation->system_identifier, allocation->database_incarnation,
			allocation->origin, U64FromFullTransactionId(full_xid)) != CLUSTER_RELMAP_RETENTION_OK)
		ereport(ERROR,
			(errcode(ERRCODE_CLUSTER_XID_AUTHORITY_UNAVAILABLE),
			 errmsg("refusing to assign a new transaction ID: relmap retention is not qualified")));
}
#endif

/*
 * Allocate the next FullTransactionId for a new transaction or
 * subtransaction.
 *
 * The new XID is also stored into MyProc->xid/ProcGlobal->xids[] before
 * returning.
 *
 * Note: when this is called, we are actually already inside a valid
 * transaction, since XIDs are now not allocated until the transaction
 * does something.  So it is safe to do a database lookup if we want to
 * issue a warning about XID wrap.
 */
static FullTransactionId
get_new_transaction_id_internal(bool isSubXact, RelmapXidAllocationV2 *allocation,
	bool full_clog, ClusterClogAllocationV2 **clog, bool *lease_effect)
{
	FullTransactionId full_xid;
	TransactionId xid;

#ifndef USE_PGRAC_CLUSTER
	(void)allocation;
	(void)clog;
	(void)lease_effect;
#endif

	/*
	 * Workers synchronize transaction state at the beginning of each parallel
	 * operation, so we can't account for new XIDs after that point.
	 */
	if (IsInParallelMode())
		elog(ERROR, "cannot assign TransactionIds during a parallel operation");

	/*
	 * During bootstrap initialization, we return the special bootstrap
	 * transaction id.
	 */
	if (IsBootstrapProcessingMode())
	{
		Assert(!isSubXact);
#ifdef USE_PGRAC_CLUSTER
		pg_atomic_write_u64(&MyProc->cluster_top_full_xid_atomic, 0);
#endif
		MyProc->xid = BootstrapTransactionId;
		ProcGlobal->xids[MyProc->pgxactoff] = BootstrapTransactionId;
		return FullTransactionIdFromEpochAndXid(0, BootstrapTransactionId);
	}

	/* safety check, we should never get this far in a HS standby */
	if (RecoveryInProgress())
		elog(ERROR, "cannot assign TransactionIds during recovery");

#ifdef USE_PGRAC_CLUSTER
retry_cluster_xid_reservation:
#endif
	LWLockAcquire(XidGenLock, LW_EXCLUSIVE);

	full_xid = ShmemVariableCache->nextXid;
	xid = XidFromFullTransactionId(full_xid);

#ifdef USE_PGRAC_CLUSTER

	/*
	 * PGRAC MODIFICATIONS (spec-6.15 D1)
	 *
	 * What changed: with xid striping active, the value we issue is the
	 * striped candidate rather than nextXid itself.  Everything below
	 * (wraparound limit checks, CLOG/commit_ts/subtrans extension, the
	 * ProcArray publish and the caller's return value) operates on the
	 * candidate; the advance at the bottom republishes candidate + 1.
	 *
	 * Why: node slot k must only ever issue 32-bit values congruent to
	 * k (mod 16) so the value space is globally unique across cluster
	 * nodes.  Candidate arithmetic is pure and lives in
	 * cluster_xid_stripe.c; with striping off (default) the slot is -1
	 * and this block is a no-op (byte-identical vanilla behaviour).
	 */
	{
		bool striped_candidate;

		full_xid = GetNewTransactionIdCandidate(full_xid, &striped_candidate);
		xid = XidFromFullTransactionId(full_xid);
		if (striped_candidate)
		{
			/*
			 * D3 window hard limit (spec §3.3): if this candidate runs
			 * ahead of the slowest active slot's published hwm by more
			 * than slack x 64, counter herding has been failing long
			 * enough (partition / isolation) that continuing to issue
			 * would tear at the single global xid window.  Refuse
			 * fail-closed; the error aborts out of XidGenLock normally.
			 */
			if (cluster_xid_stripe_window_exceeded(full_xid))
			{
				CLUSTER_INJECTION_POINT("cluster-xid-window-hard-limit");
				ereport(ERROR,
						(errcode(ERRCODE_CLUSTER_XID_WINDOW_HARD_LIMIT),
						 errmsg("refusing to assign a new transaction ID: cluster xid window hard limit reached"),
						 errdetail("This node's xid allocator runs ahead of the slowest active stripe slot by more than %d values.",
								   cluster_xid_herding_slack * 64),
						 errhint("Counter herding is not converging — check cluster connectivity, the voting disks, and lagging or isolated nodes; writes resume once herding catches up.")));
			}
		}
	}

	/*
	 * PGRAC: GCS-race round-3 P0-1 — xid wrap-barrier allocation gate.
	 *
	 * No epoch>=1 xid may be issued until this node holds proof that every
	 * member's native-prehistory coverage latch is off (durable
	 * NATIVE_RAW_REUSED stamp + LMON ack round, or the boot shortcut on an
	 * already-wrapped counter).  A raw 32-bit value below the native
	 * high-water stops being an alias-free native-era identity the moment
	 * the first epoch-1 xid exists anywhere; issuing one before the barrier
	 * completes could feed a still-latched epoch-0 peer a false LOCAL
	 * visibility verdict (rule 8.A).  Fail-closed and retryable (53RB5,
	 * mirroring the 53RB2 posture above): the LMON barrier is
	 * margin-triggered ~16M xids ahead and normally completes within a
	 * tick, so hitting this gate means the round is still in flight (or a
	 * member cannot participate — see the barrier's LOG lines).
	 */
	if (cluster_enabled && cluster_shared_catalog
		&& EpochFromFullTransactionId(full_xid) > 0
		&& !cluster_xid_wrap_barrier_passed())
		ereport(ERROR,
				(errcode(ERRCODE_CLUSTER_XID_AUTHORITY_UNAVAILABLE),
				 errmsg("refusing to assign a new transaction ID: xid epoch rollover barrier is not complete"),
				 errdetail("The first epoch-1 transaction ID may not be issued until every cluster member has durably disabled native-era prehistory routing."),
				 errhint("The barrier completes automatically within about a second; retry the transaction. If this persists, check cluster connectivity and that every member runs a barrier-capable binary.")));
	relmap_xid_candidate_check(allocation, full_xid);
#endif

	/*----------
	 * Check to see if it's safe to assign another XID.  This protects against
	 * catastrophic data loss due to XID wraparound.  The basic rules are:
	 *
	 * If we're past xidVacLimit, start trying to force autovacuum cycles.
	 * If we're past xidWarnLimit, start issuing warnings.
	 * If we're past xidStopLimit, refuse to execute transactions, unless
	 * we are running in single-user mode (which gives an escape hatch
	 * to the DBA who somehow got past the earlier defenses).
	 *
	 * Note that this coding also appears in GetNewMultiXactId.
	 *----------
	 */
	if (TransactionIdFollowsOrEquals(xid, ShmemVariableCache->xidVacLimit))
	{
		/*
		 * For safety's sake, we release XidGenLock while sending signals,
		 * warnings, etc.  This is not so much because we care about
		 * preserving concurrency in this situation, as to avoid any
		 * possibility of deadlock while doing get_database_name(). First,
		 * copy all the shared values we'll need in this path.
		 */
		TransactionId xidWarnLimit = ShmemVariableCache->xidWarnLimit;
		TransactionId xidStopLimit = ShmemVariableCache->xidStopLimit;
		TransactionId xidWrapLimit = ShmemVariableCache->xidWrapLimit;
		Oid			oldest_datoid = ShmemVariableCache->oldestXidDB;

		LWLockRelease(XidGenLock);

		/*
		 * To avoid swamping the postmaster with signals, we issue the autovac
		 * request only once per 64K transaction starts.  This still gives
		 * plenty of chances before we get into real trouble.
		 */
		if (IsUnderPostmaster && (xid % 65536) == 0)
			SendPostmasterSignal(PMSIGNAL_START_AUTOVAC_LAUNCHER);

		if (IsUnderPostmaster &&
			TransactionIdFollowsOrEquals(xid, xidStopLimit))
		{
			char	   *oldest_datname = get_database_name(oldest_datoid);

			/* complain even if that DB has disappeared */
			if (oldest_datname)
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("database is not accepting commands to avoid wraparound data loss in database \"%s\"",
								oldest_datname),
						 errhint("Stop the postmaster and vacuum that database in single-user mode.\n"
								 "You might also need to commit or roll back old prepared transactions, or drop stale replication slots.")));
			else
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("database is not accepting commands to avoid wraparound data loss in database with OID %u",
								oldest_datoid),
						 errhint("Stop the postmaster and vacuum that database in single-user mode.\n"
								 "You might also need to commit or roll back old prepared transactions, or drop stale replication slots.")));
		}
		else if (TransactionIdFollowsOrEquals(xid, xidWarnLimit))
		{
			char	   *oldest_datname = get_database_name(oldest_datoid);

			/* complain even if that DB has disappeared */
			if (oldest_datname)
				ereport(WARNING,
						(errmsg("database \"%s\" must be vacuumed within %u transactions",
								oldest_datname,
								xidWrapLimit - xid),
						 errhint("To avoid a database shutdown, execute a database-wide VACUUM in that database.\n"
								 "You might also need to commit or roll back old prepared transactions, or drop stale replication slots.")));
			else
				ereport(WARNING,
						(errmsg("database with OID %u must be vacuumed within %u transactions",
								oldest_datoid,
								xidWrapLimit - xid),
						 errhint("To avoid a database shutdown, execute a database-wide VACUUM in that database.\n"
								 "You might also need to commit or roll back old prepared transactions, or drop stale replication slots.")));
		}

		/* Re-acquire lock and start over */
		LWLockAcquire(XidGenLock, LW_EXCLUSIVE);
		full_xid = ShmemVariableCache->nextXid;
		xid = XidFromFullTransactionId(full_xid);

#ifdef USE_PGRAC_CLUSTER
		/* Reentry reads the original counter and both current floors. */
		{
			bool striped_candidate;

			full_xid = GetNewTransactionIdCandidate(full_xid, &striped_candidate);
			xid = XidFromFullTransactionId(full_xid);
		}

		/* PGRAC: GCS-race round-3 P0-1 — re-assert the wrap-barrier gate on
		 * the re-derived candidate (same predicate as the first derivation). */
		if (cluster_enabled && cluster_shared_catalog
			&& EpochFromFullTransactionId(full_xid) > 0
			&& !cluster_xid_wrap_barrier_passed())
			ereport(ERROR,
					(errcode(ERRCODE_CLUSTER_XID_AUTHORITY_UNAVAILABLE),
					 errmsg("refusing to assign a new transaction ID: xid epoch rollover barrier is not complete"),
					 errdetail("The first epoch-1 transaction ID may not be issued until every cluster member has durably disabled native-era prehistory routing."),
					 errhint("The barrier completes automatically within about a second; retry the transaction. If this persists, check cluster connectivity and that every member runs a barrier-capable binary.")));
		relmap_xid_candidate_check(allocation, full_xid);
#endif
	}

#ifdef USE_PGRAC_CLUSTER
	/* The original future-XID source and final striped candidate must retain
	 * their complete finite identity. A 64-bit carry must not restart issuance
	 * below nextXid; refuse before reservation waits, SLRU or ProcArray changes. */
	if (cluster_enabled && cluster_shared_catalog
		&& (!TransactionIdIsNormal(XidFromFullTransactionId(ShmemVariableCache->nextXid))
			|| U64FromFullTransactionId(ShmemVariableCache->nextXid) == UINT64_MAX
			|| !TransactionIdIsNormal(XidFromFullTransactionId(full_xid))
			|| U64FromFullTransactionId(full_xid) == UINT64_MAX
			|| FullTransactionIdPrecedes(full_xid, ShmemVariableCache->nextXid)))
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("refusing to assign a new transaction ID: cluster full transaction identity is exhausted or invalid")));

	/* Complete selected gap and both successors before lease or SLRU effects.
	 * Control registration never runs while the issuer lock is held. */
	if (clog && !CLOGAllocationRangeReady(ShmemVariableCache->nextXid, full_xid, clog))
	{
		FullTransactionId first = ShmemVariableCache->nextXid;

		LWLockRelease(XidGenLock);
		if (*lease_effect)
			ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							errmsg("CLOG allocation range changed after a stripe lease request")));
		CLOGPrepareForAllocation(first, full_xid, clog);
		goto retry_cluster_xid_reservation;
	}

	/* PGRAC: consume a majority-durable stripe reservation before SLRU or
	 * ProcArray mutation. QVOTEC may need XidGenLock to observe nextXid;
	 * wait outside the lock, then rederive all candidates and limits.
	 * Author: SqlRush <sqlrush@gmail.com> */
	if (cluster_enabled && cluster_shared_catalog && cluster_xid_striping
		&& !cluster_xid_stripe_lease_ready(full_xid))
	{
		LWLockRelease(XidGenLock);
		if (lease_effect)
			*lease_effect = true;
		cluster_xid_stripe_wait_lease(full_xid);
		goto retry_cluster_xid_reservation;
	}
	if (clog && !CLOGAllocationRangeReady(ShmemVariableCache->nextXid, full_xid, clog))
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("CLOG allocation identity changed before storage extension")));
	/* An authenticated child reuses the original BOOT page at xid 3.
	 * Keep the issuer's FullXid while its validated borrow pins the table.
	 * Online allocators retain their existing raw or FULL route. */
	if (clog && *clog && cluster_node_id == -1
		&& cluster_control_native_files_mode_v2() == CLUSTER_NATIVE_FILES_CREATION_V2)
		full_clog = true;
#endif

	/*
	 * If we are allocating the first XID of a new page of the commit log,
	 * zero out that commit-log page before returning. We must do this while
	 * holding XidGenLock, else another xact could acquire and commit a later
	 * XID before we zero the page.  Fortunately, a page of the commit log
	 * holds 32K or more transactions, so we don't have to do this very often.
	 *
	 * Extend pg_subtrans and pg_commit_ts too.
	 */
#ifdef USE_PGRAC_CLUSTER
	/* PGRAC: spec-6.15 D5e -- a striped candidate skips xid positions, and
	 * Extend*() only zeroes an SLRU page when handed its FIRST xid.  Walk
	 * every skipped position so every crossed page exists before the
	 * candidate is issued (the recovery-side gap fill walks per-xid the
	 * same way, procarray.c).
	 *
	 * spec-6.15 D7: the walk must run for the ORDINARY in-class stride too,
	 * not only for far jumps (the old "> CLUSTER_XID_STRIDE" gate): a CLOG
	 * page holds 32768 xids (and pg_subtrans 2048), both divisible by the
	 * stride, so a page's FIRST xid always belongs to congruence class 0 --
	 * any other node stepping its own class across a page boundary skips
	 * page-first forever and PANICs on the missing page at first status
	 * lookup.  The ordinary-step cost is at most STRIDE-1 no-op Extend*
	 * probes under XidGenLock. */
	/* PGRAC: the explicit dormant entry preserves the original epoch of
	 * skipped positions. Page initialization does not issue those values.
	 * The ordinary entry retains the original raw gap walk below. */
	if (full_clog && FullTransactionIdPrecedes(ShmemVariableCache->nextXid, full_xid))
	{
		FullTransactionId gap_full_xid = ShmemVariableCache->nextXid;

		while (FullTransactionIdPrecedes(gap_full_xid, full_xid))
		{
			TransactionId gap_xid = XidFromFullTransactionId(gap_full_xid);

			ExtendCLOGFull(gap_full_xid);
			ExtendCommitTs(gap_xid);
			ExtendSUBTRANS(gap_xid);
			FullTransactionIdAdvance(&gap_full_xid);
		}
	}
	else if (U64FromFullTransactionId(full_xid) > U64FromFullTransactionId(ShmemVariableCache->nextXid))
	{
		TransactionId gap_xid = XidFromFullTransactionId(ShmemVariableCache->nextXid);

		while (TransactionIdPrecedes(gap_xid, xid))
		{
			ExtendCLOG(gap_xid);
			ExtendCommitTs(gap_xid);
			ExtendSUBTRANS(gap_xid);
			TransactionIdAdvance(gap_xid);
		}
	}
#endif
	if (full_clog)
		ExtendCLOGFull(full_xid);
	else
		ExtendCLOG(xid);
	ExtendCommitTs(xid);
	ExtendSUBTRANS(xid);

#ifdef USE_PGRAC_CLUSTER
	if (allocation != NULL)
	{
		ClusterRelmapRetentionResult result;

		allocation->full_xid = full_xid;
		allocation->isSubXact = isSubXact;
		result = cluster_relmap_retention_runtime_allocation_publish_v2(
			allocation->system_identifier, allocation->database_incarnation,
			allocation->origin, U64FromFullTransactionId(full_xid),
			relmap_xid_publication, allocation);
		if (result != CLUSTER_RELMAP_RETENTION_OK)
			ereport(ERROR,
				(errcode(ERRCODE_CLUSTER_XID_AUTHORITY_UNAVAILABLE),
				 errmsg("refusing to assign a new transaction ID: relmap retention changed before publication")));
	}
	else
#endif
		publish_new_transaction_id(full_xid, isSubXact);

	LWLockRelease(XidGenLock);

	return full_xid;
}

/* Keep each original caller's raw/FULL route and retained publication owner.
 * Per-call selected identities survive through the original ProcArray stores. */
static FullTransactionId
get_new_transaction_id(bool isSubXact, RelmapXidAllocationV2 *allocation, bool full_clog)
{
#ifdef USE_PGRAC_CLUSTER
	if (!IsBootstrapProcessingMode() && CLOGAllocationRequired())
	{
		struct AllocationWork {
			ClusterClogAllocationV2 *clog;
			bool lease_effect;
		} *work = palloc0(sizeof(*work));
		FullTransactionId result = InvalidFullTransactionId;

		PG_TRY();
		{
			result = get_new_transaction_id_internal(isSubXact, allocation, full_clog,
				&work->clog, &work->lease_effect);
		}
		PG_FINALLY();
		{
			CLOGFinishAllocation(&work->clog);
			pfree(work);
		}
		PG_END_TRY();
		return result;
	}
#endif
	return get_new_transaction_id_internal(isSubXact, allocation, full_clog, NULL, NULL);
}

/* Preserve the ordinary entry: v2 has no live allocator consumer. */
FullTransactionId
GetNewTransactionId(bool isSubXact)
{
	return get_new_transaction_id(isSubXact, NULL, false);
}

/* PGRAC: dormant native page-generation producer input. All candidate,
 * lease, extension and publication work remains in the original allocator.
 * No caller supplies a numeric era, and skipped FullXids are never issued.
 * Author: SqlRush <sqlrush@gmail.com>
 * Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md */
FullTransactionId
GetNewTransactionIdFullCLOG(bool isSubXact)
{
	if (!IsNormalProcessingMode())
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("full CLOG allocation requires normal processing")));
	return get_new_transaction_id(isSubXact, NULL, true);
}

#ifdef USE_PGRAC_CLUSTER
/* Dormant original allocator, with qualification supplied by its original
 * owner. Native FULL CLOG initialization belongs to this local origin;
 * numeric identity is only routing, not a new authority certificate. */
FullTransactionId
cluster_relmap_retention_allocate_xid_v2(bool isSubXact, uint64 system_identifier,
	uint64 database_incarnation, uint16 origin)
{
	RelmapXidAllocationV2 allocation = { 0 };

	if (!cluster_enabled || !cluster_shared_config || !IsNormalProcessingMode()
		|| system_identifier == 0 || database_incarnation == 0 || origin >= CLUSTER_MAX_NODES
		|| cluster_node_id < 0 || origin != cluster_node_id)
		ereport(ERROR,
			(errcode(ERRCODE_CLUSTER_XID_AUTHORITY_UNAVAILABLE),
			 errmsg("refusing to assign a new transaction ID: relmap allocator context is not qualified")));
	allocation.system_identifier = system_identifier;
	allocation.database_incarnation = database_incarnation;
	allocation.origin = origin;
	return get_new_transaction_id(isSubXact, &allocation, true);
}

/* Original Startup has finished every native/SIDE fold, still excludes new
 * transactions and holds XidGenLock. Inspect the imported counter itself;
 * a successful snapshot is neither issuance nor an admission certificate.
 * Author: SqlRush <sqlrush@gmail.com>
 * Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md */
void
cluster_relmap_retention_check_recovered_next_v2(uint64 system_identifier,
	uint64 database_incarnation, uint16 origin)
{
	if (!cluster_enabled || !cluster_shared_config || !AmStartupProcess()
		|| ShmemVariableCache == NULL || cluster_node_id < 0
		|| origin >= CLUSTER_MAX_NODES || origin != cluster_node_id
		|| system_identifier == 0 || database_incarnation == 0
		|| !LWLockHeldByMeInMode(XidGenLock, LW_EXCLUSIVE))
		ereport(ERROR,
			(errcode(ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED),
			 errmsg("refusing to open transaction ID allocation: relmap recovery context is not qualified")));
	if (cluster_relmap_retention_runtime_allocation_check_v2(system_identifier,
		database_incarnation, origin, U64FromFullTransactionId(ShmemVariableCache->nextXid))
		!= CLUSTER_RELMAP_RETENTION_OK || system_identifier != GetSystemIdentifier())
		ereport(ERROR,
			(errcode(ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED),
			 errmsg("refusing to open transaction ID allocation: recovered next transaction ID conflicts with relmap retention")));
}
#endif

/*
 * Read nextXid but don't allocate it.
 */
FullTransactionId
ReadNextFullTransactionId(void)
{
	FullTransactionId fullXid;

	LWLockAcquire(XidGenLock, LW_SHARED);
	fullXid = ShmemVariableCache->nextXid;
	LWLockRelease(XidGenLock);

	return fullXid;
}

/*
 * Advance nextXid to the value after a given xid.  The epoch is inferred.
 * This must only be called during recovery or from two-phase start-up code.
 */
void
AdvanceNextFullTransactionIdPastXid(TransactionId xid)
{
	FullTransactionId newNextFullXid;
	TransactionId next_xid;
	uint32		epoch;

	/*
	 * It is safe to read nextXid without a lock, because this is only called
	 * from the startup process or single-process mode, meaning that no other
	 * process can modify it.
	 */
	Assert(AmStartupProcess() || !IsUnderPostmaster);

	/* Fast return if this isn't an xid high enough to move the needle. */
	next_xid = XidFromFullTransactionId(ShmemVariableCache->nextXid);
	if (!TransactionIdFollowsOrEquals(xid, next_xid))
		return;

	/*
	 * Compute the FullTransactionId that comes after the given xid.  To do
	 * this, we preserve the existing epoch, but detect when we've wrapped
	 * into a new epoch.  This is necessary because WAL records and 2PC state
	 * currently contain 32 bit xids.  The wrap logic is safe in those cases
	 * because the span of active xids cannot exceed one epoch at any given
	 * point in the WAL stream.
	 */
	TransactionIdAdvance(xid);
	epoch = EpochFromFullTransactionId(ShmemVariableCache->nextXid);
	if (unlikely(xid < next_xid))
		++epoch;
	newNextFullXid = FullTransactionIdFromEpochAndXid(epoch, xid);

	/*
	 * We still need to take a lock to modify the value when there are
	 * concurrent readers.
	 */
	LWLockAcquire(XidGenLock, LW_EXCLUSIVE);
	ShmemVariableCache->nextXid = newNextFullXid;
	LWLockRelease(XidGenLock);
}

/*
 * Advance the cluster-wide value for the oldest valid clog entry.
 *
 * We must acquire XactTruncationLock to advance the oldestClogXid. It's not
 * necessary to hold the lock during the actual clog truncation, only when we
 * advance the limit, as code looking up arbitrary xids is required to hold
 * XactTruncationLock from when it tests oldestClogXid through to when it
 * completes the clog lookup.
 */
void
AdvanceOldestClogXid(TransactionId oldest_datfrozenxid)
{
	LWLockAcquire(XactTruncationLock, LW_EXCLUSIVE);
	if (TransactionIdPrecedes(ShmemVariableCache->oldestClogXid,
							  oldest_datfrozenxid))
	{
		ShmemVariableCache->oldestClogXid = oldest_datfrozenxid;
	}
	LWLockRelease(XactTruncationLock);
}

/*
 * Determine the last safe XID to allocate using the currently oldest
 * datfrozenxid (ie, the oldest XID that might exist in any database
 * of our cluster), and the OID of the (or a) database with that value.
 */
void
SetTransactionIdLimit(TransactionId oldest_datfrozenxid, Oid oldest_datoid)
{
	TransactionId xidVacLimit;
	TransactionId xidWarnLimit;
	TransactionId xidStopLimit;
	TransactionId xidWrapLimit;
	TransactionId curXid;

	Assert(TransactionIdIsNormal(oldest_datfrozenxid));

	/*
	 * The place where we actually get into deep trouble is halfway around
	 * from the oldest potentially-existing XID.  (This calculation is
	 * probably off by one or two counts, because the special XIDs reduce the
	 * size of the loop a little bit.  But we throw in plenty of slop below,
	 * so it doesn't matter.)
	 */
	xidWrapLimit = oldest_datfrozenxid + (MaxTransactionId >> 1);
	if (xidWrapLimit < FirstNormalTransactionId)
		xidWrapLimit += FirstNormalTransactionId;

	/*
	 * We'll refuse to continue assigning XIDs in interactive mode once we get
	 * within 3M transactions of data loss.  This leaves lots of room for the
	 * DBA to fool around fixing things in a standalone backend, while not
	 * being significant compared to total XID space. (VACUUM requires an XID
	 * if it truncates at wal_level!=minimal.  "VACUUM (ANALYZE)", which a DBA
	 * might do by reflex, assigns an XID.  Hence, we had better be sure
	 * there's lots of XIDs left...)  Also, at default BLCKSZ, this leaves two
	 * completely-idle segments.  In the event of edge-case bugs involving
	 * page or segment arithmetic, idle segments render the bugs unreachable
	 * outside of single-user mode.
	 */
	xidStopLimit = xidWrapLimit - 3000000;
	if (xidStopLimit < FirstNormalTransactionId)
		xidStopLimit -= FirstNormalTransactionId;

	/*
	 * We'll start complaining loudly when we get within 40M transactions of
	 * data loss.  This is kind of arbitrary, but if you let your gas gauge
	 * get down to 2% of full, would you be looking for the next gas station?
	 * We need to be fairly liberal about this number because there are lots
	 * of scenarios where most transactions are done by automatic clients that
	 * won't pay attention to warnings.  (No, we're not gonna make this
	 * configurable.  If you know enough to configure it, you know enough to
	 * not get in this kind of trouble in the first place.)
	 */
	xidWarnLimit = xidWrapLimit - 40000000;
	if (xidWarnLimit < FirstNormalTransactionId)
		xidWarnLimit -= FirstNormalTransactionId;

	/*
	 * We'll start trying to force autovacuums when oldest_datfrozenxid gets
	 * to be more than autovacuum_freeze_max_age transactions old.
	 *
	 * Note: guc.c ensures that autovacuum_freeze_max_age is in a sane range,
	 * so that xidVacLimit will be well before xidWarnLimit.
	 *
	 * Note: autovacuum_freeze_max_age is a PGC_POSTMASTER parameter so that
	 * we don't have to worry about dealing with on-the-fly changes in its
	 * value.  It doesn't look practical to update shared state from a GUC
	 * assign hook (too many processes would try to execute the hook,
	 * resulting in race conditions as well as crashes of those not connected
	 * to shared memory).  Perhaps this can be improved someday.  See also
	 * SetMultiXactIdLimit.
	 */
	xidVacLimit = oldest_datfrozenxid + autovacuum_freeze_max_age;
	if (xidVacLimit < FirstNormalTransactionId)
		xidVacLimit += FirstNormalTransactionId;

	/* Grab lock for just long enough to set the new limit values */
	LWLockAcquire(XidGenLock, LW_EXCLUSIVE);
	ShmemVariableCache->oldestXid = oldest_datfrozenxid;
	ShmemVariableCache->xidVacLimit = xidVacLimit;
	ShmemVariableCache->xidWarnLimit = xidWarnLimit;
	ShmemVariableCache->xidStopLimit = xidStopLimit;
	ShmemVariableCache->xidWrapLimit = xidWrapLimit;
	ShmemVariableCache->oldestXidDB = oldest_datoid;
	curXid = XidFromFullTransactionId(ShmemVariableCache->nextXid);
	LWLockRelease(XidGenLock);

	/* Log the info */
	ereport(DEBUG1,
			(errmsg_internal("transaction ID wrap limit is %u, limited by database with OID %u",
							 xidWrapLimit, oldest_datoid)));

	/*
	 * If past the autovacuum force point, immediately signal an autovac
	 * request.  The reason for this is that autovac only processes one
	 * database per invocation.  Once it's finished cleaning up the oldest
	 * database, it'll call here, and we'll signal the postmaster to start
	 * another iteration immediately if there are still any old databases.
	 */
	if (TransactionIdFollowsOrEquals(curXid, xidVacLimit) &&
		IsUnderPostmaster && !InRecovery)
		SendPostmasterSignal(PMSIGNAL_START_AUTOVAC_LAUNCHER);

	/* Give an immediate warning if past the wrap warn point */
	if (TransactionIdFollowsOrEquals(curXid, xidWarnLimit) && !InRecovery)
	{
		char	   *oldest_datname;

		/*
		 * We can be called when not inside a transaction, for example during
		 * StartupXLOG().  In such a case we cannot do database access, so we
		 * must just report the oldest DB's OID.
		 *
		 * Note: it's also possible that get_database_name fails and returns
		 * NULL, for example because the database just got dropped.  We'll
		 * still warn, even though the warning might now be unnecessary.
		 */
		if (IsTransactionState())
			oldest_datname = get_database_name(oldest_datoid);
		else
			oldest_datname = NULL;

		if (oldest_datname)
			ereport(WARNING,
					(errmsg("database \"%s\" must be vacuumed within %u transactions",
							oldest_datname,
							xidWrapLimit - curXid),
					 errhint("To avoid a database shutdown, execute a database-wide VACUUM in that database.\n"
							 "You might also need to commit or roll back old prepared transactions, or drop stale replication slots.")));
		else
			ereport(WARNING,
					(errmsg("database with OID %u must be vacuumed within %u transactions",
							oldest_datoid,
							xidWrapLimit - curXid),
					 errhint("To avoid a database shutdown, execute a database-wide VACUUM in that database.\n"
							 "You might also need to commit or roll back old prepared transactions, or drop stale replication slots.")));
	}
}


/*
 * ForceTransactionIdLimitUpdate -- does the XID wrap-limit data need updating?
 *
 * We primarily check whether oldestXidDB is valid.  The cases we have in
 * mind are that that database was dropped, or the field was reset to zero
 * by pg_resetwal.  In either case we should force recalculation of the
 * wrap limit.  Also do it if oldestXid is old enough to be forcing
 * autovacuums or other actions; this ensures we update our state as soon
 * as possible once extra overhead is being incurred.
 */
bool
ForceTransactionIdLimitUpdate(void)
{
	TransactionId nextXid;
	TransactionId xidVacLimit;
	TransactionId oldestXid;
	Oid			oldestXidDB;

	/* Locking is probably not really necessary, but let's be careful */
	LWLockAcquire(XidGenLock, LW_SHARED);
	nextXid = XidFromFullTransactionId(ShmemVariableCache->nextXid);
	xidVacLimit = ShmemVariableCache->xidVacLimit;
	oldestXid = ShmemVariableCache->oldestXid;
	oldestXidDB = ShmemVariableCache->oldestXidDB;
	LWLockRelease(XidGenLock);

	if (!TransactionIdIsNormal(oldestXid))
		return true;			/* shouldn't happen, but just in case */
	if (!TransactionIdIsValid(xidVacLimit))
		return true;			/* this shouldn't happen anymore either */
	if (TransactionIdFollowsOrEquals(nextXid, xidVacLimit))
		return true;			/* past xidVacLimit, don't delay updating */
	if (!SearchSysCacheExists1(DATABASEOID, ObjectIdGetDatum(oldestXidDB)))
		return true;			/* could happen, per comments above */
	return false;
}


/*
 * GetNewObjectId -- allocate a new OID
 *
 * OIDs are generated by a cluster-wide counter.  Since they are only 32 bits
 * wide, counter wraparound will occur eventually, and therefore it is unwise
 * to assume they are unique unless precautions are taken to make them so.
 * Hence, this routine should generally not be used directly.  The only direct
 * callers should be GetNewOidWithIndex() and GetNewRelFileNumber() in
 * catalog/catalog.c.
 */
Oid
GetNewObjectId(void)
{
	Oid			result;

	/* safety check, we should never get this far in a HS standby */
	if (RecoveryInProgress())
		elog(ERROR, "cannot assign OIDs during recovery");

#ifdef USE_PGRAC_CLUSTER

	/*
	 * PGRAC MODIFICATIONS by SqlRush (spec-6.14 D6):
	 *
	 * Under cluster.shared_catalog=on the OID space is cluster-wide: two nodes
	 * allocating from the node-local ShmemVariableCache->nextOid would collide
	 * on the shared catalog.  Draw OIDs from this node's lease of the shared
	 * OID authority instead.  The lease path does NOT consume
	 * ShmemVariableCache->nextOid and does NOT emit XLOG_NEXTOID (the prefetch
	 * WAL path below runs only when shared_catalog is off); a replayed
	 * XLOG_NEXTOID / checkpoint.nextOid merely updates the now-unused local
	 * counter (harmless).  The authority is fail-closed: unavailability raises
	 * 53RB, never a silent fallback to the local counter.
	 */
	if (cluster_shared_catalog)
		return cluster_oid_lease_get_next();
#endif

	LWLockAcquire(OidGenLock, LW_EXCLUSIVE);

	/*
	 * Check for wraparound of the OID counter.  We *must* not return 0
	 * (InvalidOid), and in normal operation we mustn't return anything below
	 * FirstNormalObjectId since that range is reserved for initdb (see
	 * IsCatalogRelationOid()).  Note we are relying on unsigned comparison.
	 *
	 * During initdb, we start the OID generator at FirstGenbkiObjectId, so we
	 * only wrap if before that point when in bootstrap or standalone mode.
	 * The first time through this routine after normal postmaster start, the
	 * counter will be forced up to FirstNormalObjectId.  This mechanism
	 * leaves the OIDs between FirstGenbkiObjectId and FirstNormalObjectId
	 * available for automatic assignment during initdb, while ensuring they
	 * will never conflict with user-assigned OIDs.
	 */
	if (ShmemVariableCache->nextOid < ((Oid) FirstNormalObjectId))
	{
		if (IsPostmasterEnvironment)
		{
			/* wraparound, or first post-initdb assignment, in normal mode */
			ShmemVariableCache->nextOid = FirstNormalObjectId;
			ShmemVariableCache->oidCount = 0;
		}
		else
		{
			/* we may be bootstrapping, so don't enforce the full range */
			if (ShmemVariableCache->nextOid < ((Oid) FirstGenbkiObjectId))
			{
				/* wraparound in standalone mode (unlikely but possible) */
				ShmemVariableCache->nextOid = FirstNormalObjectId;
				ShmemVariableCache->oidCount = 0;
			}
		}
	}

	/* If we run out of logged for use oids then we must log more */
	if (ShmemVariableCache->oidCount == 0)
	{
		XLogPutNextOid(ShmemVariableCache->nextOid + VAR_OID_PREFETCH);
		ShmemVariableCache->oidCount = VAR_OID_PREFETCH;
	}

	result = ShmemVariableCache->nextOid;

	(ShmemVariableCache->nextOid)++;
	(ShmemVariableCache->oidCount)--;

	LWLockRelease(OidGenLock);

	return result;
}

/*
 * SetNextObjectId
 *
 * This may only be called during initdb; it advances the OID counter
 * to the specified value.
 */
static void
SetNextObjectId(Oid nextOid)
{
	/* Safety check, this is only allowable during initdb */
	if (IsPostmasterEnvironment)
		elog(ERROR, "cannot advance OID counter anymore");

	/* Taking the lock is, therefore, just pro forma; but do it anyway */
	LWLockAcquire(OidGenLock, LW_EXCLUSIVE);

	if (ShmemVariableCache->nextOid > nextOid)
		elog(ERROR, "too late to advance OID counter to %u, it is now %u",
			 nextOid, ShmemVariableCache->nextOid);

	ShmemVariableCache->nextOid = nextOid;
	ShmemVariableCache->oidCount = 0;

	LWLockRelease(OidGenLock);
}

/*
 * StopGeneratingPinnedObjectIds
 *
 * This is called once during initdb to force the OID counter up to
 * FirstUnpinnedObjectId.  This supports letting initdb's post-bootstrap
 * processing create some pinned objects early on.  Once it's done doing
 * so, it calls this (via pg_stop_making_pinned_objects()) so that the
 * remaining objects it makes will be considered un-pinned.
 */
void
StopGeneratingPinnedObjectIds(void)
{
	SetNextObjectId(FirstUnpinnedObjectId);
}


#ifdef USE_ASSERT_CHECKING

/*
 * Assert that xid is between [oldestXid, nextXid], which is the range we
 * expect XIDs coming from tables etc to be in.
 *
 * As ShmemVariableCache->oldestXid could change just after this call without
 * further precautions, and as a wrapped-around xid could again fall within
 * the valid range, this assertion can only detect if something is definitely
 * wrong, but not establish correctness.
 *
 * This intentionally does not expose a return value, to avoid code being
 * introduced that depends on the return value.
 */
void
AssertTransactionIdInAllowableRange(TransactionId xid)
{
	TransactionId oldest_xid;
	TransactionId next_xid;

	Assert(TransactionIdIsValid(xid));

	/* we may see bootstrap / frozen */
	if (!TransactionIdIsNormal(xid))
		return;

	/*
	 * We can't acquire XidGenLock, as this may be called with XidGenLock
	 * already held (or with other locks that don't allow XidGenLock to be
	 * nested). That's ok for our purposes though, since we already rely on
	 * 32bit reads to be atomic. While nextXid is 64 bit, we only look at the
	 * lower 32bit, so a skewed read doesn't hurt.
	 *
	 * There's no increased danger of falling outside [oldest, next] by
	 * accessing them without a lock. xid needs to have been created with
	 * GetNewTransactionId() in the originating session, and the locks there
	 * pair with the memory barrier below.  We do however accept xid to be <=
	 * to next_xid, instead of just <, as xid could be from the procarray,
	 * before we see the updated nextXid value.
	 */
	pg_memory_barrier();
	oldest_xid = ShmemVariableCache->oldestXid;
	next_xid = XidFromFullTransactionId(ShmemVariableCache->nextXid);

	Assert(TransactionIdFollowsOrEquals(xid, oldest_xid) ||
		   TransactionIdPrecedesOrEquals(xid, next_xid));
}
#endif

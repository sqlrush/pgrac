/*-------------------------------------------------------------------------
 *
 * cluster_xnode_lever.c
 *	  pgrac spec-6.12 cross-node performance lever runtime.
 *
 *	  See cluster_xnode_lever.h for the contract.  Two pieces live here:
 *
 *	  1. The "pgrac cluster xnode lever" shmem region: append-only
 *	     monotonic counters per 6.12 wave, dumped through the
 *	     cluster_dump_state 'xnode_lever' category.
 *
 *	  2. The wave-c backend-local terminal-outcome memo: a small
 *	     direct-mapped array keyed by the exact ClusterTTStatusKey and
 *	     stamped with the installing top-level transaction's lxid.  Only
 *	     TERMINAL outcomes enter (COMMITTED with valid SCN / ABORTED);
 *	     a probe hit replays an immutable fact the same transaction
 *	     already obtained from an authoritative TT lookup, so the memo
 *	     can never widen visibility beyond what the TT already answered
 *	     (rule 8.A).  Everything else -- IN_PROGRESS, SUBCOMMITTED,
 *	     CLEANED_OUT, UNKNOWN, non-authoritative -- always re-resolves.
 *
 *	  NOTES
 *	    - The memo is deliberately NOT in shared memory: no locks, no
 *	      cross-backend invalidation surface; correctness rests only on
 *	      terminal-outcome immutability + same-transaction scoping.
 *	    - Collisions overwrite (it is a memo, not an authority).
 *	    - With cluster.page_scn_shortcut off both entry points return
 *	      immediately; with cluster.xnode_profile also off the counters
 *	      never tick (byte-identical hot path).
 *
 * Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * Spec: spec-6.12-crossnode-cache-fusion-perf-optimization.md
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_xnode_lever.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <string.h>

#include "access/transam.h"
#include "cluster/cluster_conf.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_runtime_visibility.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_xnode_lever.h"
#include "storage/proc.h"
#include "storage/shmem.h"

ClusterXnodeLeverShared *ClusterXnodeLeverCtl = NULL;

/* ---------------- shmem region ---------------- */

Size
cluster_xnode_lever_shmem_size(void)
{
	return MAXALIGN(sizeof(ClusterXnodeLeverShared));
}

void
cluster_xnode_lever_shmem_init(void)
{
	bool found;

	ClusterXnodeLeverCtl = (ClusterXnodeLeverShared *)ShmemInitStruct(
		"pgrac cluster xnode lever", cluster_xnode_lever_shmem_size(), &found);
	if (!found) {
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->c_resolve_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->c_tt_lookup_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->c_memo_hit_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->c_memo_install_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->c_stamp_cached_seen_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->c_stamp_contradicted_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->a_downgrade_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->a_downgrade_refused_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->a_fwd_oneshot_count, 0);
		/* spec-6.12a ㉕ — explicit init (belt-and-suspenders for non-lockfree
		 * u64 atomic platforms; memset alone is not the pg_atomic contract). */
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->a_remote_downgrade_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->a_remote_downgrade_refused_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->a_remote_ack_degraded_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->e1_drain_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->e1_grant_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->e1_invariant_violation_count, 0);
		/* spec-6.12g */
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->g_active_itl_transfer_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->g_stamp_skipped_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->g_drift_resolved_via_tt_count, 0);
		/* spec-6.12e2 */
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->e2_bast_nudge_sent_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->e2_bast_nudge_yield_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->e2_bast_nudge_refused_count, 0);
		/* spec-6.12h */
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->h_pi_kept_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->h_pi_ineligible_count, 0);
		/* spec-6.12h D-h2 */
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->h_pi_write_note_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->h_pi_note_overflow_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->h_pi_discard_notify_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->h_pi_discarded_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->h_pi_discard_miss_count, 0);
		/* spec-6.12h D-h3a */
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->h_pi_implicit_discard_count, 0);
		/* spec-6.12h D-h3c */
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->h_pi_recovery_base_used_count, 0);
		pg_atomic_init_u64(&ClusterXnodeLeverCtl->h_pi_recovery_base_fallback_count, 0);
	}
}

static const ClusterShmemRegion cluster_xnode_lever_region = {
	.name = "pgrac cluster xnode lever",
	.size_fn = cluster_xnode_lever_shmem_size,
	.init_fn = cluster_xnode_lever_shmem_init,
	.lwlock_count = 0, /* atomics only */
	.owner_subsys = "cluster_xnode_lever",
	.reserved_flags = 0,
};

void
cluster_xnode_lever_shmem_register(void)
{
	cluster_shmem_register_region(&cluster_xnode_lever_region);
}

/* ---------------- wave-c terminal-outcome memo ---------------- */

/* Direct-mapped exact-key memo (backend-local static storage, O(1) gen reset). */
#define CLUSTER_VIS_MEMO_SLOTS 4096

/* 8-way set-associative LRU by-xid terminal/bound memo (4096 * 8 = 32768
 * entries = 768 KiB backend-local static BSS, zero shmem, O(1) generation
 * retirement).  8 ways keeps conflict evictions near zero at 15k+ distinct
 * remote xids without increasing memory footprint. */
#define CLUSTER_VIS_XID_MEMO_SETS 4096
#define CLUSTER_VIS_XID_MEMO_WAYS 8

/* Backend-local open-addressed distinct remote (origin, xid) tracker for
 * per-scan/per-xact remote visibility accounting (65536 * 8B = 512 KiB BSS). */
#define CLUSTER_RTVIS_XID_SEEN_SLOTS 65536
#define CLUSTER_RTVIS_XID_SEEN_MAX_LOAD 58982
#define CLUSTER_RTVIS_XID_SEEN_MAX_PROBES 64

typedef struct ClusterVisMemoEntry {
	ClusterTTStatusKey key;
	uint32 gen;				 /* installing domain generation */
	LocalTransactionId lxid; /* installing top-level transaction */
	uint8 status;			 /* COMMITTED or ABORTED only */
	SCN commit_scn;
} ClusterVisMemoEntry;

typedef struct ClusterVisXidMemoEntry {
	uint32 gen;
	uint32 cluster_epoch;
	TransactionId local_xid;
	uint16 origin_node_id;
	uint8 status;	/* COMMITTED or ABORTED only */
	uint8 is_bound; /* 1 iff status == COMMITTED and commit_scn is an upper bound */
	SCN commit_scn;
} ClusterVisXidMemoEntry;

StaticAssertDecl(sizeof(ClusterVisXidMemoEntry) == 24, "by-xid memo entry size");

typedef struct ClusterRtvisXidSeenEntry {
	TransactionId xid;
	uint16 origin_node_id;
	uint16 gen;
} ClusterRtvisXidSeenEntry;

static ClusterVisMemoEntry cluster_vis_memo[CLUSTER_VIS_MEMO_SLOTS];
static ClusterVisXidMemoEntry cluster_vis_xid_memo[CLUSTER_VIS_XID_MEMO_SETS]
												  [CLUSTER_VIS_XID_MEMO_WAYS];
static uint32 cluster_vis_memo_gen;
static LocalTransactionId cluster_vis_memo_lxid;
static uint64 cluster_vis_memo_epoch;

static ClusterRtvisScanStats rtvis_scan_stats;
static LocalTransactionId rtvis_scan_stats_lxid;
static uint64 rtvis_scan_stats_epoch;
static bool rtvis_scan_stats_domain_init;
static ClusterRtvisXidSeenEntry rtvis_xid_seen[CLUSTER_RTVIS_XID_SEEN_SLOTS];
static uint16 rtvis_xid_seen_gen;
static bool rtvis_xid_seen_dirty;
static uint64 rtvis_xid_seen_write_count;

static inline uint32
vis_memo_mix32(uint32 h)
{
	h ^= h >> 16;
	h *= 0x7FEB352Du;
	h ^= h >> 15;
	h *= 0x846CA68Bu;
	h ^= h >> 16;
	return h;
}

static inline void
rtvis_scan_stats_reset_internal(LocalTransactionId lxid, uint64 epoch)
{
	memset(&rtvis_scan_stats, 0, sizeof(rtvis_scan_stats));
	rtvis_scan_stats_lxid = lxid;
	rtvis_scan_stats_epoch = epoch;
	rtvis_scan_stats_domain_init = true;
	/* Only advance/clear the 512 KiB distinct-xid table if trace previously wrote it,
	 * keeping it completely untouched (zero RSS faulted) when trace is off. */
	if (rtvis_xid_seen_dirty) {
		rtvis_xid_seen_dirty = false;
		rtvis_xid_seen_gen++;
		if (rtvis_xid_seen_gen == 0) {
			memset(rtvis_xid_seen, 0, sizeof(rtvis_xid_seen));
			rtvis_xid_seen_write_count++;
			rtvis_xid_seen_gen = 1;
		}
	}
}

static inline void
rtvis_scan_stats_sync_domain(void)
{
	LocalTransactionId lxid = MyProc != NULL ? MyProc->lxid : InvalidLocalTransactionId;
	uint64 epoch = cluster_epoch_get_current();

	if (!rtvis_scan_stats_domain_init || rtvis_scan_stats_lxid != lxid
		|| rtvis_scan_stats_epoch != epoch)
		rtvis_scan_stats_reset_internal(lxid, epoch);
}

static inline void
rtvis_xid_seen_record(uint16 origin_node_id, TransactionId xid)
{
	uint32 slot;
	uint32 probe;

	if (likely(!cluster_trace_tx_identity))
		return;
	if (origin_node_id >= CLUSTER_MAX_NODES || !TransactionIdIsNormal(xid))
		return;
	if (rtvis_xid_seen_gen == 0)
		rtvis_xid_seen_gen = 1;
	if (rtvis_scan_stats.distinct_remote_xids >= CLUSTER_RTVIS_XID_SEEN_MAX_LOAD) {
		rtvis_scan_stats.distinct_xid_overflow++;
		return;
	}

	slot = vis_memo_mix32(((uint32)origin_node_id << 20) ^ (uint32)xid)
		   & (CLUSTER_RTVIS_XID_SEEN_SLOTS - 1);
	for (probe = 0; probe < CLUSTER_RTVIS_XID_SEEN_MAX_PROBES; probe++) {
		ClusterRtvisXidSeenEntry *e
			= &rtvis_xid_seen[(slot + probe) & (CLUSTER_RTVIS_XID_SEEN_SLOTS - 1)];

		if (e->gen != rtvis_xid_seen_gen) {
			e->gen = rtvis_xid_seen_gen;
			e->origin_node_id = origin_node_id;
			e->xid = xid;
			rtvis_xid_seen_dirty = true;
			rtvis_xid_seen_write_count++;
			rtvis_scan_stats.distinct_remote_xids++;
			return;
		}
		if (e->origin_node_id == origin_node_id && e->xid == xid)
			return;
	}
	rtvis_scan_stats.distinct_xid_overflow++;
}

void
cluster_rtvis_scan_stats_note_rpc1_sent(uint16 origin_node_id, TransactionId xid)
{
	rtvis_scan_stats_sync_domain();
	rtvis_scan_stats.rpc1_sent++;
	rtvis_xid_seen_record(origin_node_id, xid);
}

void
cluster_rtvis_scan_stats_note_rpc1_skipped(uint16 origin_node_id, TransactionId xid)
{
	rtvis_scan_stats_sync_domain();
	rtvis_scan_stats.rpc1_skipped++;
	rtvis_xid_seen_record(origin_node_id, xid);
}

void
cluster_rtvis_scan_stats_note_rpc2_sent(uint16 origin_node_id, TransactionId xid)
{
	rtvis_scan_stats_sync_domain();
	rtvis_scan_stats.rpc2_sent++;
	rtvis_xid_seen_record(origin_node_id, xid);
}

void
cluster_rtvis_scan_stats_note_rpc2_outcome(bool resolved, bool in_progress, bool committed,
										   bool is_bound)
{
	rtvis_scan_stats_sync_domain();
	if (!resolved)
		rtvis_scan_stats.rpc2_failclosed++;
	else if (in_progress)
		rtvis_scan_stats.rpc2_in_progress++;
	else if (committed && is_bound)
		rtvis_scan_stats.rpc2_below_horizon++;
	else
		rtvis_scan_stats.rpc2_exact_terminal++;
}

void
cluster_rtvis_scan_stats_snapshot(ClusterRtvisScanStats *out)
{
	if (out == NULL)
		return;
	rtvis_scan_stats_sync_domain();
	*out = rtvis_scan_stats;
}

bool
cluster_rtvis_scan_stats_snapshot_and_reset(ClusterRtvisScanStats *out, uint32 *lxid_out,
											uint64 *epoch_out)
{
	bool had_activity;

	if (!rtvis_scan_stats_domain_init) {
		if (out != NULL)
			memset(out, 0, sizeof(*out));
		if (lxid_out != NULL)
			*lxid_out = (uint32)InvalidLocalTransactionId;
		if (epoch_out != NULL)
			*epoch_out = 0;
		return false;
	}
	had_activity
		= (rtvis_scan_stats.rpc1_sent + rtvis_scan_stats.rpc1_skipped + rtvis_scan_stats.rpc2_sent
		   + rtvis_scan_stats.memo_hits + rtvis_scan_stats.memo_installs)
		  > 0;
	if (out != NULL)
		*out = rtvis_scan_stats;
	if (lxid_out != NULL)
		*lxid_out = (uint32)rtvis_scan_stats_lxid;
	if (epoch_out != NULL)
		*epoch_out = rtvis_scan_stats_epoch;
	rtvis_scan_stats_reset_internal(MyProc != NULL ? MyProc->lxid : InvalidLocalTransactionId,
									cluster_epoch_get_current());
	return had_activity;
}

void
cluster_rtvis_scan_stats_reset(void)
{
	rtvis_scan_stats_reset_internal(MyProc != NULL ? MyProc->lxid : InvalidLocalTransactionId,
									cluster_epoch_get_current());
}

uint64
cluster_rtvis_xid_seen_table_writes(void)
{
	return rtvis_xid_seen_write_count;
}

static inline bool
vis_memo_domain_active(uint64 *epoch_out)
{
	uint64 epoch;

	if (!cluster_page_scn_shortcut || MyProc == NULL || !LocalTransactionIdIsValid(MyProc->lxid)) {
		cluster_vis_memo_lxid = InvalidLocalTransactionId;
		return false;
	}
	epoch = cluster_epoch_get_current();
	/* Retire the whole observed identity domain, so restoring a prior numeric
	 * lxid or epoch cannot resurrect an earlier transaction's facts. */
	if (cluster_vis_memo_lxid != MyProc->lxid || cluster_vis_memo_epoch != epoch
		|| cluster_vis_memo_gen == 0) {
		cluster_vis_memo_gen++;
		if (cluster_vis_memo_gen == 0) {
			memset(cluster_vis_memo, 0, sizeof(cluster_vis_memo));
			memset(cluster_vis_xid_memo, 0, sizeof(cluster_vis_xid_memo));
			cluster_vis_memo_gen = 1;
		}
		cluster_vis_memo_lxid = MyProc->lxid;
		cluster_vis_memo_epoch = epoch;
	}
	if (epoch == 0 || epoch > UINT32_MAX)
		return false;
	*epoch_out = epoch;
	return true;
}

static inline bool
vis_memo_active(const ClusterTTStatusKey *key)
{
	uint64 epoch = 0;

	if (!vis_memo_domain_active(&epoch))
		return false;
	/* Legacy/incomplete identities still use the authoritative resolver. */
	return key != NULL && key->cluster_epoch == epoch && key->origin_node_id < CLUSTER_MAX_NODES
		   && key->undo_segment_id != 0 && key->tt_slot_id != 0
		   && TransactionIdIsNormal(key->local_xid) && key->_reserved == 0 && key->_reserved2 == 0;
}

static inline uint32
vis_memo_slot(const ClusterTTStatusKey *key)
{
	uint32 h;

	h = ((uint32)key->origin_node_id << 16) ^ ((uint32)key->undo_segment_id);
	h ^= key->tt_slot_id;
	h ^= key->cluster_epoch * 0x9E3779B9u;
	h ^= (uint32)key->local_xid * 0x85EBCA6Bu;
	return vis_memo_mix32(h) & (CLUSTER_VIS_MEMO_SLOTS - 1);
}

static inline uint32
vis_memo_xid_set(uint16 origin_node_id, uint32 cluster_epoch, TransactionId local_xid)
{
	uint32 h;

	h = ((uint32)origin_node_id << 16) ^ (cluster_epoch * 0x9E3779B9u);
	h ^= (uint32)local_xid * 0x85EBCA6Bu;
	return vis_memo_mix32(h) & (CLUSTER_VIS_XID_MEMO_SETS - 1);
}

static inline bool
vis_memo_status_terminal(uint8 status, SCN commit_scn)
{
	if (status == CLUSTER_TT_STATUS_COMMITTED)
		return SCN_VALID(commit_scn);
	return status == CLUSTER_TT_STATUS_ABORTED;
}

bool
cluster_vis_memo_probe(const ClusterTTStatusKey *key, uint8 *status_out, SCN *scn_out)
{
	ClusterVisMemoEntry *e;

	if (!vis_memo_active(key))
		return false;

	e = &cluster_vis_memo[vis_memo_slot(key)];
	if (e->gen != cluster_vis_memo_gen || e->lxid != MyProc->lxid)
		return false; /* stale transaction's entry: never replayed */
	if (memcmp(&e->key, key, sizeof(ClusterTTStatusKey)) != 0)
		return false;

	Assert(vis_memo_status_terminal(e->status, e->commit_scn));
	*status_out = e->status;
	*scn_out = e->commit_scn;
	if (ClusterXnodeLeverCtl != NULL)
		pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->c_memo_hit_count, 1);
	rtvis_scan_stats_sync_domain();
	rtvis_scan_stats.memo_hits++;
	rtvis_scan_stats.exact_memo_hits++;
	rtvis_xid_seen_record(key->origin_node_id, key->local_xid);
	return true;
}

void
cluster_vis_memo_install(const ClusterTTStatusKey *key, uint8 status, SCN commit_scn)
{
	ClusterVisMemoEntry *e;

	if (!vis_memo_active(key))
		return;
	if (!vis_memo_status_terminal(status, commit_scn))
		return; /* 8.A: only immutable terminal facts enter */

	e = &cluster_vis_memo[vis_memo_slot(key)];
	e->key = *key;
	e->gen = cluster_vis_memo_gen;
	e->lxid = MyProc->lxid;
	e->status = status;
	e->commit_scn = (status == CLUSTER_TT_STATUS_COMMITTED) ? commit_scn : InvalidScn;
	if (ClusterXnodeLeverCtl != NULL)
		pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->c_memo_install_count, 1);
	rtvis_scan_stats_sync_domain();
	rtvis_scan_stats.memo_installs++;
}

static inline bool
vis_memo_by_xid_entry_valid(uint8 status, SCN commit_scn, bool is_bound)
{
	if (is_bound)
		return status == CLUSTER_TT_STATUS_COMMITTED && SCN_VALID(commit_scn);
	return vis_memo_status_terminal(status, commit_scn);
}

static inline void
vis_memo_xid_promote_mru(ClusterVisXidMemoEntry *set, int from_way,
						 const ClusterVisXidMemoEntry *entry)
{
	int i;

	for (i = from_way; i > 0; i--)
		set[i] = set[i - 1];
	set[0] = *entry;
}

bool
cluster_vis_memo_probe_by_xid(uint16 origin_node_id, uint32 cluster_epoch, TransactionId local_xid,
							  SCN read_scn, uint8 *status_out, SCN *scn_out, bool *is_bound_out)
{
	uint64 epoch = 0;
	uint32 set_idx;
	ClusterVisXidMemoEntry *set;
	int way;

	if (status_out == NULL || scn_out == NULL || is_bound_out == NULL)
		return false;
	if (!vis_memo_domain_active(&epoch))
		return false;
	if (cluster_epoch != (uint32)epoch || origin_node_id >= CLUSTER_MAX_NODES
		|| !TransactionIdIsNormal(local_xid))
		return false;

	set_idx = vis_memo_xid_set(origin_node_id, cluster_epoch, local_xid);
	set = cluster_vis_xid_memo[set_idx];
	for (way = 0; way < CLUSTER_VIS_XID_MEMO_WAYS; way++) {
		ClusterVisXidMemoEntry *e = &set[way];

		if (e->gen != cluster_vis_memo_gen)
			continue;
		if (e->origin_node_id == origin_node_id && e->cluster_epoch == cluster_epoch
			&& e->local_xid == local_xid) {
			ClusterVisXidMemoEntry hit = *e;

			Assert(vis_memo_by_xid_entry_valid(hit.status, hit.commit_scn, hit.is_bound != 0));
			/*
			 * A cached COMMITTED_BELOW_HORIZON bound decides for read_scn iff
			 * the canonical visibility gate admits it (exact same comparison
			 * and boundary polarity as the origin-verdict caller).  Otherwise
			 * treat as a miss so the caller re-queries origin normally.
			 */
			if (hit.is_bound != 0
				&& !cluster_vis_committed_bound_admissible(hit.commit_scn, read_scn))
				return false;
			if (way > 0)
				vis_memo_xid_promote_mru(set, way, &hit);
			*status_out = hit.status;
			*scn_out = hit.commit_scn;
			*is_bound_out = (hit.is_bound != 0);
			if (ClusterXnodeLeverCtl != NULL)
				pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->c_memo_hit_count, 1);
			rtvis_scan_stats_sync_domain();
			rtvis_scan_stats.memo_hits++;
			rtvis_scan_stats.by_xid_memo_hits++;
			if (hit.is_bound != 0)
				rtvis_scan_stats.bound_memo_hits++;
			rtvis_xid_seen_record(origin_node_id, local_xid);
			return true;
		}
	}
	return false;
}

void
cluster_vis_memo_install_by_xid(uint16 origin_node_id, uint32 cluster_epoch,
								TransactionId local_xid, uint8 status, SCN commit_scn,
								bool is_bound)
{
	uint64 epoch = 0;
	uint32 set_idx;
	ClusterVisXidMemoEntry *set;
	ClusterVisXidMemoEntry entry;
	SCN norm_scn;
	int way;
	int match_way = -1;
	int empty_way = -1;
	int target_way;

	if (!vis_memo_domain_active(&epoch))
		return;
	if (cluster_epoch != (uint32)epoch || origin_node_id >= CLUSTER_MAX_NODES
		|| !TransactionIdIsNormal(local_xid))
		return;
	if (!vis_memo_by_xid_entry_valid(status, commit_scn, is_bound))
		return; /* 8.A: only immutable terminal outcomes or valid committed bounds enter */

	norm_scn = (status == CLUSTER_TT_STATUS_COMMITTED) ? commit_scn : InvalidScn;
	set_idx = vis_memo_xid_set(origin_node_id, cluster_epoch, local_xid);
	set = cluster_vis_xid_memo[set_idx];
	for (way = 0; way < CLUSTER_VIS_XID_MEMO_WAYS; way++) {
		ClusterVisXidMemoEntry *e = &set[way];

		if (e->gen == cluster_vis_memo_gen && e->origin_node_id == origin_node_id
			&& e->cluster_epoch == cluster_epoch && e->local_xid == local_xid) {
			match_way = way;
			break;
		}
		if (e->gen != cluster_vis_memo_gen && empty_way < 0)
			empty_way = way;
	}

	if (match_way >= 0) {
		const ClusterVisXidMemoEntry *cur = &set[match_way];

		/* Exact outcome always takes precedence over a bound; never downgrade. */
		if (cur->is_bound == 0 && is_bound)
			return;
		/* Between two bounds, retain the tighter (smaller) upper bound. */
		if (cur->is_bound != 0 && is_bound && scn_time_cmp(norm_scn, cur->commit_scn) >= 0)
			return;
		target_way = match_way;
	} else {
		target_way = (empty_way >= 0) ? empty_way : (CLUSTER_VIS_XID_MEMO_WAYS - 1);
	}

	entry.gen = cluster_vis_memo_gen;
	entry.cluster_epoch = cluster_epoch;
	entry.local_xid = local_xid;
	entry.origin_node_id = origin_node_id;
	entry.status = status;
	entry.is_bound = is_bound ? 1 : 0;
	entry.commit_scn = norm_scn;
	vis_memo_xid_promote_mru(set, target_way, &entry);

	if (ClusterXnodeLeverCtl != NULL)
		pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->c_memo_install_count, 1);
	rtvis_scan_stats_sync_domain();
	rtvis_scan_stats.memo_installs++;
}

/* ---------------- D0 measure hooks ---------------- */

static inline bool
lever_c_counting(void)
{
	return (cluster_page_scn_shortcut || cluster_xnode_profile_enabled)
		   && ClusterXnodeLeverCtl != NULL;
}

void
cluster_lever_c_note_resolve(void)
{
	if (!lever_c_counting())
		return;
	pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->c_resolve_count, 1);
}

void
cluster_lever_c_note_tt_lookup(bool stamp_cached_present, bool stamp_contradicted)
{
	if (!lever_c_counting())
		return;
	pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->c_tt_lookup_count, 1);
	if (stamp_cached_present)
		pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->c_stamp_cached_seen_count, 1);
	if (stamp_contradicted)
		pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->c_stamp_contradicted_count, 1);
}

/* ---------------- wave-a measure hooks ---------------- */

static inline bool
lever_a_counting(void)
{
	return (cluster_read_scache || cluster_xnode_profile_enabled) && ClusterXnodeLeverCtl != NULL;
}

void
cluster_lever_a_note_downgrade(bool downgraded)
{
	if (!lever_a_counting())
		return;
	if (downgraded)
		pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->a_downgrade_count, 1);
	else
		pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->a_downgrade_refused_count, 1);
}

void
cluster_lever_a_note_fwd_oneshot(void)
{
	if (!lever_a_counting())
		return;
	pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->a_fwd_oneshot_count, 1);
}

/* spec-6.12a ㉕ — holder-side remote-downgrade outcome. */
void
cluster_lever_a_note_remote_downgrade(bool downgraded)
{
	if (!lever_a_counting())
		return;
	if (downgraded)
		pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->a_remote_downgrade_count, 1);
	else
		pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->a_remote_downgrade_refused_count, 1);
}

/* spec-6.12a ㉕ — requester-side registration denial (degrade to one-shot). */
void
cluster_lever_a_note_remote_ack_degraded(void)
{
	if (!lever_a_counting())
		return;
	pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->a_remote_ack_degraded_count, 1);
}

/* ---------------- wave-g measure hooks ---------------- */

static inline bool
lever_g_counting(void)
{
	return ClusterXnodeLeverCtl != NULL;
}

/* spec-6.12g — an X-transfer shipped WITH an uncommitted ITL slot. */
void
cluster_lever_g_note_active_itl_transfer(void)
{
	if (!lever_g_counting())
		return;
	pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->g_active_itl_transfer_count, 1);
}

/* spec-6.12g — a commit cleanout that skipped the stamp (block not resident). */
void
cluster_lever_g_note_stamp_skipped(void)
{
	if (!lever_g_counting())
		return;
	pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->g_stamp_skipped_count, 1);
}

/* spec-6.12g — a reader resolved a stamp-skipped ACTIVE slot via the TT. */
void
cluster_lever_g_note_drift_resolved_via_tt(void)
{
	if (!lever_g_counting())
		return;
	pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->g_drift_resolved_via_tt_count, 1);
}

/* spec-6.12e2 gating: the wave switch or the profile umbrella. */
static inline bool
lever_e2_counting(void)
{
	return (cluster_ges_bast || cluster_xnode_profile_enabled) && ClusterXnodeLeverCtl != NULL;
}

/* spec-6.12e2 — master sent a BAST nudge alongside a live-X-holder deny. */
void
cluster_lever_e2_note_nudge_sent(void)
{
	if (!lever_e2_counting())
		return;
	pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->e2_bast_nudge_sent_count, 1);
}

/* spec-6.12e2 — holder decided a nudge: yielded (quiescent X->S) or refused. */
void
cluster_lever_e2_note_nudge_result(bool yielded)
{
	if (!lever_e2_counting())
		return;
	pg_atomic_fetch_add_u64(yielded ? &ClusterXnodeLeverCtl->e2_bast_nudge_yield_count
									: &ClusterXnodeLeverCtl->e2_bast_nudge_refused_count,
							1);
}

/* spec-6.12h gating: the wave switch or the profile umbrella. */
static inline bool
lever_h_counting(void)
{
	return (cluster_past_image || cluster_xnode_profile_enabled) && ClusterXnodeLeverCtl != NULL;
}

/* spec-6.12h — a transfer/invalidate kept a Past Image instead of dropping. */
void
cluster_lever_h_note_pi_kept(void)
{
	if (!lever_h_counting())
		return;
	pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->h_pi_kept_count, 1);
}

/* spec-6.12h — PI wanted but the buffer was pinned; fell back to the drop. */
void
cluster_lever_h_note_pi_ineligible(void)
{
	if (!lever_h_counting())
		return;
	pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->h_pi_ineligible_count, 1);
}

/* spec-6.12h D-h2 — FlushBuffer noted a tracked-block write (or the note
 * ring was full and the note was dropped, fail-safe). */
void
cluster_lever_h_note_write_note(bool overflowed)
{
	if (!lever_h_counting())
		return;
	pg_atomic_fetch_add_u64(overflowed ? &ClusterXnodeLeverCtl->h_pi_note_overflow_count
									   : &ClusterXnodeLeverCtl->h_pi_write_note_count,
							1);
}

/* spec-6.12h D-h2 — the master issued a PI_DISCARD directive (INVALIDATE
 * ride to a remote holder, or the local drop on the master itself). */
void
cluster_lever_h_note_discard_notify(void)
{
	if (!lever_h_counting())
		return;
	pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->h_pi_discard_notify_count, 1);
}

/* spec-6.12h D-h2 — a PI_DISCARD directive landed: the holder either truly
 * invalidated a BUF_TYPE_PI buffer or found no droppable PI (miss). */
void
cluster_lever_h_note_discard_result(bool discarded)
{
	if (!lever_h_counting())
		return;
	pg_atomic_fetch_add_u64(discarded ? &ClusterXnodeLeverCtl->h_pi_discarded_count
									  : &ClusterXnodeLeverCtl->h_pi_discard_miss_count,
							1);
}

/* spec-6.12h D-h3a — a read IO started over a PI buffer: StartBufferIO
 * reset the PI label before the bytes could change (implicit discard). */
void
cluster_lever_h_note_pi_implicit_discard(void)
{
	if (!lever_h_counting())
		return;
	pg_atomic_fetch_add_u64(&ClusterXnodeLeverCtl->h_pi_implicit_discard_count, 1);
}

/* spec-6.12h D-h3c — online thread recovery consumed a Past Image as the
 * rebuild base (used), or abandoned a resident PI back to the storage
 * path (judge / snapshot / rebuild failure — fail-safe). */
void
cluster_lever_h_note_recovery_base(bool used)
{
	if (!lever_h_counting())
		return;
	pg_atomic_fetch_add_u64(used ? &ClusterXnodeLeverCtl->h_pi_recovery_base_used_count
								 : &ClusterXnodeLeverCtl->h_pi_recovery_base_fallback_count,
							1);
}

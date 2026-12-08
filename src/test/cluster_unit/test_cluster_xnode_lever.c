/*-------------------------------------------------------------------------
 *
 * test_cluster_xnode_lever.c
 *	  Standalone unit tests for spec-6.12 lever runtime (U-c set): the
 *	  wave-c terminal-outcome memo truth table + counter surface.
 *
 *	  U-c coverage:
 *	    1) shmem init zeroes every counter.
 *	    2) GUC off -> probe misses / install is a no-op (byte-identical
 *	       inertness of the default path).
 *	    3) terminal COMMITTED(+scn) roundtrip: install then probe hit
 *	       returns the identical status/scn; hit/install counters tick.
 *	    4) non-terminal statuses (UNKNOWN / IN_PROGRESS / SUBCOMMITTED /
 *	       CLEANED_OUT / COMMITTED without a valid SCN) are NEVER
 *	       installed (rule 8.A: nothing uncertain replays).
 *	    5) transaction scope: an entry installed under lxid A is not
 *	       replayed under lxid B (stale-transaction fencing).
 *	    6) exact-key discipline: any single key-field difference
 *	       (local_xid / cluster_epoch / tt_slot_id) misses -- the
 *	       synthetic slot-reuse edge (same slot, different xid) can
 *	       never alias to a hit.
 *	    7) ABORTED roundtrip returns ABORTED with InvalidScn.
 *	    8) measure-mode counters (resolve / tt_lookup / stamp evidence)
 *	       tick under cluster.xnode_profile with the wave GUC off, and
 *	       stay silent with both GUCs off.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_xnode_lever.c
 *
 * NOTES
 *	  This is a pgrac-original file.  Standalone binary linking
 *	  cluster_xnode_lever.o only; PG backend symbols stubbed locally.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <stdlib.h>
#include <string.h>

#include "cluster/cluster_epoch.h"
#include "cluster/cluster_xnode_lever.h"
#include "storage/proc.h"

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


/* ============================================================
 * Stubs needed to link cluster_xnode_lever.o standalone.
 * ============================================================ */

void
ExceptionalCondition(const char *conditionName pg_attribute_unused(),
					 const char *fileName pg_attribute_unused(),
					 int lineNumber pg_attribute_unused())
{
	abort();
}

/* GUC gate symbols (cluster_guc.o not linked). */
bool cluster_page_scn_shortcut = false;
bool cluster_read_scache = false;
bool cluster_block_self_contained = false;
bool cluster_ges_bast = false;
bool cluster_past_image = false;
bool cluster_xnode_profile_enabled = false;
bool cluster_trace_tx_identity = false;

/* Backend identity: the memo stamps entries with MyProc->lxid. */
static PGPROC ut_proc;
PGPROC *MyProc = &ut_proc;
static uint64 ut_epoch = 5;

uint64
cluster_epoch_get_current(void)
{
	return ut_epoch;
}

int
scn_time_cmp(SCN a, SCN b)
{
	uint64 la = scn_local(a);
	uint64 lb = scn_local(b);

	if (la < lb)
		return -1;
	if (la > lb)
		return 1;
	return 0;
}

/* L105 union force-align ShmemInitStruct stub. */
void *
ShmemInitStruct(const char *name, Size size, bool *foundPtr)
{
	static union {
		uint64 force_align;
		char data[256]; /* generous; lever region is 6 counters */
	} lever_buf;
	static bool lever_initialized = false;

	if (name != NULL && strcmp(name, "pgrac cluster xnode lever") == 0) {
		Assert(size <= sizeof(lever_buf.data));
		*foundPtr = lever_initialized;
		lever_initialized = true;
		return lever_buf.data;
	}

	*foundPtr = true;
	return NULL;
}

void cluster_shmem_register_region(const void *r);
void
cluster_shmem_register_region(const void *r pg_attribute_unused())
{}


/* ============================================================
 * Helpers.
 * ============================================================ */

static ClusterTTStatusKey
mk_key(uint16 origin, uint16 seg, uint32 slot, uint32 epoch, TransactionId xid)
{
	ClusterTTStatusKey k;

	memset(&k, 0, sizeof(k));
	k.origin_node_id = origin;
	k.undo_segment_id = seg;
	k.tt_slot_id = slot;
	k.cluster_epoch = epoch;
	k.local_xid = xid;
	return k;
}

static uint64
ctr(pg_atomic_uint64 *c)
{
	return pg_atomic_read_u64(c);
}


/* ============================================================
 * U-c tests.
 * ============================================================ */

UT_TEST(test_lever_shmem_init_zeroes)
{
	cluster_xnode_lever_shmem_init();
	UT_ASSERT_NOT_NULL(ClusterXnodeLeverCtl);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_resolve_count), (uint64)0);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_tt_lookup_count), (uint64)0);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_hit_count), (uint64)0);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_install_count), (uint64)0);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_stamp_cached_seen_count), (uint64)0);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_stamp_contradicted_count), (uint64)0);
}

UT_TEST(test_lever_guc_off_inert)
{
	ClusterTTStatusKey k = mk_key(1, 2, 33, 5, 1000);
	uint8 status = 0;
	SCN scn = 0;

	cluster_page_scn_shortcut = false;
	cluster_xnode_profile_enabled = false;
	ut_proc.lxid = 7;

	cluster_vis_memo_install(&k, CLUSTER_TT_STATUS_COMMITTED, (SCN)500);
	UT_ASSERT(!cluster_vis_memo_probe(&k, &status, &scn));
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_install_count), (uint64)0);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_hit_count), (uint64)0);

	/* measure hooks silent with both GUCs off */
	cluster_lever_c_note_resolve();
	cluster_lever_c_note_tt_lookup(true, true);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_resolve_count), (uint64)0);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_tt_lookup_count), (uint64)0);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_stamp_cached_seen_count), (uint64)0);
}

UT_TEST(test_lever_committed_roundtrip)
{
	ClusterTTStatusKey k = mk_key(1, 2, 33, 5, 1000);
	uint8 status = 0;
	SCN scn = 0;

	cluster_page_scn_shortcut = true;
	ut_proc.lxid = 7;

	cluster_vis_memo_install(&k, CLUSTER_TT_STATUS_COMMITTED, (SCN)500);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_install_count), (uint64)1);

	UT_ASSERT(cluster_vis_memo_probe(&k, &status, &scn));
	UT_ASSERT_EQ((int)status, (int)CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)scn, (uint64)500);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_hit_count), (uint64)1);
}

UT_TEST(test_lever_nonterminal_never_installed)
{
	ClusterTTStatusKey k = mk_key(3, 4, 55, 5, 2000);
	uint8 status = 0;
	SCN scn = 0;
	uint64 pre_install = ctr(&ClusterXnodeLeverCtl->c_memo_install_count);

	cluster_page_scn_shortcut = true;
	ut_proc.lxid = 7;

	cluster_vis_memo_install(&k, CLUSTER_TT_STATUS_UNKNOWN, (SCN)500);
	cluster_vis_memo_install(&k, CLUSTER_TT_STATUS_IN_PROGRESS, (SCN)500);
	cluster_vis_memo_install(&k, CLUSTER_TT_STATUS_SUBCOMMITTED, (SCN)500);
	cluster_vis_memo_install(&k, CLUSTER_TT_STATUS_CLEANED_OUT, (SCN)500);
	/* COMMITTED without a valid SCN is not a usable terminal fact. */
	cluster_vis_memo_install(&k, CLUSTER_TT_STATUS_COMMITTED, InvalidScn);

	UT_ASSERT(!cluster_vis_memo_probe(&k, &status, &scn));
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_install_count), pre_install);
}

UT_TEST(test_lever_lxid_scope_fencing)
{
	ClusterTTStatusKey k = mk_key(1, 2, 34, 5, 1001);
	uint8 status = 0;
	SCN scn = 0;

	cluster_page_scn_shortcut = true;
	ut_proc.lxid = 7;
	cluster_vis_memo_install(&k, CLUSTER_TT_STATUS_COMMITTED, (SCN)600);
	UT_ASSERT(cluster_vis_memo_probe(&k, &status, &scn));

	/* next top-level transaction: prior entries never replay */
	ut_proc.lxid = 8;
	UT_ASSERT(!cluster_vis_memo_probe(&k, &status, &scn));
	/* Old numeric lxid reuse must not resurrect entries from an earlier
	 * observed transaction, even if the local counter eventually wraps. */
	ut_proc.lxid = 7;
	UT_ASSERT(!cluster_vis_memo_probe(&k, &status, &scn));
}

UT_TEST(test_lever_epoch_drift_and_incomplete_identity_never_replay)
{
	ClusterTTStatusKey k = mk_key(1, 2, 40, 5, 3100);
	ClusterTTStatusKey incomplete;
	uint8 status = 0;
	SCN scn = 0;

	cluster_page_scn_shortcut = true;
	ut_epoch = 5;
	ut_proc.lxid = 10;
	cluster_vis_memo_install(&k, CLUSTER_TT_STATUS_COMMITTED, (SCN)710);
	UT_ASSERT(cluster_vis_memo_probe(&k, &status, &scn));
	ut_epoch = 6;
	UT_ASSERT(!cluster_vis_memo_probe(&k, &status, &scn));
	/* A stale key cannot be installed under the new identity domain. */
	cluster_vis_memo_install(&k, CLUSTER_TT_STATUS_ABORTED, InvalidScn);
	UT_ASSERT(!cluster_vis_memo_probe(&k, &status, &scn));
	ut_epoch = 5;
	UT_ASSERT(!cluster_vis_memo_probe(&k, &status, &scn));
	incomplete = k;
	incomplete.tt_slot_id = 0;
	cluster_vis_memo_install(&incomplete, CLUSTER_TT_STATUS_COMMITTED, (SCN)720);
	UT_ASSERT(!cluster_vis_memo_probe(&incomplete, &status, &scn));
	incomplete = k;
	incomplete.local_xid = InvalidTransactionId;
	cluster_vis_memo_install(&incomplete, CLUSTER_TT_STATUS_ABORTED, InvalidScn);
	UT_ASSERT(!cluster_vis_memo_probe(&incomplete, &status, &scn));
}

UT_TEST(test_lever_exact_key_discipline)
{
	ClusterTTStatusKey k = mk_key(1, 2, 40, 5, 3000);
	ClusterTTStatusKey k_other_xid = mk_key(1, 2, 40, 5, 3001);
	ClusterTTStatusKey k_other_epoch = mk_key(1, 2, 40, 6, 3000);
	ClusterTTStatusKey k_other_slot = mk_key(1, 2, 41, 5, 3000);
	uint8 status = 0;
	SCN scn = 0;

	cluster_page_scn_shortcut = true;
	ut_proc.lxid = 9;
	cluster_vis_memo_install(&k, CLUSTER_TT_STATUS_COMMITTED, (SCN)700);

	/* synthetic slot-reuse edge: same slot recycled to a different xid
	 * must NOT alias to the old owner's outcome */
	UT_ASSERT(!cluster_vis_memo_probe(&k_other_xid, &status, &scn));
	UT_ASSERT(!cluster_vis_memo_probe(&k_other_epoch, &status, &scn));
	UT_ASSERT(!cluster_vis_memo_probe(&k_other_slot, &status, &scn));
	UT_ASSERT(cluster_vis_memo_probe(&k, &status, &scn));
}

UT_TEST(test_lever_aborted_roundtrip)
{
	ClusterTTStatusKey k = mk_key(2, 1, 77, 5, 4000);
	uint8 status = 0;
	SCN scn = 12345; /* poisoned; must come back InvalidScn */

	cluster_page_scn_shortcut = true;
	ut_proc.lxid = 9;

	/* the resolver passes result.commit_scn through even for ABORTED;
	 * the memo must normalize to InvalidScn */
	cluster_vis_memo_install(&k, CLUSTER_TT_STATUS_ABORTED, (SCN)999);
	UT_ASSERT(cluster_vis_memo_probe(&k, &status, &scn));
	UT_ASSERT_EQ((int)status, (int)CLUSTER_TT_STATUS_ABORTED);
	UT_ASSERT_EQ((uint64)scn, (uint64)InvalidScn);
}

UT_TEST(test_lever_measure_mode_counters)
{
	uint64 pre_resolve;
	uint64 pre_lookup;
	uint64 pre_seen;
	uint64 pre_contra;

	/* profile on, wave off: D0 measure mode */
	cluster_page_scn_shortcut = false;
	cluster_xnode_profile_enabled = true;

	pre_resolve = ctr(&ClusterXnodeLeverCtl->c_resolve_count);
	pre_lookup = ctr(&ClusterXnodeLeverCtl->c_tt_lookup_count);
	pre_seen = ctr(&ClusterXnodeLeverCtl->c_stamp_cached_seen_count);
	pre_contra = ctr(&ClusterXnodeLeverCtl->c_stamp_contradicted_count);

	cluster_lever_c_note_resolve();
	cluster_lever_c_note_tt_lookup(true, false);
	cluster_lever_c_note_tt_lookup(true, true);
	cluster_lever_c_note_tt_lookup(false, false);

	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_resolve_count), pre_resolve + 1);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_tt_lookup_count), pre_lookup + 3);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_stamp_cached_seen_count), pre_seen + 2);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_stamp_contradicted_count), pre_contra + 1);

	cluster_xnode_profile_enabled = false;
}

UT_TEST(test_lever_by_xid_memo_terminal_and_negative_rules)
{
	uint8 status = 0;
	SCN scn = InvalidScn;
	bool is_bound = true;
	uint64 pre_hit;
	uint64 pre_install;

	cluster_page_scn_shortcut = true;
	ut_epoch = 5;
	ut_proc.lxid = 41;
	cluster_rtvis_scan_stats_reset();

	pre_hit = ctr(&ClusterXnodeLeverCtl->c_memo_hit_count);
	pre_install = ctr(&ClusterXnodeLeverCtl->c_memo_install_count);

	/* Non-terminal and missing-SCN statuses must NEVER enter by-xid memo. */
	cluster_vis_memo_install_by_xid(1, 5, 8100, CLUSTER_TT_STATUS_IN_PROGRESS, (SCN)500, false);
	cluster_vis_memo_install_by_xid(1, 5, 8100, CLUSTER_TT_STATUS_UNKNOWN, (SCN)500, false);
	cluster_vis_memo_install_by_xid(1, 5, 8100, CLUSTER_TT_STATUS_SUBCOMMITTED, (SCN)500, false);
	cluster_vis_memo_install_by_xid(1, 5, 8100, CLUSTER_TT_STATUS_CLEANED_OUT, (SCN)500, false);
	cluster_vis_memo_install_by_xid(1, 5, 8100, CLUSTER_TT_STATUS_COMMITTED, InvalidScn, false);
	cluster_vis_memo_install_by_xid(1, 5, 8100, CLUSTER_TT_STATUS_ABORTED, (SCN)500, true);
	cluster_vis_memo_install_by_xid(1, 5, 8100, CLUSTER_TT_STATUS_IN_PROGRESS, (SCN)500, true);
	cluster_vis_memo_install_by_xid(1, 5, 8100, CLUSTER_TT_STATUS_COMMITTED, InvalidScn, true);
	UT_ASSERT(!cluster_vis_memo_probe_by_xid(1, 5, 8100, (SCN)10000, &status, &scn, &is_bound));
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_install_count), pre_install);

	/* COMMITTED (+exact SCN) and ABORTED (normalized InvalidScn) never confuse each other. */
	cluster_vis_memo_install_by_xid(1, 5, 8101, CLUSTER_TT_STATUS_COMMITTED, (SCN)9101, false);
	cluster_vis_memo_install_by_xid(1, 5, 8102, CLUSTER_TT_STATUS_ABORTED, (SCN)9999, false);
	cluster_vis_memo_install_by_xid(2, 5, 8101, CLUSTER_TT_STATUS_ABORTED, (SCN)8888, false);

	UT_ASSERT(cluster_vis_memo_probe_by_xid(1, 5, 8101, (SCN)9000, &status, &scn, &is_bound));
	UT_ASSERT_EQ((int)status, (int)CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)scn, (uint64)9101);
	UT_ASSERT(!is_bound);

	scn = (SCN)12345;
	is_bound = true;
	UT_ASSERT(cluster_vis_memo_probe_by_xid(1, 5, 8102, (SCN)9000, &status, &scn, &is_bound));
	UT_ASSERT_EQ((int)status, (int)CLUSTER_TT_STATUS_ABORTED);
	UT_ASSERT_EQ((uint64)scn, (uint64)InvalidScn);
	UT_ASSERT(!is_bound);

	scn = (SCN)12345;
	is_bound = true;
	UT_ASSERT(cluster_vis_memo_probe_by_xid(2, 5, 8101, (SCN)9000, &status, &scn, &is_bound));
	UT_ASSERT_EQ((int)status, (int)CLUSTER_TT_STATUS_ABORTED);
	UT_ASSERT_EQ((uint64)scn, (uint64)InvalidScn);
	UT_ASSERT(!is_bound);

	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_install_count), pre_install + 3);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_hit_count), pre_hit + 3);

	/* Epoch drift retires entries; reverting numeric epoch cannot resurrect them. */
	ut_epoch = 6;
	UT_ASSERT(!cluster_vis_memo_probe_by_xid(1, 5, 8101, (SCN)10000, &status, &scn, &is_bound));
	UT_ASSERT(!cluster_vis_memo_probe_by_xid(1, 6, 8101, (SCN)10000, &status, &scn, &is_bound));
	ut_epoch = 5;
	UT_ASSERT(!cluster_vis_memo_probe_by_xid(1, 5, 8101, (SCN)10000, &status, &scn, &is_bound));

	/* lxid change retires entries; reverting numeric lxid cannot resurrect them. */
	cluster_vis_memo_install_by_xid(1, 5, 8103, CLUSTER_TT_STATUS_COMMITTED, (SCN)9103, false);
	UT_ASSERT(cluster_vis_memo_probe_by_xid(1, 5, 8103, (SCN)10000, &status, &scn, &is_bound));
	ut_proc.lxid = 42;
	UT_ASSERT(!cluster_vis_memo_probe_by_xid(1, 5, 8103, (SCN)10000, &status, &scn, &is_bound));
	ut_proc.lxid = 41;
	UT_ASSERT(!cluster_vis_memo_probe_by_xid(1, 5, 8103, (SCN)10000, &status, &scn, &is_bound));

	/* GUC off disables both probe and install. */
	cluster_page_scn_shortcut = false;
	cluster_vis_memo_install_by_xid(1, 5, 8104, CLUSTER_TT_STATUS_COMMITTED, (SCN)9104, false);
	UT_ASSERT(!cluster_vis_memo_probe_by_xid(1, 5, 8104, (SCN)10000, &status, &scn, &is_bound));
}

UT_TEST(test_lever_by_xid_committed_bound_rules)
{
	ClusterRtvisScanStats stats;
	uint8 status = 0;
	SCN scn = InvalidScn;
	bool is_bound = false;
	uint64 pre_hit;
	uint64 pre_install;

	cluster_page_scn_shortcut = true;
	cluster_trace_tx_identity = false;
	ut_epoch = 9;
	ut_proc.lxid = 61;
	cluster_rtvis_scan_stats_reset();

	pre_hit = ctr(&ClusterXnodeLeverCtl->c_memo_hit_count);
	pre_install = ctr(&ClusterXnodeLeverCtl->c_memo_install_count);

	/* 1. Bound decides when bound <= read_scn (including cross-node high-8-bit SCNs). */
	cluster_vis_memo_install_by_xid(1, 9, 8201, CLUSTER_TT_STATUS_COMMITTED, scn_encode(3, 500),
									true);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_install_count), pre_install + 1);

	/* bound (node 3, local 500) < read_scn (node 0, local 600): raw uint64 is
	 * larger, but scn_time_cmp compares local time -> HIT. */
	UT_ASSERT(
		cluster_vis_memo_probe_by_xid(1, 9, 8201, scn_encode(0, 600), &status, &scn, &is_bound));
	UT_ASSERT_EQ((int)status, (int)CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)scn, (uint64)scn_encode(3, 500));
	UT_ASSERT(is_bound);

	/* Exact boundary bound == read_scn (different node bits, equal local time) -> HIT. */
	is_bound = false;
	UT_ASSERT(
		cluster_vis_memo_probe_by_xid(1, 9, 8201, scn_encode(0, 500), &status, &scn, &is_bound));
	UT_ASSERT_EQ((uint64)scn, (uint64)scn_encode(3, 500));
	UT_ASSERT(is_bound);

	/* Terminal-state-only caller (read_scn == InvalidScn) -> HIT with is_bound=true. */
	is_bound = false;
	UT_ASSERT(cluster_vis_memo_probe_by_xid(1, 9, 8201, InvalidScn, &status, &scn, &is_bound));
	UT_ASSERT_EQ((int)status, (int)CLUSTER_TT_STATUS_COMMITTED);
	UT_ASSERT_EQ((uint64)scn, (uint64)scn_encode(3, 500));
	UT_ASSERT(is_bound);

	/* NULL is_bound_out fails closed (MISS). */
	UT_ASSERT(!cluster_vis_memo_probe_by_xid(1, 9, 8201, scn_encode(0, 600), &status, &scn, NULL));

	/* 2. Bound cannot decide when bound > read_scn (including cross-node trap). */
	UT_ASSERT(
		!cluster_vis_memo_probe_by_xid(1, 9, 8201, scn_encode(3, 499), &status, &scn, &is_bound));
	cluster_vis_memo_install_by_xid(2, 9, 8202, CLUSTER_TT_STATUS_COMMITTED, scn_encode(0, 700),
									true);
	/* bound (node 0, local 700) vs read_scn (node 3, local 600): raw uint64 is
	 * smaller, but local time 700 > 600 -> MISS! */
	UT_ASSERT(
		!cluster_vis_memo_probe_by_xid(2, 9, 8202, scn_encode(3, 600), &status, &scn, &is_bound));

	/* Verify misses did NOT bump hit counters. */
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_hit_count), pre_hit + 3);
	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.memo_hits, 3u);
	UT_ASSERT_EQ(stats.by_xid_memo_hits, 3u);
	UT_ASSERT_EQ(stats.bound_memo_hits, 3u);

	/* 3. Tighter bound replaces looser bound; looser/equal bound is ignored. */
	pre_install = ctr(&ClusterXnodeLeverCtl->c_memo_install_count);
	cluster_vis_memo_install_by_xid(1, 9, 8201, CLUSTER_TT_STATUS_COMMITTED, scn_encode(0, 550),
									true); /* looser -> ignored */
	cluster_vis_memo_install_by_xid(1, 9, 8201, CLUSTER_TT_STATUS_COMMITTED, scn_encode(1, 500),
									true); /* equal local time -> ignored */
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_install_count), pre_install);

	cluster_vis_memo_install_by_xid(1, 9, 8201, CLUSTER_TT_STATUS_COMMITTED, scn_encode(2, 450),
									true); /* strictly tighter -> replaces */
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_install_count), pre_install + 1);
	UT_ASSERT(
		cluster_vis_memo_probe_by_xid(1, 9, 8201, scn_encode(0, 460), &status, &scn, &is_bound));
	UT_ASSERT_EQ((uint64)scn, (uint64)scn_encode(2, 450));
	UT_ASSERT(is_bound);

	/* 4. Exact upgrades bound; bound NEVER downgrades exact. */
	pre_install = ctr(&ClusterXnodeLeverCtl->c_memo_install_count);
	cluster_vis_memo_install_by_xid(1, 9, 8201, CLUSTER_TT_STATUS_COMMITTED, scn_encode(1, 420),
									false);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_install_count), pre_install + 1);
	/* Even with read_scn < commit_scn, exact entry hits and returns is_bound=false. */
	UT_ASSERT(
		cluster_vis_memo_probe_by_xid(1, 9, 8201, scn_encode(0, 100), &status, &scn, &is_bound));
	UT_ASSERT_EQ((uint64)scn, (uint64)scn_encode(1, 420));
	UT_ASSERT(!is_bound);

	/* Attempt to overwrite exact with even smaller bound must be ignored. */
	cluster_vis_memo_install_by_xid(1, 9, 8201, CLUSTER_TT_STATUS_COMMITTED, scn_encode(1, 300),
									true);
	UT_ASSERT_EQ(ctr(&ClusterXnodeLeverCtl->c_memo_install_count), pre_install + 1);
	UT_ASSERT(
		cluster_vis_memo_probe_by_xid(1, 9, 8201, scn_encode(0, 100), &status, &scn, &is_bound));
	UT_ASSERT_EQ((uint64)scn, (uint64)scn_encode(1, 420));
	UT_ASSERT(!is_bound);

	/* 5. Epoch and lxid drift retire cached bounds (numeric revert cannot resurrect). */
	ut_epoch = 10;
	UT_ASSERT(
		!cluster_vis_memo_probe_by_xid(2, 9, 8202, scn_encode(0, 900), &status, &scn, &is_bound));
	ut_epoch = 9;
	UT_ASSERT(
		!cluster_vis_memo_probe_by_xid(2, 9, 8202, scn_encode(0, 900), &status, &scn, &is_bound));

	cluster_vis_memo_install_by_xid(2, 9, 8203, CLUSTER_TT_STATUS_COMMITTED, scn_encode(2, 700),
									true);
	UT_ASSERT(
		cluster_vis_memo_probe_by_xid(2, 9, 8203, scn_encode(0, 900), &status, &scn, &is_bound));
	ut_proc.lxid = 62;
	UT_ASSERT(
		!cluster_vis_memo_probe_by_xid(2, 9, 8203, scn_encode(0, 900), &status, &scn, &is_bound));
	ut_proc.lxid = 61;
	UT_ASSERT(
		!cluster_vis_memo_probe_by_xid(2, 9, 8203, scn_encode(0, 900), &status, &scn, &is_bound));
}

UT_TEST(test_lever_rtvis_xid_seen_untouched_when_trace_off)
{
	ClusterRtvisScanStats stats;
	uint8 status = 0;
	SCN scn = InvalidScn;
	bool is_bound = false;
	uint32 i;
	uint64 writes_after_on;

	cluster_page_scn_shortcut = true;
	cluster_trace_tx_identity = false;
	ut_epoch = 7;
	ut_proc.lxid = 51;

	/* Before trace is ever enabled, repeated stats notes, memo hits, and
	 * domain resets must accumulate integer counters without touching the
	 * 512 KiB rtvis_xid_seen table. */
	UT_ASSERT_EQ(cluster_rtvis_xid_seen_table_writes(), 0u);
	for (i = 0; i < 64; i++) {
		ut_proc.lxid = 51 + i;
		cluster_rtvis_scan_stats_reset();
	}
	ut_proc.lxid = 200;
	cluster_rtvis_scan_stats_reset();
	for (i = 0; i < 200; i++) {
		TransactionId xid = (TransactionId)(10000u + i);

		cluster_rtvis_scan_stats_note_rpc1_skipped(1, xid);
		cluster_rtvis_scan_stats_note_rpc2_sent(1, xid);
		cluster_rtvis_scan_stats_note_rpc2_outcome(true, false, true, false);
		cluster_vis_memo_install_by_xid(1, 7, xid, CLUSTER_TT_STATUS_COMMITTED, (SCN)(50000 + i),
										false);
		UT_ASSERT(cluster_vis_memo_probe_by_xid(1, 7, xid, (SCN)60000, &status, &scn, &is_bound));
	}
	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.rpc1_skipped, 200u);
	UT_ASSERT_EQ(stats.rpc2_sent, 200u);
	UT_ASSERT_EQ(stats.rpc2_exact_terminal, 200u);
	UT_ASSERT_EQ(stats.memo_hits, 200u);
	UT_ASSERT_EQ(stats.memo_installs, 200u);
	UT_ASSERT_EQ(stats.distinct_remote_xids, 0u);
	UT_ASSERT_EQ(stats.distinct_xid_overflow, 0u);
	UT_ASSERT_EQ(cluster_rtvis_xid_seen_table_writes(), 0u);

	/* Turning trace on populates the table; turning it back off stops all writes. */
	cluster_trace_tx_identity = true;
	ut_proc.lxid = 201;
	cluster_rtvis_scan_stats_note_rpc1_skipped(1, 12001);
	cluster_rtvis_scan_stats_note_rpc2_sent(1, 12001); /* duplicate xid -> no extra write */
	cluster_rtvis_scan_stats_note_rpc2_sent(2, 12002);
	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.distinct_remote_xids, 2u);
	writes_after_on = cluster_rtvis_xid_seen_table_writes();
	UT_ASSERT_EQ(writes_after_on, 2u);

	cluster_trace_tx_identity = false;
	ut_proc.lxid = 202;
	cluster_rtvis_scan_stats_note_rpc1_skipped(3, 12003);
	cluster_rtvis_scan_stats_note_rpc2_sent(3, 12003);
	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.rpc1_skipped, 1u);
	UT_ASSERT_EQ(stats.rpc2_sent, 1u);
	UT_ASSERT_EQ(stats.distinct_remote_xids, 0u);
	UT_ASSERT_EQ(cluster_rtvis_xid_seen_table_writes(), writes_after_on);
}

UT_TEST(test_lever_rtvis_scan_stats_accounting_and_reset)
{
	ClusterRtvisScanStats stats;
	uint8 status = 0;
	SCN scn = InvalidScn;
	bool is_bound = false;
	uint32 snap_lxid = 0;
	uint64 snap_epoch = 0;

	cluster_page_scn_shortcut = true;
	cluster_trace_tx_identity = true;
	ut_epoch = 7;
	ut_proc.lxid = 55;
	cluster_rtvis_scan_stats_reset();

	cluster_rtvis_scan_stats_note_rpc1_skipped(1, 9001);
	cluster_rtvis_scan_stats_note_rpc2_sent(1, 9001);
	cluster_rtvis_scan_stats_note_rpc2_outcome(true, false, true, false);
	cluster_vis_memo_install_by_xid(1, 7, 9001, CLUSTER_TT_STATUS_COMMITTED, (SCN)7001, false);
	UT_ASSERT(cluster_vis_memo_probe_by_xid(1, 7, 9001, (SCN)8000, &status, &scn, &is_bound));
	UT_ASSERT(!is_bound);

	cluster_rtvis_scan_stats_note_rpc1_skipped(2, 9002);
	cluster_rtvis_scan_stats_note_rpc2_sent(2, 9002);
	cluster_rtvis_scan_stats_note_rpc2_outcome(true, false, true, true);
	cluster_vis_memo_install_by_xid(2, 7, 9002, CLUSTER_TT_STATUS_COMMITTED, (SCN)7500, true);
	UT_ASSERT(cluster_vis_memo_probe_by_xid(2, 7, 9002, (SCN)8000, &status, &scn, &is_bound));
	UT_ASSERT(is_bound);

	cluster_rtvis_scan_stats_note_rpc1_sent(3, 9003);
	cluster_rtvis_scan_stats_note_rpc2_sent(3, 9003);
	cluster_rtvis_scan_stats_note_rpc2_outcome(true, true, false, false);

	cluster_rtvis_scan_stats_note_rpc2_outcome(false, false, false, false);

	cluster_rtvis_scan_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.rpc1_sent, 1);
	UT_ASSERT_EQ(stats.rpc1_skipped, 2);
	UT_ASSERT_EQ(stats.rpc2_sent, 3);
	UT_ASSERT_EQ(stats.rpc2_exact_terminal, 1);
	UT_ASSERT_EQ(stats.rpc2_below_horizon, 1);
	UT_ASSERT_EQ(stats.rpc2_in_progress, 1);
	UT_ASSERT_EQ(stats.rpc2_failclosed, 1);
	UT_ASSERT_EQ(stats.memo_hits, 2);
	UT_ASSERT_EQ(stats.by_xid_memo_hits, 2);
	UT_ASSERT_EQ(stats.bound_memo_hits, 1);
	UT_ASSERT_EQ(stats.memo_installs, 2);
	UT_ASSERT_EQ(stats.distinct_remote_xids, 3);
	UT_ASSERT_EQ(stats.distinct_xid_overflow, 0);

	UT_ASSERT(cluster_rtvis_scan_stats_snapshot_and_reset(&stats, &snap_lxid, &snap_epoch));
	UT_ASSERT_EQ(snap_lxid, 55u);
	UT_ASSERT_EQ(snap_epoch, 7u);
	UT_ASSERT(!cluster_rtvis_scan_stats_snapshot_and_reset(&stats, &snap_lxid, &snap_epoch));
	UT_ASSERT_EQ(stats.distinct_remote_xids, 0);
	cluster_trace_tx_identity = false;
}


UT_DEFINE_GLOBALS();

int
main(int argc pg_attribute_unused(), char *argv[] pg_attribute_unused())
{
	UT_PLAN(13);

	UT_RUN(test_lever_shmem_init_zeroes);
	UT_RUN(test_lever_guc_off_inert);
	UT_RUN(test_lever_committed_roundtrip);
	UT_RUN(test_lever_nonterminal_never_installed);
	UT_RUN(test_lever_lxid_scope_fencing);
	UT_RUN(test_lever_epoch_drift_and_incomplete_identity_never_replay);
	UT_RUN(test_lever_exact_key_discipline);
	UT_RUN(test_lever_aborted_roundtrip);
	UT_RUN(test_lever_measure_mode_counters);
	UT_RUN(test_lever_by_xid_memo_terminal_and_negative_rules);
	UT_RUN(test_lever_by_xid_committed_bound_rules);
	UT_RUN(test_lever_rtvis_xid_seen_untouched_when_trace_off);
	UT_RUN(test_lever_rtvis_scan_stats_accounting_and_reset);

	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

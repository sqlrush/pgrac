/*-------------------------------------------------------------------------
 *
 * test_cluster_tt_slot_allocator.c
 *	  pgrac spec-3.4b D11 — per-undo-segment TT slot allocator tests.
 *
 *	  Tests link in the real cluster_tt_slot.o and stub the
 *	  ShmemInitStruct / LWLock infrastructure with backend-free
 *	  replacements so allocator behaviour can be exercised end-to-end
 *	  without a live postmaster.  See "Shmem mock + LWLock stub"
 *	  section below.
 *
 *	  30 tests covering:
 *	    T1   INVALID_TT_SLOT_OFFSET == 0xFFFF
 *	    T2   TT_SLOTS_PER_SEGMENT == 48
 *	    T3   offset_to_id endpoints (0 -> 1, 47 -> 48)
 *	    T4   id_to_offset endpoints (1 -> 0, 48 -> 47)
 *	    T5   offset_to_id / id_to_offset mutual inverse
 *	    T6   shmem_size returns non-zero MAXALIGN'd
 *	    T7   shmem_init initialises a fresh shmem region zeroed
 *	    T8   alloc on fresh segment returns offset 0
 *	    T9   alloc same xid twice returns same offset (idempotent)
 *	    T10  alloc different xid returns distinct offset
 *	    T11  alloc 48 distinct xids returns offsets 0..47
 *	    T12  alloc 49th distinct xid returns INVALID_TT_SLOT_OFFSET (OVERFLOW)
 *	    T13  free clears a slot (subsequent alloc returns the freed offset)
 *	    T14  free of FREE slot is a no-op (idempotent)
 *	    T15  get_wrap returns 0 for a fresh slot
 *	    T16  wrap unchanged on FREE -> ACTIVE transition (first alloc)
 *	    T17  wrap unchanged on FREE -> ACTIVE -> FREE -> ACTIVE cycle
 *	    T18  wrap unchanged when freed then re-acquired by SAME xid
 *	    T19  recycle COMMITTED slot bumps wrap (L189 policy)
 *	    T20  recycle ABORTED slot bumps wrap (L189 policy)
 *	    T21  reuse own ACTIVE slot does NOT bump wrap (idempotent reuse)
 *	    T22  free uses LW_EXCLUSIVE (mock lock stats)
 *	    T23  get_wrap uses LW_SHARED (mock lock stats)
 *	    T24  reset_all wipes state across multiple nodes
 *	    T25  per-node isolation: alloc on node 0 doesn't affect node 1
 *	    T26  multi-instance unlock: node 0 segment_id 1 + node 1 segment_id 257
 *	    T27  segment_id == 0 -> ereport ERROR (bootstrap-only)
 *	    T28  segment_id > UINT16_MAX -> ereport ERROR (F4 alias guard)
 *	    T29  invalid xid -> ereport ERROR
 *	    T30  slot_offset >= TT_SLOTS_PER_SEGMENT to free -> ereport ERROR
 *
 *	  Spec: spec-3.4b-real-tt-allocator-uba-encoding-production-cross-node.md
 *	        (v0.3 FROZEN 2026-05-24)
 *
 * Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_tt_slot_allocator.c
 *
 *-------------------------------------------------------------------------
 */
#define USE_PGRAC_CLUSTER 1

#include "postgres.h"

#include <setjmp.h>
#include <stdlib.h>
#include <string.h>

#include "access/transam.h"
#include "miscadmin.h"
#include "cluster/cluster_clean_leave.h"
#include "cluster/cluster_conf.h" /* ClusterConfShmem (peer-mode test topology) */
#include "cluster/cluster_scn.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_terminal_ref_census.h"
#include "cluster/cluster_tt_slot.h"
#include "cluster/cluster_tt_inventory.h"
#include "cluster/cluster_undo_segment_init.h"
#include "utils/timestamp.h"
#include "cluster/cluster_undo_capacity.h"
#include "cluster/cluster_undo_cleaner.h" /* gc pass + stats (spec-3.13) */
#include "storage/spin.h"				  /* slock_t (spec-3.15 map stub) */
#include "cluster/cluster_undo_retention.h"
#include "cluster/storage/cluster_undo_alloc.h"
#include "storage/lwlock.h"

#undef printf
#undef fprintf
#undef snprintf

#include "unit_test.h"


UT_DEFINE_GLOBALS();

/* spec-5.22e D5-3 stub: the gc pass consults the F-D2 epoch fence
 * (cluster_undo_horizon_ic.c not linked here); never tripped in unit. */
bool cluster_undo_horizon_epoch_fence_tripped(uint64 expected_epoch);
bool cluster_ctrc_terminal_release_sample_exact(uint32 segment_id, uint16 slot_offset,
												TransactionId xid, uint16 slot_wrap,
												uint8 terminal_status, SCN terminal_scn,
												uint64 expected_epoch);
void cluster_undo_cleaner_wakeup(void);

bool
cluster_undo_horizon_epoch_fence_tripped(uint64 expected_epoch)
{
	(void)expected_epoch;
	return false;
}

void
cluster_undo_cleaner_wakeup(void)
{}

void
cluster_ctrc_stat_bump(ClusterCtrcStatId stat pg_attribute_unused())
{}


/* ============================================================
 *	Shmem mock + LWLock stub
 *	cluster_tt_slot.c calls ShmemInitStruct + LWLockInitialize +
 *	LWLockAcquire/Release + ereport.  We stub them all so the
 *	allocator runs in this standalone test binary.
 * ============================================================ */

static void *mock_shmem_buffer = NULL;
static int mock_lwlock_acquire_excl_count = 0;
static int mock_lwlock_acquire_shared_count = 0;
static int mock_lwlock_release_count = 0;
static int mock_lwlock_depth = 0;
static bool mock_ctrc_release_proven = false;
static bool mock_ctrc_rebind_during_sample = false;
static int mock_ctrc_sample_calls = 0;
static int mock_ctrc_sample_lock_depth = -1;

void *
ShmemInitStruct(const char *name pg_attribute_unused(), Size size, bool *foundPtr)
{
	if (mock_shmem_buffer == NULL)
		mock_shmem_buffer = malloc(size);
	if (mock_shmem_buffer == NULL) {
		fprintf(stderr, "out of memory allocating %zu bytes for mock shmem\n", (size_t)size);
		exit(1);
	}
	*foundPtr = false;
	memset(mock_shmem_buffer, 0, size);
	return mock_shmem_buffer;
}

void
LWLockInitialize(LWLock *lock pg_attribute_unused(), int tranche_id pg_attribute_unused())
{}

bool
LWLockAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode)
{
	mock_lwlock_depth++;
	if (mode == LW_EXCLUSIVE)
		mock_lwlock_acquire_excl_count++;
	else if (mode == LW_SHARED)
		mock_lwlock_acquire_shared_count++;
	return false;
}

void
LWLockRelease(LWLock *lock pg_attribute_unused())
{
	UT_ASSERT(mock_lwlock_depth > 0);
	mock_lwlock_depth--;
	mock_lwlock_release_count++;
}

/* 8D-12: product code samples the canonical terminal/release bytes outside
 * the allocator lock.  This test-controlled stand-in also permits an exact
 * away-and-back rebind while the sample is in flight, exercising the final
 * allocator-candidate ABA recheck. */
bool
cluster_ctrc_terminal_release_sample_exact(uint32 segment_id, uint16 slot_offset, TransactionId xid,
										   uint16 slot_wrap, uint8 terminal_status,
										   SCN terminal_scn, uint64 expected_epoch)
{
	mock_ctrc_sample_calls++;
	mock_ctrc_sample_lock_depth = mock_lwlock_depth;
	UT_ASSERT_EQ(segment_id, UINT32_C(1));
	UT_ASSERT_EQ(slot_offset, 0);
	UT_ASSERT_EQ(xid, (TransactionId)100);
	UT_ASSERT_EQ(slot_wrap, 0);
	UT_ASSERT(terminal_status == TT_SLOT_COMMITTED || terminal_status == TT_SLOT_ABORTED);
	UT_ASSERT_EQ(expected_epoch, UINT64_C(7));
	if (terminal_status == TT_SLOT_COMMITTED)
		UT_ASSERT(SCN_VALID(terminal_scn));
	else
		UT_ASSERT_EQ(terminal_scn, InvalidScn);

	if (mock_ctrc_rebind_during_sample) {
		uint16 rebound;

		mock_ctrc_rebind_during_sample = false;
		cluster_tt_slot_rollover(0, 2, NULL);
		cluster_tt_slot_rollover(0, UINT32_C(1), NULL);
		rebound = cluster_tt_slot_alloc(UINT32_C(1), (TransactionId)100);
		UT_ASSERT_EQ(rebound, 0);
		if (terminal_status == TT_SLOT_COMMITTED)
			cluster_tt_slot_mark_committed(UINT32_C(1), rebound, (TransactionId)100,
										   cluster_tt_slot_get_wrap(UINT32_C(1), rebound),
										   terminal_scn);
		else
			cluster_tt_slot_mark_aborted(UINT32_C(1), rebound, (TransactionId)100,
										 cluster_tt_slot_get_wrap(UINT32_C(1), rebound));
	}
	return mock_ctrc_release_proven;
}


/* ereport stub: longjmp out on ERROR so we can detect raises. */
sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;

static sigjmp_buf ereport_recover_jmp;
static int ereport_raised_count = 0;
static int last_ereport_errcode = 0;

#define EREPORT_RECOVER_SETUP()                                                                    \
	do {                                                                                           \
		ereport_raised_count = 0;                                                                  \
		last_ereport_errcode = 0;                                                                  \
	} while (0)

bool
errstart(int elevel, const char *domain pg_attribute_unused())
{
	if (elevel >= ERROR) {
		ereport_raised_count++;
		return true; /* let errmsg / errcode get called, then we longjmp */
	}
	return false; /* drop sub-ERROR */
}

/* PG marks errstart_cold as a cold-path wrapper used by macro expansions. */
bool
errstart_cold(int elevel, const char *domain)
{
	return errstart(elevel, domain);
}


/* cluster_tt_slot_shmem_register references this; stub since the test
 * doesn't go through the cluster_shmem registry. */
void
cluster_shmem_register_region(const ClusterShmemRegion *region pg_attribute_unused())
{}

void
errfinish(const char *filename pg_attribute_unused(), int lineno pg_attribute_unused(),
		  const char *funcname pg_attribute_unused())
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	siglongjmp(ereport_recover_jmp, 1);
}

void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	siglongjmp(ereport_recover_jmp, 1);
}

int
errcode(int sqlerrcode)
{
	last_ereport_errcode = sqlerrcode;
	return 0;
}

int
errmsg(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

int
errhint(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}


void
ExceptionalCondition(const char *conditionName pg_attribute_unused(),
					 const char *fileName pg_attribute_unused(),
					 int lineNumber pg_attribute_unused())
{
	abort();
}


/* ============================================================
 *	spec-3.12 D2 retention gate stubs
 *
 *	cluster_tt_slot.o now computes the retention horizon (procarray.c) and
 *	reads the cluster.undo_retention_horizon_enabled GUC; cluster_undo_
 *	retention.o needs scn_time_cmp.  Stub all three so the allocator's gate
 *	runs in this standalone binary with a test-controlled horizon.
 * ============================================================ */

SCN mock_retention_horizon = InvalidScn;
bool cluster_undo_retention_horizon_enabled = true;

/* cluster_mode.h derives peer mode from this topology SSOT. */
static ClusterConf mock_cluster_conf;
ClusterConf *ClusterConfShmem = &mock_cluster_conf;

/* spec-3.15 D6 stub: protected-map spinlock (single-threaded unit). */
int
s_lock(volatile slock_t *lock, const char *file, int line, const char *func)
{
	(void)lock;
	(void)file;
	(void)line;
	(void)func;
	return 0;
}

/* spec-3.12: the shmem size/init now gate on cluster being enabled (so bootstrap
 * skips the ~96 KB region); the standalone test runs as an enabled node. */
bool cluster_enabled = true;
int cluster_node_id = 0;
bool IsUnderPostmaster = false;
BackendType MyBackendType = B_INVALID;

/* No original origin publisher is linked in this allocator-only fixture. */
bool
cluster_ctrc_origin_original_full_xid_shared(const ClusterCtrcTxnKeyV1 *key,
											FullTransactionId *out)
{
	(void)key;
	if (out != NULL)
		*out = InvalidFullTransactionId;
	return false;
}

SCN
cluster_undo_retention_horizon(void)
{
	return mock_retention_horizon;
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


/* ============================================================
 *	Test harness helpers
 * ============================================================ */

static void
reset_allocator(void)
{
	/* Reinitialise the shmem region; this wipes per-node state. */
	if (mock_shmem_buffer != NULL) {
		free(mock_shmem_buffer);
		mock_shmem_buffer = NULL;
	}
	cluster_tt_slot_shmem_init();

	mock_lwlock_acquire_excl_count = 0;
	mock_lwlock_acquire_shared_count = 0;
	mock_lwlock_release_count = 0;
	mock_lwlock_depth = 0;
	mock_ctrc_release_proven = false;
	mock_ctrc_rebind_during_sample = false;
	mock_ctrc_sample_calls = 0;
	mock_ctrc_sample_lock_depth = -1;

	/* Default: unproven retention sample, gate on. */
	mock_retention_horizon = InvalidScn;
	cluster_undo_retention_horizon_enabled = true;
	mock_cluster_conf.node_count = 1;
}


/* node 0's first segment per cluster_undo_active_segment_for_node_or_create. */
#define NODE0_SEG 1
#define NODE1_SEG 257


/* ============================================================
 *	Tests
 * ============================================================ */

UT_TEST(test_t1_invalid_offset_sentinel)
{
	UT_ASSERT_EQ((int)INVALID_TT_SLOT_OFFSET, (int)0xFFFF);
}

UT_TEST(test_t2_slots_per_segment)
{
	UT_ASSERT_EQ((int)TT_SLOTS_PER_SEGMENT, 48);
}

UT_TEST(test_t3_offset_to_id_endpoints)
{
	UT_ASSERT_EQ((int)cluster_tt_slot_offset_to_id(0), 1);
	UT_ASSERT_EQ((int)cluster_tt_slot_offset_to_id(47), 48);
}

UT_TEST(test_t4_id_to_offset_endpoints)
{
	UT_ASSERT_EQ((int)cluster_tt_slot_id_to_offset(1), 0);
	UT_ASSERT_EQ((int)cluster_tt_slot_id_to_offset(48), 47);
}

UT_TEST(test_t5_offset_id_mutual_inverse)
{
	int i;

	for (i = 0; i < 48; i++) {
		uint32 id = cluster_tt_slot_offset_to_id((uint16)i);

		UT_ASSERT_EQ((int)cluster_tt_slot_id_to_offset(id), i);
	}
}

UT_TEST(test_t6_shmem_size_nonzero)
{
	Size sz = cluster_tt_slot_shmem_size();

	UT_ASSERT_NE((int)sz, 0);
	/* MAXALIGN'd: low bits zero (typically aligned to 8). */
	UT_ASSERT_EQ((int)(sz & 0x7), 0);
}

UT_TEST(test_t7_shmem_init_fresh_state)
{
	uint16 off;

	reset_allocator();

	/* Fresh state: first alloc on any segment must succeed and return
	 * offset 0 because all slots are zero-init (CTS_FREE). */
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);

	UT_ASSERT_EQ((int)off, 0);
}

UT_TEST(test_t8_alloc_fresh_returns_offset_0)
{
	uint16 off;

	reset_allocator();
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	UT_ASSERT_EQ((int)off, 0);
}

UT_TEST(test_t9_alloc_same_xid_idempotent)
{
	uint16 off1, off2;

	reset_allocator();
	off1 = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	off2 = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	UT_ASSERT_EQ((int)off1, (int)off2);
}

UT_TEST(test_t10_alloc_distinct_xid_distinct_offset)
{
	uint16 off1, off2;

	reset_allocator();
	off1 = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	off2 = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)200);
	UT_ASSERT_NE((int)off1, (int)off2);
}

UT_TEST(test_t11_alloc_48_distinct_returns_offsets_0_to_47)
{
	int i;
	int seen[48] = { 0 };

	reset_allocator();
	for (i = 0; i < 48; i++) {
		uint16 off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(1000 + i));

		UT_ASSERT_NE((int)off, (int)INVALID_TT_SLOT_OFFSET);
		UT_ASSERT_EQ((int)(off < 48), 1);
		seen[off]++;
	}
	for (i = 0; i < 48; i++)
		UT_ASSERT_EQ(seen[i], 1);
}

UT_TEST(test_t12_alloc_49th_returns_overflow)
{
	int i;
	uint16 off;

	reset_allocator();
	for (i = 0; i < 48; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(1000 + i));

	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)9999);
	UT_ASSERT_EQ((int)off, (int)INVALID_TT_SLOT_OFFSET);
}

UT_TEST(test_t13_free_then_alloc_reuses_offset)
{
	uint16 off1, off2;

	reset_allocator();
	off1 = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_free(NODE0_SEG, off1);
	off2 = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)200);
	UT_ASSERT_EQ((int)off1, (int)off2);
}

UT_TEST(test_t14_free_of_free_slot_is_idempotent)
{
	reset_allocator();
	cluster_tt_slot_free(NODE0_SEG, 5); /* never alloc'd, just free */
	cluster_tt_slot_free(NODE0_SEG, 5); /* free again */
	/* No crash, no ereport. */
	UT_ASSERT_EQ(1, 1);
}

UT_TEST(test_t15_get_wrap_fresh_zero)
{
	reset_allocator();
	(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, 0), 0);
}

UT_TEST(test_t16_wrap_unchanged_first_alloc)
{
	uint16 off;

	reset_allocator();
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, off), 0);
}

UT_TEST(test_t17_wrap_unchanged_free_realloc_cycle_diff_xid)
{
	/* FREE -> ACTIVE (xid A) -> FREE -> ACTIVE (xid B): the slot's
	 * status was FREE at the second alloc time, so wrap stays 0. */
	uint16 off1, off2;

	reset_allocator();
	off1 = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_free(NODE0_SEG, off1);
	off2 = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)200);
	UT_ASSERT_EQ((int)off1, (int)off2);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, off2), 0);
}

UT_TEST(test_t18_wrap_unchanged_same_xid_reuse)
{
	uint16 off;

	reset_allocator();
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, off), 0);
}

UT_TEST(test_t19_recycle_committed_bumps_wrap)
{
	/*
	 * L189 recycle policy: when no FREE slot is available, the allocator
	 * must recycle a COMMITTED slot, bumping its wrap counter on the way.
	 * We publish a finite COMMITTED proof below a valid horizon,
	 * fill the rest of the 48 slots with distinct ACTIVE xids,
	 * then watch a fresh alloc choose the recyclable slot + bump wrap.
	 */
	uint16 first_off;
	uint16 wrap_before;
	int i;
	uint16 recycled_off;
	uint16 wrap_after;

	reset_allocator();
	first_off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	wrap_before = cluster_tt_slot_get_wrap(NODE0_SEG, first_off);

	/* Mark slot 0 as COMMITTED with an actual finite retention proof. */
	cluster_tt_slot_mark_committed(NODE0_SEG, first_off, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, first_off), (SCN)5);
	mock_retention_horizon = (SCN)10;

	/* Fill the remaining 47 slots with distinct ACTIVE xids so no FREE
	 * slot remains; the next alloc must recycle the COMMITTED one. */
	for (i = 1; i < TT_SLOTS_PER_SEGMENT; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(2000 + i));

	/* Fresh xid alloc -- only recyclable slot is slot first_off (COMMITTED). */
	recycled_off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)99999);
	UT_ASSERT_EQ((int)recycled_off, (int)first_off);

	wrap_after = cluster_tt_slot_get_wrap(NODE0_SEG, recycled_off);
	UT_ASSERT_EQ((int)(wrap_after > wrap_before), 1);
}

UT_TEST(test_t20_recycle_aborted_bumps_wrap)
{
	/* L189 recycle: same as T19 but with ABORTED status. */
	uint16 first_off;
	uint16 wrap_before;
	int i;
	uint16 recycled_off;
	uint16 wrap_after;

	reset_allocator();
	first_off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	wrap_before = cluster_tt_slot_get_wrap(NODE0_SEG, first_off);

	cluster_tt_slot_test_force_status(NODE0_SEG, first_off, 3 /* CTS_ABORTED */);

	for (i = 1; i < TT_SLOTS_PER_SEGMENT; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(3000 + i));

	recycled_off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)99998);
	UT_ASSERT_EQ((int)recycled_off, (int)first_off);

	wrap_after = cluster_tt_slot_get_wrap(NODE0_SEG, recycled_off);
	UT_ASSERT_EQ((int)(wrap_after > wrap_before), 1);
}

UT_TEST(test_t21_own_active_reuse_no_wrap_bump)
{
	uint16 off;

	reset_allocator();
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, off), 0);
}

UT_TEST(test_t22_alloc_uses_lw_exclusive)
{
	reset_allocator();
	(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	UT_ASSERT_NE(mock_lwlock_acquire_excl_count, 0);
}

UT_TEST(test_t23_get_wrap_uses_lw_shared)
{
	int before;

	reset_allocator();
	(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	before = mock_lwlock_acquire_shared_count;
	(void)cluster_tt_slot_get_wrap(NODE0_SEG, 0);
	UT_ASSERT_NE(mock_lwlock_acquire_shared_count, before);
}

UT_TEST(test_t24_reset_all_wipes_state)
{
	uint16 off;

	reset_allocator();
	(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_reset_all();

	/* After reset_all, the per-node segment binding is cleared, so an
	 * alloc on the same segment must again succeed with offset 0. */
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)200);
	UT_ASSERT_EQ((int)off, 0);
}

UT_TEST(test_t25_per_node_isolation)
{
	uint16 off0, off1;

	reset_allocator();
	off0 = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);

	/* Different segment for a different node -- must NOT share the
	 * occupied-slot state. */
	off1 = cluster_tt_slot_alloc(NODE1_SEG, (TransactionId)200);

	UT_ASSERT_EQ((int)off0, 0);
	UT_ASSERT_EQ((int)off1, 0);
}

UT_TEST(test_t26_multi_instance_unlock_node0_node1)
{
	/* Both node 0 (seg 1) and node 1 (seg 257) get fresh allocators. */
	reset_allocator();

	(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	(void)cluster_tt_slot_alloc(NODE1_SEG, (TransactionId)200);
	(void)cluster_tt_slot_alloc(NODE1_SEG, (TransactionId)201);

	/* Wraps still 0 -- multi-instance unlocked, no recycle yet. */
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, 0), 0);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE1_SEG, 0), 0);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE1_SEG, 1), 0);
}

UT_TEST(test_t27_segment_zero_raises)
{
	reset_allocator();
	if (sigsetjmp(ereport_recover_jmp, 1) == 0) {
		(void)cluster_tt_slot_alloc(0 /* bootstrap-only segment */, (TransactionId)100);
		/* Should not reach here. */
		UT_ASSERT_EQ(0, 1);
	}
	UT_ASSERT_NE(ereport_raised_count, 0);
}

UT_TEST(test_t28_segment_over_uint16max_raises)
{
	reset_allocator();
	if (sigsetjmp(ereport_recover_jmp, 1) == 0) {
		(void)cluster_tt_slot_alloc(0x10000u /* > UINT16_MAX */, (TransactionId)100);
		UT_ASSERT_EQ(0, 1);
	}
	UT_ASSERT_NE(ereport_raised_count, 0);
}

UT_TEST(test_t29_invalid_xid_raises)
{
	reset_allocator();
	if (sigsetjmp(ereport_recover_jmp, 1) == 0) {
		(void)cluster_tt_slot_alloc(NODE0_SEG, InvalidTransactionId);
		UT_ASSERT_EQ(0, 1);
	}
	UT_ASSERT_NE(ereport_raised_count, 0);
}

UT_TEST(test_t30_free_offset_overflow_raises)
{
	reset_allocator();
	if (sigsetjmp(ereport_recover_jmp, 1) == 0) {
		cluster_tt_slot_free(NODE0_SEG, 48 /* out of [0, 48) */);
		UT_ASSERT_EQ(0, 1);
	}
	UT_ASSERT_NE(ereport_raised_count, 0);
}


/* ============================================================
 *	spec-3.12 D2 — commit-retain + retention gate (U9)
 * ============================================================ */

UT_TEST(test_t31_mark_committed_below_horizon_recycled)
{
	/* commit_scn < horizon -> the COMMITTED slot is retention-eligible and is
	 * recycled (wrap++) once no FREE slot remains. */
	uint16 off, recycled, wrap_before, wrap_after;
	int i;

	reset_allocator();
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	wrap_before = cluster_tt_slot_get_wrap(NODE0_SEG, off);
	cluster_tt_slot_mark_committed(NODE0_SEG, off, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, off), (SCN)5);
	mock_retention_horizon = (SCN)10;

	for (i = 1; i < TT_SLOTS_PER_SEGMENT; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(2000 + i));

	recycled = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)99999);
	UT_ASSERT_EQ((int)recycled, (int)off);
	wrap_after = cluster_tt_slot_get_wrap(NODE0_SEG, recycled);
	UT_ASSERT_EQ((int)(wrap_after > wrap_before), 1);
}

UT_TEST(test_t32_mark_committed_above_horizon_retained)
{
	/* commit_scn >= horizon -> retained; alloc returns OVERFLOW with the
	 * retained-pressure signal set (a reader still needs this slot). */
	uint16 off, result;
	bool retained = false;
	int i;

	reset_allocator();
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_mark_committed(NODE0_SEG, off, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, off), (SCN)15);
	mock_retention_horizon = (SCN)10;

	for (i = 1; i < TT_SLOTS_PER_SEGMENT; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(2000 + i));

	result = cluster_tt_slot_alloc_ext(NODE0_SEG, (TransactionId)99999, &retained);
	UT_ASSERT_EQ((int)result, (int)INVALID_TT_SLOT_OFFSET);
	UT_ASSERT_EQ((int)retained, 1);
}

UT_TEST(test_t33_mark_aborted_recycled_regardless_of_horizon)
{
	/* C7: ABORTED is immediately recyclable; horizon irrelevant. */
	uint16 off, recycled;
	int i;

	reset_allocator();
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_mark_aborted(NODE0_SEG, off, (TransactionId)100,
								 cluster_tt_slot_get_wrap(NODE0_SEG, off));
	mock_retention_horizon = (SCN)10;

	for (i = 1; i < TT_SLOTS_PER_SEGMENT; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(2000 + i));

	recycled = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)99999);
	UT_ASSERT_EQ((int)recycled, (int)off);
}

UT_TEST(test_t34_guc_off_bypasses_retention)
{
	/* C6: GUC off -> immediate recycle (spec-3.11), even commit_scn>=horizon. */
	uint16 off, recycled;
	int i;

	reset_allocator();
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_mark_committed(NODE0_SEG, off, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, off), (SCN)15);
	mock_retention_horizon = (SCN)10;
	cluster_undo_retention_horizon_enabled = false;

	for (i = 1; i < TT_SLOTS_PER_SEGMENT; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(2000 + i));

	recycled = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)99999);
	UT_ASSERT_EQ((int)recycled, (int)off);

	cluster_undo_retention_horizon_enabled = true;
}

UT_TEST(test_t35_all_active_overflow_not_retained_pressure)
{
	/* All 48 ACTIVE -> genuine concurrency limit, NOT retained pressure. */
	uint16 result;
	bool retained = true;
	int i;

	reset_allocator();
	for (i = 0; i < TT_SLOTS_PER_SEGMENT; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(1000 + i));

	result = cluster_tt_slot_alloc_ext(NODE0_SEG, (TransactionId)99999, &retained);
	UT_ASSERT_EQ((int)result, (int)INVALID_TT_SLOT_OFFSET);
	UT_ASSERT_EQ((int)retained, 0);
}


/* ============================================================
 *	spec-3.12 D2b — retention-pressure segment rollover
 * ============================================================ */

UT_TEST(test_t36_current_segment_tracks_binding)
{
	reset_allocator();
	UT_ASSERT_EQ((int)cluster_tt_slot_current_segment(0), 0); /* unbound */
	(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	UT_ASSERT_EQ((int)cluster_tt_slot_current_segment(0), (int)NODE0_SEG);
}

UT_TEST(test_t37_rollover_rebinds_and_resets)
{
	uint16 off;

	reset_allocator();
	(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100); /* bind seg 1, slot 0 ACTIVE */
	UT_ASSERT_EQ((int)cluster_tt_slot_current_segment(0), (int)NODE0_SEG);

	/* segment 2 also derives node 0 ((2-1)/256 == 0).  Old seg held an ACTIVE
	 * slot (xid 100), so old_had_active must be reported true. */
	{
		bool old_had_active = false;

		cluster_tt_slot_rollover(0, 2, &old_had_active);
		UT_ASSERT_EQ((int)old_had_active, 1);
	}
	UT_ASSERT_EQ((int)cluster_tt_slot_current_segment(0), 2);

	/* Fresh segment -> first alloc returns offset 0, wrap 0. */
	off = cluster_tt_slot_alloc(2, (TransactionId)200);
	UT_ASSERT_EQ((int)off, 0);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(2, 0), 0);
}

UT_TEST(test_t38_mark_on_rolled_away_segment_is_noop)
{
	uint16 off;
	uint16 wrap;

	reset_allocator();
	(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100); /* bind seg 1 */
	wrap = cluster_tt_slot_get_wrap(NODE0_SEG, 0);
	cluster_tt_slot_rollover(0, 2, NULL); /* roll node 0 to seg 2 */

	/* A late commit on the OLD (rolled-away) segment must NOT touch the new
	 * binding's slots -- it no-ops (old retention is durable). */
	cluster_tt_slot_mark_committed(NODE0_SEG, 0, (TransactionId)100, wrap, (SCN)5);

	/* seg 2 slot 0 is still FREE: first alloc returns offset 0, wrap unchanged. */
	off = cluster_tt_slot_alloc(2, (TransactionId)200);
	UT_ASSERT_EQ((int)off, 0);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(2, 0), 0);
}


UT_TEST(test_t39_rollover_reports_drained_when_no_active)
{
	/* spec-3.12 D3: a segment whose only slots are retained COMMITTED (no
	 * in-flight ACTIVE) reports old_had_active == false at rollover, so the
	 * caller may transition it to SEGMENT_COMMITTED. */
	bool old_had_active = true;

	reset_allocator();
	(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_mark_committed(NODE0_SEG, 0, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, 0), (SCN)5);

	cluster_tt_slot_rollover(0, 2, &old_had_active);
	UT_ASSERT_EQ((int)old_had_active, 0);
}


/* ============================================================
 *	spec-3.13 D2-A — cleaner GC vs direct Pass-2 recycle equivalence
 * ============================================================ */

UT_TEST(test_t40_gc_then_alloc_equals_direct_recycle)
{
	/* R1 anti-divergence: COMMITTED(k) -> [GC] FREE(k+1) -> ACTIVE(B,k+1)
	 * must end byte-identical to COMMITTED(k) -> [direct Pass-2] ACTIVE(B,k+1).
	 * Two slots in the same segment get the same history; one is recycled
	 * directly, the other via the cleaner pass. */
	ClusterUndoCleanerPassStats stats = { 0 };
	uint16 sa, sb;

	reset_allocator();
	cluster_tt_slot_rollover(0, NODE0_SEG, NULL); /* bind current segment */

	sa = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	sb = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)101);
	cluster_tt_slot_mark_committed(NODE0_SEG, sa, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, sa), (SCN)5);
	cluster_tt_slot_mark_committed(NODE0_SEG, sb, (TransactionId)101,
								   cluster_tt_slot_get_wrap(NODE0_SEG, sb), (SCN)5);

	/* Burn every remaining FREE slot: Pass 2 recycle only triggers when
	 * Pass 1 finds no FREE slot (FREE is always preferred). */
	{
		int i;

		for (i = 0; i < TT_SLOTS_PER_SEGMENT - 2; i++)
			(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(1000 + i));
	}

	/* path 1: direct Pass-2 recycle of sa by new owner 200 (horizon 20 > 5). */
	mock_retention_horizon = (SCN)20;
	{
		uint16 got = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)200);
		UT_ASSERT_EQ((int)got, (int)sa); /* first recyclable slot wins */
	}

	/* path 2: cleaner GC frees sb, then owner 201 allocates it. */
	cluster_tt_slot_gc_current_pass((SCN)20, (uint64)0, &stats);
	UT_ASSERT_EQ((int)stats.shmem_tt_slots_gcd, 1); /* only sb was recyclable */
	{
		uint16 got = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)201);
		UT_ASSERT_EQ((int)got, (int)sb); /* FREE slot found in Pass 1 */
	}

	/* end states byte-equivalent: both ACTIVE with wrap bumped exactly once. */
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, sa), 1);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, sb), 1);
}

UT_TEST(test_t41_gc_respects_horizon_retained_slot_untouched)
{
	/* commit_scn == horizon is retained (strict '<', spec-3.12 U7);
	 * the cleaner must not free it and must not bump wrap. */
	ClusterUndoCleanerPassStats stats = { 0 };
	uint16 sa;

	reset_allocator();
	cluster_tt_slot_rollover(0, NODE0_SEG, NULL);

	sa = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_mark_committed(NODE0_SEG, sa, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, sa), (SCN)20);

	/* alloc_ext below consults the stubbed horizon provider. */
	mock_retention_horizon = (SCN)20;

	cluster_tt_slot_gc_current_pass((SCN)20, (uint64)0, &stats);
	UT_ASSERT_EQ((int)stats.shmem_tt_slots_gcd, 0);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, sa), 0);

	/* still COMMITTED-retained: a later alloc under the same horizon must
	 * report retained pressure rather than recycle it. */
	{
		bool pressure = false;
		uint16 got;

		int i;

		/* burn the remaining FREE slots with in-flight xids */
		for (i = 0; i < TT_SLOTS_PER_SEGMENT - 1; i++)
			(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(1000 + i));
		got = cluster_tt_slot_alloc_ext(NODE0_SEG, (TransactionId)99999, &pressure);
		UT_ASSERT_EQ((int)got, (int)INVALID_TT_SLOT_OFFSET);
		UT_ASSERT_EQ((int)pressure, 1);
	}
}

UT_TEST(test_t42_gc_skips_inflight_active)
{
	/* current-segment ACTIVE entries are live transactions, not crash
	 * residue: the GC pass must leave them alone and must NOT count them
	 * as stale (HC6 stale accounting is durable-side only). */
	ClusterUndoCleanerPassStats stats = { 0 };
	uint16 sa;

	reset_allocator();
	cluster_tt_slot_rollover(0, NODE0_SEG, NULL);

	sa = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);

	cluster_tt_slot_gc_current_pass((SCN)1000, (uint64)0, &stats);
	UT_ASSERT_EQ((int)stats.shmem_tt_slots_gcd, 0);
	UT_ASSERT_EQ((int)stats.stale_active_skipped, 0);

	/* idempotent re-alloc still finds the same ACTIVE slot. */
	UT_ASSERT_EQ((int)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100), (int)sa);
}


/* ============================================================
 *	spec-3.13 D5 — TT_WRAP_MAX retire (ABA fail-fast guard)
 * ============================================================ */

UT_TEST(test_t43_wrap_max_slot_is_retired_from_both_paths)
{
	/* Drive one slot's wrap to TT_WRAP_MAX via gc+alloc cycles, then
	 * verify NEITHER selection point recycles it again: the cleaner GC
	 * skips (slots_wrap_retired++), and alloc_ext reports pressure
	 * instead of reusing it. */
	ClusterUndoCleanerPassStats stats;
	uint16 sa;
	uint32 cycles;
	uint64 retired_before;

	reset_allocator();
	cluster_tt_slot_rollover(0, NODE0_SEG, NULL);
	mock_retention_horizon = (SCN)1000;

	sa = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	UT_ASSERT_EQ((int)sa, 0);
	cluster_tt_slot_mark_committed(NODE0_SEG, sa, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, sa), (SCN)5);

	/* Each gc+alloc pair bumps wrap by exactly 1 (T40 equivalence). */
	for (cycles = 0; cycles < (uint32)TT_WRAP_MAX; cycles++) {
		memset(&stats, 0, sizeof(stats));
		cluster_tt_slot_gc_current_pass((SCN)1000, (uint64)0, &stats);
		if (stats.shmem_tt_slots_gcd != 1)
			break; /* retired: stop driving */
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(200 + cycles));
		cluster_tt_slot_mark_committed(NODE0_SEG, sa, (TransactionId)(200 + cycles),
									   cluster_tt_slot_get_wrap(NODE0_SEG, sa), (SCN)5);
	}
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, sa), (int)TT_WRAP_MAX);

	/* cleaner path refuses + counts. */
	retired_before = cluster_tt_slot_wrap_retired_count();
	memset(&stats, 0, sizeof(stats));
	cluster_tt_slot_gc_current_pass((SCN)1000, (uint64)0, &stats);
	UT_ASSERT_EQ((int)stats.shmem_tt_slots_gcd, 0);
	UT_ASSERT_EQ((int)stats.slots_wrap_retired, 1);
	UT_ASSERT_EQ((int)(cluster_tt_slot_wrap_retired_count() - retired_before), 1);

	/* alloc path refuses: with every other slot burned ACTIVE, the
	 * retired slot must NOT be selected -> INVALID + pressure. */
	{
		bool pressure = false;
		uint16 got;
		int i;

		for (i = 0; i < TT_SLOTS_PER_SEGMENT - 1; i++)
			(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(70000 + i));
		got = cluster_tt_slot_alloc_ext(NODE0_SEG, (TransactionId)99999, &pressure);
		UT_ASSERT_EQ((int)got, (int)INVALID_TT_SLOT_OFFSET);
		UT_ASSERT_EQ((int)pressure, 1);
	}
}

UT_TEST(test_t44_rollover_clears_retire)
{
	/* Retire is generation-local: rollover resets wraps to 0 and the
	 * same slot index becomes allocatable again (v0.2 ④ / §3.4). */
	uint16 sa;

	/* state from t43: slot 0 of NODE0_SEG is at TT_WRAP_MAX. */
	cluster_tt_slot_rollover(0, 2, NULL);		  /* rebind+reset to segment 2 */
	cluster_tt_slot_rollover(0, NODE0_SEG, NULL); /* and back: fresh state */

	sa = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	UT_ASSERT_EQ((int)sa, 0);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, sa), 0);
}


/* ============================================================
 *	spec-3.15 D6 (V-4) — protected-slot map + allocator gate
 * ============================================================ */

UT_TEST(test_t45_protected_map_basics)
{
	reset_allocator();
	UT_ASSERT_EQ((int)cluster_tt_slot_protected_count(), 0);
	UT_ASSERT_EQ((int)cluster_tt_slot_is_protected(NODE0_SEG, 0), 0);

	UT_ASSERT_EQ((int)cluster_tt_slot_protect(NODE0_SEG, 0, 3, (TransactionId)900), 1);
	UT_ASSERT_EQ((int)cluster_tt_slot_protect(NODE0_SEG, 7, 0, (TransactionId)900), 1);
	UT_ASSERT_EQ((int)cluster_tt_slot_protected_count(), 2);
	UT_ASSERT_EQ((int)cluster_tt_slot_is_protected(NODE0_SEG, 0), 1);
	UT_ASSERT_EQ((int)cluster_tt_slot_is_protected(NODE0_SEG, 7), 1);
	UT_ASSERT_EQ((int)cluster_tt_slot_is_protected(NODE0_SEG, 1), 0);

	/* unprotect by xid removes both pins of that prepared xact. */
	UT_ASSERT_EQ((int)cluster_tt_slot_unprotect_xid((TransactionId)900), 2);
	UT_ASSERT_EQ((int)cluster_tt_slot_protected_count(), 0);
	UT_ASSERT_EQ((int)cluster_tt_slot_unprotect_xid((TransactionId)900), 0); /* idempotent */
}

UT_TEST(test_t46_alloc_gate_skips_protected_free_slot)
{
	/* Crash-recover shape: shmem is fresh (slot 0 reads FREE) but the map
	 * pins it for a prepared xact -> the allocator must skip it. */
	uint16 got;

	reset_allocator();
	cluster_tt_slot_rollover(0, NODE0_SEG, NULL);
	UT_ASSERT_EQ((int)cluster_tt_slot_protect(NODE0_SEG, 0, 1, (TransactionId)901), 1);

	got = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	UT_ASSERT_EQ((int)got, 1); /* slot 0 protected -> first grant is slot 1 */

	/* after resolve the pin is gone and slot 0 is grantable again. */
	(void)cluster_tt_slot_unprotect_xid((TransactionId)901);
	got = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)101);
	UT_ASSERT_EQ((int)got, 0);
}

UT_TEST(test_t47_protect_idempotent_and_conflict)
{
	reset_allocator();
	UT_ASSERT_EQ((int)cluster_tt_slot_protect(NODE0_SEG, 5, 2, (TransactionId)902), 1);
	/* identical tuple: idempotent true (C-P2 recover replay). */
	UT_ASSERT_EQ((int)cluster_tt_slot_protect(NODE0_SEG, 5, 2, (TransactionId)902), 1);
	UT_ASSERT_EQ((int)cluster_tt_slot_protected_count(), 1);
	/* conflicting owner on the same (seg,slot): refused. */
	UT_ASSERT_EQ((int)cluster_tt_slot_protect(NODE0_SEG, 5, 2, (TransactionId)903), 0);
	UT_ASSERT_EQ((int)cluster_tt_slot_protect(NODE0_SEG, 5, 9, (TransactionId)902), 0);
	(void)cluster_tt_slot_unprotect_xid((TransactionId)902);
}

UT_TEST(test_t48_peer_mode_committed_recycle_waits_for_cluster_floor_cleaner)
{
	/*
	 * A peer can hold a read_scn below this node's LOCAL ProcArray horizon.
	 * Therefore allocator Pass 2 must not consume a locally-eligible
	 * COMMITTED slot in peer mode.  Only the cleaner, after it receives an
	 * epoch-paired proven CLUSTER floor, may turn that slot into FREE.
	 */
	ClusterUndoCleanerPassStats stats = { 0 };
	uint16 off;
	uint16 result;
	bool retained = false;
	int i;

	reset_allocator();
	mock_cluster_conf.node_count = 2; /* cluster_peer_mode_enabled() */
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_mark_committed(NODE0_SEG, off, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, off), (SCN)10);
	mock_retention_horizon = (SCN)100; /* local-only floor would recycle */

	for (i = 1; i < TT_SLOTS_PER_SEGMENT; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(2000 + i));

	/* No cluster-floor proof has run: retain old xid/wrap and roll over. */
	result = cluster_tt_slot_alloc_ext(NODE0_SEG, (TransactionId)99999, &retained);
	UT_ASSERT_EQ((int)result, (int)INVALID_TT_SLOT_OFFSET);
	UT_ASSERT_EQ((int)retained, 1);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, off), 0);

	/* A remote-reader floor below the commit still retains it. */
	cluster_tt_slot_gc_current_pass((SCN)5, (uint64)7, &stats);
	UT_ASSERT_EQ((int)stats.shmem_tt_slots_gcd, 0);
	retained = false;
	result = cluster_tt_slot_alloc_ext(NODE0_SEG, (TransactionId)99999, &retained);
	UT_ASSERT_EQ((int)result, (int)INVALID_TT_SLOT_OFFSET);
	UT_ASSERT_EQ((int)retained, 1);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, off), 0);

	/* A proven floor alone is insufficient: canonical CTRC release is the
	 * second half of L11. */
	memset(&stats, 0, sizeof(stats));
	cluster_tt_slot_gc_current_pass((SCN)20, (uint64)7, &stats);
	UT_ASSERT_EQ((int)stats.shmem_tt_slots_gcd, 0);
	UT_ASSERT_EQ(mock_ctrc_sample_calls, 1);
	UT_ASSERT_EQ(mock_ctrc_sample_lock_depth, 0);

	/* Once both proofs exist, the cleaner owns the exact recycle. */
	mock_ctrc_release_proven = true;
	cluster_tt_slot_gc_current_pass((SCN)20, (uint64)7, &stats);
	UT_ASSERT_EQ((int)stats.shmem_tt_slots_gcd, 1);
	result = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)99999);
	UT_ASSERT_EQ((int)result, (int)off);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, off), 1);
}

UT_TEST(test_t49_peer_mode_aborted_retains_canonical_slot)
{
	/* Stage 8 current-MX A16/A17 consumes the physical canonical ABORTED
	 * slot.  Without an exact L12 release owner, neither allocation nor the
	 * current-generation cleaner may destroy it in peer mode. */
	uint16 off;
	uint16 result;
	bool retained = false;
	ClusterUndoCleanerPassStats stats = { 0 };
	int i;

	reset_allocator();
	mock_cluster_conf.node_count = 2;
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_mark_aborted(NODE0_SEG, off, (TransactionId)100,
								 cluster_tt_slot_get_wrap(NODE0_SEG, off));

	for (i = 1; i < TT_SLOTS_PER_SEGMENT; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(2000 + i));

	result = cluster_tt_slot_alloc_ext(NODE0_SEG, (TransactionId)99999, &retained);
	UT_ASSERT_EQ((int)result, (int)INVALID_TT_SLOT_OFFSET);
	UT_ASSERT_EQ((int)retained, 1);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, off), 0);

	cluster_tt_slot_gc_current_pass((SCN)1000, (uint64)7, &stats);
	UT_ASSERT_EQ((int)stats.shmem_tt_slots_gcd, 0);
	retained = false;
	result = cluster_tt_slot_alloc_ext(NODE0_SEG, (TransactionId)99999, &retained);
	UT_ASSERT_EQ((int)result, (int)INVALID_TT_SLOT_OFFSET);
	UT_ASSERT_EQ((int)retained, 1);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, off), 0);

	/* L12 has no SCN horizon, but exact durable ABORTED + CTRC release
	 * makes the same slot recyclable. */
	mock_ctrc_release_proven = true;
	cluster_tt_slot_gc_current_pass(InvalidScn, (uint64)7, &stats);
	UT_ASSERT_EQ((int)stats.shmem_tt_slots_gcd, 1);
	result = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)99999);
	UT_ASSERT_EQ((int)result, (int)off);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, off), 1);
}

UT_TEST(test_peer_gc_requires_finite_commit_and_floor)
{
	ClusterUndoCleanerPassStats stats = { 0 };
	uint16 slot;

	reset_allocator();
	mock_cluster_conf.node_count = 2;
	mock_ctrc_release_proven = true;
	slot = cluster_tt_slot_alloc(NODE0_SEG, 100);
	cluster_tt_slot_mark_committed(NODE0_SEG, slot, 100, cluster_tt_slot_get_wrap(NODE0_SEG, slot),
								   (SCN)10);
	cluster_tt_slot_gc_current_pass(UINT64_MAX, 7, &stats);
	UT_ASSERT_EQ(stats.shmem_tt_slots_gcd, 0);
	UT_ASSERT_EQ(mock_ctrc_sample_calls, 0);
	UT_ASSERT_EQ(cluster_tt_slot_get_wrap(NODE0_SEG, slot), 0);
	UT_ASSERT_EQ(cluster_tt_slot_max_recycle_horizon(), InvalidScn);

	cluster_tt_slot_gc_current_pass((SCN)10, 7, &stats);
	UT_ASSERT_EQ(stats.shmem_tt_slots_gcd, 1);
	UT_ASSERT_EQ(mock_ctrc_sample_calls, 1);
	UT_ASSERT_EQ(cluster_tt_slot_max_recycle_horizon(), (SCN)10);

	slot = cluster_tt_slot_alloc(NODE0_SEG, 101);
	cluster_tt_slot_mark_committed(NODE0_SEG, slot, 101, cluster_tt_slot_get_wrap(NODE0_SEG, slot),
								   UINT64_MAX);
	cluster_tt_slot_gc_current_pass(SCN_MAX_LOCAL, 7, &stats);
	UT_ASSERT_EQ(stats.shmem_tt_slots_gcd, 1);
	UT_ASSERT_EQ(mock_ctrc_sample_calls, 1);
	UT_ASSERT_EQ(cluster_tt_slot_max_recycle_horizon(), (SCN)10);
}

UT_TEST(test_t54_peer_gc_rejects_exact_candidate_aba_after_release_sample)
{
	ClusterUndoCleanerPassStats stats = { 0 };
	ClusterTTSlotCurrentOwner owner;
	uint16 off;

	reset_allocator();
	mock_cluster_conf.node_count = 2;
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	UT_ASSERT_EQ(off, 0);
	cluster_tt_slot_mark_committed(NODE0_SEG, off, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, off), (SCN)10);
	mock_ctrc_release_proven = true;
	mock_ctrc_rebind_during_sample = true;

	cluster_tt_slot_gc_current_pass((SCN)20, (uint64)7, &stats);
	UT_ASSERT_EQ(mock_ctrc_sample_calls, 1);
	UT_ASSERT_EQ(mock_ctrc_sample_lock_depth, 0);
	UT_ASSERT_EQ((int)stats.shmem_tt_slots_gcd, 0);
	UT_ASSERT(cluster_tt_slot_current_owner_by_xid(0, (TransactionId)100, &owner));
	UT_ASSERT_EQ(owner.status, CTS_COMMITTED);
	UT_ASSERT_EQ(owner.commit_scn, (SCN)10);
}

UT_TEST(test_t50_peer_mode_guc_off_cannot_bypass_cluster_floor)
{
	/* The diagnostic local-retention bypass is not a proof about peer
	 * snapshots.  In peer mode its safe result is rollover/fail-closed. */
	uint16 off;
	uint16 result;
	bool retained = false;
	int i;

	reset_allocator();
	mock_cluster_conf.node_count = 2;
	cluster_undo_retention_horizon_enabled = false;
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_mark_committed(NODE0_SEG, off, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, off), (SCN)10);

	for (i = 1; i < TT_SLOTS_PER_SEGMENT; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(2000 + i));

	result = cluster_tt_slot_alloc_ext(NODE0_SEG, (TransactionId)99999, &retained);
	UT_ASSERT_EQ((int)result, (int)INVALID_TT_SLOT_OFFSET);
	UT_ASSERT_EQ((int)retained, 1);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, off), 0);
}

UT_TEST(test_t51_current_owner_snapshot_is_exact_and_rollover_bounded)
{
	ClusterTTSlotCurrentOwner owner;
	uint16 off;

	reset_allocator();
	cluster_tt_slot_rollover(0, NODE0_SEG, NULL);
	off = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	memset(&owner, 0xA5, sizeof(owner));
	UT_ASSERT(cluster_tt_slot_current_owner_by_xid(0, (TransactionId)100, &owner));
	UT_ASSERT_EQ((int)owner.segment_id, (int)NODE0_SEG);
	UT_ASSERT_EQ((int)owner.xid, 100);
	UT_ASSERT_EQ((int)owner.slot_offset, (int)off);
	UT_ASSERT_EQ((int)owner.wrap, 0);
	UT_ASSERT_EQ((int)owner.status, (int)CTS_ACTIVE);
	UT_ASSERT_EQ((int)owner.commit_scn, (int)InvalidScn);
	UT_ASSERT_EQ((int)owner.reserved8[0], 0);
	UT_ASSERT_EQ((int)owner.reserved8[1], 0);
	UT_ASSERT_EQ((int)owner.reserved8[2], 0);

	cluster_tt_slot_mark_committed(NODE0_SEG, off, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, off), (SCN)77);
	UT_ASSERT(cluster_tt_slot_current_owner_by_xid(0, (TransactionId)100, &owner));
	UT_ASSERT_EQ((int)owner.status, (int)CTS_COMMITTED);
	UT_ASSERT_EQ((int)owner.commit_scn, 77);

	cluster_tt_slot_rollover(0, 2, NULL);
	memset(&owner, 0xA5, sizeof(owner));
	UT_ASSERT(!cluster_tt_slot_current_owner_by_xid(0, (TransactionId)100, &owner));
	UT_ASSERT_EQ(memcmp(&owner, &(ClusterTTSlotCurrentOwner){ 0 }, sizeof(owner)), 0);
}

UT_TEST(test_t52_current_exact_alloc_reports_rollover_drift_without_mutation)
{
	bool retained = true;
	bool current_drift = false;
	uint16 wrap = TT_WRAP_INVALID;
	uint16 result;

	reset_allocator();
	cluster_tt_slot_rollover(0, NODE0_SEG, NULL);
	cluster_tt_slot_rollover(0, 2, NULL);

	result = cluster_tt_slot_alloc_current_exact(0, NODE0_SEG, (TransactionId)100, &retained,
												 &current_drift, &wrap);
	UT_ASSERT_EQ((int)result, (int)INVALID_TT_SLOT_OFFSET);
	UT_ASSERT_EQ((int)retained, 0);
	UT_ASSERT_EQ((int)current_drift, 1);
	UT_ASSERT_EQ((int)wrap, (int)TT_WRAP_INVALID);
	UT_ASSERT_EQ((int)cluster_tt_slot_current_segment(0), 2);

	result = cluster_tt_slot_alloc_current_exact(0, 2, (TransactionId)100, &retained,
												 &current_drift, &wrap);
	UT_ASSERT_EQ((int)result, 0);
	UT_ASSERT_EQ((int)retained, 0);
	UT_ASSERT_EQ((int)current_drift, 0);
	UT_ASSERT_EQ((int)wrap, 0);
}

UT_TEST(test_unbound_current_exact_cannot_invent_free_slots)
{
	bool retained = true;
	bool drift = false;
	uint16 wrap = 0;

	reset_allocator();
	UT_ASSERT_EQ(cluster_tt_slot_alloc_current_exact(0, NODE0_SEG, 100, &retained, &drift, &wrap),
				 INVALID_TT_SLOT_OFFSET);
	UT_ASSERT(drift);
	UT_ASSERT(!retained);
	UT_ASSERT_EQ(wrap, TT_WRAP_INVALID);
	UT_ASSERT_EQ(cluster_tt_slot_current_segment(0), 0);
}

UT_TEST(test_t53_current_exact_alloc_captures_recycle_wrap_atomically)
{
	bool retained = false;
	bool current_drift = false;
	uint16 wrap = TT_WRAP_INVALID;
	uint16 recycled;
	uint16 first;
	int i;

	reset_allocator();
	first = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_mark_aborted(NODE0_SEG, first, (TransactionId)100,
								 cluster_tt_slot_get_wrap(NODE0_SEG, first));
	for (i = 1; i < TT_SLOTS_PER_SEGMENT; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(1000 + i));

	recycled = cluster_tt_slot_alloc_current_exact(0, NODE0_SEG, (TransactionId)99999, &retained,
												   &current_drift, &wrap);
	UT_ASSERT_EQ((int)recycled, (int)first);
	UT_ASSERT_EQ((int)retained, 0);
	UT_ASSERT_EQ((int)current_drift, 0);
	UT_ASSERT_EQ((int)wrap, 1);

	/* A later rollover cannot invalidate the wrap returned by the same
	 * allocator critical section that assigned the slot. */
	cluster_tt_slot_rollover(0, 2, NULL);
	UT_ASSERT_EQ((int)wrap, 1);
}


UT_TEST(test_t55_unproven_horizon_retains_until_finite_sample)
{
	uint16 first;
	uint16 result;
	bool retained = false;
	ClusterUndoCleanerPassStats stats = { 0 };
	int i;

	reset_allocator();
	first = cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)100);
	cluster_tt_slot_mark_committed(NODE0_SEG, first, (TransactionId)100,
								   cluster_tt_slot_get_wrap(NODE0_SEG, first), (SCN)5);
	for (i = 1; i < TT_SLOTS_PER_SEGMENT; i++)
		(void)cluster_tt_slot_alloc(NODE0_SEG, (TransactionId)(1000 + i));

	result = cluster_tt_slot_alloc_ext(NODE0_SEG, (TransactionId)99999, &retained);
	UT_ASSERT_EQ((int)result, (int)INVALID_TT_SLOT_OFFSET);
	UT_ASSERT_EQ((int)retained, 1);
	cluster_tt_slot_gc_current_pass(InvalidScn, (uint64)0, &stats);
	UT_ASSERT_EQ((int)stats.shmem_tt_slots_gcd, 0);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, first), 0);

	mock_retention_horizon = (SCN)10;
	result = cluster_tt_slot_alloc_ext(NODE0_SEG, (TransactionId)99999, &retained);
	UT_ASSERT_EQ((int)result, (int)first);
	UT_ASSERT_EQ((int)retained, 0);
	UT_ASSERT_EQ((int)cluster_tt_slot_get_wrap(NODE0_SEG, first), 1);
}

/* Startup publishes the recovery-end cutoff, including on crash start. */
static FullTransactionId cycle_test_next_xid;
FullTransactionId
ReadNextFullTransactionId(void)
{
	return cycle_test_next_xid;
}

TimestampTz PgStartTime = 100;

static ClusterUndoBlock0ResolvedRoot
inventory_file_root(uint64 incarnation, uint8 owner, uint32 segment)
{
	ClusterUndoRootDescriptorV1 descriptor = { .descriptor_incarnation = incarnation,
											   .root_kind = CLUSTER_UNDO_ROOT_KIND_SHARED,
											   .owner_node = -1,
											   .root_uuid = { 1 },
											   .system_identifier = 1234 };
	ClusterUndoBlock0ResolvedRoot root = { 0 };

	UT_ASSERT(cluster_undo_root_namespace_id(incarnation, 0, &descriptor.namespace_id));
	UT_ASSERT(cluster_undo_root_descriptor_resolve(&descriptor, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
												   owner, segment, &root));
	return root;
}

static ClusterTTInventoryImageKey
inventory_key(uint32 segment, uint32 generation)
{
	ClusterTTInventoryImageKey key = {
		.scope = { .startup_time = PgStartTime, .cycle = 500, .owner_instance = 1 },
		.segment_id = segment,
		.generation = { true, generation },
		.file
		= { .device = 3, .inode = 99 + segment, .size = UNDO_SEGMENT_SIZE_BYTES, .exists = true }
	};

	key.scope.root = inventory_file_root(82, 1, segment);
	return key;
}

static void
inventory_start(void)
{
	reset_allocator();
	cycle_test_next_xid = FullTransactionIdFromU64(500);
	cluster_tt_slot_confirm_clean_start(false, 0);
}

static void
inventory_page(PGAlignedBlock *page, const ClusterTTInventoryImageKey *key, TransactionId first)
{
	UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)page->data;

	cluster_undo_segment_make_header_bytes(key->segment_id, key->scope.owner_instance, page->data);
	header->wrap_count = key->generation.value;
	for (int i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		TTSlot *slot = &header->tt_slots[i];

		slot->status = i % (TT_SLOT_RECYCLABLE + 1);
		slot->xid = first + i;
		slot->wrap = i + 1;
		if (slot->status == TT_SLOT_ACTIVE)
			slot->first_undo_block.raw[1] = 700 + i;
		if (slot->status == TT_SLOT_COMMITTED)
			slot->commit_scn = 600 + i;
	}
	UT_ASSERT(cluster_undo_segment_header_seal(page->data));
}

UT_TEST(test_inventory_original_recycle_horizon)
{
	ClusterTTInventoryImageKey key = inventory_key(1, 0);
	ClusterTTInventoryImageKey other;
	ClusterTTInventoryWrite write = { 0 };
	PGAlignedBlock image;

	inventory_start();
	cluster_undo_segment_make_header_bytes(1, 1, image.data);
	((UndoSegmentHeaderData *)image.data)->segment_state = SEGMENT_RECYCLABLE;
	UT_ASSERT(cluster_undo_segment_header_seal(image.data));
	cluster_tt_slot_note_gated_recycle_horizon(400);
	UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &key, &image));
	UT_ASSERT_EQ(cluster_tt_inventory_recycle_horizon(&key, 8, image.data), InvalidScn);

	UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
	write.recycle_horizon = 100;
	write.recycle_epoch = 8;
	UT_ASSERT(cluster_tt_inventory_finish(&write, &key, &image));
	UT_ASSERT_EQ(cluster_tt_inventory_recycle_horizon(&key, 8, image.data), 100);
	UT_ASSERT_EQ(cluster_tt_inventory_recycle_horizon(&key, 9, image.data), InvalidScn);
	for (int mismatch = 0; mismatch < 6; mismatch++) {
		other = key;
		switch (mismatch) {
		case 0:
			other.generation.value++;
			break;
		case 1:
			other.file.inode++;
			break;
		case 2:
			other.scope.startup_time++;
			break;
		case 3:
			other.scope.cycle++;
			break;
		case 4:
			other.scope.root = inventory_file_root(83, 1, 1);
			break;
		case 5:
			other = inventory_key(2, 0);
			break;
		}
		UT_ASSERT_EQ(cluster_tt_inventory_recycle_horizon(&other, 8, image.data), InvalidScn);
	}
	image.data[BLCKSZ - 1] ^= 1;
	UT_ASSERT_EQ(cluster_tt_inventory_recycle_horizon(&key, 8, image.data), InvalidScn);
	image.data[BLCKSZ - 1] ^= 1;
	UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
	UT_ASSERT_EQ(cluster_tt_inventory_recycle_horizon(&key, 8, image.data), InvalidScn);
	UT_ASSERT(!cluster_tt_inventory_finish(&write, NULL, NULL));
	UT_ASSERT_EQ(cluster_tt_inventory_recycle_horizon(&key, 8, image.data), InvalidScn);
	UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &key, &image));
	UT_ASSERT_EQ(cluster_tt_inventory_recycle_horizon(&key, 8, image.data), InvalidScn);

	/* Reattach the very same file in fresh shared memory. A later cycle
	 * bound and an ordinary restaging cannot recreate the original note. */
	UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
	write.recycle_horizon = 100;
	write.recycle_epoch = 8;
	UT_ASSERT(cluster_tt_inventory_finish(&write, &key, &image));
	UT_ASSERT_EQ(cluster_tt_inventory_recycle_horizon(&key, 8, image.data), 100);
	inventory_start();
	cluster_tt_slot_note_gated_recycle_horizon(600);
	UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &key, &image));
	UT_ASSERT_EQ(cluster_tt_inventory_recycle_horizon(&key, 8, image.data), InvalidScn);
}

UT_TEST(test_inventory_old_image_survives_allocator_rollover)
{
	ClusterTTInventoryImageKey old = inventory_key(1, 0);
	ClusterTTInventoryImageKey next = inventory_key(2, 4);
	ClusterTTInventoryWrite write = { 0 };
	PGAlignedBlock image;
	PGAlignedBlock other;
	TTSlot observed;
	uint64 q;

	inventory_start();
	UT_ASSERT_EQ(cluster_tt_slot_alloc(1, 501), 0);
	inventory_page(&image, &old, 501);
	inventory_page(&other, &next, 701);
	UT_ASSERT(cluster_tt_inventory_begin(&old, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &old, &image));
	cluster_tt_slot_rollover(0, 2, NULL);
	UT_ASSERT_EQ(cluster_tt_slot_current_segment(0), 2);
	UT_ASSERT(cluster_tt_inventory_begin(&next, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &next, &other));
	for (int i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		const TTSlot *original = &((UndoSegmentHeaderData *)image.data)->tt_slots[i];

		UT_ASSERT(cluster_tt_inventory_candidate(&old, i, original->xid, &observed, &q));
		UT_ASSERT_NE(q, 0);
		UT_ASSERT_EQ(memcmp(original, &observed, sizeof(observed)), 0);
		UT_ASSERT(cluster_tt_inventory_candidate(&next, i, 701 + i, &observed, &q));
	}
	UT_ASSERT(!cluster_tt_inventory_candidate(&old, 48, 501, &observed, &q));
	UT_ASSERT(!cluster_tt_inventory_candidate(&old, 0, 701, &observed, &q));
}

UT_TEST(test_inventory_rebirth_replaces_only_a_qualified_image)
{
	ClusterTTInventoryImageKey old = inventory_key(1, 0);
	ClusterTTInventoryImageKey reborn = inventory_key(1, 1);
	ClusterTTInventoryWrite write = { 0 };
	PGAlignedBlock image;
	TTSlot observed;
	uint64 q;

	inventory_start();
	inventory_page(&image, &old, 501);
	UT_ASSERT(cluster_tt_inventory_begin(&old, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &old, &image));
	UT_ASSERT(cluster_tt_inventory_begin(&reborn, &write));
	UT_ASSERT(!cluster_tt_inventory_candidate(&old, 0, 501, &observed, &q));
	/* Valid seal, wrong physical generation. */
	UT_ASSERT(!cluster_tt_inventory_finish(&write, &reborn, &image));
	UT_ASSERT(!cluster_tt_inventory_candidate(&old, 0, 501, &observed, &q));
	inventory_page(&image, &reborn, 901);
	UT_ASSERT(cluster_tt_inventory_begin(&reborn, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &reborn, &image));
	UT_ASSERT(!cluster_tt_inventory_candidate(&old, 0, 501, &observed, &q));
	UT_ASSERT(cluster_tt_inventory_candidate(&reborn, 0, 901, &observed, &q));
	reborn.file.inode++;
	UT_ASSERT(!cluster_tt_inventory_candidate(&reborn, 0, 901, &observed, &q));
	reborn.file.inode--;
	reborn.scope.root.root_generation++;
	UT_ASSERT(!cluster_tt_inventory_candidate(&reborn, 0, 901, &observed, &q));
}

UT_TEST(test_inventory_overlap_error_and_unverified_bytes_stay_unknown)
{
	ClusterTTInventoryImageKey key = inventory_key(1, 0);
	ClusterTTInventoryWrite a = { 0 }, b = { 0 };
	PGAlignedBlock image;
	TTSlot observed;
	uint64 q;

	inventory_start();
	inventory_page(&image, &key, 501);
	for (int order = 0; order < 2; order++) {
		UT_ASSERT(cluster_tt_inventory_begin(&key, &a));
		UT_ASSERT(cluster_tt_inventory_begin(&key, &b));
		UT_ASSERT(!cluster_tt_inventory_finish(order ? &b : &a, &key, &image));
		UT_ASSERT(!cluster_tt_inventory_candidate(&key, 0, 501, &observed, &q));
		UT_ASSERT(!cluster_tt_inventory_finish(order ? &a : &b, &key, &image));
		UT_ASSERT(!cluster_tt_inventory_candidate(&key, 0, 501, &observed, &q));
	}
	UT_ASSERT(cluster_tt_inventory_begin(&key, &a));
	UT_ASSERT(!cluster_tt_inventory_finish(&a, NULL, NULL));
	UT_ASSERT(cluster_tt_inventory_begin(&key, &a));
	((PageHeader)image.data)->pd_checksum = 0;
	UT_ASSERT(!cluster_tt_inventory_finish(&a, &key, &image));
	UT_ASSERT(cluster_undo_segment_header_seal(image.data));
	image.data[BLCKSZ - 1] ^= 1;
	UT_ASSERT(cluster_tt_inventory_begin(&key, &a));
	UT_ASSERT(!cluster_tt_inventory_finish(&a, &key, &image));
	UT_ASSERT(!cluster_tt_inventory_candidate(&key, 0, 501, &observed, &q));
	key.segment_id = 257;
	UT_ASSERT(!cluster_tt_inventory_begin(&key, &a));
}

UT_TEST(test_inventory_xid_duplicates_survive_rollover_until_qualified_replacement)
{
	ClusterTTInventoryImageKey first = inventory_key(1, 0);
	ClusterTTInventoryImageKey second = inventory_key(2, 0);
	ClusterTTInventoryWrite write = { 0 };
	PGAlignedBlock image;
	UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)image.data;
	uint16 count = 0;
	uint64 q = 0;

	inventory_start();
	inventory_page(&image, &first, 600);
	header->tt_slots[47].xid = 600;
	UT_ASSERT(cluster_undo_segment_header_seal(image.data));
	UT_ASSERT(cluster_tt_inventory_begin(&first, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &first, &image));
	UT_ASSERT(cluster_tt_inventory_count_staged(&first.scope, 600, &count, &q));
	UT_ASSERT_EQ(count, 2);
	cluster_tt_slot_rollover(0, 2, NULL);
	inventory_page(&image, &second, 600);
	UT_ASSERT(cluster_tt_inventory_begin(&second, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &second, &image));
	UT_ASSERT(cluster_tt_inventory_count_staged(&second.scope, 600, &count, &q));
	UT_ASSERT_EQ(count, 3);
	/* Dirty bytes still occupy the index. They cannot supply a count. */
	UT_ASSERT(cluster_tt_inventory_begin(&first, &write));
	UT_ASSERT(!cluster_tt_inventory_count_staged(&second.scope, 600, &count, &q));
	UT_ASSERT(!cluster_tt_inventory_finish(&write, NULL, NULL));
	UT_ASSERT(!cluster_tt_inventory_count_staged(&second.scope, 600, &count, &q));
	first.generation.value++;
	inventory_page(&image, &first, 800);
	UT_ASSERT(cluster_tt_inventory_begin(&first, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &first, &image));
	UT_ASSERT(cluster_tt_inventory_count_staged(&second.scope, 600, &count, &q));
	UT_ASSERT_EQ(count, 1);
	first.scope.root = inventory_file_root(83, 1, first.segment_id);
	UT_ASSERT(!cluster_tt_inventory_count_staged(&first.scope, 600, &count, &q));
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT_EQ(q, 0);
}

static void
inventory_v2_page(PGAlignedBlock *page, const ClusterTTInventoryImageKey *key, TransactionId xid)
{
	UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)page->data;
	TTSlotV2 *last = &header->tt_slots[TT_SLOTS_PER_SEGMENT - 1];

	UT_ASSERT(cluster_undo_segment_make_header_v2_bytes(key->segment_id, key->scope.owner_instance,
														page->data));
	header->wrap_count = key->generation.value;
	header->segment_state = SEGMENT_ACTIVE;
	header->tt_active_count = 1;
	header->tt_slots[0]
		= (TTSlotV2){ .xid = xid, .status = TT_SLOT_ACTIVE, .wrap = 1, .original_full_xid = xid };
	*last = (TTSlotV2){ .xid = xid,
						.status = TT_SLOT_COMMITTED,
						.wrap = 2,
						.commit_scn = 701,
						.original_full_xid = (UINT64CONST(1) << 32) | xid };
	UT_ASSERT(cluster_undo_segment_header_seal(page->data));
}

UT_TEST(test_inventory_indexes_and_replaces_each_slot_layout)
{
	ClusterTTInventoryImageKey first = inventory_key(1, 5);
	ClusterTTInventoryImageKey other = inventory_key(2, 0);
	ClusterTTInventoryWrite write = { 0 };
	PGAlignedBlock image;
	TTSlot slot;
	uint16 count;
	uint64 q;
	uint64 original = UINT64_MAX;

	inventory_start();
	inventory_page(&image, &first, 901);
	UT_ASSERT(cluster_tt_inventory_begin(&first, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &first, &image));
	UT_ASSERT(cluster_tt_inventory_read_candidate(&first, 0, 901, &slot, &original, &q));
	UT_ASSERT_EQ(original, 0);
	inventory_v2_page(&image, &other, 901);
	UT_ASSERT(cluster_tt_inventory_begin(&other, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &other, &image));
	UT_ASSERT(cluster_tt_inventory_read_candidate(&other, 0, 901, &slot, &original, &q));
	UT_ASSERT_EQ(slot.status, TT_SLOT_ACTIVE);
	UT_ASSERT_EQ(original, 901);
	/* Slot zero's FullXid occupies the legacy slot-one offset. */
	UT_ASSERT(!cluster_tt_inventory_read_candidate(&other, 1, 901, &slot, &original, &q));
	UT_ASSERT_EQ(original, 0);
	UT_ASSERT_EQ(q, 0);
	UT_ASSERT(cluster_tt_inventory_read_candidate(&other, 47, 901, &slot, &original, &q));
	UT_ASSERT_EQ(original, (UINT64CONST(1) << 32) | 901);
	UT_ASSERT_EQ(slot.commit_scn, 701);
	UT_ASSERT(cluster_tt_inventory_count_staged(&first.scope, 901, &count, &q));
	UT_ASSERT_EQ(count, 3);

	/* Each replacement removes entries with the previous image's stride. */
	first.generation.value++;
	inventory_v2_page(&image, &first, 902);
	UT_ASSERT(cluster_tt_inventory_begin(&first, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &first, &image));
	UT_ASSERT(cluster_tt_inventory_count_staged(&first.scope, 901, &count, &q));
	UT_ASSERT_EQ(count, 2);
	UT_ASSERT(cluster_tt_inventory_count_staged(&first.scope, 902, &count, &q));
	UT_ASSERT_EQ(count, 2);
	UT_ASSERT(!cluster_tt_inventory_count_staged(&first.scope, 948, &count, &q));

	other.generation.value++;
	inventory_page(&image, &other, 902);
	UT_ASSERT(cluster_tt_inventory_begin(&other, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &other, &image));
	UT_ASSERT(!cluster_tt_inventory_count_staged(&other.scope, 901, &count, &q));
	UT_ASSERT(cluster_tt_inventory_count_staged(&other.scope, 902, &count, &q));
	UT_ASSERT_EQ(count, 3);
}

UT_TEST(test_inventory_rejects_unqualified_slot_layouts)
{
	ClusterTTInventoryImageKey key = inventory_key(1, 0);
	ClusterTTInventoryWrite write = { 0 };
	PGAlignedBlock image;
	UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)image.data;
	TTSlot slot;
	uint16 count;
	uint64 q;

	inventory_start();
	for (int variant = 0; variant < 11; variant++) {
		inventory_page(&image, &key, 501);
		UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
		UT_ASSERT(cluster_tt_inventory_finish(&write, &key, &image));

		inventory_v2_page(&image, &key, 901);
		switch (variant) {
		case 0:
			header->tt_layout_version++;
			break;
		case 1:
			header->tt_slot_bytes = sizeof(TTSlot);
			break;
		case 2:
			header->tt_layout_reserved = 1;
			break;
		case 3:
			header->wrap_count++;
			break;
		case 4:
			header->tt_slots[47].original_full_xid++;
			break;
		case 5:
			header->tt_slots[46].wrap = 1; /* residual UNUSED */
			break;
		case 6:
			header->tt_slots[47].flags = 0xff;
			break;
		case 7:
			header->tt_slots[47].status = TT_SLOT_ABORTED; /* still has SCN */
			break;
		case 8:
			cluster_undo_segment_make_header_bytes(1, 1, image.data);
			image.data[63] = 1; /* unknown tag on an otherwise legacy page */
			break;
		case 9:
			header->tt_next_free_slot = TT_SLOTS_PER_SEGMENT + 1;
			break;
		case 10:
			header->pd_checksum = 0;
			break;
		}
		if (variant != 10) {
			UT_ASSERT(cluster_undo_segment_header_seal(image.data));
			UT_ASSERT_EQ(cluster_undo_segment_header_integrity(image.data),
						 CLUSTER_UNDO_HEADER_VALID);
		}
		UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
		UT_ASSERT(!cluster_tt_inventory_finish(&write, &key, &image));
		UT_ASSERT(!cluster_tt_inventory_candidate(&key, 0, 901, &slot, &q));
		UT_ASSERT(!cluster_tt_inventory_count_staged(&key.scope, 901, &count, &q));
		UT_ASSERT(!cluster_tt_inventory_count_staged(&key.scope, 501, &count, &q));
		UT_ASSERT_EQ(count, 0);
		UT_ASSERT_EQ(q, 0);
	}
}

UT_TEST(test_inventory_counts_within_descriptor_and_verifies_exact_file_slot)
{
	ClusterTTInventoryImageKey first = inventory_key(1, 0);
	ClusterTTInventoryImageKey last = inventory_key(256, 0);
	ClusterTTInventoryImageKey replaced = first;
	ClusterTTInventoryImageKey misbound = first;
	ClusterTTInventoryWrite write = { 0 };
	PGAlignedBlock image;
	TTSlot observed;
	uint16 count;
	uint64 q;

	inventory_start();
	UT_ASSERT_NE(first.scope.root.root_id, last.scope.root.root_id);
	UT_ASSERT_EQ(first.scope.root.root_generation, last.scope.root.root_generation);
	inventory_page(&image, &first, 901);
	UT_ASSERT(cluster_tt_inventory_begin(&first, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &first, &image));
	inventory_page(&image, &last, 901);
	UT_ASSERT(cluster_tt_inventory_begin(&last, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &last, &image));
	UT_ASSERT(cluster_tt_inventory_count_staged(&first.scope, 901, &count, &q));
	UT_ASSERT_EQ(count, 2);
	UT_ASSERT(cluster_tt_inventory_count_staged(&last.scope, 901, &count, &q));
	UT_ASSERT_EQ(count, 2);

	/* Replacing a file in a new namespace must leave the other file in
	 * the predecessor's namespace, even when all 48 xids are unchanged. */
	replaced.scope.root = inventory_file_root(83, 1, 1);
	inventory_page(&image, &replaced, 901);
	UT_ASSERT(cluster_tt_inventory_begin(&replaced, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &replaced, &image));
	UT_ASSERT(cluster_tt_inventory_count_staged(&first.scope, 901, &count, &q));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT(cluster_tt_inventory_count_staged(&replaced.scope, 901, &count, &q));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT(!cluster_tt_inventory_candidate(&first, 0, 901, &observed, &q));
	UT_ASSERT(cluster_tt_inventory_candidate(&replaced, 0, 901, &observed, &q));

	/* Both observations agree, but the resolved file belongs to slot 255
	 * rather than slot zero. A sealed segment-one header cannot fix that. */
	misbound.scope.root = last.scope.root;
	UT_ASSERT(cluster_tt_inventory_begin(&misbound, &write));
	UT_ASSERT(!cluster_tt_inventory_finish(&write, &misbound, &image));
	UT_ASSERT(!cluster_tt_inventory_candidate(&misbound, 0, 901, &observed, &q));
}

UT_TEST(test_inventory_rejects_foreign_or_inconsistent_resolved_scope)
{
	ClusterUndoBlock0ResolvedRoot root = inventory_file_root(82, 2, 257);
	ClusterTTInventoryScope scope;
	ClusterTTInventoryImageKey key = inventory_key(1, 0);
	ClusterTTInventoryWrite write = { 0 };
	PGAlignedBlock image;
	uint16 count;
	uint64 q;

	inventory_start();
	UT_ASSERT(!cluster_tt_inventory_local_scope(&root, &scope));
	root = inventory_file_root(82, 1, 1);
	root.root_generation++;
	UT_ASSERT(!cluster_tt_inventory_local_scope(&root, &scope));
	UT_ASSERT_EQ(scope.cycle, 0);

	/* Exercise both ends of the last owner's range, including the highest
	 * descriptor incarnation for which the shared namespace is encodable. */
	cluster_node_id = CLUSTER_MAX_NODES - 1;
	inventory_start();
	for (int i = 0; i < 2; i++) {
		uint32 segment = cluster_node_id * CLUSTER_UNDO_SEGS_PER_INSTANCE
						 + (i == 0 ? 1 : CLUSTER_UNDO_SEGS_PER_INSTANCE);
		uint64 incarnation = (CLUSTER_UNDO_ROOT_MAX_NAMESPACE - 1) / CLUSTER_UNDO_ROOT_COUNT + 1;

		root = inventory_file_root(incarnation, cluster_node_id + 1, segment);
		UT_ASSERT(cluster_tt_inventory_local_scope(&root, &key.scope));
		key.segment_id = segment;
		key.file.inode = segment;
		inventory_page(&image, &key, 600);
		UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
		UT_ASSERT(cluster_tt_inventory_finish(&write, &key, &image));
	}
	UT_ASSERT(cluster_tt_inventory_count_staged(&key.scope, 600, &count, &q));
	UT_ASSERT_EQ(count, 2);
	cluster_node_id = 0;
}

UT_TEST(test_inventory_does_not_relabel_bytes_across_file_or_namespace_change)
{
	ClusterTTInventoryImageKey original = inventory_key(1, 0);
	ClusterTTInventoryWrite write = { 0 };
	PGAlignedBlock image;
	uint16 count;
	uint64 q;

	inventory_start();
	inventory_page(&image, &original, 600);
	for (int drift = 0; drift < 4; drift++) {
		ClusterTTInventoryImageKey observed = original;

		UT_ASSERT(cluster_tt_inventory_begin(&original, &write));
		switch (drift) {
		case 0:
			observed.file.device++;
			break;
		case 1:
			observed.file.inode++;
			break;
		case 2:
			observed.scope.root.root_id++;
			break;
		case 3:
			observed.scope.root.root_generation++;
			break;
		}
		UT_ASSERT(!cluster_tt_inventory_finish(&write, &observed, &image));
		UT_ASSERT(!cluster_tt_inventory_count_staged(&observed.scope, 600, &count, &q));
	}
}

UT_TEST(test_inventory_replaces_at_full_origin_occupancy_and_forgets_on_restart)
{
	ClusterTTInventoryImageKey key;
	ClusterTTInventoryWrite write = { 0 };
	PGAlignedBlock image;
	uint16 count;
	uint64 q;
	uint64 prior_q;

	inventory_start();
	for (uint32 segment = 1; segment <= CLUSTER_UNDO_SEGS_PER_INSTANCE; segment++) {
		key = inventory_key(segment, 0);
		inventory_page(&image, &key, 1000 + (segment - 1) * TT_SLOTS_PER_SEGMENT);
		UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
		UT_ASSERT(cluster_tt_inventory_finish(&write, &key, &image));
	}
	for (uint32 xid = 1000; xid < 1000 + CLUSTER_UNDO_SEGS_PER_INSTANCE * TT_SLOTS_PER_SEGMENT;
		 xid++) {
		UT_ASSERT(cluster_tt_inventory_count_staged(&key.scope, xid, &count, &q));
		UT_ASSERT_EQ(count, 1);
	}
	prior_q = q;
	key.generation.value++;
	inventory_page(&image, &key, 20000);
	UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &key, &image));
	for (int i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		UT_ASSERT(!cluster_tt_inventory_count_staged(
			&key.scope, 1000 + (key.segment_id - 1) * TT_SLOTS_PER_SEGMENT + i, &count, &q));
		UT_ASSERT(cluster_tt_inventory_count_staged(&key.scope, 20000 + i, &count, &q));
		UT_ASSERT_EQ(count, 1);
		UT_ASSERT(q > prior_q);
	}
	inventory_start();
	UT_ASSERT(!cluster_tt_inventory_count_staged(&key.scope, 20000, &count, &q));
}

UT_TEST(test_inventory_address_sequence_tracks_writers_and_bank_startup)
{
	ClusterTTInventoryImageKey key = inventory_key(1, 0);
	ClusterTTInventoryWrite write = { 0 };
	PGAlignedBlock image;
	uint64 before, after;

	inventory_start();
	inventory_page(&image, &key, 501);
	UT_ASSERT_EQ(cluster_tt_inventory_address_sequence(&key.scope, 1), 0);
	UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &key, &image));
	before = cluster_tt_inventory_address_sequence(&key.scope, 1);
	UT_ASSERT_NE(before, UINT64_MAX);
	UT_ASSERT(cluster_tt_inventory_begin(&key, &write));
	UT_ASSERT_EQ(cluster_tt_inventory_address_sequence(&key.scope, 1), UINT64_MAX);
	UT_ASSERT(cluster_tt_inventory_finish(&write, &key, &image));
	after = cluster_tt_inventory_address_sequence(&key.scope, 1);
	UT_ASSERT(after > before && after != UINT64_MAX);

	/* Even a freshly resolved scope with the old numeric cutoff cannot
	 * use a sequence left by a different postmaster. */
	PgStartTime++;
	UT_ASSERT_EQ(cluster_tt_inventory_address_sequence(&key.scope, 1), UINT64_MAX);
	key.scope.startup_time = PgStartTime;
	UT_ASSERT_EQ(cluster_tt_inventory_address_sequence(&key.scope, 1), UINT64_MAX);
	PgStartTime--;
	key.scope.startup_time = PgStartTime;
	UT_ASSERT_EQ(cluster_tt_inventory_address_sequence(&key.scope, 1), after);
}

UT_TEST(test_inventory_open_writer_and_old_cycle_cannot_supply_a_cut)
{
	ClusterTTInventoryImageKey first = inventory_key(1, 0);
	ClusterTTInventoryImageKey second = inventory_key(2, 0);
	ClusterTTInventoryWrite write = { 0 };
	PGAlignedBlock image;
	TTSlot observed;
	uint16 count;
	uint64 q;

	inventory_start();
	inventory_page(&image, &first, 501);
	UT_ASSERT(cluster_tt_inventory_begin(&first, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &first, &image));
	UT_ASSERT(cluster_tt_inventory_begin(&second, &write));
	UT_ASSERT(!cluster_tt_inventory_candidate(&first, 0, 501, &observed, &q));
	UT_ASSERT(!cluster_tt_inventory_count_staged(&first.scope, 501, &count, &q));
	UT_ASSERT(!cluster_tt_inventory_finish(&write, NULL, NULL));
	UT_ASSERT(cluster_tt_inventory_count_staged(&first.scope, 501, &count, &q));
	/* A relabelled origin cannot consume an old bank, even in the same root. */
	cluster_node_id = 1;
	first.scope.owner_instance = 2;
	UT_ASSERT(!cluster_tt_inventory_count_staged(&first.scope, 501, &count, &q));
	cluster_node_id = 0;
	first.scope.owner_instance = 1;
	/* The cutoff alone need not differ between two startups. */
	UT_ASSERT(cluster_tt_inventory_begin(&second, &write));
	PgStartTime++;
	first.scope.startup_time = PgStartTime;
	UT_ASSERT(!cluster_tt_inventory_count_staged(&first.scope, 501, &count, &q));
	UT_ASSERT(!cluster_tt_inventory_finish(&write, NULL, NULL));
	PgStartTime--;
	UT_ASSERT(cluster_tt_inventory_count_staged(&second.scope, 501, &count, &q));
}

UT_TEST(test_inventory_scope_comes_from_recovery_end)
{
	ClusterUndoBlock0ResolvedRoot root = inventory_file_root(82, 1, 1);
	ClusterTTInventoryScope scope;

	reset_allocator();
	UT_ASSERT(!cluster_tt_inventory_local_scope(&root, &scope));
	cycle_test_next_xid = FullTransactionIdFromU64(985);
	cluster_tt_slot_confirm_clean_start(false, 0);
	UT_ASSERT(cluster_tt_inventory_local_scope(&root, &scope));
	UT_ASSERT_EQ(scope.startup_time, PgStartTime);
	UT_ASSERT_EQ(scope.cycle, 985);
	UT_ASSERT_EQ(scope.owner_instance, 1);
	UT_ASSERT_EQ(scope.root.root_generation, 82);
	root.intent = CLUSTER_UNDO_PATH_MATERIALIZED_LOCAL;
	UT_ASSERT(!cluster_tt_inventory_local_scope(&root, &scope));
	UT_ASSERT_EQ(scope.cycle, 0);
}

UT_TEST(test_recycle_horizon_is_scoped_to_recovery_end_cycle)
{
	for (int mode = 0; mode < 3; mode++) {
		reset_allocator();
		cycle_test_next_xid = FullTransactionIdFromU64(1200);
		/* Crash starts have no captured shutdown checkpoint. */
		if (mode != 0)
			cluster_tt_slot_capture_startup_checkpoint((SCN)100, FullTransactionIdFromU64(1000));
		cluster_tt_slot_confirm_clean_start(mode != 0, mode == 1 ? 1 : 0);
		cluster_tt_slot_note_gated_recycle_horizon((SCN)120);
		UT_ASSERT_EQ(cluster_tt_slot_recycle_bound_for_xid(500), InvalidScn);
		UT_ASSERT_EQ(cluster_tt_slot_recycle_bound_for_xid(1100), InvalidScn);
		UT_ASSERT_EQ(cluster_tt_slot_recycle_bound_for_xid(1200), (SCN)120);
		cycle_test_next_xid = FullTransactionIdFromU64(1300);
		cluster_tt_slot_confirm_clean_start(true, 0);
		UT_ASSERT_EQ(cluster_tt_slot_recycle_bound_for_xid(1200), (SCN)120);
	}
	for (int fault = 0; fault < 3; fault++) {
		reset_allocator();
		cycle_test_next_xid = FullTransactionIdFromU64(
			fault == 0 ? 0 : fault == 1 ? FrozenTransactionId : UINT64_C(0x1000004b0));
		cluster_tt_slot_confirm_clean_start(false, 0);
		cluster_tt_slot_note_gated_recycle_horizon((SCN)120);
		UT_ASSERT_EQ(cluster_tt_slot_recycle_bound_for_xid(1500), InvalidScn);
	}
	reset_allocator();
	cluster_tt_slot_note_gated_recycle_horizon((SCN)120);
	UT_ASSERT_EQ(cluster_tt_slot_recycle_bound_for_xid(1500), InvalidScn);
	UT_ASSERT_EQ(cluster_tt_slot_recycle_bound_for_xid(FrozenTransactionId), InvalidScn);
}

UT_TEST(test_idle_report_cannot_raise_recycle_bound)
{
	inventory_start();
	cluster_tt_slot_note_gated_recycle_horizon(UINT64_MAX);
	UT_ASSERT_EQ(cluster_tt_slot_max_recycle_horizon(), InvalidScn);
	cluster_tt_slot_note_gated_recycle_horizon((SCN)20);
	cluster_tt_slot_note_gated_recycle_horizon(UINT64_MAX);
	UT_ASSERT_EQ(cluster_tt_slot_recycle_bound_for_xid(600), (SCN)20);
	cluster_tt_slot_note_gated_recycle_horizon(SCN_MAX_LOCAL);
	UT_ASSERT_EQ(cluster_tt_slot_recycle_bound_for_xid(600), SCN_MAX_LOCAL);
}

UT_TEST(test_clean_checkpoint_bound_is_separate_immutable_and_pre_start_only)
{
	int fault;
	reset_allocator();
	cluster_tt_slot_capture_startup_checkpoint((SCN)100, FullTransactionIdFromU64(1000));
	UT_ASSERT_EQ(cluster_tt_slot_startup_committed_bound(500), InvalidScn);
	cluster_tt_slot_confirm_clean_start(true, 0);
	UT_ASSERT_EQ(cluster_tt_slot_startup_committed_bound(500), (SCN)100);
	UT_ASSERT_EQ(cluster_tt_slot_startup_committed_bound(1000), InvalidScn);
	UT_ASSERT_EQ(cluster_tt_slot_startup_committed_bound(1001), InvalidScn);
	UT_ASSERT_EQ(cluster_tt_slot_startup_committed_bound(FrozenTransactionId), InvalidScn);
	UT_ASSERT_EQ(cluster_tt_slot_max_recycle_horizon(), InvalidScn);
	cluster_tt_slot_note_gated_recycle_horizon((SCN)120);
	UT_ASSERT_EQ(cluster_tt_slot_startup_committed_bound(500), (SCN)100);
	cluster_tt_slot_confirm_clean_start(false, 0);
	cluster_tt_slot_confirm_clean_start(true, 0);
	UT_ASSERT_EQ(cluster_tt_slot_startup_committed_bound(500), InvalidScn);
	for (fault = 0; fault < 5; fault++) {
		reset_allocator();
		if (fault == 0)
			cluster_tt_slot_confirm_clean_start(true, 0); /* missing capture cannot rearm */
		cluster_tt_slot_capture_startup_checkpoint(
			fault == 1	 ? scn_encode(1, 100)
			: fault == 2 ? InvalidScn
						 : (SCN)100,
			FullTransactionIdFromU64(fault == 3 ? UINT64_C(0x1000003e8) : 1000));
		if (fault == 4)
			cluster_tt_slot_capture_startup_checkpoint((SCN)101, FullTransactionIdFromU64(1000));
		cluster_tt_slot_confirm_clean_start(true, 0);
		UT_ASSERT_EQ(cluster_tt_slot_startup_committed_bound(500), InvalidScn);
	}
	reset_allocator();
}

UT_TEST(test_startup_prepared_disables_bound_even_after_later_finish)
{
	reset_allocator();
	cluster_tt_slot_capture_startup_checkpoint((SCN)100, FullTransactionIdFromU64(1000));
	cluster_tt_slot_confirm_clean_start(true, 1);
	/* The xid may become CLOG COMMITTED only after checkpoint SCN 100. */
	UT_ASSERT_EQ(cluster_tt_slot_startup_committed_bound(500), InvalidScn);
	/* Finishing it and observing an empty runtime list cannot rearm proof. */
	cluster_tt_slot_confirm_clean_start(true, 0);
	UT_ASSERT_EQ(cluster_tt_slot_startup_committed_bound(500), InvalidScn);
	reset_allocator();
	cluster_tt_slot_capture_startup_checkpoint((SCN)100, FullTransactionIdFromU64(1000));
	cluster_tt_slot_confirm_clean_start(true, -1);
	UT_ASSERT_EQ(cluster_tt_slot_startup_committed_bound(500), InvalidScn);
	reset_allocator();
}

static uint32 stop_segment;
static int stop_slot;
static const char *stop_reason;

static ClusterNormalStopPollResult
stop_tt_poll(void)
{
	int samples = mock_ctrc_sample_calls;
	int exclusive = mock_lwlock_acquire_excl_count;
	ClusterNormalStopPollResult result
		= cluster_tt_slot_normal_stop_poll(&stop_segment, &stop_slot, &stop_reason);

	UT_ASSERT_EQ(mock_lwlock_depth, 0);
	UT_ASSERT_EQ(mock_lwlock_acquire_excl_count, exclusive);
	UT_ASSERT_EQ(mock_ctrc_sample_calls, samples);
	return result;
}

UT_TEST(test_stop_tt_requires_original_owner_without_initializing_bindings)
{
	reset_allocator();
	IsUnderPostmaster = true;
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_STR_EQ(stop_reason, "NONE");
	UT_ASSERT_EQ(cluster_tt_slot_current_segment(0), 0);
	UT_ASSERT_EQ(cluster_tt_slot_current_segment(127), 0);
	IsUnderPostmaster = false;
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_INVALID);
	IsUnderPostmaster = true;
	MyBackendType = B_LMON;
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(cluster_tt_slot_alloc(1, 991), 0);
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_PENDING);
	cluster_tt_slot_mark_aborted(1, 0, 991, cluster_tt_slot_get_wrap(1, 0));
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_READY);
	MyBackendType = B_BACKEND;
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_INVALID);
	MyBackendType = B_CHECKPOINTER;
}

UT_TEST(test_stop_tt_all_current_slots_need_original_terminal_owner)
{
	int node;
	int i;

	reset_allocator();
	IsUnderPostmaster = true;
	MyBackendType = B_CHECKPOINTER;
	/* Every node and every offset, not a gauge or the first current segment. */
	for (node = 0; node < 128; node++) {
		uint32 segment = (uint32)node * 256 + 1;
		for (i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
			TransactionId xid = (TransactionId)(1000 + node * 48 + i);
			uint16 slot = cluster_tt_slot_alloc(segment, xid);

			UT_ASSERT_EQ(slot, i);
			UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_PENDING);
			UT_ASSERT_EQ(stop_segment, segment);
			UT_ASSERT_EQ(stop_slot, i);
			UT_ASSERT_STR_EQ(stop_reason, "TT_ALLOCATOR_ACTIVE");
			if ((i & 1) == 0)
				cluster_tt_slot_mark_committed(segment, slot, xid,
											   cluster_tt_slot_get_wrap(segment, slot),
											   scn_encode(node, 20000 + i));
			else
				cluster_tt_slot_mark_aborted(segment, slot, xid,
											 cluster_tt_slot_get_wrap(segment, slot));
			UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_READY);
			if (ut_current_failed)
				return;
		}
	}
	/* This is explicitly only the allocator: rollover forgets its old ACTIVE
	 * entries.  The independent resident TT check must still reject those. */
	cluster_tt_slot_rollover(0, 2, NULL);
	UT_ASSERT_EQ(cluster_tt_slot_alloc(2, 90000), 0);
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_PENDING);
	cluster_tt_slot_rollover(0, 3, NULL);
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_READY);
}

UT_TEST(test_stop_tt_prepared_map_retains_original_unprotect_semantics)
{
	reset_allocator();
	IsUnderPostmaster = true;
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT(cluster_tt_slot_protect(32768, 47, 0, 9001));
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT_EQ(stop_segment, 32768);
	UT_ASSERT_EQ(stop_slot, 47);
	UT_ASSERT_STR_EQ(stop_reason, "TT_PROTECTED_OWNER_PENDING");
	UT_ASSERT_EQ(cluster_tt_slot_protected_count(), 1);
	UT_ASSERT_EQ(cluster_tt_slot_unprotect_xid(9001), 1);
	/* Unprotect swaps/decrements but need not erase the now-dead tail. */
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT(cluster_tt_slot_protect(0, 0, 0, 9002)); /* malformed boundary input */
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT_STR_EQ(stop_reason, "TT_PROTECTED_IDENTITY_INVALID");
	UT_ASSERT_EQ(cluster_tt_slot_unprotect_xid(9002), 1);
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_READY);
}

UT_TEST(test_stop_tt_last_invalid_is_not_hidden_by_first_active)
{
	uint16 slot;

	reset_allocator();
	IsUnderPostmaster = true;
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT_EQ(cluster_tt_slot_alloc(1, 700), 0);
	slot = cluster_tt_slot_alloc(32768, 9000);
	/* Existing test-only injector, not a production terminal owner. */
	cluster_tt_slot_test_force_status(32768, slot, CTS_COMMITTED);
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT_EQ(stop_segment, 32768);
	UT_ASSERT_EQ(stop_slot, slot);
	UT_ASSERT_STR_EQ(stop_reason, "TT_ALLOCATOR_SLOT_INVALID");
	cluster_tt_slot_test_force_status(32768, slot, CTS_ABORTED);
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_PENDING);
	cluster_tt_slot_mark_aborted(1, 0, 700, cluster_tt_slot_get_wrap(1, 0));
	UT_ASSERT_EQ(stop_tt_poll(), CLUSTER_NORMAL_STOP_READY);
}

static ClusterUndoCapacityChangeFence capacity_test_fence;

UT_TEST(test_capacity_real_tt_producers_and_noop)
{
	uint64 before, after;
	uint16 slot, wrap;
	reset_allocator();
	cluster_undo_capacity_fence_init(&capacity_test_fence);
	cluster_undo_capacity_fence_attach(&capacity_test_fence);
	UT_ASSERT(cluster_undo_capacity_change_sample(&before));
	slot = cluster_tt_slot_alloc(1, 9001);
	wrap = cluster_tt_slot_get_wrap(1, slot);
	UT_ASSERT(!cluster_undo_capacity_change_current(before));
	UT_ASSERT(cluster_undo_capacity_change_sample(&after));
	UT_ASSERT_EQ(cluster_tt_slot_alloc(1, 9001), slot);
	UT_ASSERT(cluster_undo_capacity_change_current(after));
	cluster_tt_slot_mark_committed(1, slot, 9002, wrap, (SCN)42);
	UT_ASSERT(cluster_undo_capacity_change_current(after));
	cluster_tt_slot_mark_committed(1, slot, 9001, wrap, (SCN)42);
	UT_ASSERT(!cluster_undo_capacity_change_current(after));
	UT_ASSERT(cluster_undo_capacity_change_sample(&before));
	UT_ASSERT(cluster_tt_slot_protect(1, slot, wrap, 9001));
	UT_ASSERT(!cluster_undo_capacity_change_current(before));
	UT_ASSERT(cluster_undo_capacity_change_sample(&before));
	UT_ASSERT(cluster_tt_slot_protect(1, slot, wrap, 9001));
	UT_ASSERT(cluster_undo_capacity_change_current(before));
	UT_ASSERT_EQ(cluster_tt_slot_unprotect_xid(9001), 1);
	UT_ASSERT(!cluster_undo_capacity_change_current(before));
	UT_ASSERT(cluster_undo_capacity_change_sample(&before));
	cluster_tt_slot_free(1, slot);
	UT_ASSERT(!cluster_undo_capacity_change_current(before));
	UT_ASSERT(cluster_undo_capacity_change_sample(&before));
	cluster_tt_slot_rollover(0, 2, NULL);
	UT_ASSERT(!cluster_undo_capacity_change_current(before));
	UT_ASSERT(cluster_undo_capacity_change_sample(&after));
	cluster_undo_capacity_fence_attach(NULL);
}

int
main(void)
{
	UT_PLAN(80);
	UT_RUN(test_inventory_indexes_and_replaces_each_slot_layout);
	UT_RUN(test_inventory_rejects_unqualified_slot_layouts);
	UT_RUN(test_inventory_counts_within_descriptor_and_verifies_exact_file_slot);
	UT_RUN(test_inventory_rejects_foreign_or_inconsistent_resolved_scope);
	UT_RUN(test_inventory_does_not_relabel_bytes_across_file_or_namespace_change);
	UT_RUN(test_inventory_replaces_at_full_origin_occupancy_and_forgets_on_restart);
	UT_RUN(test_inventory_xid_duplicates_survive_rollover_until_qualified_replacement);
	UT_RUN(test_inventory_scope_comes_from_recovery_end);
	UT_RUN(test_inventory_address_sequence_tracks_writers_and_bank_startup);
	UT_RUN(test_inventory_open_writer_and_old_cycle_cannot_supply_a_cut);
	UT_RUN(test_inventory_original_recycle_horizon);
	UT_RUN(test_inventory_old_image_survives_allocator_rollover);
	UT_RUN(test_inventory_rebirth_replaces_only_a_qualified_image);
	UT_RUN(test_inventory_overlap_error_and_unverified_bytes_stay_unknown);
	UT_RUN(test_recycle_horizon_is_scoped_to_recovery_end_cycle);
	UT_RUN(test_capacity_real_tt_producers_and_noop);
	cluster_tt_slot_shmem_init(); /* one-time init for tests that
										   don't call reset_allocator */

	UT_RUN(test_t1_invalid_offset_sentinel);
	UT_RUN(test_t2_slots_per_segment);
	UT_RUN(test_t3_offset_to_id_endpoints);
	UT_RUN(test_t4_id_to_offset_endpoints);
	UT_RUN(test_t5_offset_id_mutual_inverse);
	UT_RUN(test_t6_shmem_size_nonzero);
	UT_RUN(test_t7_shmem_init_fresh_state);
	UT_RUN(test_t8_alloc_fresh_returns_offset_0);
	UT_RUN(test_t9_alloc_same_xid_idempotent);
	UT_RUN(test_t10_alloc_distinct_xid_distinct_offset);
	UT_RUN(test_t11_alloc_48_distinct_returns_offsets_0_to_47);
	UT_RUN(test_t12_alloc_49th_returns_overflow);
	UT_RUN(test_t13_free_then_alloc_reuses_offset);
	UT_RUN(test_t14_free_of_free_slot_is_idempotent);
	UT_RUN(test_t15_get_wrap_fresh_zero);
	UT_RUN(test_t16_wrap_unchanged_first_alloc);
	UT_RUN(test_t17_wrap_unchanged_free_realloc_cycle_diff_xid);
	UT_RUN(test_t18_wrap_unchanged_same_xid_reuse);
	UT_RUN(test_t19_recycle_committed_bumps_wrap);
	UT_RUN(test_t20_recycle_aborted_bumps_wrap);
	UT_RUN(test_t21_own_active_reuse_no_wrap_bump);
	UT_RUN(test_t22_alloc_uses_lw_exclusive);
	UT_RUN(test_t23_get_wrap_uses_lw_shared);
	UT_RUN(test_t24_reset_all_wipes_state);
	UT_RUN(test_t25_per_node_isolation);
	UT_RUN(test_t26_multi_instance_unlock_node0_node1);
	UT_RUN(test_t27_segment_zero_raises);
	UT_RUN(test_t28_segment_over_uint16max_raises);
	UT_RUN(test_t29_invalid_xid_raises);
	UT_RUN(test_t30_free_offset_overflow_raises);
	UT_RUN(test_t31_mark_committed_below_horizon_recycled);
	UT_RUN(test_t32_mark_committed_above_horizon_retained);
	UT_RUN(test_t33_mark_aborted_recycled_regardless_of_horizon);
	UT_RUN(test_t34_guc_off_bypasses_retention);
	UT_RUN(test_t35_all_active_overflow_not_retained_pressure);
	UT_RUN(test_t36_current_segment_tracks_binding);
	UT_RUN(test_t37_rollover_rebinds_and_resets);
	UT_RUN(test_t38_mark_on_rolled_away_segment_is_noop);
	UT_RUN(test_t39_rollover_reports_drained_when_no_active);

	UT_RUN(test_t40_gc_then_alloc_equals_direct_recycle);
	UT_RUN(test_t41_gc_respects_horizon_retained_slot_untouched);
	UT_RUN(test_t42_gc_skips_inflight_active);
	UT_RUN(test_t43_wrap_max_slot_is_retired_from_both_paths);
	UT_RUN(test_t44_rollover_clears_retire);
	UT_RUN(test_t45_protected_map_basics);
	UT_RUN(test_t46_alloc_gate_skips_protected_free_slot);
	UT_RUN(test_t47_protect_idempotent_and_conflict);
	UT_RUN(test_t48_peer_mode_committed_recycle_waits_for_cluster_floor_cleaner);
	UT_RUN(test_t49_peer_mode_aborted_retains_canonical_slot);
	UT_RUN(test_t50_peer_mode_guc_off_cannot_bypass_cluster_floor);
	UT_RUN(test_t51_current_owner_snapshot_is_exact_and_rollover_bounded);
	UT_RUN(test_t52_current_exact_alloc_reports_rollover_drift_without_mutation);
	UT_RUN(test_unbound_current_exact_cannot_invent_free_slots);
	UT_RUN(test_t53_current_exact_alloc_captures_recycle_wrap_atomically);
	UT_RUN(test_peer_gc_requires_finite_commit_and_floor);
	UT_RUN(test_idle_report_cannot_raise_recycle_bound);
	UT_RUN(test_t54_peer_gc_rejects_exact_candidate_aba_after_release_sample);
	UT_RUN(test_t55_unproven_horizon_retains_until_finite_sample);
	UT_RUN(test_clean_checkpoint_bound_is_separate_immutable_and_pre_start_only);
	UT_RUN(test_startup_prepared_disables_bound_even_after_later_finish);
	UT_RUN(test_stop_tt_requires_original_owner_without_initializing_bindings);
	UT_RUN(test_stop_tt_all_current_slots_need_original_terminal_owner);
	UT_RUN(test_stop_tt_prepared_map_retains_original_unprotect_semantics);
	UT_RUN(test_stop_tt_last_invalid_is_not_hidden_by_first_active);

	return ut_failed_count == 0 ? 0 : 1;
}

/*-------------------------------------------------------------------------
 *
 * test_cluster_scn.c
 *	  Compile-time + link-time invariants for the SCN typedef + encoding
 *	  layer.
 *
 *	  Stage 1.4 stub (5 tests, preserved): typedef size 8B + InvalidScn = 0
 *	  + SCN_VALID rejects 0 / accepts non-zero + SCN_FORMAT non-empty.
 *
 *	  Spec-1.15 encoding layer (12 tests, new): bit layout (8 + 56) +
 *	  scn_encode roundtrip + scn_local / scn_node_id extraction +
 *	  SCN_NODE_ID_VALID three-segment classification + wraparound
 *	  thresholds + total_cmp / time_cmp tie-break semantics + recovery_cmp
 *	  three-level tie-break.
 *
 *	  The page and recovery cases run the production allocator and observer
 *	  against process-local shared-memory banks. The tested Startup finish
 *	  calls a publication fixture that samples the clock at entry.
 *
 *	  Spec: spec-1.15-scn-encoding-layer.md §4 cluster_unit list (12 UT)
 *	  Design: docs/scn-protocol-design.md v1.1 §3.1 + §3.2.1
 *	  AD-008 (SCN protocol; Lamport-style distributed counters).
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_scn.c
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Each test_*.c is a standalone executable; see unit_test.h.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <setjmp.h>
#include <signal.h>
#include <string.h>

#include "access/xact.h"				 /* PGRAC: spec-1.18 xl_xact_scn struct */
#include "cluster/cluster_conf.h"		 /* CLUSTER_MAX_NODES */
#include "cluster/cluster_ic_envelope.h" /* spec-2.9 D4:  ClusterICEnvelope + PGRAC_IC_MSG_BOC_BROADCAST */
#include "cluster/cluster_ic_router.h" /* spec-2.9 D4: ClusterICFanoutResult */
#include "access/xloginsert.h"
#include "access/xlogrecovery.h"
#include "cluster/cluster_recovery_merge.h"
#include "cluster/cluster_write_fence.h"
#include "storage/condition_variable.h"
#include "storage/spin.h"
#include "cluster/cluster_cold_recovery.h"
#include "cluster/cluster_page_producer.h"
#include "cluster/cluster_scn.h"
#include "cluster/cluster_wal_thread.h"
#include "utils/memutils.h"
#include "cluster/cluster_xnode_profile.h" /* spec-5.59 D2 stub — profiling gate */
#include "port/atomics.h"
#include "storage/lwlock.h"

/* Drop PG's port.h printf -> pg_printf override; unit_test.h uses
 * stdlib printf and we don't link libpgport in this test binary. */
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


/* Backend services for the in-process clock. */
bool IsUnderPostmaster = false;
MemoryContext TopMemoryContext;
/* No original initdb creator in this runtime fixture. */
const struct PgracInitdbWalContext *
cluster_wal_thread_initdb_context(void)
{
	return NULL;
}
void *
MemoryContextAllocZero(MemoryContext context, Size size)
{
	abort();
}


/* spec-5.59 D2 stubs: cluster_scn.o now carries GUC-gated profiling probes
 * (cluster_xnode_profile.h); the unit harness links neither cluster_guc.o
 * nor cluster_xnode_profile.o, so define the two gate symbols inertly
 * (probes early-return on enabled=false / Ctl=NULL). */
bool cluster_xnode_profile_enabled = false;
ClusterXnodeProfileShared *ClusterXnodeProfileCtl = NULL;

void
ExceptionalCondition(const char *conditionName pg_attribute_unused(),
					 const char *fileName pg_attribute_unused(),
					 int lineNumber pg_attribute_unused())
{
	abort();
}

static bool testing_finish;
static jmp_buf finish_failure;
static int finish_level;

bool
errstart(int e, const char *d pg_attribute_unused())
{
	if (testing_finish && e >= ERROR) {
		finish_level = e;
		longjmp(finish_failure, 1);
	}
	return false;
}
bool
errstart_cold(int e, const char *d)
{
	return errstart(e, d);
}
void
errfinish(const char *f pg_attribute_unused(), int l pg_attribute_unused(),
		  const char *fn pg_attribute_unused())
{}
int
errcode(int s pg_attribute_unused())
{
	return 0;
}
int
errmsg(const char *f pg_attribute_unused(), ...)
{
	return 0;
}
int
errmsg_internal(const char *f pg_attribute_unused(), ...)
{
	return 0;
}
int
errdetail(const char *f pg_attribute_unused(), ...)
{
	return 0;
}
int
errhint(const char *f pg_attribute_unused(), ...)
{
	return 0;
}
void
elog_start(const char *f pg_attribute_unused(), int l pg_attribute_unused(),
		   const char *fn pg_attribute_unused())
{}
void
elog_finish(int e pg_attribute_unused(), const char *f pg_attribute_unused(), ...)
{}

/* shmem / lwlock / fmgr / pg_atomic stubs.
 *
 *	spec-2.11 P1.2 修订:  原 stub 返回 NULL + *foundPtr=true → 任何对
 *	cluster_scn_state 字段的 atomic 读写都会 SEGV(NULL pointer deref).
 *	T-scn-15c 真行为测试需要 atomic fetch_add 真生效,所以扩展 stub:
 *
 *	  (i) 维护一个 per-name static buffer cache(指针稳定),首次访问
 *	      *foundPtr=false 触发 caller init path(zero-fill atomic
 *	      fields);后续访问 *foundPtr=true 保持复用
 *	  (ii) buffer 用 BSS static(zero-init by C runtime) + uint64 union
 *	      member 强制至少 8-byte alignment — 满足 LWLock /
 *	      pg_atomic_uint64 alignment 和 init 前置条件
 *	  (iii) 仅 "pgrac cluster scn" 名走真 buffer 路径;其他 region 名
 *	      retain 旧 NULL 行为(避免影响其他 spec stub 假设)
 *
 *	T-scn-15c 用法:测试体前置调 cluster_scn_shmem_init() → 触发
 *	ShmemInitStruct("pgrac cluster scn", ...) → 首次 *foundPtr=false
 *	→ cluster_scn_shmem_init body 执行 atomic init zero loop →
 *	cluster_scn_state 真指向 valid buffer → atomic ops 真生效.
 */
static bool use_page_clocks;

void *
ShmemInitStruct(const char *name, Size size, bool *foundPtr)
{
	/* spec-2.11 P1.2:  per-name persistent buffer cache for cluster_scn.
	 * Use a union instead of plain char[] so pg_atomic_uint64 and LWLock
	 * inside ClusterScnSharedState are not placed on a 1-byte-aligned
	 * address in standalone unit tests. */
	static union {
		uint64 force_align;
		char data[16384]; /* generous;  spec-7.4 D1 grew the state past 8KB
		                   * (durable frontier registry + remote cache) */
	} scn_buf[4];
	static bool scn_initialized[4];

	if (name != NULL && strcmp(name, "pgrac cluster scn") == 0) {
		unsigned bank = cluster_node_id < 0 ? 3 : (use_page_clocks ? 1 + cluster_node_id : 0);

		if (size > sizeof(scn_buf[bank].data))
			abort();
		*foundPtr = scn_initialized[bank];
		scn_initialized[bank] = true;
		return scn_buf[bank].data;
	}

	/* All other names:  retain spec-1.X stub behavior. */
	*foundPtr = true;
	return NULL;
}
void
RequestAddinShmemSpace(Size s pg_attribute_unused())
{}
void
LWLockInitialize(LWLock *l pg_attribute_unused(), int t pg_attribute_unused())
{}
bool
LWLockAcquire(LWLock *l pg_attribute_unused(), LWLockMode m pg_attribute_unused())
{
	return true;
}
void
LWLockRelease(LWLock *l pg_attribute_unused())
{}

/*
 * spec-2.12 D6 / T-scn-16d:  GetCurrentTimestamp stub now backed by
 * a writable test_clock_us global.  Default 0 preserves spec-1.X /
 * 2.X test semantics (existing tests do not set the global);
 * T-scn-16d sets test_clock_us before each cluster_scn_observe call
 * to drive deterministic max_gap_ms transitions.
 */
TimestampTz test_clock_us = 0;

TimestampTz
GetCurrentTimestamp(void)
{
	return test_clock_us;
}

NodeId cluster_node_id = 0; /* GUC backing store mock */
ClusterConf test_cluster_conf = {
	.magic = PGRAC_CLUSTER_CONF_MAGIC,
	.node_count = 2,
};
ClusterConf *ClusterConfShmem = &test_cluster_conf;

/* Spec-1.16 Hardening v1.0.1 (round 9 P1 finding 1): cluster_scn skip
 * helper now references cluster_enabled.  Pin to true so unit-test
 * advance/observe paths aren't silently skipped (behavior tests live
 * in TAP 066 L12). */
bool cluster_enabled = true;
bool cluster_enable_adg = true;

/* superuser stub for SQL UDF wrappers (never called in this binary). */
bool
superuser(void)
{
	return true;
}

/* injection stub */
bool
cluster_injection_should_skip(const char *p pg_attribute_unused())
{
	return false;
}
/* spec-7.4 D1-2: cluster_scn.c's boc-event-publish probe uses the
 * armed-state peek; this binary never arms, so always report unarmed. */
bool
cluster_cr_injection_armed(const char *p pg_attribute_unused(), uint64 *out_param)
{
	if (out_param != NULL)
		*out_param = 0;
	return false;
}
void
cluster_injection_check(const char *p pg_attribute_unused())
{}

/* fmgr stub for SQL UDFs (address-only) */
struct FunctionCallInfoBaseData;

/* injection extras (cluster_scn.c references run + armed_count; the gate
 * is a plain int in cluster_inject.h, mirror that here). */
int cluster_injection_armed_count;
void
cluster_injection_run(const char *p pg_attribute_unused())
{}
bool
cluster_injection_should_skip_full(const char *p pg_attribute_unused())
{
	return false;
}

/* timestamp helper used by wraparound watermark logging */
bool
TimestampDifferenceExceeds(TimestampTz a pg_attribute_unused(), TimestampTz b pg_attribute_unused(),
						   int ms pg_attribute_unused())
{
	return false;
}

/* spec-1.17 D2: TimestampDifference stub for boc_tick throttle. */
void
TimestampDifference(TimestampTz a pg_attribute_unused(), TimestampTz b pg_attribute_unused(),
					long *secs, int *usecs)
{
	*secs = 0;
	*usecs = 0;
}

/* spec-1.17 D4: cluster_boc_sweep_interval_ms GUC backing var. */
int cluster_boc_sweep_interval_ms = 1;

/* shmem region registry stub (advance/observe path NOT exercised) */
void
cluster_shmem_register_region(const void *r pg_attribute_unused())
{}

/*
 * spec-2.9 D4 / L104 standalone-test-stub-must-cover-cross-module-call:
 *
 *	cluster_scn.c now references cluster_ic_send_envelope_fanout and
 *	cluster_cssd_get_alive_peer_count from its LMON-side BOC drain body
 *	(spec-2.9 D2 review fix).  Both symbols live in sibling cluster_ic_router.o and
 *	cluster_cssd.o respectively;  this standalone unit-test binary links
 *	cluster_scn.o only, so the cross-module refs need local stubs to
 *	satisfy the linker.
 *
 *	The LMON drain path itself is never invoked from any T-scn-13 test
 *	(handler branch is exercised directly), so the stubs can be vacuous:
 *	all peers PEER_DOWN for fanout, 0 for alive-peer-count.
 */
void
cluster_ic_send_envelope_fanout(uint8 msg_type pg_attribute_unused(),
								const void *payload pg_attribute_unused(),
								uint32 payload_len pg_attribute_unused(),
								ClusterICFanoutResult per_peer[])
{
	if (per_peer != NULL) {
		int i;

		for (i = 0; i < CLUSTER_MAX_NODES; i++)
			per_peer[i] = CLUSTER_IC_FANOUT_PEER_DOWN;
	}
}

/* Retry leg companion to the fanout stub above. */
ClusterICSendResult
cluster_ic_send_envelope(uint8 msg_type pg_attribute_unused(),
						 int32 dest_node_id pg_attribute_unused(),
						 const void *payload pg_attribute_unused(),
						 uint32 payload_len pg_attribute_unused())
{
	return CLUSTER_IC_SEND_DONE;
}

int
cluster_cssd_get_alive_peer_count(void)
{
	return 0;
}

int
cluster_conf_node_count(void)
{
	return 2;
}

/*
 * spec-2.9 v0.4 D2/D3 cross-module symbol stubs (CI strict-linker fix):
 *
 *	cluster_scn.c references CritSectionCount (Q6/I8 Assert in
 *	cluster_scn_emit_broadcast_pulse;  inlined into cluster_scn_boc_tick
 *	by LTO/static visibility) and MyBackendType (Q1 Assert in
 *	cluster_scn_lmon_drain_boc_broadcast).  Linux ld + macOS strict ld
 *	require these as defined symbols at link time;  local macOS ld is
 *	more permissive and missed the gap during cluster_unit make check.
 *
 *	Standalone test binary never invokes either path, so initial values
 *	are vacuous (CritSectionCount = 0 satisfies the walwriter-not-in-crit
 *	Assert if ever exercised;  MyBackendType = B_LMON would satisfy the
 *	drain LMON-only Assert if ever exercised).
 */
#include "miscadmin.h"
volatile uint32 CritSectionCount = 0;
BackendType MyBackendType = B_LMON;

/* spec-7.4 D1 / L104: cluster_scn.o boc_tick now calls GetFlushRecPtr
 * for the walwriter async-commit frontier discharge.  Standalone unit
 * binaries link cluster_scn.o only;  stub returns 0 (InvalidXLogRecPtr)
 * so discharge_upto is a guarded no-op unless a test drives the API
 * directly with explicit horizons. */
XLogRecPtr
GetFlushRecPtr(TimeLineID *insertTLI)
{
	if (insertTLI != NULL)
		*insertTLI = 0;
	return 0;
}

/* spec-7.4 D1-2 / L104: cluster_scn.o now references the event-publish
 * GUC and the LMON wakeup helper (cluster_lmon.o not linked here).
 * Event-protocol behavior tests live in test_cluster_scn_frontier.c;
 * these stubs only satisfy the linker (wakeup vacuous, GUC on). */
bool cluster_boc_event_publish = true;

void
cluster_lmon_marker_complete_wakeup(void)
{}


UT_DEFINE_GLOBALS();


/* ============================================================
 * Stage 1.4 stub tests (preserved unchanged)
 * ============================================================
 */

UT_TEST(test_scn_typedef_size_is_8_bytes)
{
	UT_ASSERT_EQ(sizeof(SCN), 8);
}


UT_TEST(test_invalid_scn_is_zero)
{
	UT_ASSERT_EQ((int)InvalidScn, 0);
}


UT_TEST(test_scn_valid_macro_rejects_zero)
{
	SCN zero = 0;

	UT_ASSERT_EQ((int)SCN_VALID(InvalidScn), 0);
	UT_ASSERT_EQ((int)SCN_VALID(zero), 0);
}


UT_TEST(test_scn_valid_macro_accepts_nonzero)
{
	SCN one = 1;
	SCN big = (SCN)1 << 56;

	UT_ASSERT(SCN_VALID(one));
	UT_ASSERT(SCN_VALID(big));
}


UT_TEST(test_scn_format_macro_produces_nonempty_string)
{
	const char *fmt = SCN_FORMAT;
	SCN test_val = 12345;
	unsigned long arg = SCN_FORMAT_ARG(test_val);

	UT_ASSERT_NOT_NULL((void *)fmt);
	UT_ASSERT(strlen(fmt) > 0);
	UT_ASSERT_EQ((int)arg, 12345);
}


/* ============================================================
 * Spec-1.15 encoding layer tests (NEW)
 * ============================================================
 */

UT_TEST(test_scn_bit_layout_invariants)
{
	/* 8 + 56 = 64 (full width) */
	UT_ASSERT_EQ(SCN_NODE_ID_BITS + SCN_LOCAL_BITS, 64);
	UT_ASSERT_EQ(SCN_NODE_ID_SHIFT, 56);
	UT_ASSERT_EQ(SCN_INVARIANT_SIZE, 8);
	/* SCN_LOCAL_MASK fills 56 low bits */
	UT_ASSERT_EQ(SCN_LOCAL_MASK, (uint64)0x00FFFFFFFFFFFFFFULL);
}


UT_TEST(test_scn_node_id_valid_three_segments)
{
	/* invalid: -1 (unset) */
	UT_ASSERT_EQ((int)SCN_NODE_ID_VALID((NodeId)-1), 0);

	/* valid: 0..127 */
	UT_ASSERT(SCN_NODE_ID_VALID((NodeId)0));
	UT_ASSERT(SCN_NODE_ID_VALID((NodeId)1));
	UT_ASSERT(SCN_NODE_ID_VALID((NodeId)127));

	/* reserved (treated as invalid for now): 128..255 */
	UT_ASSERT_EQ((int)SCN_NODE_ID_VALID((NodeId)128), 0);
	UT_ASSERT_EQ((int)SCN_NODE_ID_VALID((NodeId)255), 0);
}


UT_TEST(test_scn_encode_roundtrip)
{
	SCN s1, s2, s3;

	/* encode(0, 1) -> decode -> (0, 1) */
	s1 = scn_encode(0, 1);
	UT_ASSERT_EQ((int)scn_node_id(s1), 0);
	UT_ASSERT_EQ((int)scn_local(s1), 1);

	/* encode(127, MAX_LOCAL) -> decode roundtrip */
	s2 = scn_encode(127, SCN_MAX_LOCAL);
	UT_ASSERT_EQ((int)scn_node_id(s2), 127);
	UT_ASSERT_EQ(scn_local(s2), SCN_MAX_LOCAL);

	/* encode(42, 0xDEADBEEF) -> decode roundtrip */
	s3 = scn_encode(42, 0xDEADBEEF);
	UT_ASSERT_EQ((int)scn_node_id(s3), 42);
	UT_ASSERT_EQ((int)scn_local(s3), (int)0xDEADBEEF);
}


UT_TEST(test_scn_encode_node_id_in_high_byte)
{
	SCN s, s2;

	/* encode(1, 0) sets bit 56; node_id 1 occupies high 8 bits */
	s = scn_encode(1, 0);
	UT_ASSERT_EQ(s, (SCN)1ULL << 56);

	/* encode(127, 0) = 127 << 56 */
	s2 = scn_encode(127, 0);
	UT_ASSERT_EQ(s2, (SCN)127ULL << 56);
}


UT_TEST(test_scn_local_extraction_masks_high_bits)
{
	SCN s = scn_encode(99, 0xABCDEF);

	UT_ASSERT_EQ((int)scn_local(s), (int)0xABCDEF);
	UT_ASSERT_EQ((int)scn_node_id(s), 99);
}


UT_TEST(test_scn_wraparound_thresholds)
{
	/* Spec-1.15 L6: 2^50 WARNING / 2^55 PANIC, NOT 2^48 / 2^56 */
	UT_ASSERT_EQ(SCN_WRAP_WARNING_THRESHOLD, (uint64)1ULL << 50);
	UT_ASSERT_EQ(SCN_WRAP_PANIC_THRESHOLD, (uint64)1ULL << 55);

	/* PANIC threshold must be < SCN_MAX_LOCAL (still in 56-bit range) */
	UT_ASSERT(SCN_WRAP_PANIC_THRESHOLD < SCN_MAX_LOCAL);
	/* WARNING < PANIC */
	UT_ASSERT(SCN_WRAP_WARNING_THRESHOLD < SCN_WRAP_PANIC_THRESHOLD);
}


UT_TEST(test_scn_time_cmp_uses_local_only)
{
	SCN a, b, c, d;

	/* time_cmp ignores node_id; only local_scn matters */
	a = scn_encode(0, 100);
	b = scn_encode(127, 100); /* same local, different node */
	UT_ASSERT_EQ(scn_time_cmp(a, b), 0);

	/* a smaller local -> a < b */
	c = scn_encode(0, 99);
	d = scn_encode(0, 100);
	UT_ASSERT(scn_time_cmp(c, d) < 0);
	UT_ASSERT(scn_time_cmp(d, c) > 0);
}


UT_TEST(test_scn_total_cmp_local_first_then_node)
{
	SCN a, b, c, d, e, f;

	/*
	 * Critical: raw uint64 cmp would let high node_id bits dominate.
	 * encode(0, 200) vs encode(127, 100) -- raw cmp says 127's > 0's
	 * (high byte wins) but spec-1.15 L4 says local 200 > local 100.
	 */
	a = scn_encode(0, 200);
	b = scn_encode(127, 100);

	UT_ASSERT(scn_total_cmp(a, b) > 0); /* 200 > 100 wins */
	UT_ASSERT(scn_total_cmp(b, a) < 0);

	/* Equal local -> node_id breaks tie */
	c = scn_encode(1, 100);
	d = scn_encode(2, 100);

	UT_ASSERT(scn_total_cmp(c, d) < 0);
	UT_ASSERT(scn_total_cmp(d, c) > 0);

	/* Same node, same local -> equal */
	e = scn_encode(5, 50);
	f = scn_encode(5, 50);

	UT_ASSERT_EQ(scn_total_cmp(e, f), 0);
}


UT_TEST(test_scn_recovery_cmp_three_level_tiebreak)
{
	SCN a, b, c, d;
	XLogRecPtr lsn1 = (XLogRecPtr)0x1000;
	XLogRecPtr lsn2 = (XLogRecPtr)0x2000;

	a = scn_encode(1, 100);
	b = scn_encode(2, 100);

	/* Same local, different LSN -> LSN tie-break */
	UT_ASSERT(scn_recovery_cmp(a, lsn1, 1, b, lsn2, 2) < 0);
	UT_ASSERT(scn_recovery_cmp(b, lsn2, 2, a, lsn1, 1) > 0);

	/* Same local, same LSN -> node_id tie-break */
	UT_ASSERT(scn_recovery_cmp(a, lsn1, 1, b, lsn1, 2) < 0);
	UT_ASSERT(scn_recovery_cmp(b, lsn1, 2, a, lsn1, 1) > 0);

	/* All equal -> 0 */
	UT_ASSERT_EQ(scn_recovery_cmp(a, lsn1, 1, a, lsn1, 1), 0);

	/* Different local dominates LSN */
	c = scn_encode(0, 200);
	d = scn_encode(0, 100);

	UT_ASSERT(scn_recovery_cmp(c, lsn1, 0, d, lsn2, 0) > 0);
}


UT_TEST(test_scn_total_cmp_invariant_no_raw_uint64_wins)
{
	/*
	 * Regression for spec-1.15 L4: total_cmp MUST NOT delegate to raw
	 * uint64 comparison.  This test pins the contract: a node_id-1 SCN
	 * with local_scn=200 must outrank a node_id-127 SCN with local_scn=100,
	 * even though the raw 64-bit values rank the latter higher.
	 */
	SCN low_node_high_local = scn_encode(1, 200);
	SCN high_node_low_local = scn_encode(127, 100);
	uint64 raw_low = (uint64)low_node_high_local;
	uint64 raw_high = (uint64)high_node_low_local;

	/* Raw uint64 cmp would say raw_high > raw_low (127 in high byte > 1) */
	UT_ASSERT(raw_high > raw_low);

	/* But total_cmp must say low_node_high_local > high_node_low_local */
	UT_ASSERT(scn_total_cmp(low_node_high_local, high_node_low_local) > 0);
}


UT_TEST(test_scn_invalid_remains_zero_under_encoding)
{
	SCN zero, s;

	/* InvalidScn = 0 must still pass SCN_VALID rejection under encoding */
	zero = scn_encode(0, 0);
	UT_ASSERT_EQ(zero, (SCN)0);
	UT_ASSERT_EQ((int)SCN_VALID(zero), 0);

	/* Any non-zero local with node 0 is valid */
	s = scn_encode(0, 1);
	UT_ASSERT(SCN_VALID(s));
}


UT_TEST(test_scn_node_id_extracts_unsigned_byte)
{
	SCN s, s2;

	/*
	 * scn_node_id casts via uint8 to avoid sign-extension surprises.
	 * Encoding stores node 127 as 0x7F in high byte; decoding must
	 * return 127, not -1.
	 */
	s = scn_encode(127, 0);
	UT_ASSERT_EQ((int)scn_node_id(s), 127);

	/* node 0 returns 0 (no sign issues) */
	s2 = scn_encode(0, 42);
	UT_ASSERT_EQ((int)scn_node_id(s2), 0);
}

UT_TEST(test_scn_time_predecessor_preserves_node_and_decrements_local)
{
	SCN s = scn_encode(7, 100);
	SCN pred = cluster_scn_time_predecessor(s);

	UT_ASSERT(SCN_VALID(pred));
	UT_ASSERT_EQ((int)scn_node_id(pred), 7);
	UT_ASSERT_EQ((int)scn_local(pred), 99);
	UT_ASSERT(scn_time_cmp(pred, s) < 0);
}

UT_TEST(test_scn_time_predecessor_rejects_local_zero)
{
	SCN s = scn_encode(7, 0);

	UT_ASSERT_EQ(cluster_scn_time_predecessor(s), InvalidScn);
}

UT_TEST(test_scn_time_predecessor_rejects_reserved_node)
{
	SCN reserved_node_scn = ((SCN)200 << SCN_NODE_ID_SHIFT) | (SCN)10;

	UT_ASSERT_EQ(cluster_scn_time_predecessor(reserved_node_scn), InvalidScn);
}


/* ============================================================
 * Spec-1.16 commit/abort hook + observe Lamport bump symbol tests
 * ============================================================
 *
 *	cluster_unit binary stubs ShmemInitStruct so cluster_scn_state stays
 *	NULL.  Behavior tests (advance / observe Lamport bump / commit/abort
 *	counter increment) live in TAP t/066_scn_commit_advance.pl + 065
 *	upgrade where a real PG instance backs the shmem region.  The unit
 *	tests below only verify symbol linkability.
 */

UT_TEST(test_spec116_advance_for_commit_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_advance_for_commit);
}

UT_TEST(test_spec116_advance_for_abort_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_advance_for_abort);
}

UT_TEST(test_spec116_commit_advance_count_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_commit_advance_count);
}

UT_TEST(test_spec116_abort_advance_count_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_abort_advance_count);
}

UT_TEST(test_spec116_observe_bump_count_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_observe_bump_count);
}

UT_TEST(test_spec64_adg_pending_accessors_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_pending_commit_clear);
	UT_ASSERT_NOT_NULL((void *)cluster_scn_pending_commit_clear_my_pending);
	UT_ASSERT_NOT_NULL((void *)cluster_scn_adg_pending_min_scn);
	UT_ASSERT_NOT_NULL((void *)cluster_scn_adg_thread_safe_scn);
}

UT_TEST(test_spec64_adg_pending_register_and_clear_real_behavior)
{
	uint64 pre;
	SCN scn;
	SCN safe;

	cluster_enable_adg = true;
	cluster_scn_shmem_init();
	(void)cluster_scn_pending_commit_clear_my_pending();
	pre = cluster_scn_adg_pending_count();

	scn = cluster_scn_advance_for_commit();
	UT_ASSERT(SCN_VALID(scn));
	UT_ASSERT_EQ(cluster_scn_adg_pending_count(), pre + 1);
	UT_ASSERT_EQ(scn_total_cmp(cluster_scn_adg_pending_min_scn(), scn), 0);

	safe = cluster_scn_adg_thread_safe_scn();
	if (scn_local(scn) == 1)
		UT_ASSERT_EQ(safe, InvalidScn);
	else
		UT_ASSERT_EQ(scn_time_cmp(safe, cluster_scn_time_predecessor(scn)), 0);

	UT_ASSERT(cluster_scn_pending_commit_clear(scn));
	UT_ASSERT_EQ(cluster_scn_adg_pending_count(), pre);
}

UT_TEST(test_spec64_adg_pending_disabled_does_not_register)
{
	uint64 pre;
	SCN scn;

	cluster_scn_shmem_init();
	(void)cluster_scn_pending_commit_clear_my_pending();
	pre = cluster_scn_adg_pending_count();

	cluster_enable_adg = false;
	scn = cluster_scn_advance_for_commit();
	cluster_enable_adg = true;

	UT_ASSERT(SCN_VALID(scn));
	UT_ASSERT_EQ(cluster_scn_adg_pending_count(), pre);
	UT_ASSERT_EQ(scn_total_cmp(cluster_scn_adg_thread_safe_scn(), scn), 0);
}

UT_TEST(test_spec64_adg_pending_abort_cleanup_real_behavior)
{
	uint64 pre;
	SCN scn;

	cluster_enable_adg = true;
	cluster_scn_shmem_init();
	(void)cluster_scn_pending_commit_clear_my_pending();
	pre = cluster_scn_adg_pending_count();

	scn = cluster_scn_advance_for_commit();
	UT_ASSERT(SCN_VALID(scn));
	UT_ASSERT_EQ(cluster_scn_adg_pending_count(), pre + 1);

	UT_ASSERT(cluster_scn_pending_commit_clear_my_pending());
	UT_ASSERT_EQ(cluster_scn_adg_pending_count(), pre);
	UT_ASSERT(!cluster_scn_pending_commit_clear_my_pending());
}

UT_TEST(test_spec64_adg_thread_safe_uses_min_pending_predecessor)
{
	uint64 pre;
	SCN first;
	SCN second;
	SCN safe;

	cluster_enable_adg = true;
	cluster_scn_shmem_init();
	(void)cluster_scn_pending_commit_clear_my_pending();
	pre = cluster_scn_adg_pending_count();

	first = cluster_scn_advance_for_commit();
	second = cluster_scn_advance_for_commit();
	UT_ASSERT(SCN_VALID(first));
	UT_ASSERT(SCN_VALID(second));
	UT_ASSERT_EQ(cluster_scn_adg_pending_count(), pre + 2);
	UT_ASSERT_EQ(scn_total_cmp(cluster_scn_adg_pending_min_scn(), first), 0);

	safe = cluster_scn_adg_thread_safe_scn();
	UT_ASSERT_EQ(scn_time_cmp(safe, cluster_scn_time_predecessor(first)), 0);

	UT_ASSERT(cluster_scn_pending_commit_clear(second));
	UT_ASSERT(cluster_scn_pending_commit_clear(first));
	UT_ASSERT_EQ(cluster_scn_adg_pending_count(), pre);
}

/* spec-1.17 BOC tick + 4 stat accessor symbol-linkable tests. */
UT_TEST(test_spec117_boc_tick_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_boc_tick);
}
UT_TEST(test_spec117_boc_sweep_count_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_boc_sweep_count);
}
UT_TEST(test_spec117_boc_pending_at_last_sweep_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_boc_pending_at_last_sweep);
}
UT_TEST(test_spec117_boc_max_batch_size_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_boc_max_batch_size);
}

/*
 * spec-2.10 D6 T-scn-14 (v0.2 scope 收紧):
 *
 *	Standalone unit binary 不能验真 GUC default (cluster_boc_sweep_interval_ms
 *	是 unit test stub 变量,改 stub != 证明真 cluster_guc.c default);不能
 *	sizeof/offsetof private ClusterScnSharedState (cluster_scn.c 内部 struct,
 *	header 0 references)。真 GUC default 验证移到 D7 TAP via SHOW.
 *
 *	保留:
 *	  T-scn-14a: cluster_scn_boc_broadcast_fanout_count 符号 linkable
 *	  T-scn-14c: cluster_scn_shmem_size() public smoke (pure function,
 *	             不依赖 cluster_scn_state)
 *
 *	删除(v0.1 → v0.2):
 *	  T-scn-14b cluster_boc_sweep_interval_ms == 100 (stub 测 stub)
 *	  T-scn-14 sizeof(ClusterScnSharedState) increase (私有 struct)
 *	  T-scn-14 offsetof layout invariant (私有 struct)
 */
UT_TEST(test_spec210_boc_broadcast_fanout_count_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_boc_broadcast_fanout_count);
}

UT_TEST(test_spec210_scn_shmem_size_smoke)
{
	/* cluster_scn_shmem_size() 是 public extern (cluster_scn.h:359);
	 * 不依赖 cluster_scn_state pointer。返回值应 > 0 (struct 含 ≥ 1
	 * pg_atomic_uint64);spec-2.10 加 boc_broadcast_fanout_count 后理
	 * 论 > spec-2.9 baseline,但不在此处比较 baseline(避免 hard-code
	 * baseline value spec-by-spec 增加的脆性)。仅 smoke > 0. */
	UT_ASSERT(cluster_scn_shmem_size() > 0);
}

/*
 * spec-2.11 D6 T-scn-15:  commit_scn cross-instance lookup skeleton.
 *
 *	4 tests per spec-2.11 Q4.3 + user 修正(真行为验证):
 *	  T-scn-15a: cluster_scn_lookup_commit_remote 符号 linkable
 *	  T-scn-15b: ClusterScnLookupResult enum 4 值 invariant
 *	  T-scn-15c: 真行为 — read defer_count → call lookup → assert
 *	             DEFER + sentinel unchanged + counter +1
 *	  T-scn-15d: cluster_scn_commit_lookup_defer_count accessor linkable
 *
 *	P1.2 fix:  T-scn-15c 真行为需 cluster_scn_state 真 init.  Test 体
 *	前置调 cluster_scn_shmem_init() 触发 ShmemInitStruct("pgrac
 *	cluster scn", ...) 走 P1.2 扩展的 stub 路径(static scn_buf +
 *	首次 *foundPtr=false 触发 init zero loop).
 */
UT_TEST(test_spec211_commit_lookup_remote_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_lookup_commit_remote);
}

UT_TEST(test_spec211_lookup_result_enum_invariant)
{
	/* spec-2.11 Q3.2:  FOUND=0 / DEFER=1 / NOT_FOUND=2 / ERROR=3.
	 * Catch silent renumber per L74 cross-ref grep watch.  These
	 * values are part of the lookup ABI;  bumping them silently would
	 * break future spec-2.26+ caller switch dispatch. */
	UT_ASSERT_EQ((int)CLUSTER_SCN_LOOKUP_FOUND, 0);
	UT_ASSERT_EQ((int)CLUSTER_SCN_LOOKUP_DEFER, 1);
	UT_ASSERT_EQ((int)CLUSTER_SCN_LOOKUP_NOT_FOUND, 2);
	UT_ASSERT_EQ((int)CLUSTER_SCN_LOOKUP_ERROR, 3);
}

UT_TEST(test_spec211_lookup_stub_real_behavior)
{
	/* spec-2.11 Q4.3 user 修正:  真行为验证 — 不仅 symbol linkable.
	 *
	 *	(1) read defer_count baseline
	 *	(2) mock SCN sentinel = magic value
	 *	(3) call lookup(xid, &sentinel)
	 *	(4) assert return == DEFER
	 *	(5) assert sentinel UNCHANGED (stub does not write out_commit_scn)
	 *	(6) assert defer_count == baseline + 1
	 *
	 *	P1.2 fix:  cluster_scn_state 必须 真 init 才能 atomic ops 生效.
	 *	test 前置调 cluster_scn_shmem_init() → ShmemInitStruct 走 P1.2
	 *	扩展路径 → cluster_scn_state 真指向 static scn_buf.
	 */
	uint64 pre;
	SCN sentinel = (SCN)0xDEADBEEFCAFEBABEULL;
	ClusterScnLookupResult result;

	/* P1.2:  trigger ShmemInitStruct + cluster_scn_state init. */
	cluster_scn_shmem_init();

	pre = cluster_scn_commit_lookup_defer_count();

	result = cluster_scn_lookup_commit_remote((TransactionId)123, &sentinel);

	UT_ASSERT_EQ((int)result, (int)CLUSTER_SCN_LOOKUP_DEFER);
	UT_ASSERT_EQ((uint64)sentinel, (uint64)0xDEADBEEFCAFEBABEULL);
	UT_ASSERT_EQ(cluster_scn_commit_lookup_defer_count(), pre + 1);
}

UT_TEST(test_spec211_commit_lookup_defer_count_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_commit_lookup_defer_count);
}

/*
 * spec-2.12 D6 T-scn-16:  SCN convergence boundary verification.
 *
 *	4 unit tests per spec-2.12 v0.3 Q4.3 + P1.1/P2.1 修正:
 *	  T-scn-16a: 2 accessor 符号 linkable
 *	  T-scn-16b: 真行为 single observe — first observe sets
 *	             last_observe_at > 0, max_gap_ms still 0 (no prev to diff)
 *	  T-scn-16c: 真行为 max_gap update via 可控 test_clock_us + 显式递增
 *	             remote SCN (P2.1 fix:cluster_scn_observe 仅在
 *	             cur > remote 不成立时 CAS bump,必须 ascending)
 *	  T-scn-16d: L106 lock-free invariant + L104 cross-module stub
 *	             (隐式 — accessors 都已 atomic_read;test_cluster_debug.c
 *	             提供 cross-module accessor stubs)
 */

extern TimestampTz test_clock_us; /* defined above as GetCurrentTimestamp backing */

/*
 * spec-2.11 P1.2 lesson inherited:  真 GUC default 验证移到 TAP 102 L3
 * (stub-GUC == stub-value 在 unit 测无意义);unit test 只验 metric 真行为.
 * 故 T-scn-16a (GUC default) 不在 unit test 实装.
 */

UT_TEST(test_spec212_last_observe_at_accessor_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_last_observe_at);
}

UT_TEST(test_spec212_observed_max_observe_gap_accessor_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_observed_max_observe_gap_ms);
}

UT_TEST(test_spec212_single_observe_real_behavior)
{
	/* P1.2 fix 模式:  init shmem then drive one observe with controllable
	 * test_clock_us;  assert last_observe_at_us reflects clock value +
	 * max_gap remains 0 (first observe — no prev_ts to diff). */
	TimestampTz observe_t;

	cluster_scn_shmem_init();

	/* baseline:  fresh state */
	UT_ASSERT_EQ((uint64)cluster_scn_last_observe_at(), (uint64)0);
	UT_ASSERT_EQ(cluster_scn_observed_max_observe_gap_ms(), (uint64)0);

	/* drive 1 observe at t=1_000_000us (1ms;trivial nonzero) */
	test_clock_us = (TimestampTz)1000000;
	cluster_scn_observe((SCN)100);
	observe_t = cluster_scn_last_observe_at();

	UT_ASSERT_EQ((uint64)observe_t, (uint64)1000000);
	/* first observe — no prev → max_gap still 0 */
	UT_ASSERT_EQ(cluster_scn_observed_max_observe_gap_ms(), (uint64)0);

	/* cleanup global clock */
	test_clock_us = 0;
}

UT_TEST(test_spec212_max_gap_update_ascending_remote_scn)
{
	/* spec-2.12 Q4.4-P1 + P2.1 真验位置:max_gap_ms atomic-max update
	 * 行为唯一可控测试位置(TAP 102 不能 assert max_gap 上界).
	 *
	 *	Sequence uses the existing last_observe_at as base so the test does
	 *	not depend on prior test ordering or a fresh shmem buffer:
	 *	  Δ=(base_gap+3)ms, observe(SCN=200): max_gap grows to target
	 *	  Δ=1ms,            observe(SCN=300): max_gap unchanged
	 *	  Δ=(target+5)ms,   observe(SCN=400): max_gap grows again
	 *
	 *	Each remote SCN > prev cluster_scn current_local (since previous
	 *	observe bumped current_local to remote+1);  cluster_scn_observe
	 *	CAS bump succeeds → metric update fires.
	 */
	TimestampTz base_ts;
	uint64 base_gap;
	uint64 target_gap;
	uint64 larger_gap;

	cluster_scn_shmem_init();

	base_ts = cluster_scn_last_observe_at();
	base_gap = cluster_scn_observed_max_observe_gap_ms();
	if (base_ts == 0) {
		test_clock_us = (TimestampTz)1000000;
		cluster_scn_observe((SCN)100);
		base_ts = cluster_scn_last_observe_at();
		base_gap = cluster_scn_observed_max_observe_gap_ms();
	}
	UT_ASSERT(base_ts != 0);

	target_gap = base_gap + 3;
	larger_gap = target_gap + 5;

	/* Step 1: grow max_gap beyond whatever prior tests left behind. */
	test_clock_us = base_ts + (TimestampTz)(target_gap * 1000);
	cluster_scn_observe((SCN)200);
	UT_ASSERT_EQ(cluster_scn_observed_max_observe_gap_ms(), target_gap);

	/* Step 2:  Δ=1ms < target_gap → max_gap unchanged. */
	test_clock_us += (TimestampTz)1000;
	cluster_scn_observe((SCN)300);
	UT_ASSERT_EQ(cluster_scn_observed_max_observe_gap_ms(), target_gap);

	/* Step 3:  larger Δ updates atomic-max again. */
	test_clock_us += (TimestampTz)(larger_gap * 1000);
	cluster_scn_observe((SCN)400);
	UT_ASSERT_EQ(cluster_scn_observed_max_observe_gap_ms(), larger_gap);

	/* cleanup global clock */
	test_clock_us = 0;
}

/*
 * spec-1.18 symbol-linkable smoke tests.
 *
 *	Real semantics (commit_scn round-tripping through xl_xact_scn,
 *	xact_redo_commit observe wiring, replay 3-layer gate) are exercised
 *	by 068_wal_xl_scn.pl TAP test which spins a real PG instance.  Unit
 *	tests just verify the linker resolves the new spec-1.18 symbols.
 */
UT_TEST(test_spec118_recovery_replay_observe_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_recovery_replay_observe);
}

UT_TEST(test_spec118_xl_xact_scn_size_is_8_bytes)
{
	UT_ASSERT_EQ(sizeof(xl_xact_scn), (size_t)8);
}


/*
 * ============================================================
 * spec-2.9 D4:  T-scn-13 BOC broadcast skeleton tests
 *	Q1-Q10 frozen v0.3.  T-scn-13c (handler does NOT call
 *	cluster_scn_observe) is a static grep / code-review invariant
 *	per spec-2.9 §4.1; not a runtime UT here (cluster_scn.o standalone
 *	can't observe stubbed cluster_scn_observe coverage without breaking
 *	cluster_scn's own internal observe paths).
 * ============================================================
 */

/* T-scn-13a: handler symbol linkable (taking address). */
UT_TEST(test_spec29_boc_broadcast_handler_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_scn_boc_broadcast_handler);
}

/*
 * T-scn-13b: handler call with mock envelope succeeds and asserts
 *	payload_zero invariant (env->payload_length == 0).  Verifies
 *	receive-side runtime path is exercisable in unit test scope.
 */
UT_TEST(test_spec29_boc_broadcast_handler_payload_zero_invariant)
{
	ClusterICEnvelope env;

	memset(&env, 0, sizeof(env));
	env.magic = PGRAC_IC_ENVELOPE_MAGIC;
	env.version = PGRAC_IC_ENVELOPE_VERSION_V1;
	env.msg_type = PGRAC_IC_MSG_BOC_BROADCAST;
	env.source_node_id = 7;
	env.scn = 12345;
	env.payload_length = 0;

	/* If handler crashes on Assert(env->payload_length == 0) or env
	 * NULL guard, abort() fires via ExceptionalCondition stub.  We
	 * reach here only on success. */
	cluster_scn_boc_broadcast_handler(&env, NULL);

	/* Reached only if Assert(env != NULL) + Assert(payload_length == 0)
	 * both passed and ereport(DEBUG2) didn't crash via stubs. */
	UT_ASSERT(true);
}

/*
 * T-scn-13d: PGRAC_IC_MSG_BOC_BROADCAST enum value invariant.
 *	Catches silent renumber per L74 cross-ref grep watch.  Wire-level
 *	value frozen at 3 per spec-2.0 §4 + spec-2.9 §0 Q3.
 */
UT_TEST(test_spec29_boc_broadcast_msg_type_enum_value)
{
	UT_ASSERT_EQ((int)PGRAC_IC_MSG_BOC_BROADCAST, 3);
}


UT_TEST(test_unadmitted_scn_does_not_create_initdb_authority)
{
	UT_ASSERT(cluster_scn_initdb_base_current() == InvalidScn);
	UT_ASSERT(!cluster_scn_initdb_base_begin());
}

/* These page tests stop before WAL insertion. */
void
XLogRegisterPageVersionEdge(uint64 token, const RfPageVersionEdgeEntryV1 *entries, uint8 count)
{
	abort();
}

static void
page_clock_component(RfPageProducerComponentV1 *entry, PGAlignedBlock *block, uint8 id, SCN before)
{
	PageHeader page = (PageHeader)block->data;

	memset(block, 0, sizeof(*block));
	page->pd_upper = BLCKSZ;
	page->pd_block_scn = before;
	memset(entry, 0, sizeof(*entry));
	entry->component_ordinal = entry->block_id = id;
	entry->before_kind = RF_PAGE_STATE_PRESENT;
	entry->page_class = RF_PAGE_CLASS_ORDINARY;
	entry->segment_incarnation[0] = 1;
	entry->page = block->data;
}

UT_TEST(test_page_clock_covers_all_predecessors)
{
	PGAlignedBlock pages[2];
	RfPageProducerComponentV1 entries[2];
	RfPageProducerBatchV1 batch;

	cluster_node_id = 0;
	cluster_scn_shmem_init();
	UT_ASSERT(scn_local(cluster_scn_current()) < 100);
	page_clock_component(&entries[0], &pages[0], 0, scn_encode(1, 100));
	page_clock_component(&entries[1], &pages[1], 1, scn_encode(2, 50));
	UT_ASSERT(rf_page_producer_prepare_v1(entries, 2, &batch));
	UT_ASSERT(rf_page_producer_stamp_v1(&batch));
	UT_ASSERT_EQ(scn_node_id(batch.result_token), 0);
	UT_ASSERT(scn_local(batch.result_token) > 100);
	UT_ASSERT_EQ(((PageHeader)pages[0].data)->pd_block_scn, batch.result_token);
	UT_ASSERT_EQ(((PageHeader)pages[1].data)->pd_block_scn, batch.result_token);
}

UT_TEST(test_page_clock_three_round_trips)
{
	PGAlignedBlock page;
	RfPageProducerComponentV1 entry;
	RfPageProducerBatchV1 batch;

	page_clock_component(&entry, &page, 0, scn_encode(1, 100));
	for (int handoff = 0; handoff < 6; handoff++) {
		SCN before = ((PageHeader)page.data)->pd_block_scn;

		cluster_node_id = handoff % 2;
		cluster_scn_shmem_init();
		UT_ASSERT(rf_page_producer_prepare_v1(&entry, 1, &batch));
		UT_ASSERT(rf_page_producer_stamp_v1(&batch));
		UT_ASSERT_EQ(scn_node_id(((PageHeader)page.data)->pd_block_scn), cluster_node_id);
		UT_ASSERT(scn_time_cmp(((PageHeader)page.data)->pd_block_scn, before) > 0);
	}
	cluster_node_id = 0;
	cluster_scn_shmem_init();
}

/* Use the allocator's real atomic clock and a later malformed page in the batch. */
static void
check_invalid_predecessor(SCN valid, SCN invalid)
{
	PGAlignedBlock pages[2], original_pages[2];
	RfPageProducerComponentV1 entries[2];
	RfPageProducerBatchV1 batch, original_batch;
	SCN clock = cluster_scn_current();
	uint64 bumps = cluster_scn_observe_bump_count();

	page_clock_component(&entries[0], &pages[0], 0, valid);
	page_clock_component(&entries[1], &pages[1], 1, invalid);
	memcpy(original_pages, pages, sizeof(pages));
	memset(&original_batch, 0x5a, sizeof(original_batch));
	memcpy(&batch, &original_batch, sizeof(batch));

	UT_ASSERT(!rf_page_producer_prepare_v1(entries, 2, &batch));
	UT_ASSERT_EQ(cluster_scn_current(), clock);
	UT_ASSERT_EQ(cluster_scn_observe_bump_count(), bumps);
	UT_ASSERT(memcmp(&batch, &original_batch, sizeof(batch)) == 0);
	UT_ASSERT(memcmp(pages, original_pages, sizeof(pages)) == 0);
}

UT_TEST(test_invalid_present_predecessor_preserves_batch_and_clock)
{
	uint64 ahead = scn_local(cluster_scn_current()) + 100;
	SCN reserved = (SCN)128 << SCN_NODE_ID_SHIFT;

	check_invalid_predecessor(scn_encode(0, ahead), reserved | (ahead + 1));
	check_invalid_predecessor(scn_encode(0, ahead), reserved | 1);
	check_invalid_predecessor(scn_encode(0, ahead), scn_encode(1, 0));
}

/* Feed the two WAL streams in either order and run Startup's clock consumer. */
UT_TEST(test_replayed_clock_covers_all_origins)
{
	ClusterColdParticipantV1 parts[2] = { 0 };
	const SCN scns[] = { scn_encode(0, 500), scn_encode(1, 100) };
	ClusterColdRecordV1 record = { 0 };

	for (int i = 0; i < 2; i++) {
		parts[i].thread_id = i + 1;
		parts[i].timeline = 1;
		parts[i].owner_incarnation = 11 + i;
		parts[i].physical_lower = parts[i].native_redo = 0x1000;
		parts[i].tail_end = 0x1100;
	}
	record.prev_rec_ptr = 0xfc0;
	record.read_rec_ptr = 0x1000;
	record.end_rec_ptr = 0x1100;
	record.rmid = RM_XLOG_ID;
	record.record_crc = 1;
	for (int founder = 0; founder < 2; founder++) {
		ClusterColdPlanV1 *plan = NULL;
		SCN maximum;

		cluster_node_id = founder;
		cluster_scn_shmem_init();
		UT_ASSERT(scn_local(cluster_scn_current()) < 500);
		UT_ASSERT_EQ(cluster_cold_plan_create_v1(parts, 2, 1024 * 1024, &plan), CLUSTER_COLD_OK);
		for (int i = 0; i < 2; i++) {
			int participant = (founder + i) % 2;

			record.scn = scns[participant];
			UT_ASSERT_EQ(cluster_cold_plan_feed_v1(plan, participant, &record), CLUSTER_COLD_OK);
		}
		maximum = cluster_cold_plan_max_scn_v1(plan);
		cluster_scn_recovery_replay_observe(maximum);
		UT_ASSERT_EQ(maximum, scns[0]);
		UT_ASSERT(scn_local(cluster_scn_current()) >= 500);
		cluster_cold_plan_destroy_v1(&plan);
	}
}

/* The fence leaves below only need a stable handle for this episode. */
struct ClusterRecoveryFencePlan {
	int unused;
};

struct ClusterColdTypedReplay;
static void cluster_typed_replay_publish(struct ClusterColdTypedReplay *rep,
										 const ClusterColdReplayResultV1 *result);

static struct XLogRecoveryCtlData *XLogRecoveryCtl;
#include "test_cluster_scn_finish.inc"

static unsigned finish_publishes;
static SCN clock_at_publish;
static bool sample_clock;

static void
cluster_typed_replay_publish(ClusterColdTypedReplay *rep, const ClusterColdReplayResultV1 *result)
{
	finish_publishes++;
	if (sample_clock)
		clock_at_publish = cluster_scn_current();
}

/* History-only replay has no own-stream progress to update under the spinlock. */
int
s_lock(volatile slock_t *lock, const char *file, int line, const char *func)
{
	abort();
}

bool
cluster_recovery_merge_fence_plan_revalidate_nowait(ClusterRecoveryFencePlan *plan)
{
	return true;
}

bool
cluster_recovery_merge_fence_plan_release_serial(ClusterRecoveryFencePlan *plan)
{
	return true;
}

void
cluster_recovery_merge_fence_plan_destroy(ClusterRecoveryFencePlan **plan)
{
	*plan = NULL;
}

void
cluster_write_fence_note_external_publish_gate_blocked(void)
{
	abort();
}

static bool
unexpected_history_page(void *arg, const RfPageIdentityV1 *page, ClusterColdDataV1 *out)
{
	abort();
}

/* Two history-only sources, both fully fed and sealed before Startup's finish. */
static void
check_finish(SCN first, SCN second, bool reverse, int expected_level)
{
	ClusterColdParticipantV1 parts[2] = { 0 };
	ClusterColdRecordV1 record = { 0 };
	ClusterColdTypedV1 typed = { 0 };
	ClusterRecoveryFencePlan fence_storage = { 0 };
	ClusterRecoveryFencePlan *fence = &fence_storage;
	ClusterColdTypedReplay rep = { .typed = &typed, .fence_plan = &fence };
	ClusterColdReplayResultV1 result = { 0 };

	for (int i = 0; i < 2; i++) {
		parts[i].thread_id = i + 1;
		parts[i].timeline = 1;
		parts[i].owner_incarnation = 11 + i;
		parts[i].physical_lower = 0x1000;
		parts[i].native_redo = parts[i].tail_end = 0x1100;
	}
	UT_ASSERT_EQ(cluster_cold_plan_create_v1(parts, 2, 1024 * 1024, &typed.plan), CLUSTER_COLD_OK);
	record.prev_rec_ptr = 0xfc0;
	record.read_rec_ptr = 0x1000;
	record.end_rec_ptr = 0x1100;
	record.rmid = RM_XLOG_ID;
	record.record_crc = 1;
	for (int i = 0; i < 2; i++) {
		int participant = reverse ? 1 - i : i;

		record.scn = participant == 0 ? first : second;
		UT_ASSERT_EQ(cluster_cold_plan_feed_v1(typed.plan, participant, &record), CLUSTER_COLD_OK);
	}
	UT_ASSERT_EQ(cluster_cold_plan_seal_v1(typed.plan, unexpected_history_page, NULL, NULL),
				 CLUSTER_COLD_OK);

	finish_publishes = 0;
	clock_at_publish = InvalidScn;
	testing_finish = true;
	finish_level = 0;
	if (setjmp(finish_failure) == 0)
		cluster_typed_replay_finish(&rep, &result);
	testing_finish = false;
	UT_ASSERT_EQ(finish_level, expected_level);
	UT_ASSERT_EQ(finish_publishes, expected_level == 0 ? 1 : 0);
	if (expected_level == 0 && sample_clock) {
		UT_ASSERT(scn_local(clock_at_publish) >= scn_local(first));
		UT_ASSERT(scn_local(clock_at_publish) >= scn_local(second));
	}
	cluster_cold_plan_destroy_v1(&typed.plan);
}

UT_TEST(test_finish_before_clock_attach)
{
	check_finish(0, 0, false, 0);
	check_finish(scn_encode(1, 500), 0, false, FATAL);
}

UT_TEST(test_finish_refuses_exhausted_peak_in_either_order)
{
	for (int reverse = 0; reverse < 2; reverse++)
		check_finish(scn_encode(0, SCN_MAX_LOCAL), scn_encode(1, 500), reverse, FATAL);
}

UT_TEST(test_finish_requires_usable_clock_for_nonzero_peak)
{
	cluster_enabled = false;
	check_finish(scn_encode(1, 800), 0, false, FATAL);
	cluster_enabled = true;
}

UT_TEST(test_finish_rejects_unusable_peak_encodings)
{
	SCN before = cluster_scn_current();

	check_finish(((SCN)128 << SCN_NODE_ID_SHIFT) | 800, 0, false, FATAL);
	check_finish(scn_encode(1, 0), 0, false, FATAL);
	check_finish(scn_encode(1, SCN_WRAP_PANIC_THRESHOLD - 1), 0, false, FATAL);
	UT_ASSERT_EQ(cluster_scn_current(), before);
}

UT_TEST(test_finish_requires_readable_local_clock)
{
	/* An attached clock without a local node can observe, but cannot report coverage. */
	cluster_node_id = -1;
	cluster_scn_shmem_init();
	check_finish(scn_encode(1, 500), 0, false, FATAL);
	UT_ASSERT_EQ(cluster_scn_current(), InvalidScn);
	cluster_node_id = 0;
	cluster_scn_shmem_init();
}

UT_TEST(test_finish_clock_covers_peak_at_publication)
{
	sample_clock = true;
	for (int reverse = 0; reverse < 2; reverse++) {
		SCN peak = scn_encode(0, scn_local(cluster_scn_current()) + 500);

		check_finish(peak, scn_encode(1, 100), reverse, 0);
	}
	sample_clock = false;
}

int
main(void)
{
	UT_PLAN(60);
	UT_RUN(test_finish_before_clock_attach);
	UT_RUN(test_unadmitted_scn_does_not_create_initdb_authority);

	/* Stage 1.4 stub (5) */
	UT_RUN(test_scn_typedef_size_is_8_bytes);
	UT_RUN(test_invalid_scn_is_zero);
	UT_RUN(test_scn_valid_macro_rejects_zero);
	UT_RUN(test_scn_valid_macro_accepts_nonzero);
	UT_RUN(test_scn_format_macro_produces_nonempty_string);

	/* Spec-1.15 encoding layer (15) */
	UT_RUN(test_scn_bit_layout_invariants);
	UT_RUN(test_scn_node_id_valid_three_segments);
	UT_RUN(test_scn_encode_roundtrip);
	UT_RUN(test_scn_encode_node_id_in_high_byte);
	UT_RUN(test_scn_local_extraction_masks_high_bits);
	UT_RUN(test_scn_wraparound_thresholds);
	UT_RUN(test_scn_time_cmp_uses_local_only);
	UT_RUN(test_scn_total_cmp_local_first_then_node);
	UT_RUN(test_scn_recovery_cmp_three_level_tiebreak);
	UT_RUN(test_scn_total_cmp_invariant_no_raw_uint64_wins);
	UT_RUN(test_scn_invalid_remains_zero_under_encoding);
	UT_RUN(test_scn_node_id_extracts_unsigned_byte);
	UT_RUN(test_scn_time_predecessor_preserves_node_and_decrements_local);
	UT_RUN(test_scn_time_predecessor_rejects_local_zero);
	UT_RUN(test_scn_time_predecessor_rejects_reserved_node);

	/* Spec-1.16 commit/abort + observe Lamport hook symbols (5) */
	UT_RUN(test_spec116_advance_for_commit_linkable);
	UT_RUN(test_spec116_advance_for_abort_linkable);
	UT_RUN(test_spec116_commit_advance_count_linkable);
	UT_RUN(test_spec116_abort_advance_count_linkable);
	UT_RUN(test_spec116_observe_bump_count_linkable);

	/* spec-6.4 ADG pending-commit barrier hooks (5). */
	UT_RUN(test_spec64_adg_pending_accessors_linkable);
	UT_RUN(test_spec64_adg_pending_register_and_clear_real_behavior);
	UT_RUN(test_spec64_adg_pending_disabled_does_not_register);
	UT_RUN(test_spec64_adg_pending_abort_cleanup_real_behavior);
	UT_RUN(test_spec64_adg_thread_safe_uses_min_pending_predecessor);

	/* Spec-1.17 BOC tick + accessor symbols (4) */
	UT_RUN(test_spec117_boc_tick_linkable);
	UT_RUN(test_spec117_boc_sweep_count_linkable);
	UT_RUN(test_spec117_boc_pending_at_last_sweep_linkable);
	UT_RUN(test_spec117_boc_max_batch_size_linkable);

	/* Spec-1.18 WAL xl_scn + replay observe wrapper (2) */
	UT_RUN(test_spec118_recovery_replay_observe_linkable);
	UT_RUN(test_spec118_xl_xact_scn_size_is_8_bytes);

	/* Spec-2.9 D4 BOC broadcast skeleton tests (3) — T-scn-13a/b/d.
	 * T-scn-13c is a code-review invariant (handler does NOT call
	 * cluster_scn_observe); see comment block above for rationale. */
	UT_RUN(test_spec29_boc_broadcast_handler_linkable);
	UT_RUN(test_spec29_boc_broadcast_handler_payload_zero_invariant);
	UT_RUN(test_spec29_boc_broadcast_msg_type_enum_value);

	/* Spec-2.10 D6 BOC piggyback observability skeleton (2) — T-scn-14a/c.
	 * T-scn-14b/14 sizeof/14 offsetof 删除 per v0.2 P2 scope 收紧;真 GUC
	 * default 验证移到 D7 TAP 101 via SHOW cluster.boc_sweep_interval_ms. */
	UT_RUN(test_spec210_boc_broadcast_fanout_count_linkable);
	UT_RUN(test_spec210_scn_shmem_size_smoke);

	/* Spec-2.11 D6 commit_scn cross-instance lookup skeleton (4) —
	 * T-scn-15 a/b/c/d.  c 真行为验证 per Q4.3 user 修正(read counter
	 * → call → assert DEFER + sentinel unchanged + counter +1);依赖
	 * P1.2 ShmemInitStruct stub 扩展(static scn_buf + 首次 *foundPtr
	 * = false → cluster_scn_shmem_init zero loop → cluster_scn_state
	 * 真指向 valid buffer → atomic ops 真生效)。 */
	UT_RUN(test_spec211_commit_lookup_remote_linkable);
	UT_RUN(test_spec211_lookup_result_enum_invariant);
	UT_RUN(test_spec211_lookup_stub_real_behavior);
	UT_RUN(test_spec211_commit_lookup_defer_count_linkable);

	/* spec-2.12 D6 SCN convergence boundary verification (5) — T-scn-16
	 * b/c/d/e:  2 accessor linkable + single observe real behavior +
	 * max_gap update via 可控 test_clock_us + 显式递增 remote SCN (P2.1
	 * fix:cluster_scn_observe lock-free CAS only bumps when cur > remote
	 * 不成立).  T-scn-16a (GUC default) 真验证移到 TAP 102 L3 SHOW parse
	 * (spec-2.11 P1.2 lesson:stub-GUC == stub-value 在 unit 测无意义). */
	UT_RUN(test_spec212_last_observe_at_accessor_linkable);
	UT_RUN(test_spec212_observed_max_observe_gap_accessor_linkable);
	UT_RUN(test_spec212_single_observe_real_behavior);
	UT_RUN(test_spec212_max_gap_update_ascending_remote_scn);

	use_page_clocks = true;
	UT_RUN(test_page_clock_covers_all_predecessors);
	UT_RUN(test_page_clock_three_round_trips);
	UT_RUN(test_replayed_clock_covers_all_origins);
	UT_RUN(test_invalid_present_predecessor_preserves_batch_and_clock);
	UT_RUN(test_finish_refuses_exhausted_peak_in_either_order);
	UT_RUN(test_finish_requires_usable_clock_for_nonzero_peak);
	UT_RUN(test_finish_rejects_unusable_peak_encodings);
	UT_RUN(test_finish_requires_readable_local_clock);
	UT_RUN(test_finish_clock_covers_peak_at_publication);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

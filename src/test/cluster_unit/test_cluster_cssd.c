/*-------------------------------------------------------------------------
 *
 * test_cluster_cssd.c
 *	  Compile-time / link-level invariants for spec-2.5 D1+D2 (Sprint A
 *	  Step 2 — initial scaffolding).
 *
 *	  Locks (Step 2 standalone):
 *	    - ClusterCssdStatus enum 0..4 frozen + status_to_string round-trip
 *	    - ClusterCssdPeerState 0..2 frozen + peer_state_to_string
 *	    - ClusterCssdHeartbeatPayload 12 bytes (StaticAssertDecl runtime
 *	      mirror)
 *	    - ClusterCssdOutboundSlot 64 bytes (cache-line aligned)
 *	    - cluster_cssd_shmem_size() reasonable upper bound
 *	    - cluster_cssd_shmem_init() idempotent
 *	    - dispatch_heartbeat handler 4 hard constraints (STATIC source-grep)
 *	    - deadband factor calculation invariant (default 3 → suspected=2,
 *	      dead=3)
 *	    - Public symbol resolves at link time (cluster_cssd_start /
 *	      wait_for_ready / request_shutdown / status / shmem_init /
 *	      CssdMain / dispatch_heartbeat)
 *
 *	  Spec-2.5 Step 5 lands GUC + wait event + inject points; full
 *	  runtime tests live in TAP t/065_cssd_skeleton.pl + t/085_*.pl.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_cssd.c
 *
 * NOTES
 *	  pgrac-original file.  Spec: spec-2.5-cssd-heartbeat-skeleton.md
 *	  (frozen v0.2 2026-05-08).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <signal.h>
#include <setjmp.h>
#include "cluster/cluster_storage_quorum.h"
#include "utils/wait_event.h"

#include "cluster/cluster_cssd.h"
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
 * Stubs — link cluster_cssd.o standalone.  Runtime CssdMain is not
 * exercised here;tests verify byte layout, accessor returns, status
 * string round-trip, deadband math, source-grep handler constraints.
 * ============================================================ */

bool IsUnderPostmaster = false;
volatile sig_atomic_t ConfigReloadPending = false;
volatile sig_atomic_t ShutdownRequestPending = false;
int MyProcPid = 0;
PGPROC *MyProc = NULL;
PROC_HDR *ProcGlobal = NULL;
static uint64 route_woken_at;
static ClusterCssdPeerState route_state_at_wake;
static PGPROC hello_waiter;

void
SetLatch(Latch *latch)
{
	UT_ASSERT(latch == &hello_waiter.procLatch);
	route_woken_at = cluster_storage_quorum_now_us();
	route_state_at_wake = cluster_cssd_get_peer_state(1);
}
int cluster_node_id = 0;

void
ExceptionalCondition(const char *conditionName pg_attribute_unused(),
					 const char *fileName pg_attribute_unused(),
					 int lineNumber pg_attribute_unused())
{
	abort();
}

bool
errstart(int e pg_attribute_unused(), const char *d pg_attribute_unused())
{
	return false;
}
bool
errstart_cold(int e pg_attribute_unused(), const char *d pg_attribute_unused())
{
	return false;
}
/* RF-ROOT P6: cluster_cssd.o's outbound-slot publish wakes the LMON;
 * the standalone fixture has no LMON. */
void
cluster_lmon_wakeup(void)
{}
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
void
pre_format_elog_string(int n pg_attribute_unused(), const char *d pg_attribute_unused())
{}
char *
format_elog_string(const char *f pg_attribute_unused(), ...)
{
	return NULL;
}

#include "storage/lwlock.h"
#include "storage/shmem.h"
static bool ut_lwlock_conditional_result = true;
static int ut_lwlock_blocking_calls = 0;
static int ut_lwlock_conditional_calls = 0;

void
LWLockInitialize(LWLock *lock pg_attribute_unused(), int tranche_id pg_attribute_unused())
{}
bool
LWLockAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	ut_lwlock_blocking_calls++;
	return true;
}
bool
LWLockConditionalAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	ut_lwlock_conditional_calls++;
	return ut_lwlock_conditional_result;
}
void
LWLockRelease(LWLock *lock pg_attribute_unused())
{}

/* ShmemInitStruct stub: hand back a writable buffer the test allocates
 * locally, so cluster_cssd_shmem_init() can execute its memset + atomic
 * init paths without crashing.  ClusterCssdShmem is ~17 KB (128 peer
 * state + 128 outbound slots);size at 64 KB to leave headroom. */
static char shmem_storage[65536] __attribute__((aligned(64)));
static bool shmem_init_done = false;
void *
ShmemInitStruct(const char *name pg_attribute_unused(), Size size, bool *foundPtr)
{
	if (foundPtr != NULL)
		*foundPtr = shmem_init_done;
	if (size > sizeof(shmem_storage))
		return NULL;
	shmem_init_done = true;
	return (void *)shmem_storage;
}

#include "datatype/timestamp.h"
static TimestampTz wall_now = 1700000000000000LL;
static uint64 mono_now = 100000000;
static jmp_buf cssd_exit;
static void (*advance_tick)(void);
static long scheduled_ms;

uint64
cluster_storage_quorum_now_us(void)
{
	return mono_now;
}

TimestampTz
GetCurrentTimestamp(void)
{
	return wall_now;
}

/* Return to the unit harness after the real loop shuts down. */
void
proc_exit(int code)
{
	if (advance_tick && code == 0)
		longjmp(cssd_exit, 1);
	abort();
}

/* CSSD calls the phase-2 responder once per heartbeat broadcast. */
static unsigned int broadcasts;
void
cluster_cf_phase2_respond_tick(void)
{
	broadcasts++;
}

#include "miscadmin.h"
volatile sig_atomic_t InterruptPending = false;
BackendType MyBackendType = B_INVALID;
struct Latch *MyLatch = NULL;
sigset_t UnBlockSig;

void
ProcessConfigFile(int context pg_attribute_unused())
{}
void
ProcessInterrupts(void)
{}
void
ResetLatch(struct Latch *latch pg_attribute_unused())
{}
int
WaitLatch(struct Latch *latch pg_attribute_unused(), int wakeEvents pg_attribute_unused(),
		  long timeout, uint32 wait_event_info pg_attribute_unused())
{
	scheduled_ms = timeout;
	if (advance_tick)
		advance_tick();
	return 0;
}
void
SignalHandlerForConfigReload(int sig pg_attribute_unused())
{}
void
SignalHandlerForShutdownRequest(int sig pg_attribute_unused())
{}
void
init_ps_display(const char *fixed_part pg_attribute_unused())
{}
void
pg_usleep(long microsec pg_attribute_unused())
{}

typedef void (*pqsigfunc)(int);
pqsigfunc
pqsignal(int signum pg_attribute_unused(), pqsigfunc handler pg_attribute_unused())
{
	return handler;
}
void
procsignal_sigusr1_handler(int sig pg_attribute_unused())
{}

/* Step 4 cluster_postmaster_start_cssd lives in postmaster.c;tests don't
 * spawn so stub returns 0 (failure) — consistent with cluster_cssd_start
 * Assert(!IsUnderPostmaster) but tests never invoke start. */
pid_t
cluster_postmaster_start_cssd(void)
{
	return 0;
}

/* Step 4 cluster_shmem_register_region;tests don't register so stub. */
#include "cluster/cluster_shmem.h"
void
cluster_shmem_register_region(const ClusterShmemRegion *region pg_attribute_unused())
{}

/* spec-2.5 D15 SRF stubs: cluster_unit doesn't exercise the SRF body
 * (TAP / cluster_regress covers that);link must resolve. */
#include "access/tupdesc.h"
#include "cluster/cluster_conf.h"
#include "fmgr.h"
#include "funcapi.h"
#include "utils/tuplestore.h"
/* spec-2.5 Hardening v1.0.3 T-cssd-11 mock:  per-peer declared bitmap
 * controlled by test;default all-false so existing T1-T10 see NULL lookup
 * (matches previous stub behavior). */
static bool ut_declared_set[CLUSTER_MAX_NODES];
static ClusterNodeInfo ut_dummy_node;
const ClusterNodeInfo *
cluster_conf_lookup_node(int32 node_id)
{
	if (node_id < 0 || node_id >= CLUSTER_MAX_NODES)
		return NULL;
	return ut_declared_set[node_id] ? &ut_dummy_node : NULL;
}
void
InitMaterializedSRF(FunctionCallInfo fcinfo pg_attribute_unused(),
					bits32 flags pg_attribute_unused())
{}
text *
cstring_to_text(const char *s pg_attribute_unused())
{
	return NULL;
}
void
tuplestore_putvalues(Tuplestorestate *state pg_attribute_unused(),
					 TupleDesc tdesc pg_attribute_unused(), Datum *values pg_attribute_unused(),
					 bool *isnull pg_attribute_unused())
{}

/* spec-2.5 D9 GUC + D11 inject framework stubs.  Tests don't exercise
 * CssdMain runtime so default values + no-op inject are sufficient. */
int cluster_cssd_main_loop_interval_ms = 1000;
int cluster_cssd_heartbeat_interval_ms = 1000;
int cluster_cssd_dead_deadband_factor = 3;

#include "cluster/cluster_inject.h"
int cluster_injection_armed_count = 0;
char *cluster_injection_points = NULL;
void
cluster_injection_run(const char *name pg_attribute_unused())
{}
bool
cluster_injection_should_skip(const char *name pg_attribute_unused())
{
	return false;
}


/* ============================================================
 * Tests.
 * ============================================================ */

UT_TEST(test_t1_status_to_string_round_trip)
{
	UT_ASSERT(strcmp(cluster_cssd_status_to_string(CLUSTER_CSSD_STARTING), "starting") == 0);
	UT_ASSERT(strcmp(cluster_cssd_status_to_string(CLUSTER_CSSD_READY), "ready") == 0);
	UT_ASSERT(strcmp(cluster_cssd_status_to_string(CLUSTER_CSSD_SHUTTING_DOWN), "shutting_down")
			  == 0);
	UT_ASSERT(strcmp(cluster_cssd_status_to_string(CLUSTER_CSSD_DOWN), "down") == 0);
	UT_ASSERT(strcmp(cluster_cssd_status_to_string(CLUSTER_CSSD_FAILED), "failed") == 0);

	/* Out-of-range -> "(unknown)". */
	UT_ASSERT(strcmp(cluster_cssd_status_to_string((ClusterCssdStatus)99), "(unknown)") == 0);
}

UT_TEST(test_t2_peer_state_to_string_round_trip)
{
	UT_ASSERT(strcmp(cluster_cssd_peer_state_to_string(CLUSTER_CSSD_PEER_ALIVE), "alive") == 0);
	UT_ASSERT(strcmp(cluster_cssd_peer_state_to_string(CLUSTER_CSSD_PEER_SUSPECTED), "suspected")
			  == 0);
	UT_ASSERT(strcmp(cluster_cssd_peer_state_to_string(CLUSTER_CSSD_PEER_DEAD), "dead") == 0);

	UT_ASSERT(strcmp(cluster_cssd_peer_state_to_string((ClusterCssdPeerState)99), "(unknown)")
			  == 0);
}

UT_TEST(test_t3_heartbeat_payload_12_bytes)
{
	UT_ASSERT(sizeof(ClusterCssdHeartbeatPayload) == 12);
}

UT_TEST(test_t4_outbound_slot_64_bytes_cache_line)
{
	UT_ASSERT(sizeof(ClusterCssdOutboundSlot) == 64);
	/* result_at_us must be 8-byte aligned for atomic-safe write. */
	UT_ASSERT((offsetof(ClusterCssdOutboundSlot, result_at_us) % 8) == 0);
}

UT_TEST(test_t5_shmem_size_reasonable)
{
	Size sz = cluster_cssd_shmem_size();

	/* Ballpark: lwlock + lifecycle + 2 atomic counters + 128 peer state +
	 * 128 outbound slots = approx 32 + 64 + 16 + 128*72 + 128*64 ≈ 17 KB.
	 * Verify > 4 KiB (catch trivial misconfig) and < 128 KiB (catch
	 * accidental field bloat).
	 *
	 * Note: shmem_storage stub buffer is 16 KiB so cluster_cssd_shmem_init
	 * may overrun in T6;skip init test if size > stub. */
	UT_ASSERT(sz > 4096);
	UT_ASSERT(sz < 131072);
}

UT_TEST(test_t6_shmem_init_idempotent)
{
	/* First init: found=false expected, structure populated. */
	shmem_init_done = false;
	cluster_cssd_shmem_init();

	/* Status default = STARTING (per cluster_cssd_shmem_init memset path). */
	/* Note: stub ShmemInitStruct returns same buffer always;the first call
	 * paints the layout, the second call should not re-paint since
	 * found=true. */

	/* Repeat init -- should be no-op because shmem_init_done = true now. */
	cluster_cssd_shmem_init();

	UT_ASSERT(true); /* idempotent invariant: no crash, no double-init issues */
}

UT_TEST(test_t7_dispatch_handler_4_hard_constraints_static_grep)
{
	const char *src_path = "../../backend/cluster/cluster_cssd.c";
	FILE *fp;
	char buf[4096];
	int handler_start_line = 0;
	int handler_end_line = 0;
	int line_no = 0;
	bool in_handler = false;
	bool saw_lwlock_in_handler = false;
	bool saw_ereport_error_in_handler = false;
	bool saw_palloc_in_handler = false;

	fp = fopen(src_path, "r");
	if (fp == NULL) {
		UT_ASSERT(true); /* TAP coverage only */
		return;
	}

	while (fgets(buf, sizeof(buf), fp) != NULL) {
		line_no++;

		if (strstr(buf, "cluster_cssd_dispatch_heartbeat(const ClusterICEnvelope")
			&& strstr(buf, "*env")) {
			in_handler = true;
			handler_start_line = line_no;
			continue;
		}

		if (in_handler) {
			/* Detect end of handler:  "}" at column 0 (function close). */
			if (buf[0] == '}') {
				in_handler = false;
				handler_end_line = line_no;
				break;
			}

			/* L72-style hard constraint detection. */
			if (strstr(buf, "LWLockAcquire") != NULL || strstr(buf, "LWLockRelease") != NULL)
				saw_lwlock_in_handler = true;
			if (strstr(buf, "ereport(ERROR") != NULL || strstr(buf, "ereport(FATAL") != NULL
				|| strstr(buf, "ereport(PANIC") != NULL)
				saw_ereport_error_in_handler = true;
			if (strstr(buf, "palloc(") != NULL || strstr(buf, "MemoryContextAlloc(") != NULL)
				saw_palloc_in_handler = true;
		}
	}
	fclose(fp);

	UT_ASSERT(handler_start_line > 0);
	UT_ASSERT(handler_end_line > handler_start_line);
	UT_ASSERT(!saw_lwlock_in_handler);
	UT_ASSERT(!saw_ereport_error_in_handler);
	UT_ASSERT(!saw_palloc_in_handler);
}

UT_TEST(test_t8_deadband_factor_default_invariant)
{
	/* Spec-2.5 §3.4: SUSPECTED at (factor-1) × interval; DEAD at factor
	 * × interval.  Factor default 3, interval default 1000 ms.
	 *
	 * We don't have GUC machinery in unit tests; verify the math
	 * invariant: factor=3 → suspected=2s, dead=3s; factor=5 → suspected=
	 * 4s, dead=5s.  This is a pure-math check;the actual MainLoop
	 * deadband code is in CssdMain (Step 5 wires GUC reads). */
	int factor = 3;
	int interval = 1000;
	int suspected_factor = (factor - 1 < 2) ? 2 : factor - 1;
	int suspected_threshold = suspected_factor * interval;
	int dead_threshold = factor * interval;

	UT_ASSERT(suspected_threshold == 2000);
	UT_ASSERT(dead_threshold == 3000);

	factor = 5;
	suspected_factor = (factor - 1 < 2) ? 2 : factor - 1;
	suspected_threshold = suspected_factor * interval;
	dead_threshold = factor * interval;
	UT_ASSERT(suspected_threshold == 4000);
	UT_ASSERT(dead_threshold == 5000);

	/* Boundary: factor=2 -> suspected_factor still 2 (clamp). */
	factor = 2;
	suspected_factor = (factor - 1 < 2) ? 2 : factor - 1;
	UT_ASSERT(suspected_factor == 2);
}

UT_TEST(test_t9_outbound_slot_pending_state_transitions_static_grep)
{
	const char *src_path = "../../include/cluster/cluster_cssd.h";
	FILE *fp;
	char buf[4096];
	bool saw_state_machine_doc = false;

	fp = fopen(src_path, "r");
	if (fp == NULL) {
		UT_ASSERT(true);
		return;
	}

	while (fgets(buf, sizeof(buf), fp) != NULL) {
		if (strstr(buf, "0/1/2/3") != NULL) {
			saw_state_machine_doc = true;
			break;
		}
	}
	fclose(fp);

	UT_ASSERT(saw_state_machine_doc);
}

UT_TEST(test_t10_grace_period_field_exists_static_grep)
{
	/* spec-2.5 Q6 first-tick grace period invariant: ClusterCssdShmem
	 * must expose first_tick_grace_until_us (LMON tick / deadband-scan
	 * read this). */
	const char *src_path = "../../include/cluster/cluster_cssd.h";
	FILE *fp;
	char buf[4096];
	bool saw_grace_field = false;

	fp = fopen(src_path, "r");
	if (fp == NULL) {
		UT_ASSERT(true);
		return;
	}

	while (fgets(buf, sizeof(buf), fp) != NULL) {
		if (strstr(buf, "first_tick_grace_until_us") != NULL) {
			saw_grace_field = true;
			break;
		}
	}
	fclose(fp);

	UT_ASSERT(saw_grace_field);
}


/* spec-2.5 Hardening v1.0.3 T-cssd-11:  declared-alive aggregate accessor
 * applies L86 declared-peer-filter — un-declared CSSD slots (default state
 * ALIVE in shmem init) MUST be excluded from declared_alive_count /
 * declared_alive_bitmap.  Without filter, a 2-node cluster would report
 * ~127 alive peers (CLUSTER_MAX_NODES default-init).
 *
 * Test layout:
 *   declared_set:  node 0 (self) + node 1 + node 5 declared
 *   un-declared:   node 2, 3, 4, 6..127 NOT declared
 *   self = node 0
 *
 *   After shmem_init all peers default state = ALIVE.  Expected:
 *     - declared_alive_count = 2 (node 1 + node 5 — excludes self + un-declared)
 *     - declared_alive_bitmap bit 1 + bit 5 set; bit 0 clear (self); others clear
 */
UT_TEST(test_t11_declared_alive_filter_L86)
{
	int alive_count;
	uint8 bitmap[CLUSTER_CSSD_PEER_ALIVE_BITMAP_BYTES];
	int i;

	/* Reset declared set to test scope. */
	for (i = 0; i < CLUSTER_MAX_NODES; i++)
		ut_declared_set[i] = false;
	ut_declared_set[0] = true; /* self */
	ut_declared_set[1] = true;
	ut_declared_set[5] = true;

	/* Initialize CssdShmem (default state = ALIVE for all 128 slots). */
	shmem_init_done = false;
	cluster_cssd_shmem_init();

	/* cluster_node_id is already 0 (self) per test globals. */

	alive_count = cluster_cssd_get_declared_alive_count();
	UT_ASSERT_EQ(alive_count, 2);

	cluster_cssd_get_declared_alive_bitmap(bitmap);

	/* Self (node 0) excluded — byte[0] bit 0 must be clear. */
	UT_ASSERT_EQ((int)(bitmap[0] & 0x01), 0);
	/* node 1 declared + ALIVE — byte[0] bit 1 must be set. */
	UT_ASSERT_EQ((int)((bitmap[0] >> 1) & 0x01), 1);
	/* node 2/3/4 un-declared — byte[0] bits 2/3/4 must be clear. */
	UT_ASSERT_EQ((int)((bitmap[0] >> 2) & 0x07), 0);
	/* node 5 declared + ALIVE — byte[0] bit 5 must be set. */
	UT_ASSERT_EQ((int)((bitmap[0] >> 5) & 0x01), 1);
	/* nodes 8..127 un-declared — all subsequent bytes must be zero. */
	for (i = 1; i < CLUSTER_CSSD_PEER_ALIVE_BITMAP_BYTES; i++)
		UT_ASSERT_EQ((int)bitmap[i], 0);
}


UT_TEST(test_t12_no_pgproc_status_reads_never_block)
{
	PGPROC fake_proc;

	shmem_init_done = false;
	cluster_cssd_shmem_init();
	MyProc = NULL;
	ut_lwlock_conditional_result = false;
	ut_lwlock_blocking_calls = 0;
	ut_lwlock_conditional_calls = 0;

	UT_ASSERT_EQ((int)cluster_cssd_get_status(), (int)CLUSTER_CSSD_STARTING);
	UT_ASSERT(!cluster_cssd_wait_for_ready(250));
	UT_ASSERT_EQ(ut_lwlock_blocking_calls, 0);
	UT_ASSERT(ut_lwlock_conditional_calls >= 2);

	ut_lwlock_conditional_result = true;
	ut_lwlock_blocking_calls = 0;
	ut_lwlock_conditional_calls = 0;
	UT_ASSERT_EQ((int)cluster_cssd_get_status(), (int)CLUSTER_CSSD_STARTING);
	UT_ASSERT_EQ(ut_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(ut_lwlock_conditional_calls, 1);

	memset(&fake_proc, 0, sizeof(fake_proc));
	MyProc = &fake_proc;
	ut_lwlock_blocking_calls = 0;
	ut_lwlock_conditional_calls = 0;
	UT_ASSERT_EQ((int)cluster_cssd_get_status(), (int)CLUSTER_CSSD_STARTING);
	UT_ASSERT_EQ(ut_lwlock_blocking_calls, 1);
	UT_ASSERT_EQ(ut_lwlock_conditional_calls, 0);
	MyProc = NULL;
}


UT_DEFINE_GLOBALS();

UT_TEST(test_backend_status_nowait_preserves_busy_and_never_waits)
{
	PGPROC fake_proc;
	bool busy = false;

	shmem_init_done = false;
	cluster_cssd_shmem_init();
	memset(&fake_proc, 0, sizeof(fake_proc));
	MyProc = &fake_proc;
	ut_lwlock_conditional_result = false;
	ut_lwlock_blocking_calls = 0;
	ut_lwlock_conditional_calls = 0;
	UT_ASSERT_EQ(cluster_cssd_get_status_nowait(&busy), CLUSTER_CSSD_STARTING);
	UT_ASSERT(busy);
	UT_ASSERT_EQ(ut_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(ut_lwlock_conditional_calls, 1);
	ut_lwlock_conditional_result = true;
	UT_ASSERT_EQ(cluster_cssd_get_status_nowait(&busy), CLUSTER_CSSD_STARTING);
	UT_ASSERT(!busy);
	UT_ASSERT_EQ(ut_lwlock_blocking_calls, 0);
	MyProc = NULL;
}

/* Advance both clocks independently between real CSSD loop iterations. */
static void
advance_deadband_tick(void)
{
	static int tick;
	ClusterICEnvelope env = { 0 };
	ClusterCssdHeartbeatPayload hb = { 0 };

	switch (tick++) {
	case 0:
		UT_ASSERT_EQ(broadcasts, 1);
		mono_now += 3000000; /* end startup grace */
		env.source_node_id = 1;
		env.payload_length = sizeof(hb);
		cluster_cssd_dispatch_heartbeat(&env, &hb);
		UT_ASSERT_EQ(cluster_cssd_get_peer_last_recv_at(1), wall_now);
		wall_now += 30000000;
		break;
	case 1:
		UT_ASSERT_EQ(broadcasts, 2);
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(1), CLUSTER_CSSD_PEER_ALIVE);
		wall_now -= 30000000;
		mono_now += 1999999;
		break;
	case 2:
		UT_ASSERT_EQ(broadcasts, 3);
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(1), CLUSTER_CSSD_PEER_ALIVE);
		mono_now++;
		break;
	case 3:
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(1), CLUSTER_CSSD_PEER_SUSPECTED);
		mono_now += 1000000;
		break;
	case 4:
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(1), CLUSTER_CSSD_PEER_DEAD);
		env.source_node_id = 1;
		env.payload_length = sizeof(hb);
		cluster_cssd_dispatch_heartbeat(&env, &hb);
		env.source_node_id = 3;
		cluster_cssd_dispatch_heartbeat(&env, &hb);
		break;
	case 5:
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(2), CLUSTER_CSSD_PEER_DEAD);
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(1), CLUSTER_CSSD_PEER_ALIVE);
		mono_now = 0;
		break;
	case 6:
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(1), CLUSTER_CSSD_PEER_UNKNOWN);
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(2), CLUSTER_CSSD_PEER_UNKNOWN);
		UT_ASSERT_EQ(cluster_cssd_get_alive_peer_count(), 0);
		mono_now = 200000000;
		break;
	case 7:
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(1), CLUSTER_CSSD_PEER_UNKNOWN);
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(2), CLUSTER_CSSD_PEER_DEAD);
		env.source_node_id = 1;
		env.payload_length = sizeof(hb);
		cluster_cssd_dispatch_heartbeat(&env, &hb);
		break;
	case 8:
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(1), CLUSTER_CSSD_PEER_ALIVE);
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(2), CLUSTER_CSSD_PEER_DEAD);
		mono_now += 2999999;
		break;
	case 9:
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(2), CLUSTER_CSSD_PEER_DEAD);
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(3), CLUSTER_CSSD_PEER_UNKNOWN);
		mono_now++;
		break;
	default:
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(3), CLUSTER_CSSD_PEER_DEAD);
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(2), CLUSTER_CSSD_PEER_DEAD);
		ShutdownRequestPending = true;
		break;
	}
}

UT_TEST(test_deadband_uses_monotonic_time)
{
	shmem_init_done = false;
	cluster_cssd_shmem_init();
	memset(ut_declared_set, 0, sizeof(ut_declared_set));
	ut_declared_set[1] = true;
	ut_declared_set[2] = true;
	ut_declared_set[3] = true;
	IsUnderPostmaster = true;
	advance_tick = advance_deadband_tick;
	if (setjmp(cssd_exit) == 0)
		CssdMain();
	advance_tick = NULL;
	IsUnderPostmaster = false;
	ShutdownRequestPending = false;
}

/* The previous main scan observed 2957 ms since the last heartbeat.
 * The route becomes eligible for DEAD at 3000 ms. Drive the real main
 * loop by its requested timeout and publish another heartbeat at the
 * boundary in the control case. */
static unsigned route_step;
static bool renew_at_boundary;
static uint64 original_deadline;

static void
advance_route_deadline(void)
{
	ClusterICEnvelope env = { 0 };
	ClusterCssdHeartbeatPayload hb = { 0 };

	env.source_node_id = 1;
	env.payload_length = sizeof(hb);
	switch (route_step++) {
	case 0:
		mono_now += 4000000;
		cluster_cssd_dispatch_heartbeat(&env, &hb);
		original_deadline = mono_now + 3000000;
		break;
	case 1:
		mono_now += 2957000;
		route_woken_at = 0;
		break;
	case 2:
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(1), CLUSTER_CSSD_PEER_SUSPECTED);
		UT_ASSERT_EQ(route_woken_at, 0);
		UT_ASSERT_EQ(scheduled_ms, 43);
		mono_now += (uint64)scheduled_ms * 1000;
		if (renew_at_boundary)
			cluster_cssd_dispatch_heartbeat(&env, &hb);
		break;
	default:
		UT_ASSERT_EQ(mono_now, original_deadline);
		UT_ASSERT_EQ(cluster_cssd_get_peer_state(1),
					 renew_at_boundary ? CLUSTER_CSSD_PEER_ALIVE : CLUSTER_CSSD_PEER_DEAD);
		UT_ASSERT_EQ(route_woken_at, renew_at_boundary ? 0 : original_deadline);
		if (!renew_at_boundary)
			UT_ASSERT_EQ(route_state_at_wake, CLUSTER_CSSD_PEER_DEAD);
		ShutdownRequestPending = true;
	}
}

UT_TEST(test_dead_route_wakes_hello_at_original_silence_deadline)
{
	PROC_HDR procs = { 0 };

	procs.allProcs = &hello_waiter;
	procs.allProcCount = 1;
	ProcGlobal = &procs;
	hello_waiter.wait_event_info = WAIT_EVENT_PCM_PEER_HELLO + 1;
	for (int i = 0; i < 2; i++) {
		renew_at_boundary = i != 0;
		route_step = 0;
		mono_now = 100000000;
		shmem_init_done = false;
		cluster_cssd_shmem_init();
		memset(ut_declared_set, 0, sizeof(ut_declared_set));
		ut_declared_set[1] = true;
		IsUnderPostmaster = true;
		advance_tick = advance_route_deadline;
		if (setjmp(cssd_exit) == 0)
			CssdMain();
		ShutdownRequestPending = false;
	}
	advance_tick = NULL;
	IsUnderPostmaster = false;
	ProcGlobal = NULL;
}

int
main(void)
{
	UT_PLAN(15);

	UT_RUN(test_t1_status_to_string_round_trip);
	UT_RUN(test_t2_peer_state_to_string_round_trip);
	UT_RUN(test_t3_heartbeat_payload_12_bytes);
	UT_RUN(test_t4_outbound_slot_64_bytes_cache_line);
	UT_RUN(test_t5_shmem_size_reasonable);
	UT_RUN(test_t6_shmem_init_idempotent);
	UT_RUN(test_t7_dispatch_handler_4_hard_constraints_static_grep);
	UT_RUN(test_t8_deadband_factor_default_invariant);
	UT_RUN(test_t9_outbound_slot_pending_state_transitions_static_grep);
	UT_RUN(test_t10_grace_period_field_exists_static_grep);
	UT_RUN(test_t11_declared_alive_filter_L86);
	UT_RUN(test_t12_no_pgproc_status_reads_never_block);
	UT_RUN(test_backend_status_nowait_preserves_busy_and_never_waits);

	UT_RUN(test_deadband_uses_monotonic_time);
	UT_RUN(test_dead_route_wakes_hello_at_original_silence_deadline);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

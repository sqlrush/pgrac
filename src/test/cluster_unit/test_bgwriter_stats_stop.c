/*-------------------------------------------------------------------------
 *
 * test_bgwriter_stats_stop.c
 *	  Exercise background writer and checkpointer shutdown.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_bgwriter_stats_stop.c
 *
 * NOTES
 *	  The scheduler controls only when the two native loops receive their
 *	  latch. No sleeps or OS scheduling assumptions. Run each case in a
 *	  fresh child so the real assertion handler and signal status reach
 *	  the TAP parent.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "miscadmin.h"
#include "utils/pgstat_internal.h"
#include "utils/wait_event.h"
#include "storage/proc.h"
#include "storage/spin.h"
#include "cluster/cluster_pi_writeback.h"
#include "cluster/cluster_pi_rebuild.h"
#include <stdarg.h>

#ifndef USE_ASSERT_CHECKING
#error this test must execute pgstat assertions
#endif
#undef vfprintf
#undef strcmp

PgStat_LocalState pgStatLocal;
PgStat_BgWriterStats PendingBgWriterStats;
volatile uint32 CritSectionCount;
BackendType MyBackendType;
AuxProcType MyAuxProcType;
int MyProcPid;
PGPROC *MyProc;
PROC_HDR *ProcGlobal;
Latch *MyLatch;
bool cluster_shared_config = true;
static PGPROC actors[2];
#define bg actors[0]
#define cp actors[1]
static PROC_HDR procs;
static PgStat_ShmemControl stats;
static bool requested = true, closed, parked, lost, persisted;
#include "bg-state.inc"
static bool pgstat_server_shutdown_follower;
static int64 persisted_clean;
static bool pgstat_is_initialized = true, pgstat_is_shutdown;
static int service, dirty, wal, forced, turns, bg_wakes, cp_wakes;
static bool park_first, drain_first;
static jmp_buf dispatch, failure;
static struct {
	slock_t lock;
	int32 bgwriter_pid, bgwriter_procno;
	bool bgwriter_flush_quiesced;
} registration, *wb_shared = &registration;

void
write_stderr(const char *fmt, ...)
{
	va_list ap;
	va_start(ap, fmt);
	vfprintf(stderr, fmt, ap);
	va_end(ap);
}
void
pgstat_assert_is_up(void)
{
	Assert(pgstat_is_initialized);
}
bool
pgstat_flush_io(bool nowait)
{
	return false;
}
void
pgstat_report_wal(bool force)
{
	Assert(force && !stats.is_shutdown);
	wal++;
}
long
pgstat_report_stat(bool force)
{
	Assert(force && !stats.is_shutdown);
	forced++;
	return 0;
}
static void
pgstat_write_statsfile(void)
{
	persisted_clean = stats.bgwriter.stats.buf_written_clean;
	persisted = true;
}
#include "report.inc"
#include "close.inc"
#include "follower.inc"
#define LWLockReleaseAll() ((void)0)
#define ConditionVariableCancelSleep() ((void)0)
#define pgstat_report_wait_end() ((void)0)
#include "shutdown.inc"

static void
actor(bool writer)
{
	MyProc = writer ? &bg : &cp;
	MyProcPid = MyProc->pid;
	MyBackendType = writer ? B_BG_WRITER : B_CHECKPOINTER;
	MyLatch = &MyProc->procLatch;
}
static void pass(void);
static bool nested_wake;
void
ResetLatch(Latch *l)
{
	l->is_set = false;
}
void
SetLatch(Latch *l)
{
	l->is_set = true;
	if (l == &bg.procLatch)
		bg_wakes++;
	if (l == &cp.procLatch)
		cp_wakes++;
}
int
WaitLatch(Latch *l, int events, long timeout, uint32 wait_event)
{
	if (l == &bg.procLatch) {
		Assert(events == (WL_LATCH_SET | WL_EXIT_ON_PM_DEATH));
		parked = true;
		longjmp(dispatch, 1);
	}
	Assert(l == &cp.procLatch && bg.procLatch.is_set && !cp.procLatch.is_set);
	turns++;
	Assert((events & WL_TIMEOUT) && timeout > 0 && turns == 1);
	actor(true);
	if (setjmp(dispatch) == 0) {
		pass();
		abort();
	}
	actor(false);
	Assert(cp.procLatch.is_set);
	return WL_LATCH_SET;
}
#undef SpinLockAcquire
#undef SpinLockRelease
#define SpinLockAcquire(p) ((void)0)
#define SpinLockRelease(p) ((void)0)
#define cluster_normal_stop_requested() requested
#define cluster_normal_stop_protocol_closed() closed
#define cluster_storage_quorum_now_us() UINT64_C(100)
#define wb_cleanup_register() ((void)0)
#include "writeback.inc"
#include "wait.inc"

/* Controlled leaves for the native pass. Retained IO can add stats in DRAIN. */
#define HandleMainLoopInterrupts() ((void)0)
#define BgBufferSync(ctx) (++dirty, true)
#define cluster_wal_cut_bgwriter_tick_v1() (++service, false)
#define cluster_pi_data_bgwriter_tick_v1() false
#define cluster_pi_writeback_bgwriter_tick_v1() false
#define cluster_pi_writeback_service_identity_v1() ((void)0)
static ClusterPiRebuildProgressV1
test_rebuild_tick(void)
{
	if (nested_wake) {
		closed = true;
		ResetLatch(MyLatch);
	}
	return CLUSTER_PI_REBUILD_IDLE;
}
#define cluster_pi_rebuild_bgwriter_tick_v1() test_rebuild_tick()
#define cluster_wal_cut_consume_completion_v1() false
#define cluster_pi_writeback_bgwriter_needs_wakeup_v1() false
#undef elog
#define elog(level, ...) abort()
static void
pass(void)
{
	bool can_hibernate;
	do {
#include "pass.inc"
#include "wake.inc"
	} while (false);
	(void)can_hibernate;
}
#undef ereport
#define ereport(level, details)                                                                    \
	do {                                                                                           \
		if ((level) >= ERROR)                                                                      \
			longjmp(failure, 1);                                                                   \
	} while (0)
#define cluster_normal_stop_checkpoint_complete(plan, obs) (closed = true)
#define cluster_normal_stop_failure() CLUSTER_NORMAL_STOP_FAILURE_NONE
#define cluster_normal_stop_fail(reason) abort()
static void
checkpoint(void)
{
	bool wal_stopped_ok = true;
	ClusterPhase1FullStopPlan phase1_full_stop_plan = { .absolute_deadline_us = 1000000 };
	(void)phase1_full_stop_plan;
#include "checkpoint.inc"
	pgstat_before_server_shutdown(0, 0);
}

int
main(int argc, char **argv)
{
	Assert(argc == 2);
	pgStatLocal.shmem = &stats;
	ProcGlobal = &procs;
	procs.checkpointerLatch = &cp.procLatch;
	procs.allProcs = actors;
	procs.allProcCount = lengthof(actors);
	bg.pid = 3390;
	bg.pgprocno = 0;
	cp.pid = 3389;
	cp.pgprocno = 1;
	registration.bgwriter_pid = bg.pid;
	registration.bgwriter_procno = bg.pgprocno;
	actor(true);
	if (strncmp(argv[1], "exit_", 5) == 0) {
		MyAuxProcType = BgWriterProcess;
		cluster_shared_config = strcmp(argv[1], "exit_nonshared") != 0;
		if (strcmp(argv[1], "exit_after_close") == 0) {
			closed = true;
			registration.bgwriter_flush_quiesced = true;
			if (setjmp(dispatch) == 0)
				pass();
		}
		stats.is_shutdown = strcmp(argv[1], "exit_early") != 0;
		ShutdownAuxiliaryProcess(0, 0);
		return pgstat_server_shutdown_follower != (strcmp(argv[1], "exit_after_close") == 0);
	}
	if (strcmp(argv[1], "ordinary") == 0) {
		requested = false;
		pass();
		return !(dirty == 1 && service == 1 && wal == 1 && !parked);
	}
	if (strcmp(argv[1], "nested_wake") == 0) {
		nested_wake = true;
		pass();
		return !(closed && bg.procLatch.is_set && service == 1);
	}
	drain_first = strcmp(argv[1], "drain_first") == 0 || strcmp(argv[1], "early_stop") == 0;
	if (strcmp(argv[1], "early_stop") == 0) {
		registration.bgwriter_pid = 0;
		registration.bgwriter_procno = -1;
	}
	if (drain_first) {
		pass();
		Assert(service == 1 && dirty == 0 && wal == 1);
	}
	registration.bgwriter_flush_quiesced = true;
	PendingBgWriterStats.buf_written_clean = 2;
	lost = strcmp(argv[1], "lost_owner") == 0;
	if (lost)
		registration.bgwriter_pid = 9999;
	park_first = strcmp(argv[1], "park_first") == 0;
	if (park_first) {
		closed = true;
		if (setjmp(dispatch) == 0)
			pass();
	}
	actor(false);
	if (setjmp(failure) != 0)
		return !(lost && !stats.is_shutdown && !persisted);
	checkpoint();
	if (lost)
		return 1;
	/* Same retained process gets another turn before the PM shutdown signal. */
	actor(true);
	if (setjmp(dispatch) == 0)
		pass();
	return !(parked && persisted && stats.is_shutdown && turns == !park_first
			 && bg_wakes == !park_first && cp_wakes == 1 && forced == 2 && service == drain_first
			 && wal == drain_first && persisted_clean == 2
			 && stats.bgwriter.stats.buf_written_clean == 2);
}

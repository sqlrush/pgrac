/*-------------------------------------------------------------------------
 *
 * test_thread_window_env.c
 *	  Supply backend services for single-window WAL replay.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_thread_window_env.c
 *
 * NOTES
 *	  Backend services for replay_one_window. Authority publication is
 *	  forbidden in this fixture: the only page in the dead thread's cut is
 *	  a delta.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "cluster/cluster_thread_recovery.h"
#include "cluster/cluster_recovery_merge.h"
#include "cluster/cluster_recovery_plan.h"
#include "cluster/cluster_write_fence.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"

MemoryContext CurrentMemoryContext;
static uint32 wait_storage;
uint32 *my_wait_event_info = &wait_storage;
int cluster_thread_recovery_on_unrecoverable;

ClusterThreadRecoveryCounters *
cluster_thread_recovery_counters(void)
{
	return NULL;
}
void
cluster_write_fence_note_external_publish_gate_blocked(void)
{
	abort();
}
void
cluster_write_fence_note_external_mutation_gate_blocked(void)
{
	abort();
}
bool
cluster_write_fence_verify_durable(uint64 epoch)
{
	abort();
}
void
cluster_merged_authority_publish_online(int origin, uint64 through)
{
	abort();
}
bool
errstart(int level, const char *domain)
{
	if (level >= ERROR)
		abort();
	return false;
}
bool
errstart_cold(int level, const char *domain)
{
	return errstart(level, domain);
}
void
errfinish(const char *file, int line, const char *func)
{
	abort();
}
int
errcode(int code)
{
	abort();
}
int
errmsg(const char *fmt, ...)
{
	abort();
}
int
errdetail(const char *fmt, ...)
{
	abort();
}
int
errhint(const char *fmt, ...)
{
	abort();
}
ErrorData *
CopyErrorData(void)
{
	abort();
}
void
FreeErrorData(ErrorData *data)
{
	abort();
}
void
FlushErrorState(void)
{
	abort();
}

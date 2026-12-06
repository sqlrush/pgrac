/*-------------------------------------------------------------------------
 *
 * test_cluster_first_fill_hot_block.c
 *	  Test the native first-fill pause point.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_first_fill_hot_block.c
 *
 * NOTES
 *	  Exercise the actual optional pause in the native page test module.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include <stdarg.h>
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/bufmgr.h"
#include "utils/rel.h"
#include "storage/latch.h"
#include "utils/wait_event.h"
#include "varatt.h"

#undef printf
#undef fprintf
#undef snprintf
#undef vsnprintf
#include "unit_test.h"

UT_DEFINE_GLOBALS();

static RelationData relation;
static char page[BLCKSZ];
static bool pinned;
static bool shared;
static int flushes;
static int sleeps;
static int64 wall_us;
static int64 mono_us;
static int64 wall_step_us;
static int resets;
static int interrupts;
static int closes;
static bool page_accessed;
static int held_page_samples;
static int unlocked_samples;
static int messages;
static int test_pcm_read_source_hold_shared_ms;
static char logged[1024];
int MyProcPid = 4321;
int cluster_node_id = 2;

static Relation
fixture_open(Oid oid)
{
	UT_ASSERT_EQ(oid, 123);
	UT_ASSERT(!pinned && !shared);
	return &relation;
}

static Buffer
fixture_read(Relation rel, BlockNumber block)
{
	UT_ASSERT(rel == &relation);
	UT_ASSERT_EQ(block, 0);
	pinned = true;
	return 1;
}

static void
fixture_lock(Buffer buffer, int mode)
{
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT(pinned);
	if (mode == BUFFER_LOCK_UNLOCK) {
		UT_ASSERT(shared);
		shared = false;
		/* Distinguish a pre-unlock timestamp or a post-unlock page copy. */
		mono_us += 42;
		memset(page, 0xa5, sizeof(page));
	} else {
		UT_ASSERT_EQ(mode, BUFFER_LOCK_SHARE);
		UT_ASSERT(!shared);
		shared = true;
	}
}

static void
fixture_flush(Buffer buffer)
{
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT(pinned && shared);
	flushes++;
}

static Page
fixture_page(Buffer buffer)
{
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT(pinned && shared);
	page_accessed = true;
	return page;
}

static int
fixture_wait(int events, long timeout_ms, uint32 wait_event)
{
	UT_ASSERT(pinned && shared);
	UT_ASSERT_EQ(messages, 1);
	UT_ASSERT_EQ(events, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH);
	UT_ASSERT_EQ(wait_event, WAIT_EVENT_PG_SLEEP);
	sleeps++;
	if (sleeps == 1) {
		UT_ASSERT_EQ(timeout_ms, 15000);
		mono_us += 2000001;
		wall_us += 2000001 + wall_step_us;
		return WL_LATCH_SET;
	}
	UT_ASSERT_EQ(sleeps, 2);
	UT_ASSERT_EQ(timeout_ms, 13000);
	mono_us += timeout_ms * 1000;
	wall_us += timeout_ms * 1000;
	/* Prove that the real page copy occurs after this boundary. */
	memset(page, 0x5a, sizeof(page));
	return WL_TIMEOUT;
}

static int
fixture_message(const char *format, ...)
{
	va_list args;
	size_t used = strlen(logged);
	int length;

	UT_ASSERT(messages == 0 ? pinned && shared : !shared);
	va_start(args, format);
	length = vsnprintf(logged + used, sizeof(logged) - used, format, args);
	va_end(args);
	if (length < 0 || (size_t)length + 2 > sizeof(logged) - used)
		abort();
	logged[used + length] = '\n';
	logged[used + length + 1] = '\0';
	if (++messages == 1) {
		/* Time spent emitting HELD cannot consume the subsequent hold. */
		mono_us += 32000;
		wall_us += 32000;
	}
	return 0;
}

static void
fixture_release(Buffer buffer)
{
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT(pinned && !shared);
	pinned = false;
}

static uint64
fixture_clock(void)
{
	if (page_accessed && pinned && shared)
		held_page_samples++;
	if (pinned && !shared)
		unlocked_samples++;
	return (uint64)mono_us;
}

static void
fixture_close(Relation rel, LOCKMODE lock)
{
	UT_ASSERT(rel == &relation);
	UT_ASSERT_EQ(lock, AccessShareLock);
	UT_ASSERT(!pinned && !shared);
	closes++;
}

#define open_test_relation fixture_open
#define ReadBuffer fixture_read
#define LockBuffer fixture_lock
#define FlushOneBuffer fixture_flush
#undef BufferGetPage
#define BufferGetPage fixture_page
#define UnlockReleaseBuffer(buffer)                                                                \
	do {                                                                                           \
		fixture_lock(buffer, BUFFER_LOCK_UNLOCK);                                                  \
		fixture_release(buffer);                                                                   \
	} while (0)
#define ReleaseBuffer fixture_release
#define relation_close fixture_close
static void *
fixture_palloc(size_t sz)
{
	void *p = malloc(sz);

	if (p == NULL)
		abort();
	return p;
}
#define palloc fixture_palloc
#define cluster_storage_quorum_now_us() fixture_clock()
#define WaitLatch(latch, events, timeout_ms, wait_event)                                           \
	fixture_wait(events, timeout_ms, wait_event)
#define ResetLatch(latch) ((void)resets++)
#undef CHECK_FOR_INTERRUPTS
#define CHECK_FOR_INTERRUPTS() ((void)interrupts++)
#undef elog
#define elog(level, ...) abort()
#define errmsg_internal fixture_message
#undef ereport
#define ereport(level, arguments) ((void)(arguments))
extern Datum test_pcm_read_source_monotonic_us(PG_FUNCTION_ARGS);
#include "test_cluster_first_fill_hot_block.inc"

static void
setup(void)
{
	memset(&relation, 0, sizeof(relation));
	relation.rd_locator = (RelFileLocator){ .spcOid = 1663, .dbOid = 5, .relNumber = 16392 };
	memset(page, 0x31, sizeof(page));
	wall_us = 20000000;
	mono_us = 1000000;
	page_accessed = false;
	resets = interrupts = held_page_samples = unlocked_samples = 0;
	logged[0] = '\0';
	pinned = shared = false;
	flushes = sleeps = closes = messages = 0;
	test_pcm_read_source_hold_shared_ms = 0;
}

static void
check_result(bytea *result, int value)
{
	int different = 0;

	UT_ASSERT_EQ(VARSIZE(result), VARHDRSZ + BLCKSZ);
	for (int i = 0; i < BLCKSZ; i++)
		different += (unsigned char)VARDATA(result)[i] != value;
	UT_ASSERT_EQ(different, 0);
	UT_ASSERT(!pinned && !shared);
	UT_ASSERT_EQ(closes, 1);
	free(result);
}

UT_TEST(unarmed_read_preserves_original_native_page_copy)
{
	setup();
	check_result(read_test_page(123, false), 0x31);
	UT_ASSERT_EQ(sleeps + messages + flushes + unlocked_samples, 0);
}

static void
check_armed_hold(int64 step)
{
	setup();
	wall_step_us = step;
	test_pcm_read_source_hold_shared_ms = 15000;
	check_result(read_test_page(123, false), 0x5a);
	UT_ASSERT_EQ(sleeps, 2);
	UT_ASSERT_EQ(resets, 2);
	UT_ASSERT_EQ(interrupts, 3);
	UT_ASSERT_EQ(messages, 2);
	UT_ASSERT_EQ(held_page_samples, 1);
	UT_ASSERT_EQ(unlocked_samples, 0);
	UT_ASSERT_EQ(flushes, 0);
	UT_ASSERT_EQ(wall_us, 35032001 + step);
	UT_ASSERT_STR_CONTAINS(
		logged, "phase=SHARED_HELD mono_us=1000000 node=2 pid=4321 tag=1663/5/16392/0/0 ");
	UT_ASSERT_STR_CONTAINS(
		logged,
		"phase=SHARED_RELEASE pre_unlock_mono_us=16032001 node=2 pid=4321 tag=1663/5/16392/0/0 ");
	mono_us += 7;
	UT_ASSERT_EQ(DatumGetInt64(test_pcm_read_source_monotonic_us(NULL)), 16032050);
}

UT_TEST(early_wake_and_wall_rollback_preserve_hold_and_completion_clock)
{
	check_armed_hold(-2302000);
}

UT_TEST(early_wake_and_wall_advance_preserve_hold_and_completion_clock)
{
	check_armed_hold(20000000);
}

UT_TEST(flush_never_uses_the_reader_pause)
{
	setup();
	test_pcm_read_source_hold_shared_ms = 15000;
	check_result(read_test_page(123, true), 0x31);
	UT_ASSERT_EQ(flushes, 1);
	UT_ASSERT_EQ(sleeps + messages + unlocked_samples, 0);
}

int
main(void)
{
	UT_PLAN(4);
	UT_RUN(unarmed_read_preserves_original_native_page_copy);
	UT_RUN(early_wake_and_wall_rollback_preserve_hold_and_completion_clock);
	UT_RUN(early_wake_and_wall_advance_preserve_hold_and_completion_clock);
	UT_RUN(flush_never_uses_the_reader_pause);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

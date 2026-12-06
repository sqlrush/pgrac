/*-------------------------------------------------------------------------
 *
 * test_cluster_pcm_wait_exit.c
 *    Exercise the real PCM waits across return, ERROR and proc_exit cleanup.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_pcm_wait_exit.c
 *
 * NOTES
 *    This pgrac-original test exports only the existing fixture boundaries.
 *    CV wakeups, PG exit callbacks and shared memory are boundary fixtures.
 *    FATAL runs the LIFO exit callbacks and bypasses the PG exception stack.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "storage/condition_variable.h"
#include "storage/ipc.h"

int pcm_fixture_main(void);
bool pcm_fixture_cancel_sleep(void);
void pcm_fixture_prepare_sleep(ConditionVariable *cv);
void pcm_fixture_sleep(ConditionVariable *cv, uint32 wait_event_info);
bool pcm_fixture_timed_sleep(ConditionVariable *cv, long timeout, uint32 wait_event_info);
ConditionVariableWaitResult pcm_fixture_timed_sleep_with_check(ConditionVariable *cv, long timeout,
															   uint32 wait_event_info,
															   bool (*stop_wait)(void *),
															   void *arg);

#define ConditionVariablePrepareToSleep pcm_fixture_prepare_sleep
#define ConditionVariableCancelSleep pcm_fixture_cancel_sleep
#define PCM_FORKED_WAIT_TEST
#define main pcm_fixture_main
#define ConditionVariableSleep pcm_fixture_sleep
#define ConditionVariableTimedSleep pcm_fixture_timed_sleep
#define ConditionVariableTimedSleepWithCheck pcm_fixture_timed_sleep_with_check
#include "test_cluster_pcm_lock.c"
#undef ConditionVariablePrepareToSleep
#undef ConditionVariableCancelSleep
#undef main
#undef ConditionVariableSleep
#undef ConditionVariableTimedSleep
#undef ConditionVariableTimedSleepWithCheck

#include "test_cluster_pcm_wait_foreign_pin.h"

static int persistent_callback_count;
static bool table_full;
static enum { WAIT_RETURN, WAIT_ERROR, WAIT_FATAL, WAIT_PREPARE_ERROR } wait_exit;
static sigjmp_buf fatal_return;
static bool exit_boundary_seen;
static struct StopPcmEntryLayout *wait_entry;
static struct StopPcmEntryLayout expected_entry;
static int cancel_count_at_exit;
static struct StopPcmEntryLayout *nested_outer, *nested_inner;
static unsigned nested_cancels;

static void
run_exit_callbacks(void)
{
	while (disk_exit_count > 0) {
		unsigned slot = --disk_exit_count;
		disk_exit_callbacks[slot](1, disk_exit_arguments[slot]);
	}
}

static void
wait_exit_boundary(ConditionVariable *cv)
{
	long i;

	if (wait_exit == WAIT_RETURN)
		return;
	exit_boundary_seen = true;
	wait_entry = NULL;
	for (i = 0; i < fake_pcm_entry_count; i++) {
		struct StopPcmEntryLayout *entry = (void *)fake_pcm_entries.data[i];
		if (&entry->wait_cv == cv)
			wait_entry = entry;
	}
	UT_ASSERT(wait_entry != NULL);
	if (wait_entry == NULL)
		abort();
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(fake_cv_prepared);
	UT_ASSERT_EQ(pg_atomic_read_u32(&wait_entry->pin_count), 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&wait_entry->wait_refcount), 1);
	/* Another owner's exact pin must survive the exiting waiter's cleanup. */
	foreign_pin_acquire(&wait_entry->tag);
	expected_entry = *wait_entry;
	pg_atomic_write_u32(&expected_entry.pin_count, 1);
	pg_atomic_write_u32(&expected_entry.wait_refcount, 0);
	cancel_count_at_exit = fake_cv_cancel_count;
	if (wait_exit == WAIT_ERROR || wait_exit == WAIT_PREPARE_ERROR) {
		fake_error_use_pg_exception_stack = true;
		ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("fixture canceled PCM wait")));
	}
	/* proc_exit does not unwind PG_TRY/PG_FINALLY. */
	run_exit_callbacks();
	siglongjmp(fatal_return, 1);
}

void
ConditionVariablePrepareToSleep(ConditionVariable *cv)
{
	pcm_fixture_prepare_sleep(cv);
	if (wait_exit == WAIT_PREPARE_ERROR)
		wait_exit_boundary(cv);
}

void
ConditionVariableSleep(ConditionVariable *cv, uint32 wait_event_info)
{
	if (nested_outer != NULL) {
		if (cv == &nested_outer->wait_cv)
			cluster_pcm_lock_acquire(nested_inner->tag, PCM_LOCK_MODE_X);
		else {
			UT_ASSERT(cv == &nested_inner->wait_cv);
			UT_ASSERT_EQ(disk_exit_count, persistent_callback_count);
			run_exit_callbacks();
			siglongjmp(fatal_return, 1);
		}
	}
	wait_exit_boundary(cv);
	pcm_fixture_sleep(cv, wait_event_info);
}

bool
ConditionVariableTimedSleep(ConditionVariable *cv, long timeout, uint32 wait_event_info)
{
	wait_exit_boundary(cv);
	return pcm_fixture_timed_sleep(cv, timeout, wait_event_info);
}

ConditionVariableWaitResult
ConditionVariableTimedSleepWithCheck(ConditionVariable *cv, long timeout, uint32 wait_event_info,
									 bool (*stop_wait)(void *), void *arg)
{
	if (stop_wait && stop_wait(arg))
		return CV_WAIT_STOPPED;
	if (nested_outer != NULL) {
		if (cv == &nested_outer->wait_cv)
			cluster_pcm_lock_acquire(nested_inner->tag, PCM_LOCK_MODE_X);
		else {
			UT_ASSERT(cv == &nested_inner->wait_cv);
			UT_ASSERT_EQ(disk_exit_count, persistent_callback_count);
			run_exit_callbacks();
			siglongjmp(fatal_return, 1);
		}
	}
	wait_exit_boundary(cv);
	return pcm_fixture_timed_sleep_with_check(cv, timeout, wait_event_info, stop_wait, arg);
}

bool
ConditionVariableCancelSleep(void)
{
	if (nested_outer != NULL) {
		/* At the second cancellation the inner owner must already be gone. */
		UT_ASSERT_EQ(pg_atomic_read_u32(&nested_outer->wait_refcount), 1);
		UT_ASSERT_EQ(pg_atomic_read_u32(&nested_outer->pin_count), 2);
		UT_ASSERT_EQ(pg_atomic_read_u32(&nested_inner->wait_refcount), nested_cancels ? 0 : 1);
		UT_ASSERT_EQ(pg_atomic_read_u32(&nested_inner->pin_count), nested_cancels ? 1 : 2);
		nested_cancels++;
	}
	return pcm_fixture_cancel_sleep();
}

UT_TEST(test_nested_stack_waits_exit_in_reverse_order)
{
	BufferTag outer_tag = make_tag(15), inner_tag = make_tag(16);
	PcmEntryAcquireResult acquired;
	PcmEntryRef outer_pin, inner_pin;
	sigjmp_buf *saved_stack = PG_exception_stack;

	reset_fake_pcm_runtime(4);
	cluster_pcm_lock_acquire(outer_tag, PCM_LOCK_MODE_X);
	cluster_pcm_lock_acquire(inner_tag, PCM_LOCK_MODE_X);
	UT_ASSERT(pcm_entry_ref_acquire(&outer_tag, false, &outer_pin, &acquired));
	UT_ASSERT(pcm_entry_ref_acquire(&inner_tag, false, &inner_pin, &acquired));
	nested_outer = (void *)outer_pin.entry;
	nested_inner = (void *)inner_pin.entry;
	nested_cancels = 0;
	cluster_node_id = 1;
	if (sigsetjmp(fatal_return, 0) == 0)
		cluster_pcm_lock_acquire(outer_tag, PCM_LOCK_MODE_X);
	PG_exception_stack = saved_stack;
	UT_ASSERT_EQ(nested_cancels, 2);
	UT_ASSERT_EQ(pg_atomic_read_u32(&nested_outer->pin_count), 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&nested_outer->wait_refcount), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&nested_inner->pin_count), 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&nested_inner->wait_refcount), 0);
	nested_outer = nested_inner = NULL;
	pcm_entry_ref_release(&outer_pin);
	pcm_entry_ref_release(&inner_pin);
	disk_exit_count = persistent_callback_count;
}

static void
exit_table_full(void)
{
	table_full = true;
	run_exit_callbacks();
	siglongjmp(fatal_return, 1);
}

static void
unused_exit_slot(int code, Datum arg)
{}

static void
fill_exit_table(void)
{
	while (disk_exit_count < lengthof(disk_exit_callbacks))
		before_shmem_exit(unused_exit_slot, 0);
}

UT_TEST(test_first_registration_failure_owns_no_shared_pin)
{
	BufferTag tag = make_tag(14);
	PcmEntryRef other;
	PcmEntryAcquireResult acquired;
	struct StopPcmEntryLayout *entry;
	sigjmp_buf *saved_stack = PG_exception_stack;

	reset_fake_pcm_runtime(4);
	IsUnderPostmaster = true;
	MyBackendType = B_BACKEND;
	UT_ASSERT(pcm_entry_ref_acquire(&tag, true, &other, &acquired));
	entry = (void *)other.entry;
	foreign_pin_acquire(&tag);
	pcm_entry_ref_release(&other);
	fill_exit_table();
	disk_exit_full = exit_table_full;
	if (sigsetjmp(fatal_return, 0) == 0)
		cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_X);
	PG_exception_stack = saved_stack;
	UT_ASSERT(table_full);
	UT_ASSERT_EQ(disk_exit_count, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pin_count), 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->wait_refcount), 0);
	foreign_pin_release();
}

static void
exercise_wait_exit(void (*body)(void), int mode)
{
	sigjmp_buf error_return;
	sigjmp_buf *saved_exception_stack = PG_exception_stack;
	ErrorContextCallback *saved_error_context = error_context_stack;
	volatile bool caught = false;

	fill_exit_table();
	table_full = false;
	wait_exit = mode;
	exit_boundary_seen = false;
	wait_entry = NULL;
	PG_exception_stack = &error_return;
	if (sigsetjmp(error_return, 0) == 0) {
		if (sigsetjmp(fatal_return, 0) == 0)
			body();
		else
			caught = true;
	} else
		caught = true;
	PG_exception_stack = saved_exception_stack;
	error_context_stack = saved_error_context;
	fake_error_use_pg_exception_stack = false;
	UT_ASSERT(!table_full);
	if ((mode == WAIT_ERROR || mode == WAIT_PREPARE_ERROR) && !table_full)
		UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_QUERY_CANCELED);
	if (mode == WAIT_FATAL || table_full)
		UT_ASSERT_EQ(disk_exit_count, 0);
	else
		UT_ASSERT_EQ(disk_exit_count, lengthof(disk_exit_callbacks));
	/* Continue with the same startup hook, as in a fresh fixture process. */
	disk_exit_count = persistent_callback_count;
	UT_ASSERT_EQ(caught, mode != WAIT_RETURN);
	UT_ASSERT_EQ(exit_boundary_seen, mode != WAIT_RETURN);
	UT_ASSERT(!fake_cv_prepared);
	if (mode != WAIT_RETURN && wait_entry != NULL) {
		UT_ASSERT_EQ(pg_atomic_read_u32(&wait_entry->pin_count), 1);
		UT_ASSERT_EQ(pg_atomic_read_u32(&wait_entry->wait_refcount), 0);
		UT_ASSERT_EQ(fake_cv_cancel_count, cancel_count_at_exit + 1);
		/* No holder, intent, round, transport or other owner's state changed. */
		UT_ASSERT_EQ(memcmp(wait_entry, &expected_entry, sizeof(expected_entry)), 0);
		foreign_pin_release();
		UT_ASSERT_EQ(pg_atomic_read_u32(&wait_entry->pin_count), 0);
	}
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
}

UT_TEST(test_wait_reference_overflow_cleans_only_acquired_pin)
{
	BufferTag tag = make_tag(17);
	struct StopPcmEntryLayout *entry;
	volatile bool caught = false;

	wait_exit = WAIT_RETURN;
	reset_fake_pcm_runtime(4);
	cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_X);
	entry = hash_search((HTAB *)&fake_pcm_htab_token, &tag, HASH_FIND, NULL);
	foreign_pin_acquire(&tag);
	/* Registration itself raises ERROR before taking a wait reference. */
	pg_atomic_write_u32(&entry->wait_refcount, UINT32_MAX);
	cluster_node_id = 1;
	fake_error_use_pg_exception_stack = true;
	PG_TRY();
	{
		cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_X);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	fake_error_use_pg_exception_stack = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_DATA_CORRUPTED);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->wait_refcount), UINT32_MAX);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pin_count), 1);
	UT_ASSERT(!fake_cv_prepared);
	foreign_pin_release();
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pin_count), 0);
}

UT_TEST(test_error_during_bootstrap_cv_enrollment)
{
	exercise_wait_exit(test_resource_x_round_wait_rechecks_progress_in_finite_slices,
					   WAIT_PREPARE_ERROR);
}

#define WAIT_EXIT_TESTS(name, body)                                                                \
	UT_TEST(name##_return)                                                                         \
	{                                                                                              \
		exercise_wait_exit(body, WAIT_RETURN);                                                     \
	}                                                                                              \
	UT_TEST(name##_error)                                                                          \
	{                                                                                              \
		exercise_wait_exit(body, WAIT_ERROR);                                                      \
	}                                                                                              \
	UT_TEST(name##_fatal)                                                                          \
	{                                                                                              \
		exercise_wait_exit(body, WAIT_FATAL);                                                      \
	}

WAIT_EXIT_TESTS(compatible, test_pcm_H3_incompatible_x_waits_and_wakes)
WAIT_EXIT_TESTS(bootstrap, test_resource_x_round_wait_rechecks_progress_in_finite_slices)
WAIT_EXIT_TESTS(predecessor, test_resource_x_predecessor_cv_observes_settlement_without_a_head)
WAIT_EXIT_TESTS(install, test_resource_x_target_install_wait_uses_receipt_and_fixed_deadline)

UT_TEST(test_exit_after_blocked_probe_preserves_another_pin)
{
	BufferTag tag = make_tag(65);
	ResourceXAcquisitionRef ref;
	ResourceXExecutorSnapshot snapshot;
	PcmEntryRef other;
	PcmEntryAcquireResult acquired;
	struct StopPcmEntryLayout *entry;

	reset_fake_pcm_runtime(4);
	ref = make_resource_x_acquisition_ref(tag, 2, 17, 41);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_t1_grant_exact(&ref), RESOURCE_X_APPLY_APPLIED);
	cluster_pcm_lock_resource_x_publish_no_progress_exact(&ref, RESOURCE_X_NO_PROGRESS_BUFFER_BUSY);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_executor_probe_exact(&ref, &snapshot),
				 RESOURCE_X_EXECUTOR_BLOCKED);
	UT_ASSERT(pcm_entry_ref_acquire(&tag, false, &other, &acquired));
	entry = (struct StopPcmEntryLayout *)other.entry;
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pin_count), 2);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->wait_refcount), 1);
	UT_ASSERT(fake_cv_prepared);
	run_exit_callbacks();
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pin_count), 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->wait_refcount), 0);
	pcm_entry_ref_release(&other);
}

UT_TEST(test_process_hook_precedes_temporary_guards)
{
	/* A standalone backend has not acquired a BackendId at BaseInit. */
	MyBackendId = InvalidBackendId;
	MyBackendType = B_BACKEND;
	IsUnderPostmaster = false;
	cluster_pcm_lock_register_backend_exit_hook();
	UT_ASSERT_EQ(disk_exit_count, 1);
	before_shmem_exit(unused_exit_slot, 42);
	/* Idempotent for backend, worker and auxiliary startup. */
	IsUnderPostmaster = true;
	MyBackendType = B_BG_WORKER;
	cluster_pcm_lock_register_backend_exit_hook();
	MyBackendType = B_LMS_WORKER;
	cluster_pcm_lock_register_backend_exit_hook();
	MyBackendId = 1;
	MyBackendType = B_BACKEND;
	cluster_pcm_lock_register_backend_exit_hook();
	UT_ASSERT_EQ(disk_exit_count, 2);
	UT_ASSERT(disk_exit_callbacks[disk_exit_count - 1] == unused_exit_slot);
	if (disk_exit_callbacks[disk_exit_count - 1] == unused_exit_slot)
		cancel_before_shmem_exit(unused_exit_slot, 42);
	persistent_callback_count = disk_exit_count;
}

int
main(void)
{
	share_wait_entries();
	UT_PLAN(18);
	UT_RUN(test_first_registration_failure_owns_no_shared_pin);
	UT_RUN(test_process_hook_precedes_temporary_guards);
	UT_RUN(compatible_return);
	UT_RUN(compatible_error);
	UT_RUN(compatible_fatal);
	UT_RUN(bootstrap_return);
	UT_RUN(bootstrap_error);
	UT_RUN(bootstrap_fatal);
	UT_RUN(predecessor_return);
	UT_RUN(predecessor_error);
	UT_RUN(predecessor_fatal);
	UT_RUN(install_return);
	UT_RUN(install_error);
	UT_RUN(install_fatal);
	UT_RUN(test_error_during_bootstrap_cv_enrollment);
	UT_RUN(test_wait_reference_overflow_cleans_only_acquired_pin);
	wait_exit = WAIT_RETURN;
	UT_RUN(test_nested_stack_waits_exit_in_reverse_order);
	UT_RUN(test_exit_after_blocked_probe_preserves_another_pin);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

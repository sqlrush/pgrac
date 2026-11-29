/*-------------------------------------------------------------------------
 *
 * test_cluster_ctrc_cleaner.c
 *    Real shared CTRC selection and reply-progress regression tests.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_ctrc_cleaner.c
 *
 * NOTES
 *    This is a pgrac-original file. No CLUSTER_CTRC_UNIT_TEST: the actual
 *    shared selectors, reservations and reply consumers are compiled.
 *    Native transaction state, allocation, locks, error reporting and wakeup
 *    are process-boundary fixtures. This is not a disk or network end-to-end
 *    test.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <stdlib.h>
#include <time.h>
#include <sys/mman.h>
#include <unistd.h>
#include "access/xact.h"
#include "access/transam.h"
#include "access/twophase.h"
#include "access/xlog.h"
#include "storage/procarray.h"
#include "utils/wait_event.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/spin.h"
#include "cluster/cluster_undo_capacity.h"
#include "cluster/cluster_inject.h"
#include "test_cluster_pgproc_active_types.inc"

static int observe_busy_kind;
static unsigned observe_conditional_calls;
volatile uint32 CritSectionCount;
static unsigned spin_acquisitions;
static unsigned sleepable_acquisitions;
static unsigned held_count;
static unsigned conditional_calls, conditional_refuse_call;
static const void *held_locks[10];
static const void *last_participant_lock;
static LWLockMode last_pool_mode;
static const void *paused_actor_locks[10];
static unsigned paused_actor_count;
static void test_lock_enter(const void *lock, bool sleepable);
static void test_lock_leave(const void *lock);

static void
pg_attribute_unused() test_spin_acquire(volatile slock_t *lock)
{
	S_LOCK(lock);
	test_lock_enter((const void *)lock, false);
}

static void
pg_attribute_unused() test_spin_release(volatile slock_t *lock)
{
	test_lock_leave((const void *)lock);
	S_UNLOCK(lock);
}

/* Observe the real shared bodies, including the old spinlock baseline.
 * LWLock scheduling itself is PostgreSQL, not implemented by this fixture. */
#undef SpinLockAcquire
#undef SpinLockRelease
#define SpinLockAcquire(lock) test_spin_acquire(lock)
#define SpinLockRelease(lock) test_spin_release(lock)

static int test_clock_gettime(clockid_t clock_id, struct timespec *ts);
static pg_atomic_uint32 *zero_cas_target;
static unsigned zero_cas_failures, zero_cas_attempts;
static unsigned zero_deny_remaining, zero_deny_hits;
static bool zero_deny_pending;
int cluster_injection_armed_count;

void
cluster_injection_run(const char *name)
{
	if (strcmp(name, "cluster-undo-itl-apply-zero-deny") != 0)
		abort();
	zero_deny_hits++;
	zero_deny_pending = zero_deny_remaining > 0;
	if (zero_deny_pending)
		zero_deny_remaining--;
}

bool
cluster_injection_should_skip(const char *name)
{
	bool pending = zero_deny_pending;

	if (strcmp(name, "cluster-undo-itl-apply-zero-deny") != 0)
		abort();
	zero_deny_pending = false;
	return pending;
}
static bool
test_zero_compare_exchange(pg_atomic_uint32 *ptr, uint32 *expected, uint32 value)
{
	if (ptr == zero_cas_target) {
		zero_cas_attempts++;
		if (zero_cas_failures > 0) {
			zero_cas_failures--;
			*expected = pg_atomic_read_u32(ptr);
			return false;
		}
	}
	return pg_atomic_compare_exchange_u32(ptr, expected, value);
}
static Size table_visits[6];
static Size shared_validation_writer_visits;
static void test_table_visit(unsigned kind);
static void test_pool_upgrade(void);
#define CLUSTER_CTRC_TEST_TABLE_VISIT(kind) test_table_visit(kind)
#define CLUSTER_CTRC_TEST_POOL_UPGRADE() test_pool_upgrade()
#define clock_gettime test_clock_gettime
#define pg_atomic_compare_exchange_u32 test_zero_compare_exchange
#include "../../backend/cluster/cluster_terminal_ref_census.c"
#undef pg_atomic_compare_exchange_u32
#undef clock_gettime
#include "storage/proc.h"

#undef printf
#undef fprintf
#include "unit_test.h"

#ifndef TEST_CLUSTER_STARTUP_CTRC
UT_DEFINE_GLOBALS();
#endif

#ifndef CLUSTER_CTRC_COMPLETION_STATS_V1
typedef struct ClusterCtrcCompletionStats {
	int32 origin_node_id;
	uint64 real_completion_count;
} ClusterCtrcCompletionStats;

static bool
cluster_ctrc_completion_stats_snapshot(ClusterCtrcCompletionStats *out pg_attribute_unused())
{
	return false;
}
#endif

#ifndef CLUSTER_CTRC_NO_PROGRESS_STATS_V1
typedef struct ClusterCtrcNoProgressStats {
	int32 origin_node_id;
	uint64 by_reason[CTRC_CLEANER_REASON_COUNT];
} ClusterCtrcNoProgressStats;

static bool
cluster_ctrc_no_progress_stats_snapshot(ClusterCtrcNoProgressStats *out pg_attribute_unused())
{
	return false;
}
#endif
#include "cluster/cluster_undo_cleaner.h"

/* The parent still executes its real shared body, returning no path rather
 * than failing to compile merely because the diagnostic API is absent. */
#ifndef CLUSTER_CTRC_PREPARE_PATH_PRESENT
typedef enum ClusterCtrcPreparePath {
	CLUSTER_CTRC_PREPARE_PATH_UNKNOWN = 0,
	CLUSTER_CTRC_PREPARE_PATH_NAMESPACE = 1,
	CLUSTER_CTRC_PREPARE_PATH_INPUT = 2,
	CLUSTER_CTRC_PREPARE_PATH_JOURNAL = 3,
	CLUSTER_CTRC_PREPARE_PATH_CHAIN = 4,
	CLUSTER_CTRC_PREPARE_PATH_LOCATOR = 5,
	CLUSTER_CTRC_PREPARE_PATH_OBJECT_EXISTING = 6,
	CLUSTER_CTRC_PREPARE_PATH_TABLE = 7
} ClusterCtrcPreparePath;

static ClusterCtrcPrepareResult
cluster_ctrc_receipt_prepare_shared_observed(const ClusterCtrcTxnKeyV1 *key,
	const ClusterCtrcParticipantIdentity *identity, uint32 grant,
	const ClusterCtrcPublicationIdV1 *publication, const ClusterCtrcTargetV1 *target,
	ClusterCtrcReceiptHandle *handle, ClusterCtrcPreparePath *path)
{
	if (path != NULL)
		*path = CLUSTER_CTRC_PREPARE_PATH_UNKNOWN;
	return cluster_ctrc_receipt_prepare_shared(key, identity, grant, publication, target, handle);
}
#endif


/* Exact parent executes its original table body once. It has only the
 * coarse TABLE observation; new expected cuts must fail behaviorally. */
#ifndef CLUSTER_CTRC_PREPARE_TABLE_PATH_PRESENT
#define CLUSTER_CTRC_PREPARE_PATH_TABLE_INPUT ((ClusterCtrcPreparePath)8)
#define CLUSTER_CTRC_PREPARE_PATH_TABLE_PARTICIPANT ((ClusterCtrcPreparePath)9)
#define CLUSTER_CTRC_PREPARE_PATH_TABLE_PUBLICATION ((ClusterCtrcPreparePath)10)
#define CLUSTER_CTRC_PREPARE_PATH_TABLE_EMPTY_BYTES ((ClusterCtrcPreparePath)11)
#define CLUSTER_CTRC_PREPARE_PATH_TABLE_TOMBSTONE_BYTES ((ClusterCtrcPreparePath)12)
#define CLUSTER_CTRC_PREPARE_PATH_TABLE_OCCUPIED ((ClusterCtrcPreparePath)13)
#define CLUSTER_CTRC_PREPARE_PATH_TABLE_DUPLICATE_CONFLICT ((ClusterCtrcPreparePath)14)
#define CLUSTER_CTRC_PREPARE_PATH_TABLE_CAPACITY ((ClusterCtrcPreparePath)15)
#define CLUSTER_CTRC_PREPARE_PATH_TABLE_SLOT_PREPARE ((ClusterCtrcPreparePath)16)

static ClusterCtrcPrepareResult
ctrc_receipt_prepare_table_observed(ClusterCtrcParticipantEntry *participant,
	const ClusterCtrcTxnKeyV1 *key, const ClusterCtrcParticipantIdentity *identity, uint32 grant,
	const ClusterCtrcPublicationIdV1 *publication, const ClusterCtrcTargetV1 *target,
	ClusterCtrcReceipt *receipts, uint8 *probe_states, Size count, uint64 journal,
	uint64 *index, Size *probes, ClusterCtrcPreparePath *path)
{
	if (path != NULL)
		*path = CLUSTER_CTRC_PREPARE_PATH_TABLE;
	return cluster_ctrc_receipt_prepare_table_locked(participant, key, identity, grant,
		publication, target, receipts, probe_states, count, journal, index, probes);
}
#endif

int NBuffers = 16;
int MaxBackends = 8;
int cluster_node_id = 0;
bool cluster_trace_normal_stop;
BackendId MyBackendId = InvalidBackendId;
static bool origin_log_enabled, origin_log_throw, origin_driver_pending, origin_require_dispatch_return;
static bool origin_dispatch_returned;
static unsigned origin_log_count, origin_dispatch_calls;
static char origin_last_log[8192];
static unsigned reply_log_count;
static char reply_last_log[8192];
static unsigned batch_reply_log_count, batch_reply_log_throw_at;
static char batch_reply_logs[CLUSTER_CTRC_RECLAIM_BATCH_MAX][8192];
static unsigned participant_log_count;
static char participant_logs[32][8192];
static unsigned cleaner_log_count;
static char cleaner_last_log[8192];
BackendType MyBackendType = B_BACKEND;
AuxProcType MyAuxProcType = NotAnAuxProcess;
int MyProcPid = 2901;
static PGPROC native_proc_slots[2];
#define test_my_proc native_proc_slots[0]
PGPROC *MyProc = &test_my_proc;
static FullTransactionId test_top_full;
static unsigned top_full_reads;
/* Only the new composition groups run the actual native source exit. */
static bool native_source_exit;
static bool native_grouped_source_exit;
static bool native_prepared_source_exit;
static unsigned native_prepared_retirements;
static bool native_reused_source_exit;
static unsigned native_reused_source_publications;
static bool native_multi_member_exit;
static unsigned native_group_wakeups;
static FullTransactionId native_group_wake_minimum, native_group_wake_expected;
static ClusterSemanticActiveSampleFence native_group_wake_source;
static bool native_publish_source;
static unsigned native_published_samples;
static bool native_worker_respawn;
static unsigned native_worker_respawns;
static unsigned native_group_refusals;
static unsigned native_group_wait_observations;
static FullTransactionId native_group_wait_minimum;
static VariableCacheData native_variables;
static VariableCache native_variable_cache = &native_variables;
static PROC_HDR native_procs;
static PROC_HDR *native_proc_global = &native_procs;
static PGPROC *allProcs = native_proc_slots;
static TransactionId native_xids[2];
static XidCacheStatus native_subxids[2];
static uint8 native_status_flags[2];
static char native_array_storage[offsetof(ProcArrayStruct, pgprocnos) + 2 * sizeof(int)]
	pg_attribute_aligned(MAXIMUM_ALIGNOF);
static ProcArrayStruct *procArray = (ProcArrayStruct *) native_array_storage;
static LWLockPadded native_locks[NUM_INDIVIDUAL_LWLOCKS];
/* Resolve original native lock macros against this private fixture array. */
#define MainLWLockArray native_locks
static LWLock *const native_xidgen_lock = XidGenLock;
static LWLock *const native_procarray_lock = ProcArrayLock;
static LWLock *const native_twophase_lock = TwoPhaseStateLock;
#undef MainLWLockArray
static bool native_lock_held;
static LWLock *native_held_lock;
static LWLockMode native_lock_mode;
static unsigned native_lock_acquires, native_lock_releases, native_future_reads;
static FullTransactionId native_future;
static TransactionId native_completed_xid;
static GlobalTransaction native_locked_gxact;
static BackendId native_backend_id = 1;
static bool native_postmaster_environment pg_attribute_unused() = true;
static LWLock *native_prepared_locks[2];
static LWLockMode native_prepared_modes[2];
static unsigned native_prepared_depth;
static void ProcArrayEndTransactionInternal(PGPROC *, TransactionId);
static void native_procarray_end_transaction(PGPROC *, TransactionId);
static void native_procarray_add(PGPROC *);
static void native_procarray_remove(PGPROC *, TransactionId);
static void native_procarray_clear(PGPROC *);
static bool native_procarray_sample(FullTransactionId *, FullTransactionId *,
								   FullTransactionId *, ClusterXidStripeSampleFence *);

static void
MaintainLatestCompletedXid(TransactionId latest_xid)
{
	if (!native_lock_held || native_lock_mode != LW_EXCLUSIVE)
		abort();
	native_completed_xid = latest_xid;
}
static void ProcArrayGroupClearXid(PGPROC *, TransactionId);
static void native_group_wakeup(PGSemaphore);

static void
native_unexpected_semaphore(PGSemaphore sema pg_attribute_unused())
{
	/* These groups execute the real group leader, never a semaphore waiter. */
	abort();
}

static void
native_unexpected_wait_start(uint32 event pg_attribute_unused())
{
	abort();
}

static void
native_unexpected_wait_end(void)
{
	abort();
}

static bool
native_recovery_in_progress(void)
{
	return false;
}
static bool pg_attribute_unused()
native_lock_held_in_mode(LWLock *lock, LWLockMode mode)
{
	if (native_prepared_source_exit || native_reused_source_exit)
		for (unsigned i = 0; i < native_prepared_depth; i++)
			if (native_prepared_locks[i] == lock && native_prepared_modes[i] == mode)
				return true;
	return native_lock_held && lock == native_held_lock && native_lock_mode == mode;
}
static bool pg_attribute_unused()
native_lock_is_held(LWLock *lock)
{
	return native_lock_held && lock == native_held_lock;
}
static bool
native_sample_future(FullTransactionId reference, FullTransactionId *future,
								 ClusterXidStripeSampleFence *fence)
{
	if (!native_source_exit || held_count != 0 || !native_lock_held
		|| native_held_lock != native_xidgen_lock || native_lock_mode != LW_SHARED)
		abort();
	native_future_reads++;
	*future = native_future;
	MemSet(fence, 0, sizeof(*fence));
	return true;
}
/* Alias only the extracted native bodies, leaving all importing fixtures'
 * original global native owners and helper implementations intact. */
#define ShmemVariableCache native_variable_cache
#define ProcGlobal native_proc_global
#define MainLWLockArray native_locks
#define RecoveryInProgress native_recovery_in_progress
#define LWLockHeldByMeInMode native_lock_held_in_mode
#define LWLockHeldByMe native_lock_is_held
#define cluster_xid_stripe_sample_future native_sample_future
#define ProcArrayGetActiveFullXidSample native_procarray_sample
#define ProcArrayEndTransaction native_procarray_end_transaction
#include "test_cluster_ctrc_native_exit.inc"
#define allProcs (native_procs.allProcs)
#define PGSemaphoreLock native_unexpected_semaphore
#define PGSemaphoreUnlock native_group_wakeup
#define pgstat_report_wait_start native_unexpected_wait_start
#define pgstat_report_wait_end native_unexpected_wait_end
#include "test_cluster_ctrc_native_group_exit.inc"
#undef allProcs
#pragma push_macro("MyBackendId")
#undef MyBackendId
#define MyBackendId native_backend_id
#define IsPostmasterEnvironment native_postmaster_environment
#define MyLockedGxact native_locked_gxact
#define ProcArrayAdd native_procarray_add
#define ProcArrayRemove native_procarray_remove
#define ProcArrayClearTransaction native_procarray_clear
#include "test_cluster_ctrc_native_prepare.inc"
#undef ProcArrayClearTransaction
#undef ProcArrayRemove
#undef ProcArrayAdd
#undef MyLockedGxact
#undef IsPostmasterEnvironment
#undef MyBackendId
#pragma pop_macro("MyBackendId")
#undef pgstat_report_wait_end
#undef pgstat_report_wait_start
#undef PGSemaphoreUnlock
#undef PGSemaphoreLock
#undef allProcs
#undef ProcArrayEndTransaction
#undef ProcArrayGetActiveFullXidSample
#undef cluster_xid_stripe_sample_future
#undef LWLockHeldByMe
#undef LWLockHeldByMeInMode
#undef RecoveryInProgress
#undef MainLWLockArray
#undef ProcGlobal
#undef ShmemVariableCache
/* Original worker0 publication, using the public original state layout.
 * Lease/admission/configuration are explicit current-identity leaves here;
 * the shared census registration check below remains the real engine. */
static UndoCleanerSharedState native_cleaner_state;
static bool native_cleaner_lock_held;
static unsigned native_cleaner_lock_acquires, native_cleaner_lock_releases;
static UndoCleanerSharedState *undo_cleaner_state = &native_cleaner_state;
static int undo_cleaner_worker;
static ClusterCtrcActiveScan undo_cleaner_active_scan;
static ClusterXidStripeSampleFence undo_cleaner_active_lease_fence;
static ClusterSemanticActiveSampleFence undo_cleaner_active_admission_fence;
static bool native_cleaner_sample(ClusterUndoCleanerActiveSample *);
static bool native_cleaner_sample_current(const ClusterUndoCleanerActiveSample *);
static bool undo_cleaner_active_scan_pending;
static TimestampTz native_status_timestamp;
static unsigned native_status_broadcasts;
/* Controlled source/current leaves for the actual worker0 scan coordinator. */
static bool native_pass_mode;
static bool native_pass_capture_allowed = true;
static bool native_pass_lease_valid = true;
static bool native_pass_admission_valid = true;
static unsigned native_pass_captures;
static ClusterSemanticActiveSampleFence native_pass_source;

static bool
native_cleaner_admission_capture(ClusterSemanticActiveSampleFence *out)
{
	if (!native_pass_mode || held_count != 0 || native_lock_held || native_cleaner_lock_held)
		abort();
	native_pass_captures++;
	MemSet(out, 0, sizeof(*out));
	if (!native_pass_capture_allowed)
		return false;
	*out = native_pass_source;
	return true;
}



static TimestampTz
native_status_time(void)
{
	if (held_count != 0 || native_lock_held || native_cleaner_lock_held)
		abort();
	return ++native_status_timestamp;
}

static void
native_status_broadcast(ConditionVariable *cv)
{
	if (held_count != 0 || native_lock_held || native_cleaner_lock_held
		|| cv != &native_cleaner_state.capacity_cv)
		abort();
	native_status_broadcasts++;
}

static bool
native_cleaner_storage(void)
{
	if (held_count != 0 || native_lock_held || native_cleaner_lock_held)
		abort();
	return native_publish_source;
}

static bool
native_cleaner_stop(void)
{
	if (held_count != 0 || native_lock_held || native_cleaner_lock_held)
		abort();
	return false;
}

static bool
native_cleaner_lease_current(const ClusterXidStripeSampleFence *expected)
{
	if (held_count != 0 || native_lock_held || native_cleaner_lock_held)
		abort();
	return expected != NULL && native_publish_source
		&& (!native_pass_mode || native_pass_lease_valid)
		&& memcmp(expected, &undo_cleaner_active_lease_fence, sizeof(*expected)) == 0;
}

static bool
native_cleaner_admission_current(const ClusterSemanticActiveSampleFence *expected)
{
	if (held_count != 0 || native_lock_held || native_cleaner_lock_held)
		abort();
	return expected != NULL && native_publish_source
		&& (!native_pass_mode || native_pass_admission_valid)
		&& memcmp(expected, &undo_cleaner_active_admission_fence, sizeof(*expected)) == 0;
}

#define cluster_undo_cleaner_enabled native_publish_source
#define cluster_storage_mode_enabled native_cleaner_storage
#define cluster_normal_stop_maintenance_cut native_cleaner_stop
#define cluster_xid_stripe_sample_fence_current native_cleaner_lease_current
#define cluster_semantic_activation_active_sample_current native_cleaner_admission_current
#define cluster_undo_cleaner_active_sample native_cleaner_sample
#define cluster_undo_cleaner_active_sample_current native_cleaner_sample_current
#define cluster_semantic_activation_active_sample_capture native_cleaner_admission_capture
#define ProcArrayGetActiveFullXidSample native_procarray_sample
#pragma push_macro("GetCurrentTimestamp")
#undef GetCurrentTimestamp
#define GetCurrentTimestamp native_status_time
#define ConditionVariableBroadcast native_status_broadcast
#include "test_cluster_ctrc_worker_sample.inc"
#undef ConditionVariableBroadcast
#undef GetCurrentTimestamp
#pragma pop_macro("GetCurrentTimestamp")
#undef ProcArrayGetActiveFullXidSample
#undef cluster_semantic_activation_active_sample_capture
#undef cluster_undo_cleaner_active_sample_current
#undef cluster_undo_cleaner_active_sample
#undef cluster_semantic_activation_active_sample_current
#undef cluster_xid_stripe_sample_fence_current
#undef cluster_normal_stop_maintenance_cut
#undef cluster_storage_mode_enabled
#undef cluster_undo_cleaner_enabled

static bool allow_new_service_participant = true;
static unsigned new_service_participant_calls;
static unsigned wake_count;
static uint64 test_now_us = UINT64_C(1000000);
static uint32 test_capability_generation = 19;
static uint64 test_cluster_epoch = 13;
#ifndef TEST_CLUSTER_STARTUP_CTRC
sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;
#endif
volatile sig_atomic_t InterruptPending;
volatile uint32 InterruptHoldoffCount;
static unsigned allocated;
static bool allocation_failure;
static unsigned allocation_attempts, fail_allocation_attempt;
static unsigned flush_calls, durability_calls, barrier_calls;
static XLogRecPtr test_flush_lsn;
static void (*durability_hook)(unsigned call);
static XLogRecPtr (*origin_durability_hook)(int origin);
static void (*barrier_hook)(void);
static void (*pool_upgrade_hook)(void);
static void (*wakeup_hook)(void);
static void (*config_read_hook)(void);
/* Optional boundary for a caller's native/truncation guards; shared CTRC
 * lock ordering is still checked by the original fixture below. */
static bool (*external_lock_hook)(LWLock *lock, LWLockMode mode, bool acquire);
static bool read_scope_enter_refused;
static unsigned read_scope_entered, read_scope_left;
bool cluster_shared_config;
int cluster_interconnect_tier = CLUSTER_IC_TIER_1;
static bool publication_fenced, fence_at_receipt_lock;
static uint64 publication_revision = 1;
static int publication_smgr = 1;

FullTransactionId
GetTopFullTransactionIdIfAny(void)
{
	UT_ASSERT_EQ(held_count, 0);
	top_full_reads++;
	return test_top_full;
}

int
cluster_smgr_which_for(RelFileLocator locator pg_attribute_unused(),
					   BackendId backend pg_attribute_unused())
{
	return publication_smgr;
}

/* KO is a boundary here: the actual shared PREPARE and its lock order,
 * participant, receipt, locator and handle publication are under test. */
bool
cluster_ko_peer_admission_begin_v3(RelFileLocator locator, ClusterKoPeerAdmissionV3 *out)
{
	UT_ASSERT_EQ(held_count, 0);
	MemSet(out, 0, sizeof(*out));
	if (publication_fenced && locator.relNumber == 9001)
		return false;
	out->locator = locator;
	out->revision = publication_revision;
	return true;
}

bool
cluster_ko_peer_admission_current_v3(const ClusterKoPeerAdmissionV3 *sample, RelFileLocator locator)
{
	return sample != NULL && sample->revision != 0 && sample->revision == publication_revision
		   && sample->cleaner.serial == 0 && sample->extension_serial == 0
		   && RelFileLocatorEquals(sample->locator, locator);
}

bool
cluster_ko_peer_read_begin_v3(RelFileLocator locator, ForkNumber fork, BlockNumber block,
							  ClusterKoPeerAdmissionV3 *out)
{
	if (cluster_ko_peer_admission_begin_v3(locator, out))
		return true;
	if (!cluster_ctrc_cleaner_read_scope_snapshot_v3(locator, fork, block, &out->cleaner))
		return false;
	out->locator = locator;
	out->revision = publication_revision;
	out->fork = fork;
	out->block = block;
	return true;
}

bool
cluster_ko_peer_read_current_v3(const ClusterKoPeerAdmissionV3 *sample, RelFileLocator locator,
								ForkNumber fork, BlockNumber block)
{
	if (sample->cleaner.serial == 0)
		return cluster_ko_peer_admission_current_v3(sample, locator);
	return sample->revision == publication_revision && sample->extension_serial == 0
		   && sample->fork == fork && sample->block == block
		   && RelFileLocatorEquals(sample->locator, locator)
		   && cluster_ctrc_cleaner_read_scope_current_v3(&sample->cleaner, locator, fork, block);
}

bool
cluster_ko_cleaner_enter_v3(RelFileLocator locator, const ClusterCtrcCleanerReadScopeV3 *scope)
{
	UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT(cluster_ctrc_cleaner_read_scope_current_v3(scope, locator, SPACE_FORKNUM, 0));
	if (read_scope_enter_refused)
		return false;
	read_scope_entered++;
	return true;
}

void
cluster_ko_cleaner_leave_v3(RelFileLocator locator pg_attribute_unused(),
							const ClusterCtrcCleanerReadScopeV3 *scope pg_attribute_unused())
{
	UT_ASSERT_EQ(held_count, 0);
	read_scope_left++;
}

bool
cluster_normal_stop_service_new_work(bool modifies_data)
{
	UT_ASSERT(modifies_data);
	new_service_participant_calls++;
	return allow_new_service_participant;
}

void *
palloc_extended(Size size, int flags)
{
	void *memory;
	if (held_count != 0)
		abort();
	allocation_attempts++;
	if (allocation_failure || allocation_attempts == fail_allocation_attempt)
		return NULL;
	memory = (flags & MCXT_ALLOC_ZERO) != 0 ? calloc(1, size) : malloc(size);
	if (memory != NULL)
		allocated++;
	return memory;
}

void
pfree(void *memory)
{
	if (held_count != 0 || allocated == 0 || memory == NULL)
		abort();
	allocated--;
	free(memory);
}

void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	abort();
}

void
ProcessInterrupts(void)
{
	if (held_count != 0)
		abort();
	pg_re_throw();
}

void
XLogFlush(XLogRecPtr lsn)
{
	if (held_count != 0)
		abort();
	flush_calls++;
	if (lsn > test_flush_lsn)
		test_flush_lsn = lsn;
}

XLogRecPtr
GetFlushRecPtr(TimeLineID *tli)
{
	if (held_count != 0 || tli != NULL)
		abort();
	durability_calls++;
	if (durability_hook != NULL)
		durability_hook(durability_calls);
	return test_flush_lsn;
}

XLogRecPtr
cluster_sf_observed_origin_durable_lsn(int origin)
{
	if (held_count != 0)
		abort();
	return origin_durability_hook != NULL ? origin_durability_hook(origin) : test_flush_lsn;
}

void
pg_usleep(long microsec)
{
	if (held_count != 0 || microsec != 1000L)
		abort();
	barrier_calls++;
	if (barrier_hook != NULL)
		barrier_hook();
	(void)cluster_ctrc_test_barrier_control(CTRC_TEST_BARRIER_ACK_DURABLE, false);
}

static void
test_lock_enter(const void *lock, bool sleepable)
{
	int shard = -1;
	int previous_shard = -1;

	if (CtrcShared == NULL || held_count >= lengthof(held_locks))
		abort();
	for (unsigned i = 0; i < paused_actor_count; i++)
		if (lock == paused_actor_locks[i])
			abort();
	for (unsigned i = 0; i < CLUSTER_CTRC_CLEANER_WORKERS; i++) {
		if (lock == &CtrcShared->participant_locks[i].lock)
			shard = i;
		if (held_count != 0 && held_locks[held_count - 1] == &CtrcShared->participant_locks[i].lock)
			previous_shard = i;
	}
	if ((shard < 0 && lock != &CtrcShared->origin_lock && lock != &CtrcShared->receipt_lock)
		|| (held_count != 0
			&& (held_locks[held_count - 1] == &CtrcShared->receipt_lock
				|| (lock != &CtrcShared->receipt_lock
					&& (shard < 0
						|| (held_locks[held_count - 1] != &CtrcShared->origin_lock
							&& (previous_shard < 0 || shard <= previous_shard)))))))
		abort();
	held_locks[held_count++] = lock;
	if (sleepable)
		sleepable_acquisitions++;
	else
		spin_acquisitions++;
}

static void
test_lock_leave(const void *lock)
{
	if (held_count == 0 || held_locks[held_count - 1] != lock)
		abort();
	held_locks[--held_count] = NULL;
}

static void
test_table_visit(unsigned kind)
{
	table_visits[kind]++;
	if (kind == 0 && held_count != 0 && held_locks[held_count - 1] == &CtrcShared->receipt_lock
		&& last_pool_mode == LW_EXCLUSIVE)
		shared_validation_writer_visits++;
}

static void
test_pool_upgrade(void)
{
	if (pool_upgrade_hook != NULL)
		pool_upgrade_hook();
}

void
LWLockInitialize(LWLock *lock, int tranche_id)
{
	MemSet(lock, 0, sizeof(*lock));
	lock->tranche = tranche_id;
}

bool
LWLockAcquire(LWLock *lock, LWLockMode mode)
{
	if (mode != LW_EXCLUSIVE && mode != LW_SHARED)
		abort();
	if (external_lock_hook != NULL && external_lock_hook(lock, mode, true))
		return true;
	if (lock->tranche == LWTRANCHE_CLUSTER_CTRC_PARTICIPANT)
		last_participant_lock = lock;
	if (lock == &CtrcShared->receipt_lock)
		last_pool_mode = mode;
	test_lock_enter(lock, true);
	if (lock == &CtrcShared->receipt_lock && fence_at_receipt_lock) {
		fence_at_receipt_lock = false;
		publication_fenced = true;
		publication_revision++;
	}
	return true;
}

#ifndef CTRC_CLEANER_EXTERNAL_CONDITIONAL_PROVIDER
bool
LWLockConditionalAcquire(LWLock *lock, LWLockMode mode)
{
	conditional_calls++;
	observe_conditional_calls++;
	if (native_grouped_source_exit && native_source_exit
		&& lock == native_procarray_lock && mode == LW_EXCLUSIVE)
	{
		if (native_lock_held || held_count != 0)
			abort();
		native_group_refusals++;
		return false;
	}
	if (conditional_refuse_call != 0 && conditional_calls == conditional_refuse_call)
		return false;
	if ((observe_busy_kind == 1 && lock->tranche == LWTRANCHE_CLUSTER_CTRC_PARTICIPANT)
		|| (observe_busy_kind == 2 && lock == &CtrcShared->receipt_lock)
		|| (observe_busy_kind == 3 && lock == &CtrcShared->origin_lock))
		return false;
	return LWLockAcquire(lock, mode);
}
#endif

void
LWLockRelease(LWLock *lock)
{
	if (external_lock_hook != NULL && external_lock_hook(lock, LW_SHARED, false))
		return;
	test_lock_leave(lock);
}

#ifndef CTRC_CLEANER_EXTERNAL_HELD_PROVIDER
void
ForEachLWLockHeldByMe(void (*callback)(LWLock *, LWLockMode, void *), void *context)
{
	for (unsigned i = 0; i < held_count; i++)
		callback((LWLock *)held_locks[i], LW_SHARED, context);
}
#endif

static int
test_clock_gettime(clockid_t clock_id pg_attribute_unused(), struct timespec *ts)
{
	ts->tv_sec = test_now_us / UINT64_C(1000000);
	ts->tv_nsec = (test_now_us % UINT64_C(1000000)) * 1000;
	return 0;
}

#ifndef CTRC_CLEANER_EXTERNAL_CURRENT_TIMESTAMP
TimestampTz
GetCurrentTimestamp(void)
{
	return (TimestampTz)test_now_us;
}
#endif

int
s_lock(volatile slock_t *lock pg_attribute_unused(), const char *file pg_attribute_unused(),
	   int line pg_attribute_unused(), const char *func pg_attribute_unused())
{
	abort();
}

int
cluster_conf_declared_node_count_early(void)
{
	if (config_read_hook != NULL) config_read_hook();
	return 4;
}

static bool test_shmem_attach;

void *
ShmemInitStruct(const char *name pg_attribute_unused(), Size size, bool *found)
{
	*found = test_shmem_attach;
	return *found ? CtrcShared : calloc(1, size);
}

void
cluster_undo_cleaner_wakeup(void)
{
	wake_count++;
	if (wakeup_hook != NULL)
		wakeup_hook();
}

bool
errstart(int level, const char *domain pg_attribute_unused())
{
	return level == LOG && origin_log_enabled;
}

bool
errstart_cold(int level, const char *domain)
{
	return errstart(level, domain);
}

int
errcode(int code)
{
	return code;
}

int
errmsg(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

int
errmsg_internal(const char *fmt, ...)
{
	va_list arguments;
	va_start(arguments, fmt);
	vsnprintf(origin_last_log, sizeof(origin_last_log), fmt, arguments);
	va_end(arguments);
	return 0;
}

void
errfinish(const char *file pg_attribute_unused(), int line pg_attribute_unused(),
		  const char *func pg_attribute_unused())
{
	if (origin_log_enabled) {
		UT_ASSERT_EQ(held_count, 0); UT_ASSERT_EQ(CritSectionCount, 0);
		if (strstr(origin_last_log, "PGRAC_FAMILY=CTRC_ORIGIN_REPLY") != NULL) {
			reply_log_count++;
			strlcpy(reply_last_log, origin_last_log, sizeof(reply_last_log));
		} else if (strstr(origin_last_log, "PGRAC_FAMILY=CTRC_ORIGIN_BATCH_REPLY") != NULL) {
			if (batch_reply_log_count < CLUSTER_CTRC_RECLAIM_BATCH_MAX)
				strlcpy(batch_reply_logs[batch_reply_log_count], origin_last_log, sizeof(batch_reply_logs[0]));
			batch_reply_log_count++;
			if (batch_reply_log_throw_at != 0 && batch_reply_log_count == batch_reply_log_throw_at)
				pg_re_throw();
		} else if (strstr(origin_last_log, "PGRAC_FAMILY=CTRC_PARTICIPANT_STOP") != NULL) {
			if (participant_log_count < lengthof(participant_logs))
				strlcpy(participant_logs[participant_log_count], origin_last_log,
						sizeof(participant_logs[0]));
			participant_log_count++;
		} else if (strstr(origin_last_log, "PGRAC_FAMILY=CTRC_CLEANER_ATTEMPT") != NULL) {
			UT_ASSERT(!CtrcReadScope.active);
			cleaner_log_count++;
			strlcpy(cleaner_last_log, origin_last_log, sizeof(cleaner_last_log));
		} else {
			if (origin_require_dispatch_return) UT_ASSERT(origin_dispatch_returned);
			origin_log_count++;
		}
		if (origin_log_throw) pg_re_throw();
		return;
	}
	abort();
}

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	fprintf(stderr, "%s:%d: %s\n", file, line, condition);
	abort();
}

static void
reset_fixture(void)
{
	MyBackendType = B_BACKEND;
	MemSet(&test_my_proc, 0, sizeof(test_my_proc));
	MyProc = &test_my_proc;
	test_top_full = InvalidFullTransactionId;
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
							U64FromFullTransactionId(test_top_full));
	top_full_reads = 0;
	observe_busy_kind = 0;
	observe_conditional_calls = 0;
	cluster_trace_normal_stop = origin_log_enabled = origin_log_throw = false;
	origin_driver_pending = origin_require_dispatch_return = origin_dispatch_returned = false;
	reply_log_count = 0; reply_last_log[0] = '\0';
	batch_reply_log_count = batch_reply_log_throw_at = 0;
	participant_log_count = 0; MemSet(participant_logs, 0, sizeof(participant_logs));
	cleaner_log_count = 0; cleaner_last_log[0] = '\0';
#ifdef CLUSTER_CTRC_CLEANER_OBSERVATION_PRESENT
	MemSet(CtrcCleanerBuckets, 0, sizeof(CtrcCleanerBuckets));
	MemSet(&CtrcCleanerObservation, 0, sizeof(CtrcCleanerObservation));
	MemSet(&CtrcCleanerScan, 0, sizeof(CtrcCleanerScan));
	CtrcCleanerUnsafeDropped = CtrcCleanerErrorDropped = CtrcCleanerCaptureDropped = 0;
#endif
	origin_log_count = origin_dispatch_calls = 0; origin_last_log[0] = '\0';
#ifdef CLUSTER_CTRC_ORIGIN_DISPATCH_TRACE_PRESENT
	CtrcOriginTraceCriticalSkipped = CtrcOriginTraceLwlockSkipped = 0;
#endif
#ifdef CLUSTER_CTRC_ORIGIN_REPLY_TRACE_PRESENT
	CtrcReplyTraceUnsafeSkipped = 0;
#endif
#ifdef CLUSTER_CTRC_LOCAL_BATCH_REPLY_TRACE_PRESENT
	CtrcBatchReplyTraceSkipped = 0;
#endif
	CritSectionCount = 0;
	allow_new_service_participant = true;
	new_service_participant_calls = 0;
	external_lock_hook = NULL;
	config_read_hook = NULL;
	if (held_count != 0 || allocated != 0)
		abort();
	test_shmem_attach = false;
	free(CtrcShared);
	CtrcShared = NULL;
	cluster_ctrc_shmem_init();
	wake_count = 0;
	conditional_calls = conditional_refuse_call = 0;
	test_now_us = UINT64_C(1000000);
	spin_acquisitions = 0;
	sleepable_acquisitions = 0;
	allocation_failure = false;
	allocation_attempts = fail_allocation_attempt = 0;
	flush_calls = durability_calls = barrier_calls = 0;
	test_flush_lsn = 0;
	durability_hook = NULL;
	origin_durability_hook = NULL;
	barrier_hook = NULL;
	pool_upgrade_hook = NULL;
	wakeup_hook = NULL;
	paused_actor_count = 0;
	InterruptPending = 0;
	MyAuxProcType = NotAnAuxProcess;
	memset(&CtrcReadScope, 0, sizeof(CtrcReadScope));
	CtrcReadSerial = 0;
	read_scope_enter_refused = false;
	read_scope_entered = read_scope_left = 0;
	cluster_shared_config = false;
	cluster_interconnect_tier = CLUSTER_IC_TIER_1;
	publication_fenced = fence_at_receipt_lock = false;
	publication_revision = 1;
	publication_smgr = 1;
}

static ClusterCtrcOriginEntry *
seed_origin(unsigned index, unsigned participants)
{
	ClusterCtrcTxnKeyV1 key = { 0 };
	ClusterCtrcParticipantIdentity identity = { 0 };
	ClusterCtrcOriginEntry *origin = &ctrc_origin_entries()[index];
	uint32 grant = 0;
	unsigned node;

	key.format_version = CLUSTER_CTRC_FORMAT_VERSION;
	key.owner_instance = 1;
	key.segment_id = index / TT_SLOTS_PER_SEGMENT + 1;
	key.segment_generation = 1;
	key.slot_offset = index % TT_SLOTS_PER_SEGMENT;
	key.slot_wrap = 1;
	key.xid = 7001 + index;
	key.cluster_epoch = test_cluster_epoch;
	key.system_identifier = 42;
	key.origin_boot_incarnation = 1101;
	key.formation_epoch = 23;
	key.admission_record_generation = 29;
	key.root_descriptor_incarnation = 43;
	key.root_id = 37;
	key.root_generation = 43;
	if (cluster_ctrc_origin_open_active(origin, &key, 7) != CLUSTER_CTRC_ORIGIN_OPENED)
		abort();
	/* Explicit fixture provenance, independent of the later scan reference. */
	origin->original_full_xid = FullTransactionIdFromEpochAndXid(7, 7001 + index);
	for (node = 0; node < participants; node++) {
		identity.node_id = node;
		identity.boot_incarnation = 1101 + node;
		identity.capability_record_generation = test_capability_generation;
		identity.formation_epoch = 23;
		identity.admission_record_generation = 29;
		if (cluster_ctrc_origin_record_touched(origin, &identity, CTRC_PROOF_ACTIVE, &grant)
			!= CLUSTER_CTRC_TOUCH_RECORDED)
			abort();
	}
	if (!cluster_ctrc_origin_begin_seal_entry(origin, 41 + index))
		abort();
	return origin;
}

static ClusterCtrcTxnKeyV1
fresh_origin_key(void)
{
	ClusterCtrcOriginEntry *origin = seed_origin(0, 0);
	ClusterCtrcTxnKeyV1 key = origin->key;

	MemSet(origin, 0, sizeof(*origin));
	return key;
}

/* Exercise the real selectors. Only the scheduling/producer boundary is
 * controlled here; none of these inputs is a release or supply verdict. */
static void
seed_scan_work(CtrcCleanerScanKind kind, uint64 position)
{
	uint64 nodes = CtrcShared->participant_key_entries / CtrcShared->origin_key_entries;
	unsigned origin_index = kind == CTRC_SCAN_ACK ? position / nodes : position;
	ClusterCtrcOriginEntry origin;
	ClusterCtrcOriginEntry *entry;
	uint64 participant_index;

	LWLockAcquire(&CtrcShared->origin_lock, LW_EXCLUSIVE);
	entry = seed_origin(origin_index, kind == CTRC_SCAN_RECEIPT || kind == CTRC_SCAN_ACK ? 1 : 0);
	if (kind == CTRC_SCAN_OPEN) {
		ClusterCtrcTxnKeyV1 key = entry->key;

		MemSet(entry, 0, sizeof(*entry));
		if (cluster_ctrc_origin_open_active(entry, &key, 7) != CLUSTER_CTRC_ORIGIN_OPENED)
			abort();
	} else if (kind == CTRC_SCAN_CERTIFICATE)
		(void)ctrc_origin_dispatchable_locked(entry);
	origin = *entry;
	LWLockRelease(&CtrcShared->origin_lock);
	if (kind != CTRC_SCAN_RECEIPT && kind != CTRC_SCAN_ACK)
		return;
	if (!ctrc_participant_index(&origin.key, 0, &participant_index)
		|| (kind == CTRC_SCAN_ACK && participant_index != position))
		abort();
	ctrc_participant_locks_acquire(CTRC_PARTICIPANT_ALL_SHARDS);
	LWLockAcquire(&CtrcShared->receipt_lock, LW_EXCLUSIVE);
	{
		ClusterCtrcParticipantEntry *participant = &ctrc_participant_entries()[participant_index];

		if (cluster_ctrc_participant_open(participant, &origin.key, origin.grant_generation,
										  &origin.touched[0])
			!= CLUSTER_CTRC_PARTICIPANT_OPENED)
			abort();
		if (kind == CTRC_SCAN_RECEIPT) {
			ClusterCtrcReceipt *receipt = &ctrc_receipt_entries()[position];

			participant->receipt_count = participant->applied_count = 1;
			participant->last_key_sequence = 1;
			participant->next_key_sequence = 2;
			receipt->key = origin.key;
			receipt->publication.grant_generation = origin.grant_generation;
			pg_atomic_write_u32((pg_atomic_uint32 *)&receipt->state, CTRC_RECEIPT_APPLIED);
		}
		if (cluster_ctrc_participant_close(participant, &origin.touched[0], origin.grant_generation,
										   origin.seal_generation)
			!= (kind == CTRC_SCAN_RECEIPT ? CLUSTER_CTRC_CLOSE_PENDING_DRAIN
										  : CLUSTER_CTRC_CLOSE_ACK_READY))
			abort();
	}
	LWLockRelease(&CtrcShared->receipt_lock);
	ctrc_participant_locks_release(CTRC_PARTICIPANT_ALL_SHARDS);
}

static bool
select_scan_work(CtrcCleanerScanKind kind, uint64 *position)
{
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginCertificateSnapshot certificate;
	ClusterCtrcParticipantEntry participant;
	ClusterCtrcReceipt receipt;
	uint64 participant_index;

	*position = UINT64_MAX;
	switch (kind) {
	case CTRC_SCAN_OPEN:
		if (!cluster_ctrc_origin_next_open_shared(&key))
			return false;
		*position = (uint64)(key.segment_id - 1) * TT_SLOTS_PER_SEGMENT + key.slot_offset;
		return true;
	case CTRC_SCAN_CERTIFICATE:
		if (!ctrc_origin_next_certificate_snapshot_shared(&certificate))
			return false;
		*position = certificate.origin_index;
		return true;
	case CTRC_SCAN_RECEIPT:
		return ctrc_cleaner_next_applied_receipt(&participant, &receipt, &participant_index,
												 position);
	case CTRC_SCAN_ACK:
		return ctrc_participant_find_ack_ready(&participant, position);
	default:
		abort();
	}
}

static uint64
scan_work_capacity(CtrcCleanerScanKind kind)
{
	return kind == CTRC_SCAN_RECEIPT ? CtrcShared->receipt_entries
		   : kind == CTRC_SCAN_ACK	 ? CtrcShared->participant_key_entries
									 : CtrcShared->origin_key_entries;
}

static CtrcCleanerScanKind scan_unlock_kind;
static bool scan_unlock_registered;

static bool
register_scan_work_on_unlock(LWLock *lock, LWLockMode mode pg_attribute_unused(), bool acquiring)
{
	if (acquiring || held_count != 1 || scan_unlock_registered)
		return false;
	/* Model another producer only after every original lock has been released. */
	test_lock_leave(lock);
	scan_unlock_registered = true;
	external_lock_hook = NULL;
	seed_scan_work(scan_unlock_kind, 128);
	return true;
}

UT_TEST(test_bounded_pool_selectors_observe_work_after_intervening_unlock)
{
	for (unsigned kind = 0; kind < CTRC_SCAN_COUNT; kind++) {
		uint64 position;

		reset_fixture();
		seed_scan_work(kind, 0);
		UT_ASSERT(select_scan_work(kind, &position));
		UT_ASSERT_EQ(position, 0);
		/* The successful selection above leaves the original cursor at 1. */
		reset_fixture();
		CtrcBatch.active = true;
		CtrcBatch.remaining[kind] = 128;
		scan_unlock_kind = kind;
		scan_unlock_registered = false;
		external_lock_hook = register_scan_work_on_unlock;
		UT_ASSERT(select_scan_work(kind, &position));
		UT_ASSERT(scan_unlock_registered);
		UT_ASSERT_EQ(position, 128);
		UT_ASSERT_EQ(CtrcBatch.remaining[kind], 0);
		UT_ASSERT_EQ(held_count, 0);
		CtrcBatch.active = false;
	}
}

UT_TEST(test_empty_bounded_pool_scan_keeps_round_robin_position)
{
	for (unsigned kind = 0; kind < CTRC_SCAN_COUNT; kind++) {
		uint64 position;

		reset_fixture();
		seed_scan_work(kind, 0);
		UT_ASSERT(select_scan_work(kind, &position));
		UT_ASSERT_EQ(position, 0);
		reset_fixture();
		CtrcBatch.active = true;
		CtrcBatch.remaining[kind] = 128;
		UT_ASSERT(!select_scan_work(kind, &position));
		UT_ASSERT_EQ(CtrcBatch.remaining[kind], 0);
		/* On the next pass, new low-index work must not reset the cursor. */
		seed_scan_work(kind, 4);
		seed_scan_work(kind, 256);
		CtrcBatch.remaining[kind] = scan_work_capacity(kind);
		UT_ASSERT(select_scan_work(kind, &position));
		UT_ASSERT_EQ(position, 256);
		UT_ASSERT_EQ(held_count, 0);
		CtrcBatch.active = false;
	}
}

UT_TEST(test_empty_pool_selectors_cancel_without_retaining_shared_locks)
{
	for (unsigned kind = 0; kind < CTRC_SCAN_COUNT; kind++) {
		uint64 position;
		volatile bool caught = false;

		reset_fixture();
		InterruptPending = 1;
		PG_TRY();
		{
			(void)select_scan_work(kind, &position);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		InterruptPending = 0;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_empty_dispatch_pool_scan_cancels_without_retaining_origin_lock)
{
	volatile bool caught = false;

	reset_fixture();
	InterruptPending = 1;
	PG_TRY();
	{
		ctrc_dispatch_batch_collect();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	InterruptPending = 0;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_origin_reserve_requires_published_local_top_protection)
{
	unsigned fault;

	for (fault = 0; fault < 8; fault++) {
		ClusterCtrcTxnKeyV1 key;
		ClusterCtrcOriginReservation reservation;
		ClusterCtrcSharedHeader before;

		reset_fixture();
		key = fresh_origin_key();
		test_my_proc.xid = key.xid;
		test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
		pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
								U64FromFullTransactionId(test_top_full));
		switch (fault) {
		case 0:
			MyProc = NULL;
			break;
		case 1:
			test_my_proc.xid = InvalidTransactionId;
			break;
		case 2:
			test_top_full = InvalidFullTransactionId;
			pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
									U64FromFullTransactionId(test_top_full));
			break;
		case 3:
			test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid + 1);
			pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
									U64FromFullTransactionId(test_top_full));
			break;
		case 4:
			test_my_proc.xid = key.xid + 1;
			break;
		case 5:
			key.xid = FrozenTransactionId;
			test_my_proc.xid = key.xid;
			test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
			pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
									U64FromFullTransactionId(test_top_full));
			break;
		case 6:
			key.xid = BootstrapTransactionId;
			test_my_proc.xid = key.xid;
			test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
			pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
									U64FromFullTransactionId(test_top_full));
			break;
		case 7:
			key.origin_node_id = 1;
			key.owner_instance = 2;
			key.segment_id = CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
			break;
		}
		before = *CtrcShared;
		MemSet(&reservation, 0xa5, sizeof(reservation));
		UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
					 CLUSTER_CTRC_ORIGIN_RESERVE_REFUSED);
		UT_ASSERT(ctrc_bytes_zero(&reservation, sizeof(reservation)));
		UT_ASSERT(ctrc_bytes_zero(&ctrc_origin_entries()[0], sizeof(ClusterCtrcOriginEntry)));
		UT_ASSERT(memcmp(CtrcShared, &before, sizeof(before)) == 0);
		UT_ASSERT_EQ(sleepable_acquisitions, 0);
		UT_ASSERT_EQ(spin_acquisitions, 0);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_origin_reserve_requires_same_published_original_fullxid)
{
	for (unsigned fault = 0; fault < 5; fault++)
	{
		ClusterCtrcTxnKeyV1 key;
		ClusterCtrcOriginReservation reservation;
		ClusterCtrcOriginEntry origin_before;
		ClusterCtrcSharedHeader header_before;
		uint64 published;

		reset_fixture();
		key = fresh_origin_key();
		test_my_proc.xid = key.xid;
		test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
		published = U64FromFullTransactionId(test_top_full);
		switch (fault)
		{
		case 0: published = 0; break;
		case 1: published = (UINT64CONST(6) << 32) + key.xid; break;
		case 2: published++; break;
		case 3: published = UINT64_MAX; break;
		case 4:
			key.xid = test_my_proc.xid = UINT32_MAX;
			test_top_full = FullTransactionIdFromU64(UINT64_MAX);
			published = UINT64_MAX;
			break;
		}
		pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic, published);
		origin_before = ctrc_origin_entries()[0];
		header_before = *CtrcShared;
		MemSet(&reservation, 0xa5, sizeof(reservation));
		UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
					 CLUSTER_CTRC_ORIGIN_RESERVE_REFUSED);
		UT_ASSERT(ctrc_bytes_zero(&reservation, sizeof(reservation)));
		UT_ASSERT(memcmp(&ctrc_origin_entries()[0], &origin_before, sizeof(origin_before)) == 0);
		UT_ASSERT(memcmp(CtrcShared, &header_before, sizeof(header_before)) == 0);
		UT_ASSERT_EQ(top_full_reads, 1);
		UT_ASSERT_EQ(sleepable_acquisitions, 0);
		UT_ASSERT_EQ(spin_acquisitions, 0);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_origin_reserve_protected_pending_can_cancel)
{
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginReservation reservation;
	ClusterCtrcOriginEntry *origin;

	reset_fixture();
	key = fresh_origin_key();
	test_my_proc.xid = key.xid;
	test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
							U64FromFullTransactionId(test_top_full));
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
				 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	origin = &ctrc_origin_entries()[0];
	UT_ASSERT_EQ(top_full_reads, 1);
	UT_ASSERT_EQ(sleepable_acquisitions, 1);
	UT_ASSERT_EQ(spin_acquisitions, 0);
	UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT(reservation.valid);
	UT_ASSERT_EQ(reservation.kind, CTRC_ORIGIN_RESERVATION_PENDING_OWNED);
	UT_ASSERT(FullTransactionIdEquals(reservation.original_full_xid, test_top_full));
	UT_ASSERT_EQ(origin->state, CTRC_ORIGIN_EMPTY);
	UT_ASSERT(origin->reservation_generation != 0);
	UT_ASSERT(memcmp(&origin->key, &key, sizeof(key)) == 0);
	UT_ASSERT_EQ(U64FromFullTransactionId(origin->original_full_xid),
				 U64FromFullTransactionId(FullTransactionIdFromEpochAndXid(7, 7001)));
	UT_ASSERT(cluster_ctrc_origin_cancel_pre_bind(&reservation));
	UT_ASSERT(ctrc_bytes_zero(origin, sizeof(*origin)));
}

UT_TEST(test_origin_reserve_open_replay_requires_live_original_protection)
{
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginReservation reservation, duplicate;
	ClusterCtrcOriginEntry before;
	ClusterCtrcSharedHeader header_before;
	uint32 grant;

	reset_fixture();
	key = fresh_origin_key();
	test_my_proc.xid = key.xid;
	test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
							U64FromFullTransactionId(test_top_full));
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
				 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	UT_ASSERT(cluster_ctrc_origin_open_reserved(&reservation, &grant));
	UT_ASSERT(grant != 0);
	before = ctrc_origin_entries()[0];
	header_before = *CtrcShared;
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &duplicate),
				 CLUSTER_CTRC_ORIGIN_RESERVED_EXISTING_OPEN);
	UT_ASSERT_EQ(duplicate.reservation_generation, reservation.reservation_generation);
	UT_ASSERT(FullTransactionIdEquals(duplicate.original_full_xid, reservation.original_full_xid));
	UT_ASSERT(memcmp(&ctrc_origin_entries()[0], &before, sizeof(before)) == 0);
	UT_ASSERT(memcmp(CtrcShared, &header_before, sizeof(header_before)) == 0);
	test_my_proc.xid = InvalidTransactionId;
	MemSet(&duplicate, 0xa5, sizeof(duplicate));
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &duplicate),
				 CLUSTER_CTRC_ORIGIN_RESERVE_REFUSED);
	UT_ASSERT(ctrc_bytes_zero(&duplicate, sizeof(duplicate)));
	UT_ASSERT(memcmp(&ctrc_origin_entries()[0], &before, sizeof(before)) == 0);
	UT_ASSERT(memcmp(CtrcShared, &header_before, sizeof(header_before)) == 0);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_origin_open_replay_refuses_missing_or_conflicting_original_fullxid)
{
	for (unsigned fault = 0; fault < 4; fault++) {
		ClusterCtrcTxnKeyV1 key;
		ClusterCtrcOriginReservation reservation, replay;
		ClusterCtrcOriginEntry before;
		uint64 refusals, generation;
		uint32 grant;

		reset_fixture();
		key = fresh_origin_key();
		test_my_proc.xid = key.xid;
		test_top_full = FullTransactionIdFromEpochAndXid(7, 7001);
		pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
								U64FromFullTransactionId(test_top_full));
		UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
					 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
		UT_ASSERT(cluster_ctrc_origin_open_reserved(&reservation, &grant));
		switch (fault) {
		case 0:
			test_top_full = FullTransactionIdFromEpochAndXid(8, 7001);
			pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
									U64FromFullTransactionId(test_top_full));
			break;
		case 1:
			ctrc_origin_entries()[0].original_full_xid = InvalidFullTransactionId;
			break;
		case 2:
			ctrc_origin_entries()[0].original_full_xid =
				FullTransactionIdFromEpochAndXid(7, FrozenTransactionId);
			break;
		case 3:
			ctrc_origin_entries()[0].original_full_xid =
				FullTransactionIdFromEpochAndXid(7, 7002);
			break;
		}
		before = ctrc_origin_entries()[0];
		refusals = CtrcShared->full_refusal_count;
		generation = CtrcShared->global_reservation_generation;
		MemSet(&replay, 0xa5, sizeof(replay));
		UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &replay),
					 CLUSTER_CTRC_ORIGIN_RESERVE_REFUSED);
		UT_ASSERT(ctrc_bytes_zero(&replay, sizeof(replay)));
		UT_ASSERT(memcmp(&ctrc_origin_entries()[0], &before, sizeof(before)) == 0);
		UT_ASSERT_EQ(CtrcShared->full_refusal_count, refusals + 1);
		UT_ASSERT_EQ(CtrcShared->global_reservation_generation, generation);
		UT_ASSERT_EQ(held_count, 0);
	}
}

/* The producer's original identity must survive reserve -> durable BIND ->
 * OPEN unchanged, even when the raw XID and physical key still match. */
UT_TEST(test_origin_open_reserved_refuses_original_identity_drift)
{
	for (unsigned opened = 0; opened < 2; opened++) {
		for (unsigned fault = 0; fault < 4; fault++) {
			ClusterCtrcTxnKeyV1 key;
			ClusterCtrcOriginReservation reservation;
			ClusterCtrcOriginEntry before;
			uint32 grant, next_grant;

			reset_fixture();
			key = fresh_origin_key();
			test_my_proc.xid = key.xid;
			test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
			pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
									U64FromFullTransactionId(test_top_full));
			UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
						 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
			if (opened)
				UT_ASSERT(cluster_ctrc_origin_open_reserved(&reservation, &grant));
			switch (fault) {
			case 0:
				ctrc_origin_entries()[0].original_full_xid = InvalidFullTransactionId;
				break;
			case 1:
				ctrc_origin_entries()[0].original_full_xid =
					FullTransactionIdFromEpochAndXid(7, FrozenTransactionId);
				break;
			case 2:
				ctrc_origin_entries()[0].original_full_xid =
					FullTransactionIdFromEpochAndXid(7, key.xid + 1);
				break;
			case 3:
				ctrc_origin_entries()[0].original_full_xid =
					FullTransactionIdFromEpochAndXid(8, key.xid);
				break;
			}
			before = ctrc_origin_entries()[0];
			next_grant = CtrcShared->global_grant_generation;
			grant = UINT32_MAX;
			UT_ASSERT(!cluster_ctrc_origin_open_reserved(&reservation, &grant));
			UT_ASSERT_EQ(grant, 0);
			UT_ASSERT(memcmp(&ctrc_origin_entries()[0], &before, sizeof(before)) == 0);
			UT_ASSERT_EQ(CtrcShared->global_grant_generation, next_grant);
			UT_ASSERT_EQ(top_full_reads, 1);
			UT_ASSERT_EQ(held_count, 0);
		}
	}
}

UT_TEST(test_origin_open_reserved_refuses_invalid_handle_identity)
{
	for (unsigned opened = 0; opened < 2; opened++) {
		for (unsigned fault = 0; fault < 4; fault++) {
			ClusterCtrcTxnKeyV1 key;
			ClusterCtrcOriginReservation reservation;
			ClusterCtrcOriginEntry before;
			uint32 grant, next_grant;

			reset_fixture();
			key = fresh_origin_key();
			test_my_proc.xid = key.xid;
			test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
			pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
									U64FromFullTransactionId(test_top_full));
			UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
						 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
			if (opened)
				UT_ASSERT(cluster_ctrc_origin_open_reserved(&reservation, &grant));
			before = ctrc_origin_entries()[0];
			next_grant = CtrcShared->global_grant_generation;
			switch (fault) {
			case 0:
				reservation.original_full_xid = InvalidFullTransactionId;
				break;
			case 1:
				reservation.original_full_xid =
					FullTransactionIdFromEpochAndXid(7, FrozenTransactionId);
				break;
			case 2:
				reservation.original_full_xid =
					FullTransactionIdFromEpochAndXid(7, key.xid + 1);
				break;
			case 3:
				reservation.original_full_xid =
					FullTransactionIdFromEpochAndXid(8, key.xid);
				break;
			}
			grant = UINT32_MAX;
			UT_ASSERT(!cluster_ctrc_origin_open_reserved(&reservation, &grant));
			UT_ASSERT_EQ(grant, 0);
			UT_ASSERT(memcmp(&ctrc_origin_entries()[0], &before, sizeof(before)) == 0);
			UT_ASSERT_EQ(CtrcShared->global_grant_generation, next_grant);
			UT_ASSERT_EQ(top_full_reads, 1);
			UT_ASSERT_EQ(held_count, 0);
		}
	}
}

UT_TEST(test_origin_reserved_cleanup_refuses_original_identity_drift)
{
	for (unsigned post_bind = 0; post_bind < 2; post_bind++) {
		ClusterCtrcTxnKeyV1 key;
		ClusterCtrcOriginReservation reservation;
		ClusterCtrcOriginEntry before;

		reset_fixture();
		key = fresh_origin_key();
		test_my_proc.xid = key.xid;
		test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
		pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
								U64FromFullTransactionId(test_top_full));
		UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
					 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
		ctrc_origin_entries()[0].original_full_xid =
			FullTransactionIdFromEpochAndXid(8, key.xid);
		before = ctrc_origin_entries()[0];
		if (post_bind)
			UT_ASSERT(!cluster_ctrc_origin_block_post_bind(&reservation));
		else
			UT_ASSERT(!cluster_ctrc_origin_cancel_pre_bind(&reservation));
		UT_ASSERT(memcmp(&ctrc_origin_entries()[0], &before, sizeof(before)) == 0);
		UT_ASSERT_EQ(top_full_reads, 1);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_origin_open_reserved_keeps_protected_original_identity)
{
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginReservation reservation, duplicate;
	FullTransactionId original;
	uint32 grant, replay_grant;

	reset_fixture();
	key = fresh_origin_key();
	test_my_proc.xid = key.xid;
	test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
							U64FromFullTransactionId(test_top_full));
	original = test_top_full;
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
				 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	/* OPEN consumes the retained producer identity, never a fresh raw-XID
	 * widening or a second PGPROC sample. */
	test_top_full = FullTransactionIdFromEpochAndXid(8, key.xid);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
							U64FromFullTransactionId(test_top_full));
	UT_ASSERT(cluster_ctrc_origin_open_reserved(&reservation, &grant));
	UT_ASSERT_EQ(top_full_reads, 1);
	UT_ASSERT(FullTransactionIdEquals(ctrc_origin_entries()[0].original_full_xid, original));
	test_top_full = original;
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
							U64FromFullTransactionId(test_top_full));
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &duplicate),
				 CLUSTER_CTRC_ORIGIN_RESERVED_EXISTING_OPEN);
	UT_ASSERT(cluster_ctrc_origin_open_reserved(&duplicate, &replay_grant));
	UT_ASSERT_EQ(replay_grant, grant);
	UT_ASSERT_EQ(top_full_reads, 2);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_new_seals_do_not_starve_old_pending)
{
	ClusterCtrcCloseDispatch dispatch;
	unsigned i;
	unsigned revisited = 0;

	reset_fixture();
	for (i = 0; i < 256; i++) {
		ClusterCtrcOriginEntry *origin;

		seed_origin(i, 1);
		UT_ASSERT(cluster_ctrc_origin_next_close_dispatch_shared(&dispatch));
		if (i != 0 && dispatch.key.xid == 7001)
			revisited++;
		origin = &ctrc_origin_entries()[dispatch.key.xid - 7001];
		UT_ASSERT(cluster_ctrc_origin_note_close_reply_entry(origin, 0, dispatch.request_id,
															 CTRC_SEAL_REPLY_PENDING_DRAIN));
	}
	UT_ASSERT(revisited > 0);
}

UT_TEST(test_pending_participant_does_not_starve_peer)
{
	ClusterCtrcCloseDispatch dispatch;
	unsigned seen = 0;
	unsigned i;

	reset_fixture();
	seed_origin(0, 2);
	for (i = 0; i < 4; i++) {
		UT_ASSERT(cluster_ctrc_origin_next_close_dispatch_shared(&dispatch));
		seen |= 1U << dispatch.participant.node_id;
		UT_ASSERT(cluster_ctrc_origin_note_close_reply_shared(
			dispatch.request_id, dispatch.participant.node_id, CTRC_SEAL_REPLY_PENDING_DRAIN));
	}
	UT_ASSERT_EQ(seen, 3);
}

UT_TEST(test_duplicate_pending_is_accepted_without_wakeup)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcOriginEntry before;
	unsigned wakes;
	uint64 progress;

	reset_fixture();
	origin = seed_origin(0, 1);
	UT_ASSERT(cluster_ctrc_origin_arm_close_entry(origin, 0, 99));
	UT_ASSERT(cluster_ctrc_origin_note_close_reply_shared(99, 0, CTRC_SEAL_REPLY_PENDING_DRAIN));
	before = *origin;
	wakes = wake_count;
	progress = cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS);
	UT_ASSERT(wakes > 0);
	UT_ASSERT(cluster_ctrc_origin_note_close_reply_shared(99, 0, CTRC_SEAL_REPLY_PENDING_DRAIN));
	UT_ASSERT_EQ(memcmp(origin, &before, sizeof(before)), 0);
	UT_ASSERT_EQ(wake_count, wakes);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS), progress);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_PENDING_DUPLICATE), 1);
}

UT_TEST(test_uncorrelated_reply_cannot_progress)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcOriginEntry before;

	reset_fixture();
	origin = seed_origin(0, 1);
	UT_ASSERT(cluster_ctrc_origin_arm_close_entry(origin, 0, 99));
	before = *origin;
	UT_ASSERT(!cluster_ctrc_origin_note_close_reply_shared(100, 0, CTRC_SEAL_REPLY_PENDING_DRAIN));
	UT_ASSERT_EQ(memcmp(origin, &before, sizeof(before)), 0);
	UT_ASSERT_EQ(wake_count, 0);
}

UT_TEST(test_batch_is_bounded_oldest_first_and_fair)
{
	bool seen[160] = { false };
	ClusterCtrcCloseDispatch dispatch;
	unsigned pass;
	unsigned i;

	reset_fixture();
	for (i = 0; i < lengthof(seen); i++)
		seed_origin(i, 1);
	CtrcBatch.active = true;
	for (pass = 0; pass < 5; pass++) {
		bool in_batch[160] = { false };
		unsigned count = 0;

		ctrc_dispatch_batch_collect();
		UT_ASSERT_EQ(CtrcBatch.dispatch_count, 64);
		for (i = 0; i < 32; i++)
			UT_ASSERT_EQ(CtrcBatch.dispatch_index[i], i);
		while (cluster_ctrc_origin_next_close_dispatch_shared(&dispatch)) {
			unsigned index = dispatch.key.xid - 7001;

			UT_ASSERT(index < lengthof(seen));
			UT_ASSERT(!in_batch[index]);
			in_batch[index] = true;
			seen[index] = true;
			count++;
			/* Deliberately never ACK the oldest or any peer. */
			UT_ASSERT(cluster_ctrc_origin_note_close_reply_shared(dispatch.request_id, 0,
																  CTRC_SEAL_REPLY_PENDING_DRAIN));
		}
		UT_ASSERT_EQ(count, 64);
		UT_ASSERT(!cluster_ctrc_origin_next_close_dispatch_shared(&dispatch));
	}
	for (i = 0; i < lengthof(seen); i++)
		UT_ASSERT(seen[i]);
	CtrcBatch.active = false;
}

UT_TEST(test_batch_hint_rechecks_current_identity)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcTxnKeyV1 previous;

	reset_fixture();
	origin = seed_origin(0, 1);
	previous = origin->key;
	CtrcBatch.active = true;
	ctrc_dispatch_batch_collect();
	/* Controlled slot replacement between selection and arm. No proof is
	 * carried by the batch; arm must build only the new current identity. */
	MemSet(origin, 0, sizeof(*origin));
	origin = seed_origin(0, 1);
	origin->key.slot_wrap++;
	origin->key.xid++;
	origin->seal_generation++;
	UT_ASSERT(cluster_ctrc_origin_next_close_dispatch_shared(&dispatch));
	UT_ASSERT_EQ(dispatch.key.xid, origin->key.xid);
	UT_ASSERT_EQ(dispatch.key.slot_wrap, origin->key.slot_wrap);
	UT_ASSERT(memcmp(&dispatch.key, &previous, sizeof(previous)) != 0);
	UT_ASSERT(!cluster_ctrc_origin_next_close_dispatch_shared(&dispatch));
	CtrcBatch.active = false;
}

UT_TEST(test_scan_budget_prevents_same_pending_item_revisit)
{
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginEntry *origin;
	unsigned count = 0;

	reset_fixture();
	origin = seed_origin(0, 0);
	/* Real OPEN entry: the terminal sample may retain it. The selector
	 * must not rescan the same entry during this bounded pass. */
	origin->state = CTRC_ORIGIN_OPEN;
	CtrcBatch.active = true;
	CtrcBatch.remaining[CTRC_SCAN_OPEN] = CtrcShared->origin_key_entries;
	while (cluster_ctrc_origin_next_open_shared(&key)) {
		count++;
		UT_ASSERT(count <= 1);
		if (count > 1)
			break;
	}
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT_EQ(CtrcBatch.remaining[CTRC_SCAN_OPEN], 0);
	UT_ASSERT(!cluster_ctrc_origin_next_open_shared(&key));
	CtrcBatch.active = false;
}

UT_TEST(test_observed_age_resets_without_releasing_authority)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcOriginEntry before;

	reset_fixture();
	origin = seed_origin(0, 1);
	before = *origin;
	ctrc_dispatch_batch_collect();
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_DISPATCH_BACKLOG), 1);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_PENDING_OBSERVED_AGE_MS), 0);
	test_now_us += UINT64_C(9000000);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_OBSERVATION_AGE_MS), 9000);
	ctrc_dispatch_batch_collect();
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_PENDING_OBSERVED_AGE_MS), 9000);
	UT_ASSERT_EQ(memcmp(origin, &before, sizeof(before)), 0);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS), 0);
	origin->seal_generation++;
	ctrc_dispatch_batch_collect();
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_PENDING_OBSERVED_AGE_MS), 0);
	MemSet(origin, 0, sizeof(*origin));
	ctrc_dispatch_batch_collect();
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_DISPATCH_BACKLOG), 0);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_PENDING_OBSERVED_AGE_MS), 0);
}

UT_TEST(test_participant_duplicate_pending_does_not_wake)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcParticipantEntry *participant;
	ClusterCtrcLocalReleaseAckV1 ack;
	uint64 index;
	uint64 progress;
	unsigned wakes;
	uint16 reason;

	reset_fixture();
	origin = seed_origin(0, 1);
	UT_ASSERT(ctrc_participant_index(&origin->key, 0, &index));
	participant = &ctrc_participant_entries()[index];
	UT_ASSERT_EQ(cluster_ctrc_participant_open(participant, &origin->key, origin->grant_generation,
											   &origin->touched[0]),
				 CLUSTER_CTRC_PARTICIPANT_OPENED);
	/* A single prepared, not-yet-applied publication holds the close. This
	 * fixture exercises the reply contract, not receipt/disk durability. */
	participant->receipt_count = 1;
	participant->prepared_count = 1;
	participant->last_key_sequence = 1;
	participant->next_key_sequence = 2;
	UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(
					 &origin->key, &origin->touched[0], origin->grant_generation,
					 origin->seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack),
				 CTRC_SEAL_REPLY_PENDING_DRAIN);
	wakes = wake_count;
	progress = cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS);
	UT_ASSERT(wakes > 0);
	UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(
					 &origin->key, &origin->touched[0], origin->grant_generation,
					 origin->seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack),
				 CTRC_SEAL_REPLY_PENDING_DRAIN);
	UT_ASSERT_EQ(wake_count, wakes);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS), progress);
	UT_ASSERT_EQ(participant->prepared_count, 1);
	UT_ASSERT_EQ(participant->state, CTRC_PARTICIPANT_CLOSED_DRAINING);
}

UT_TEST(test_real_ack_and_certificate_consumers_are_idempotent)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcOriginCertificateSnapshot snapshot;
	uint64 progress;
	unsigned wakes;
	unsigned node;

	reset_fixture();
	origin = seed_origin(0, 2);
	for (node = 0; node < 2; node++) {
		ClusterCtrcParticipantEntry participant = { 0 };
		ClusterCtrcLocalReleaseAckV1 summary = { 0 };
		ClusterCtrcLocalReleaseAckV1 ack;
		uint16 reason;

		UT_ASSERT_EQ(cluster_ctrc_participant_open(&participant, &origin->key,
												   origin->grant_generation,
												   &origin->touched[node]),
					 CLUSTER_CTRC_PARTICIPANT_OPENED);
		UT_ASSERT(cluster_ctrc_origin_arm_close_entry(origin, node, 100 + node));
		/* Actual zero-range ACK encoder, not an ACK-shaped literal. */
		UT_ASSERT_EQ(cluster_ctrc_participant_request_apply(
						 &participant, &summary, &origin->key, &origin->touched[node],
						 origin->grant_generation, origin->seal_generation,
						 CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack),
					 CTRC_SEAL_REPLY_LOCAL_RELEASE_ACK);
		UT_ASSERT(cluster_ctrc_origin_ack_land_shared(100 + node, &ack));
		progress = cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS);
		wakes = wake_count;
		UT_ASSERT(cluster_ctrc_origin_ack_land_shared(100 + node, &ack));
		UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS), progress);
		UT_ASSERT_EQ(wake_count, wakes);
		if (node == 0)
			UT_ASSERT(!ctrc_origin_certificate_snapshot_index_locked(0, &snapshot));
	}
	UT_ASSERT(!ctrc_origin_dispatchable_locked(origin));
	UT_ASSERT_EQ(origin->state, CTRC_ORIGIN_CERTIFYING);
	UT_ASSERT(ctrc_origin_certificate_snapshot_index_locked(0, &snapshot));
	/* This call tests the in-memory edge AFTER the separately tested durable
	 * publication point. It does not simulate a successful disk write. */
	UT_ASSERT(cluster_ctrc_origin_certificate_commit_entry(origin, &snapshot));
	UT_ASSERT(cluster_ctrc_origin_arm_certificate_entry(origin, 0, 200));
	UT_ASSERT(cluster_ctrc_origin_note_certificate_reply_shared(
		200, 0, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED));
	progress = cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS);
	wakes = wake_count;
	UT_ASSERT(cluster_ctrc_origin_note_certificate_reply_shared(
		200, 0, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED));
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS), progress);
	UT_ASSERT_EQ(wake_count, wakes);
	UT_ASSERT_EQ(origin->state, CTRC_ORIGIN_RELEASE_PROVEN);
	UT_ASSERT(cluster_ctrc_origin_arm_certificate_entry(origin, 1, 201));
	UT_ASSERT(cluster_ctrc_origin_note_certificate_reply_shared(
		201, 1, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED));
	UT_ASSERT(ctrc_bytes_zero(origin, sizeof(*origin)));
	UT_ASSERT(!cluster_ctrc_origin_note_certificate_reply_shared(
		200, 0, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED));
	UT_ASSERT(ctrc_bytes_zero(origin, sizeof(*origin)));
}

UT_TEST(test_receipt_and_ack_scans_do_not_retry_retained_entries)
{
	ClusterCtrcParticipantEntry participant_copy;
	ClusterCtrcReceipt receipt_copy;
	uint64 participant_index;
	uint64 receipt_index;
	bool seen[2] = { false };
	unsigned count = 0;
	unsigned i;

	reset_fixture();
	for (i = 0; i < 2; i++) {
		ClusterCtrcOriginEntry *origin = seed_origin(i, 1);
		ClusterCtrcParticipantEntry *participant;
		ClusterCtrcReceipt *receipt = &ctrc_receipt_entries()[i];

		UT_ASSERT(ctrc_participant_index(&origin->key, 0, &participant_index));
		participant = &ctrc_participant_entries()[participant_index];
		UT_ASSERT_EQ(cluster_ctrc_participant_open(participant, &origin->key,
												   origin->grant_generation, &origin->touched[0]),
					 CLUSTER_CTRC_PARTICIPANT_OPENED);
		participant->receipt_count = 1;
		participant->applied_count = 1;
		participant->last_key_sequence = 1;
		participant->next_key_sequence = 2;
		UT_ASSERT_EQ(cluster_ctrc_participant_close(participant, &origin->touched[0],
													origin->grant_generation,
													origin->seal_generation),
					 CLUSTER_CTRC_CLOSE_PENDING_DRAIN);
		receipt->key = origin->key;
		receipt->publication.grant_generation = origin->grant_generation;
		pg_atomic_write_u32((pg_atomic_uint32 *)&receipt->state, CTRC_RECEIPT_APPLIED);
	}
	CtrcBatch.active = true;
	CtrcBatch.remaining[CTRC_SCAN_RECEIPT] = CtrcShared->receipt_entries;
	while (ctrc_cleaner_next_applied_receipt(&participant_copy, &receipt_copy, &participant_index,
											 &receipt_index)) {
		UT_ASSERT(receipt_index < 2);
		UT_ASSERT(!seen[receipt_index]);
		seen[receipt_index] = true;
		if (++count > 2)
			break;
		/* Leave APPLIED unchanged to model a failed physical clean. */
	}
	UT_ASSERT_EQ(count, 2);
	UT_ASSERT_EQ(CtrcBatch.remaining[CTRC_SCAN_RECEIPT], 0);
	for (i = 0; i < 2; i++) {
		ClusterCtrcOriginEntry *origin = &ctrc_origin_entries()[i];
		ClusterCtrcParticipantEntry *participant;

		UT_ASSERT(ctrc_participant_index(&origin->key, 0, &participant_index));
		participant = &ctrc_participant_entries()[participant_index];
		participant->applied_count = 0;
		participant->cleaned_count = 1;
	}
	count = 0;
	MemSet(seen, 0, sizeof(seen));
	CtrcBatch.remaining[CTRC_SCAN_ACK] = CtrcShared->participant_key_entries;
	while (ctrc_participant_find_ack_ready(&participant_copy, &participant_index)) {
		unsigned index = participant_copy.key.xid - 7001;

		UT_ASSERT(index < 2);
		UT_ASSERT(!seen[index]);
		seen[index] = true;
		if (++count > 2)
			break;
		/* The ACK provider may retain this snapshot on durability failure. */
	}
	UT_ASSERT_EQ(count, 2);
	UT_ASSERT_EQ(CtrcBatch.remaining[CTRC_SCAN_ACK], 0);
	CtrcBatch.active = false;
}

UT_TEST(test_certificate_scan_bounds_unpublished_candidates)
{
	ClusterCtrcOriginCertificateSnapshot snapshot;
	bool seen[2] = { false };
	unsigned count = 0;
	unsigned i;

	reset_fixture();
	for (i = 0; i < 2; i++) {
		ClusterCtrcOriginEntry *origin = seed_origin(i, 0);

		UT_ASSERT(!ctrc_origin_dispatchable_locked(origin));
		UT_ASSERT_EQ(origin->state, CTRC_ORIGIN_CERTIFYING);
	}
	CtrcBatch.active = true;
	CtrcBatch.remaining[CTRC_SCAN_CERTIFICATE] = CtrcShared->origin_key_entries;
	while (ctrc_origin_next_certificate_snapshot_shared(&snapshot)) {
		UT_ASSERT(snapshot.origin_index < 2);
		UT_ASSERT(!seen[snapshot.origin_index]);
		seen[snapshot.origin_index] = true;
		if (++count > 2)
			break;
		/* No certificate is published; repeated selection is still bounded. */
	}
	UT_ASSERT_EQ(count, 2);
	UT_ASSERT_EQ(CtrcBatch.remaining[CTRC_SCAN_CERTIFICATE], 0);
	UT_ASSERT_EQ(ctrc_origin_entries()[0].state, CTRC_ORIGIN_CERTIFYING);
	UT_ASSERT_EQ(ctrc_origin_entries()[1].state, CTRC_ORIGIN_CERTIFYING);
	CtrcBatch.active = false;
}

/* Build one real pending receipt, cancel it without publishing a page
 * reference, then close and encode its actual nonempty ACK. The fixture
 * owns no disk or page I/O and must not claim durability of an applied row. */
static void
fixture_receipt_inputs(ClusterCtrcOriginEntry *origin, uint64 operation_id,
	ClusterCtrcPublicationIdV1 *publication_out, ClusterCtrcTargetV1 *target_out)
{
	ClusterCtrcPublicationIdV1 publication = { 0 };
	ClusterCtrcTargetV1 target = { 0 };

	publication.requester_node_id = 0;
	publication.requester_boot_incarnation = origin->touched[0].boot_incarnation;
	publication.capability_record_generation = origin->touched[0].capability_record_generation;
	publication.requester_backend_id = 11;
	publication.wire_request_id = 101;
	publication.operation_id = operation_id;
	publication.attempt_generation = 1;
	publication.member_ordinal = UINT16_MAX;
	publication.reference_kind = CTRC_REF_HEAP_ITL_UBA;
	publication.target_kind = CTRC_TARGET_PAGE_PENDING_ITL_SLOT;
	publication.grant_generation = origin->grant_generation;
	target.kind = CTRC_TARGET_PAGE_PENDING_ITL_SLOT;
	target.spc_oid = 1663;
	target.db_oid = 5;
	target.rel_number = 9001;
	target.block_number = 44;
	target.predecessor_page_lsn_origin_node_id = CLUSTER_CTRC_PAGE_LSN_ORIGIN_INVALID;
	target.publication_own_generation = 17;
	target.publication_acquisition_epoch = 19;
	target.relation_persistence = 'p';
	target.needs_wal = true;
	target.page_operation_kind = 1;
	*publication_out = publication;
	*target_out = target;
}

static ClusterCtrcPrepareResult
prepare_fixture_receipt(ClusterCtrcOriginEntry *origin, uint64 operation_id,
						ClusterCtrcReceiptHandle *handle)
{
	ClusterCtrcPublicationIdV1 publication;
	ClusterCtrcTargetV1 target;

	fixture_receipt_inputs(origin, operation_id, &publication, &target);
	return cluster_ctrc_receipt_prepare_shared(
		&origin->key, &origin->touched[0], origin->grant_generation, &publication, &target, handle);
}

static void
zero_shared_fixture(ClusterCtrcReceiptHandle *handle, ClusterCtrcTargetV1 *target)
{
	ClusterCtrcOriginEntry *origin;
	reset_fixture();
	origin = seed_origin(0, 1);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 901, handle), CLUSTER_CTRC_PREPARE_READY);
	*target = handle->receipt->target;
	target->kind = CTRC_TARGET_EXACT_ITL_SLOT;
	target->itl_xid = origin->key.xid;
	target->itl_class = 1;
	target->itl_slot_wrap = 1;
	target->uba[0] = 1;
	target->planned_predecessor_sha256[0] = 1;
	target->planned_successor_sha256[0] = 2;
	zero_cas_target = (pg_atomic_uint32 *)&handle->receipt->state;
	zero_cas_attempts = zero_cas_failures = 0;
}

UT_TEST(test_shared_exact_zero_binds_original_handle_target_and_generation)
{
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcTargetV1 target, pending;
	ClusterCtrcApplyEvidence baseline;
	ClusterCtrcApplyToken token;
	uint64 generation;

	zero_shared_fixture(&handle, &target);
	pending = handle.receipt->target;
	UT_ASSERT(cluster_ctrc_receipt_capture_apply_evidence(&handle, &pending, false, &baseline));
	target.block_number++;
	UT_ASSERT_EQ(cluster_ctrc_receipt_apply_shared(&handle, &target, &token),
		CLUSTER_CTRC_APPLY_RETRY_REQUIRED);
	UT_ASSERT_EQ(token.evidence.effect, CLUSTER_CTRC_EFFECT_ZERO_NO_MUTATION);
	UT_ASSERT_EQ(zero_cas_attempts, 0);
	UT_ASSERT(cluster_ctrc_receipt_apply_evidence_recheck(&token.evidence));
	UT_ASSERT_EQ(memcmp(&baseline.prior_target, &token.evidence.prior_target, sizeof(pending)), 0);
	generation = handle.receipt->publication.journal_slot_generation;
	handle.receipt->publication.journal_slot_generation++;
	UT_ASSERT(!cluster_ctrc_receipt_apply_evidence_recheck(&token.evidence));
	handle.receipt->publication.journal_slot_generation = generation;
	token.evidence.prior_target.block_number++;
	UT_ASSERT(!cluster_ctrc_receipt_apply_evidence_recheck(&token.evidence));

	target.block_number--;
	UT_ASSERT_EQ(cluster_ctrc_receipt_apply_shared(&handle, &target, &token), CLUSTER_CTRC_APPLY_APPLIED);
	UT_ASSERT(!cluster_ctrc_receipt_apply_evidence_recheck(&baseline));
	UT_ASSERT(cluster_ctrc_receipt_capture_apply_evidence(&handle, &pending, true, &baseline));
	zero_cas_attempts = 0;
	target.planned_predecessor_sha256[0] ^= 1;
	UT_ASSERT_EQ(cluster_ctrc_receipt_retarget_itl_shared(&handle, &pending, &target, &token),
		CLUSTER_CTRC_APPLY_RETRY_REQUIRED);
	UT_ASSERT_EQ(token.evidence.effect, CLUSTER_CTRC_EFFECT_ZERO_NO_MUTATION);
	UT_ASSERT_EQ(zero_cas_attempts, 0);
	UT_ASSERT(cluster_ctrc_receipt_apply_evidence_recheck(&token.evidence));
	UT_ASSERT_EQ(handle.participant->applied_count, 1);
	UT_ASSERT_EQ(handle.participant->prepared_count, 0);
	zero_cas_target = NULL;
}

UT_TEST(test_shared_failed_cas_and_later_equality_never_produce_zero)
{
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcTargetV1 target, pending;
	ClusterCtrcApplyEvidence baseline;
	ClusterCtrcApplyToken token;

	zero_shared_fixture(&handle, &target);
	pending = handle.receipt->target;
	UT_ASSERT(cluster_ctrc_receipt_capture_apply_evidence(&handle, &pending, false, &baseline));
	zero_cas_failures = 1;
	UT_ASSERT_EQ(cluster_ctrc_receipt_apply_shared(&handle, &target, &token),
		CLUSTER_CTRC_APPLY_RETRY_REQUIRED);
	UT_ASSERT_EQ(zero_cas_attempts, 1);
	UT_ASSERT_EQ(handle.receipt->state, CTRC_RECEIPT_PREPARED);
	UT_ASSERT_EQ(token.evidence.effect, CLUSTER_CTRC_EFFECT_CHANGED);
	UT_ASSERT(!cluster_ctrc_receipt_apply_evidence_recheck(&baseline));
	/* Equality after the fact does not change the original branch result. */
	handle.receipt->target = baseline.prior_target;
	UT_ASSERT(cluster_ctrc_receipt_apply_evidence_recheck(&baseline));
	UT_ASSERT_EQ(token.evidence.effect, CLUSTER_CTRC_EFFECT_CHANGED);
	UT_ASSERT_EQ(cluster_ctrc_receipt_apply_shared(&handle, &target, &token), CLUSTER_CTRC_APPLY_APPLIED);
	UT_ASSERT(cluster_ctrc_receipt_capture_apply_evidence(&handle, &pending, true, &baseline));
	memcpy(target.planned_predecessor_sha256, target.planned_successor_sha256,
		sizeof(target.planned_predecessor_sha256));
	target.uba[0]++;
	target.planned_successor_sha256[0]++;
	zero_cas_failures = 1;
	zero_cas_attempts = 0;
	UT_ASSERT_EQ(cluster_ctrc_receipt_retarget_itl_shared(&handle, &pending, &target, &token),
		CLUSTER_CTRC_APPLY_FAIL_CLOSED);
	UT_ASSERT_EQ(zero_cas_attempts, 1);
	UT_ASSERT_EQ(token.evidence.effect, CLUSTER_CTRC_EFFECT_UNKNOWN);
	UT_ASSERT(cluster_ctrc_receipt_apply_evidence_recheck(&baseline));
	zero_cas_target = NULL;
}

UT_TEST(test_native_zero_denial_is_gated_and_preserves_original_shared_owner)
{
	for (unsigned variant = 0; variant < 8; variant++) {
		ClusterCtrcReceiptHandle handle;
		ClusterCtrcTargetV1 target, pending;
		ClusterCtrcReceipt before;
		ClusterCtrcApplyToken token;
		bool reuse = (variant & 1) != 0;
		bool deny = (variant & 2) != 0 && (variant & 4) == 0;
		uint64 prepared, applied;
		ClusterCtrcApplyResult result;

		zero_shared_fixture(&handle, &target);
		pending = handle.receipt->target;
		cluster_injection_armed_count = 0;
		if (reuse) {
			UT_ASSERT_EQ(cluster_ctrc_receipt_apply_shared(&handle, &target, &token),
				CLUSTER_CTRC_APPLY_APPLIED);
			memcpy(target.planned_predecessor_sha256, target.planned_successor_sha256, 32);
			target.planned_successor_sha256[0]++;
			target.uba[0]++;
		}
		before = *handle.receipt;
		prepared = handle.participant->prepared_count;
		applied = handle.participant->applied_count;
		zero_cas_attempts = zero_deny_hits = 0;
		zero_deny_remaining = 1;
		zero_deny_pending = false;
		cluster_injection_armed_count = 1;
		cluster_trace_normal_stop = (variant & 2) != 0;
		CritSectionCount = (variant & 4) != 0;
		result = reuse
			? cluster_ctrc_receipt_retarget_itl_shared(&handle, &pending, &target, &token)
			: cluster_ctrc_receipt_apply_shared(&handle, &target, &token);
		UT_ASSERT_EQ(result, deny ? CLUSTER_CTRC_APPLY_RETRY_REQUIRED : CLUSTER_CTRC_APPLY_APPLIED);
		UT_ASSERT_EQ(zero_deny_hits, deny ? 1 : 0);
		if (deny) {
			UT_ASSERT_EQ(token.evidence.effect, CLUSTER_CTRC_EFFECT_ZERO_NO_MUTATION);
			UT_ASSERT(!token.valid);
			UT_ASSERT_EQ(zero_cas_attempts, 0);
			UT_ASSERT_EQ(memcmp(&before, handle.receipt, sizeof(before)), 0);
			UT_ASSERT_EQ(handle.participant->prepared_count, prepared);
			UT_ASSERT_EQ(handle.participant->applied_count, applied);
			UT_ASSERT(cluster_ctrc_receipt_apply_evidence_recheck(&token.evidence));
			/* The next call is the original APPLY/retarget, not injected success. */
			UT_ASSERT_EQ(reuse
				? cluster_ctrc_receipt_retarget_itl_shared(&handle, &pending, &target, &token)
				: cluster_ctrc_receipt_apply_shared(&handle, &target, &token),
				CLUSTER_CTRC_APPLY_APPLIED);
			UT_ASSERT(zero_cas_attempts > 0);
		}
		cluster_injection_armed_count = 0;
		cluster_trace_normal_stop = false;
		CritSectionCount = 0;
		zero_cas_target = NULL;
	}
}

UT_TEST(test_local_receipt_refuses_missing_or_aliased_origin_protection)
{
	for (unsigned fault = 0; fault < 17; fault++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcOriginEntry request, before;
		ClusterCtrcParticipantEntry participant;
		ClusterCtrcReceiptHandle handle;
		uint64 pi;

		reset_fixture();
		origin = seed_origin(0, 1);
		request = *origin;
		UT_ASSERT(ctrc_participant_index(&request.key, 0, &pi));
		participant = ctrc_participant_entries()[pi];
		switch (fault) {
		case 0:
			MemSet(origin, 0, sizeof(*origin));
			break;
		case 1:
			origin->state = CTRC_ORIGIN_RELEASE_PROVEN;
			break;
		case 2:
			origin->state = CTRC_ORIGIN_BLOCKED;
			break;
		case 3:
			origin->state = UINT8_MAX;
			break;
		case 4:
			origin->key.xid++;
			break;
		case 5:
			origin->key.slot_wrap++;
			break;
		case 6:
			origin->key.segment_generation++;
			break;
		case 7:
			origin->key.origin_boot_incarnation++;
			break;
		case 8:
			origin->key.root_generation++;
			break;
		case 9:
			origin->grant_generation++;
			break;
		case 10:
			origin->touched_bitmap = 0;
			break;
		case 11:
			origin->touched[0].boot_incarnation++;
			break;
		case 12:
			origin->touched[0].capability_record_generation++;
			break;
		case 13:
			origin->touched[0].formation_epoch++;
			break;
		case 14:
			origin->touched[0].admission_record_generation++;
			break;
		case 15:
			origin->key.system_identifier++;
			break;
		case 16:
			origin->key.cluster_epoch++;
			break;
		}
		before = *origin;
		MemSet(&handle, 0xa5, sizeof(handle));
		UT_ASSERT_EQ(prepare_fixture_receipt(&request, 201, &handle), CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT(ctrc_bytes_zero(&handle, sizeof(handle)));
		UT_ASSERT_EQ(memcmp(origin, &before, sizeof(before)), 0);
		UT_ASSERT_EQ(memcmp(&participant, &ctrc_participant_entries()[pi], sizeof(participant)), 0);
		UT_ASSERT_EQ(ctrc_participant_receipt_heads()[pi], 0);
		for (uint64 i = 0; i < CtrcShared->receipt_entries; i++)
			UT_ASSERT(ctrc_bytes_zero(&ctrc_receipt_entries()[i], sizeof(ClusterCtrcReceipt)));
		UT_ASSERT_EQ(held_count, 0);
	}
}

static ClusterCtrcPrepareResult
prepare_fixture_receipt_observed(ClusterCtrcOriginEntry *origin, uint64 operation_id,
	ClusterCtrcReceiptHandle *handle, ClusterCtrcPreparePath *path)
{
	ClusterCtrcPublicationIdV1 publication;
	ClusterCtrcTargetV1 target;

	fixture_receipt_inputs(origin, operation_id, &publication, &target);
	return cluster_ctrc_receipt_prepare_shared_observed(&origin->key, &origin->touched[0],
		origin->grant_generation, &publication, &target, handle, path);
}

UT_TEST(test_prepare_path_namespace_precedes_input_and_resets_output)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcPublicationIdV1 publication;
	ClusterCtrcTargetV1 target;
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcPreparePath path = CLUSTER_CTRC_PREPARE_PATH_TABLE;
	uint64 journal;

	reset_fixture(); origin = seed_origin(0, 1);
	fixture_receipt_inputs(origin, 201, &publication, &target);
	journal = CtrcShared->global_journal_generation;
	target.rel_number = InvalidRelFileNumber;
	UT_ASSERT_EQ(cluster_ctrc_receipt_prepare_shared_observed(&origin->key, NULL,
		origin->grant_generation, &publication, &target, &handle, &path),
		CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT_EQ(path, CLUSTER_CTRC_PREPARE_PATH_NAMESPACE);
	UT_ASSERT(!handle.valid);
	UT_ASSERT_EQ(cluster_ctrc_receipt_prepare_shared_observed(&origin->key, &origin->touched[0],
		origin->grant_generation, &publication, NULL, &handle, &path),
		CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT_EQ(path, CLUSTER_CTRC_PREPARE_PATH_INPUT);
	UT_ASSERT(!handle.valid);
	UT_ASSERT_EQ(CtrcShared->global_journal_generation, journal);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_prepare_path_input_precedes_journal_exhaustion)
{
	const uint64 unavailable[] = {0, UINT64_MAX};
	const ClusterCtrcPreparePath expected[] = {
		CLUSTER_CTRC_PREPARE_PATH_INPUT, CLUSTER_CTRC_PREPARE_PATH_JOURNAL
	};
	for (unsigned i = 0; i < lengthof(unavailable); i++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle handle;
		ClusterCtrcPreparePath path = CLUSTER_CTRC_PREPARE_PATH_TABLE;
		ClusterCtrcParticipantEntry before;
		uint64 pi;

		reset_fixture(); origin = seed_origin(0, 1);
		UT_ASSERT(ctrc_participant_index(&origin->key, 0, &pi));
		before = ctrc_participant_entries()[pi];
		CtrcShared->global_journal_generation = unavailable[i];
		/* Zero invalidates the shared header before journal allocation;
		 * UINT64_MAX is a valid header with an exhausted journal. */
		UT_ASSERT_EQ(cluster_ctrc_shmem_ready(), unavailable[i] != 0);
		UT_ASSERT_EQ(prepare_fixture_receipt_observed(origin, 201, &handle, &path),
			CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT_EQ(path, expected[i]);
		UT_ASSERT(!handle.valid);
		UT_ASSERT_EQ(memcmp(&before, &ctrc_participant_entries()[pi], sizeof(before)), 0);
		UT_ASSERT_EQ(ctrc_participant_receipt_heads()[pi], 0);
		UT_ASSERT_EQ(CtrcShared->global_journal_generation, unavailable[i]);
		UT_ASSERT_EQ(held_count, 0);
	}
}

static ClusterCtrcReceiptHandle *watched_receipt;
static unsigned receipt_origin_guards, guarded_receipt_locks, guarded_receipt_publications;
static unsigned guarded_original_identity_publications;
static bool retire_before_origin_guard;

/* The lock fixture observes production acquisition/publication boundaries;
 * it does not implement the identity check or keep the origin alive. */
static bool
observe_receipt_origin_guard(LWLock *lock, LWLockMode mode, bool acquiring)
{
	if (lock == &CtrcShared->origin_lock && acquiring && mode == LW_SHARED) {
		receipt_origin_guards++;
		if (retire_before_origin_guard)
			ctrc_origin_entries()[0].state = CTRC_ORIGIN_RELEASE_PROVEN;
	}
	if (lock == &CtrcShared->receipt_lock && acquiring && held_count != 0
		&& held_locks[0] == &CtrcShared->origin_lock)
		guarded_receipt_locks++;
	if (lock == &CtrcShared->origin_lock && !acquiring && watched_receipt != NULL
		&& watched_receipt->valid && held_count == 1
		&& watched_receipt->participant->receipt_count == 1
		&& watched_receipt->receipt->state == CTRC_RECEIPT_PREPARED
		&& ctrc_participant_receipt_heads()[watched_receipt->participant_index]
			   == watched_receipt->receipt_index + 1) {
		guarded_receipt_publications++;
		if (FullTransactionIdIsValid(watched_receipt->participant->original_full_xid)
			&& FullTransactionIdEquals(watched_receipt->participant->original_full_xid,
									   ctrc_origin_entries()[0].original_full_xid)
			&& FullTransactionIdEquals(watched_receipt->original_full_xid,
									   ctrc_origin_entries()[0].original_full_xid))
			guarded_original_identity_publications++;
	}
	return false;
}

UT_TEST(test_local_origin_protection_spans_receipt_and_handle_publication)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle handle;

	reset_fixture();
	origin = seed_origin(0, 1);
	watched_receipt = &handle;
	receipt_origin_guards = guarded_receipt_locks = guarded_receipt_publications = 0;
	retire_before_origin_guard = false;
	external_lock_hook = observe_receipt_origin_guard;
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 201, &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT_EQ(receipt_origin_guards, 1);
	UT_ASSERT_EQ(guarded_receipt_locks, 1);
	UT_ASSERT_EQ(guarded_receipt_publications, 1);
	UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 201, &handle), CLUSTER_CTRC_PREPARE_DUPLICATE);
	UT_ASSERT_EQ(guarded_receipt_publications, 2);
	UT_ASSERT_EQ(held_count, 0);
	cluster_shared_config = true;
	publication_fenced = true;
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 202, &handle), CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT_EQ(receipt_origin_guards, 3);
	UT_ASSERT_EQ(guarded_receipt_locks, 3);
	UT_ASSERT_EQ(guarded_receipt_publications, 2);
	UT_ASSERT_EQ(held_count, 0);
	external_lock_hook = NULL;
	watched_receipt = NULL;
}

UT_TEST(test_local_receipt_rechecks_origin_after_journal_allocation)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle handle;
	uint64 pi, journal;

	reset_fixture();
	origin = seed_origin(0, 1);
	UT_ASSERT(ctrc_participant_index(&origin->key, 0, &pi));
	journal = CtrcShared->global_journal_generation;
	watched_receipt = NULL;
	receipt_origin_guards = guarded_receipt_locks = 0;
	retire_before_origin_guard = true;
	external_lock_hook = observe_receipt_origin_guard;
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 201, &handle), CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT(!handle.valid);
	UT_ASSERT_EQ(CtrcShared->global_journal_generation, journal + 1);
	UT_ASSERT_EQ(receipt_origin_guards, 1);
	UT_ASSERT_EQ(guarded_receipt_locks, 0);
	UT_ASSERT(
		ctrc_bytes_zero(&ctrc_participant_entries()[pi], sizeof(ClusterCtrcParticipantEntry)));
	UT_ASSERT_EQ(ctrc_participant_receipt_heads()[pi], 0);
	UT_ASSERT_EQ(held_count, 0);
	external_lock_hook = NULL;
	retire_before_origin_guard = false;
}

/* Sealing stops issuing new grants. The participant CLOSE, rather than the
 * origin's SEALING transition, rejects an already issued in-flight grant. */
UT_TEST(test_local_receipt_keeps_inflight_grant_until_participant_close)
{
	for (unsigned sealing = 0; sealing < 2; sealing++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle handle, late;
		ClusterCtrcReceipt before;

		reset_fixture();
		origin = seed_origin(0, 1);
		if (!sealing) {
			origin->state = CTRC_ORIGIN_OPEN;
			origin->seal_generation = 0;
		}
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, 201, &handle), CLUSTER_CTRC_PREPARE_READY);
		UT_ASSERT_EQ(cluster_ctrc_receipt_cancel_shared(&handle), CLUSTER_CTRC_APPLY_APPLIED);
		if (!sealing)
			UT_ASSERT(cluster_ctrc_origin_begin_seal_entry(origin, 41));
		UT_ASSERT_EQ(cluster_ctrc_participant_close(handle.participant, &origin->touched[0],
													origin->grant_generation,
													origin->seal_generation),
					 CLUSTER_CTRC_CLOSE_ACK_READY);
		before = *handle.receipt;
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, 202, &late), CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT(!late.valid);
		UT_ASSERT_EQ(memcmp(handle.receipt, &before, sizeof(before)), 0);
		UT_ASSERT_EQ(handle.participant->receipt_count, 1);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_prepare_path_chain_precedes_locator_and_keeps_blocked_state)
{
	for (unsigned kind = 0; kind < 3; kind++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle handle;
		ClusterCtrcPreparePath path;
		uint64 pi;

		reset_fixture(); origin = seed_origin(0, 1);
		UT_ASSERT(ctrc_participant_index(&origin->key, 0, &pi));
		if (kind != 1)
			ctrc_participant_receipt_heads()[pi] = 1;
		if (kind != 0)
			for (uint64 i = 0; i < CtrcShared->receipt_entries; i++)
				ctrc_receipt_links()[i].next_plus_one = 1;
		UT_ASSERT_EQ(prepare_fixture_receipt_observed(origin, 201, &handle, &path),
			CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT_EQ(path, kind == 1 ? CLUSTER_CTRC_PREPARE_PATH_LOCATOR
			: CLUSTER_CTRC_PREPARE_PATH_CHAIN);
		UT_ASSERT(!handle.valid);
		UT_ASSERT_EQ(ctrc_participant_entries()[pi].state, CTRC_PARTICIPANT_BLOCKED);
		UT_ASSERT(ctrc_bytes_zero(ctrc_receipt_entries(),
			CtrcShared->receipt_entries * sizeof(ClusterCtrcReceipt)));
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_prepare_path_object_existing_keeps_refusal_race_and_duplicate)
{
	for (unsigned race = 0; race < 2; race++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle handle;
		ClusterCtrcPreparePath path;
		ClusterCtrcParticipantEntry before;
		uint64 pi;

		reset_fixture(); origin = seed_origin(0, 1);
		UT_ASSERT(ctrc_participant_index(&origin->key, 0, &pi));
		before = ctrc_participant_entries()[pi];
		cluster_shared_config = true;
		publication_fenced = race == 0;
		fence_at_receipt_lock = race != 0;
		UT_ASSERT_EQ(prepare_fixture_receipt_observed(origin, 201, &handle, &path),
			CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT_EQ(path, CLUSTER_CTRC_PREPARE_PATH_OBJECT_EXISTING);
		UT_ASSERT(!handle.valid);
		UT_ASSERT_EQ(memcmp(&before, &ctrc_participant_entries()[pi], sizeof(before)), 0);
		UT_ASSERT_EQ(held_count, 0);
	}
	{
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle first, duplicate;
		ClusterCtrcPreparePath path;
		ClusterCtrcReceipt before;

		reset_fixture(); origin = seed_origin(0, 1); cluster_shared_config = true;
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, 201, &first), CLUSTER_CTRC_PREPARE_READY);
		before = *first.receipt; publication_fenced = true; publication_revision++;
		UT_ASSERT_EQ(prepare_fixture_receipt_observed(origin, 201, &duplicate, &path),
			CLUSTER_CTRC_PREPARE_DUPLICATE);
		UT_ASSERT_EQ(path, CLUSTER_CTRC_PREPARE_PATH_OBJECT_EXISTING);
		UT_ASSERT_EQ(duplicate.receipt_index, first.receipt_index);
		UT_ASSERT_EQ(memcmp(&before, first.receipt, sizeof(before)), 0);
		UT_ASSERT(cluster_ctrc_receipt_cancel_shared(&first));
	}
}

UT_TEST(test_prepare_path_table_ready_duplicate_and_refusals)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle first, handle;
	ClusterCtrcPreparePath path;
	ClusterCtrcPublicationIdV1 publication;
	ClusterCtrcTargetV1 target;

	reset_fixture(); origin = seed_origin(0, 1);
	UT_ASSERT_EQ(prepare_fixture_receipt_observed(origin, 1, &first, &path), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT_EQ(path, CLUSTER_CTRC_PREPARE_PATH_TABLE);
	UT_ASSERT_EQ(prepare_fixture_receipt_observed(origin, 1, &handle, &path), CLUSTER_CTRC_PREPARE_DUPLICATE);
	UT_ASSERT_EQ(path, CLUSTER_CTRC_PREPARE_PATH_TABLE);
	UT_ASSERT_EQ(handle.receipt_index, first.receipt_index);
	for (uint64 i = 1; i < CtrcShared->receipt_entries; i++) {
		UT_ASSERT_EQ(prepare_fixture_receipt_observed(origin, i + 1, &handle, &path), CLUSTER_CTRC_PREPARE_READY);
		UT_ASSERT_EQ(path, CLUSTER_CTRC_PREPARE_PATH_TABLE);
		UT_ASSERT(cluster_ctrc_receipt_cancel_shared(&handle));
	}
	UT_ASSERT_EQ(prepare_fixture_receipt_observed(origin, CtrcShared->receipt_entries + 1,
		&handle, &path), CLUSTER_CTRC_PREPARE_CAPACITY);
	UT_ASSERT_EQ(path, CLUSTER_CTRC_PREPARE_PATH_TABLE_CAPACITY);
	UT_ASSERT(!handle.valid);
	fixture_receipt_inputs(origin, 1, &publication, &target);
	publication.attempt_generation = 0;
	UT_ASSERT_EQ(cluster_ctrc_receipt_prepare_shared_observed(&origin->key, &origin->touched[0],
		origin->grant_generation, &publication, &target, &handle, &path), CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT_EQ(path, CLUSTER_CTRC_PREPARE_PATH_TABLE_PUBLICATION);
	UT_ASSERT(!handle.valid);
	UT_ASSERT_EQ(held_count, 0);
}

typedef struct TablePrepareFixture {
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcParticipantEntry participant;
	ClusterCtrcPublicationIdV1 publication;
	ClusterCtrcTargetV1 target;
	ClusterCtrcReceipt receipts[2];
	uint8 probe_states[2];
	uint64 index;
	Size probes;
	ClusterCtrcPreparePath path;
} TablePrepareFixture;

static void
fixture_table_prepare(TablePrepareFixture *f)
{
	reset_fixture();
	MemSet(f, 0, sizeof(*f));
	f->origin = seed_origin(0, 1);
	fixture_receipt_inputs(f->origin, 201, &f->publication, &f->target);
	f->index = 42;
	f->probes = 42;
	f->path = CLUSTER_CTRC_PREPARE_PATH_UNKNOWN;
}

static ClusterCtrcPrepareResult
prepare_table_fixture(TablePrepareFixture *f, Size count)
{
	return ctrc_receipt_prepare_table_observed(&f->participant, &f->origin->key,
		&f->origin->touched[0], f->origin->grant_generation, &f->publication, &f->target,
		f->receipts, f->probe_states, count, 500, &f->index, &f->probes, &f->path);
}

UT_TEST(test_table_path_input_short_circuits_participant_and_publication)
{
	for (unsigned kind = 0; kind < 4; kind++) {
		TablePrepareFixture f;
		ClusterCtrcParticipantEntry before;

		fixture_table_prepare(&f);
		f.participant.state = CTRC_PARTICIPANT_CLOSED_DRAINING;
		f.publication.attempt_generation = 0;
		before = f.participant;
		UT_ASSERT_EQ(ctrc_receipt_prepare_table_observed(kind == 0 ? NULL : &f.participant,
			&f.origin->key, &f.origin->touched[0], f.origin->grant_generation,
			&f.publication, &f.target, f.receipts, f.probe_states, kind == 1 ? 0 : 1,
			kind == 2 ? 0 : 500, kind == 3 ? NULL : &f.index, &f.probes, &f.path),
			CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT_EQ(f.path, CLUSTER_CTRC_PREPARE_PATH_TABLE_INPUT);
		UT_ASSERT_EQ(memcmp(&before, &f.participant, sizeof(before)), 0);
		if (kind != 3)
			UT_ASSERT_EQ(f.index, UINT64_MAX);
		UT_ASSERT_EQ(f.probes, 0);
		UT_ASSERT(ctrc_bytes_zero(f.receipts, sizeof(f.receipts)));
	}
}

UT_TEST(test_table_path_participant_refusal_precedes_publication)
{
	TablePrepareFixture f;

	fixture_table_prepare(&f);
	f.participant.state = CTRC_PARTICIPANT_CLOSED_DRAINING;
	f.publication.attempt_generation = 0;
	UT_ASSERT_EQ(prepare_table_fixture(&f, 1), CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT_EQ(f.path, CLUSTER_CTRC_PREPARE_PATH_TABLE_PARTICIPANT);
	UT_ASSERT_EQ(f.participant.state, CTRC_PARTICIPANT_BLOCKED);
	UT_ASSERT_EQ(f.participant.next_key_sequence, 0);
	UT_ASSERT_EQ(f.index, UINT64_MAX);
	UT_ASSERT_EQ(f.probes, 0);
	UT_ASSERT(ctrc_bytes_zero(f.receipts, sizeof(f.receipts)));
}

UT_TEST(test_table_path_publication_refusal_keeps_original_participant_open)
{
	TablePrepareFixture f;

	fixture_table_prepare(&f);
	f.publication.attempt_generation = 0;
	UT_ASSERT_EQ(prepare_table_fixture(&f, 1), CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT_EQ(f.path, CLUSTER_CTRC_PREPARE_PATH_TABLE_PUBLICATION);
	UT_ASSERT_EQ(f.participant.state, CTRC_PARTICIPANT_OPEN);
	UT_ASSERT_EQ(f.participant.next_key_sequence, 1);
	UT_ASSERT_EQ(f.participant.receipt_count, 0);
	UT_ASSERT_EQ(f.index, UINT64_MAX);
	UT_ASSERT_EQ(f.probes, 0);
	UT_ASSERT(ctrc_bytes_zero(f.receipts, sizeof(f.receipts)));
}

UT_TEST(test_table_path_dirty_or_malformed_probe_keeps_bytes_and_blocks)
{
	const uint8 states[] = {CTRC_RECEIPT_PROBE_EMPTY, CTRC_RECEIPT_PROBE_TOMBSTONE,
		255, CTRC_RECEIPT_PROBE_OCCUPIED, CTRC_RECEIPT_PROBE_OCCUPIED};
	const ClusterCtrcPreparePath expected[] = {CLUSTER_CTRC_PREPARE_PATH_TABLE_EMPTY_BYTES,
		CLUSTER_CTRC_PREPARE_PATH_TABLE_TOMBSTONE_BYTES,
		CLUSTER_CTRC_PREPARE_PATH_TABLE_OCCUPIED, CLUSTER_CTRC_PREPARE_PATH_TABLE_OCCUPIED,
		CLUSTER_CTRC_PREPARE_PATH_TABLE_OCCUPIED};

	for (unsigned kind = 0; kind < lengthof(states); kind++) {
		TablePrepareFixture f;
		ClusterCtrcReceipt before[2];

		fixture_table_prepare(&f);
		f.probe_states[0] = states[kind];
		if (kind != 4)
			f.receipts[0].publication.operation_id = 99;
		memcpy(before, f.receipts, sizeof(before));
		UT_ASSERT_EQ(prepare_table_fixture(&f, 1), CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT_EQ(f.path, expected[kind]);
		UT_ASSERT_EQ(f.participant.state, CTRC_PARTICIPANT_BLOCKED);
		UT_ASSERT_EQ(f.participant.next_key_sequence, 1);
		UT_ASSERT_EQ(f.participant.receipt_count, 0);
		UT_ASSERT_EQ(f.participant.prepared_count, 0);
		UT_ASSERT_EQ(f.index, UINT64_MAX);
		UT_ASSERT_EQ(f.probes, 1);
		UT_ASSERT_EQ(memcmp(before, f.receipts, sizeof(before)), 0);
		UT_ASSERT_EQ(f.probe_states[0], states[kind]);
	}
}

UT_TEST(test_table_path_duplicate_conflict_does_not_publish_again)
{
	for (unsigned kind = 0; kind < 4; kind++) {
		TablePrepareFixture f;
		ClusterCtrcReceipt before;

		fixture_table_prepare(&f);
		UT_ASSERT_EQ(prepare_table_fixture(&f, 1), CLUSTER_CTRC_PREPARE_READY);
		UT_ASSERT_EQ(f.path, CLUSTER_CTRC_PREPARE_PATH_TABLE);
		if (kind == 1)
			f.target.block_number++;
		if (kind == 2)
			f.receipts[0].publication.journal_sequence = 0;
		if (kind == 3)
			f.receipts[0].publication.key_sequence = 0;
		before = f.receipts[0];
		UT_ASSERT_EQ(prepare_table_fixture(&f, 1), kind == 0 ? CLUSTER_CTRC_PREPARE_DUPLICATE
			: CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT_EQ(f.path, kind == 0 ? CLUSTER_CTRC_PREPARE_PATH_TABLE
			: CLUSTER_CTRC_PREPARE_PATH_TABLE_DUPLICATE_CONFLICT);
		UT_ASSERT_EQ(f.participant.state, kind == 0 ? CTRC_PARTICIPANT_OPEN : CTRC_PARTICIPANT_BLOCKED);
		UT_ASSERT_EQ(f.participant.next_key_sequence, 2);
		UT_ASSERT_EQ(f.participant.receipt_count, 1);
		UT_ASSERT_EQ(f.participant.prepared_count, 1);
		UT_ASSERT_EQ(f.index, kind == 0 ? 0 : UINT64_MAX);
		UT_ASSERT_EQ(f.probes, 1);
		UT_ASSERT_EQ(memcmp(&before, &f.receipts[0], sizeof(before)), 0);
	}
}

UT_TEST(test_table_path_sequence_capacity_and_tombstone_probe_order)
{
	const uint64 next[] = {0, UINT64_MAX, 2};
	for (unsigned kind = 0; kind < lengthof(next); kind++) {
		TablePrepareFixture f;

		fixture_table_prepare(&f);
		UT_ASSERT_EQ(cluster_ctrc_participant_open(&f.participant, &f.origin->key,
			f.origin->grant_generation, &f.origin->touched[0]), CLUSTER_CTRC_PARTICIPANT_OPENED);
		f.participant.next_key_sequence = next[kind];
		UT_ASSERT_EQ(prepare_table_fixture(&f, 1), CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT_EQ(f.path, CLUSTER_CTRC_PREPARE_PATH_TABLE_SLOT_PREPARE);
		UT_ASSERT_EQ(f.participant.state, CTRC_PARTICIPANT_BLOCKED);
		UT_ASSERT_EQ(f.participant.next_key_sequence, next[kind]);
		UT_ASSERT_EQ(f.participant.receipt_count, 0);
		UT_ASSERT_EQ(f.probes, 1);
		UT_ASSERT_EQ(f.index, UINT64_MAX);
		UT_ASSERT_EQ(f.probe_states[0], CTRC_RECEIPT_PROBE_EMPTY);
		UT_ASSERT(ctrc_bytes_zero(f.receipts, sizeof(f.receipts)));
	}
	{
		TablePrepareFixture f;
		ClusterCtrcReceipt before;

		fixture_table_prepare(&f);
		UT_ASSERT_EQ(prepare_table_fixture(&f, 1), CLUSTER_CTRC_PREPARE_READY);
		before = f.receipts[0];
		f.publication.operation_id++;
		UT_ASSERT_EQ(prepare_table_fixture(&f, 1), CLUSTER_CTRC_PREPARE_CAPACITY);
		UT_ASSERT_EQ(f.path, CLUSTER_CTRC_PREPARE_PATH_TABLE_CAPACITY);
		UT_ASSERT_EQ(f.participant.state, CTRC_PARTICIPANT_OPEN);
		UT_ASSERT_EQ(f.participant.receipt_count, 1);
		UT_ASSERT_EQ(f.probes, 1);
		UT_ASSERT_EQ(f.index, UINT64_MAX);
		UT_ASSERT_EQ(memcmp(&before, &f.receipts[0], sizeof(before)), 0);
	}
	{
		TablePrepareFixture f;
		uint64 first;

		fixture_table_prepare(&f);
		first = ctrc_receipt_probe_hash(&f.origin->key, &f.publication) % 2;
		f.probe_states[first] = CTRC_RECEIPT_PROBE_TOMBSTONE;
		UT_ASSERT_EQ(prepare_table_fixture(&f, 2), CLUSTER_CTRC_PREPARE_READY);
		UT_ASSERT_EQ(f.path, CLUSTER_CTRC_PREPARE_PATH_TABLE);
		UT_ASSERT_EQ(f.index, first);
		UT_ASSERT_EQ(f.probes, 2);
		UT_ASSERT_EQ(f.probe_states[first], CTRC_RECEIPT_PROBE_OCCUPIED);
		UT_ASSERT_EQ(f.probe_states[1 - first], CTRC_RECEIPT_PROBE_EMPTY);
		UT_ASSERT_EQ(f.receipts[first].publication.journal_sequence, 500);
	}
}

UT_TEST(test_table_path_null_observer_preserves_original_table_effects)
{
	for (unsigned kind = 0; kind < 3; kind++) {
		TablePrepareFixture f, g;
		ClusterCtrcPrepareResult old_result, observed_result;
		uint64 journal;

		fixture_table_prepare(&f);
		if (kind == 1)
			f.publication.attempt_generation = 0;
		if (kind == 2)
			f.receipts[0].publication.operation_id = 99;
		g = f;
		journal = CtrcShared->global_journal_generation;
		old_result = cluster_ctrc_receipt_prepare_table_locked(&f.participant, &f.origin->key,
			&f.origin->touched[0], f.origin->grant_generation, &f.publication, &f.target,
			f.receipts, f.probe_states, 1, 500, &f.index, &f.probes);
		observed_result = ctrc_receipt_prepare_table_observed(&g.participant, &g.origin->key,
			&g.origin->touched[0], g.origin->grant_generation, &g.publication, &g.target,
			g.receipts, g.probe_states, 1, 500, &g.index, &g.probes, NULL);
		UT_ASSERT_EQ(old_result, kind == 0 ? CLUSTER_CTRC_PREPARE_READY : CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT_EQ(observed_result, old_result);
		UT_ASSERT_EQ(memcmp(&f.participant, &g.participant, sizeof(f.participant)), 0);
		UT_ASSERT_EQ(memcmp(f.receipts, g.receipts, sizeof(f.receipts)), 0);
		UT_ASSERT_EQ(memcmp(f.probe_states, g.probe_states, sizeof(f.probe_states)), 0);
		UT_ASSERT_EQ(f.index, g.index);
		UT_ASSERT_EQ(f.probes, g.probes);
		UT_ASSERT_EQ(CtrcShared->global_journal_generation, journal);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_remote_origin_receipt_does_not_require_local_origin_row)
{
	ClusterCtrcOriginEntry request;
	ClusterCtrcReceiptHandle handle;

	reset_fixture();
	request = *seed_origin(0, 1);
	MemSet(&ctrc_origin_entries()[0], 0, sizeof(ClusterCtrcOriginEntry));
	request.key.owner_instance = 2;
	request.key.origin_node_id = 1;
	request.key.segment_id = CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
	request.key.origin_boot_incarnation = 1102;
	UT_ASSERT_EQ(prepare_fixture_receipt(&request, 201, &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(handle.valid);
	UT_ASSERT_EQ(memcmp(&handle.receipt->key, &request.key, sizeof(request.key)), 0);
	UT_ASSERT(ctrc_bytes_zero(&ctrc_origin_entries()[0], sizeof(ClusterCtrcOriginEntry)));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_prepare_path_null_observer_preserves_exact_shared_effects)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle first, duplicate;
	ClusterCtrcReceipt before;
	uint64 journal;

	reset_fixture(); origin = seed_origin(0, 1);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 201, &first), CLUSTER_CTRC_PREPARE_READY);
	before = *first.receipt; journal = CtrcShared->global_journal_generation;
	UT_ASSERT_EQ(prepare_fixture_receipt_observed(origin, 201, &duplicate, NULL), CLUSTER_CTRC_PREPARE_DUPLICATE);
	UT_ASSERT_EQ(duplicate.receipt_index, first.receipt_index);
	UT_ASSERT_EQ(memcmp(&before, first.receipt, sizeof(before)), 0);
	UT_ASSERT_EQ(CtrcShared->global_journal_generation, journal + 1);
	UT_ASSERT(cluster_ctrc_receipt_cancel_shared(&first));
	UT_ASSERT_EQ(held_count, 0);
}

/* A closed object cannot acquire a new CTRC producer, including a caller
 * whose admission sample became stale while taking the original locks. */
UT_TEST(test_object_fence_refuses_new_receipt_without_publishing_participant)
{
	for (unsigned race = 0; race < 2; race++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle handle;
		ClusterCtrcParticipantEntry before;
		uint64 pi, journal;

		reset_fixture();
		origin = seed_origin(0, 1);
		UT_ASSERT(ctrc_participant_index(&origin->key, 0, &pi));
		before = ctrc_participant_entries()[pi];
		journal = CtrcShared->global_journal_generation;
		cluster_shared_config = true;
		publication_fenced = race == 0;
		fence_at_receipt_lock = race != 0;
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, 201, &handle), CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT(!handle.valid);
		UT_ASSERT_EQ(memcmp(&before, &ctrc_participant_entries()[pi], sizeof(before)), 0);
		UT_ASSERT_EQ(ctrc_participant_receipt_heads()[pi], 0);
		for (uint64 i = 0; i < CtrcShared->receipt_entries; i++)
			UT_ASSERT_EQ(ctrc_receipt_entries()[i].state, CTRC_RECEIPT_FREE);
		if (!race)
			UT_ASSERT_EQ(CtrcShared->global_journal_generation, journal);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_object_fence_retains_exact_duplicate_and_original_cancel)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle first, duplicate, refused;
	ClusterCtrcParticipantEntry before;
	ClusterCtrcReceipt receipt;

	reset_fixture();
	origin = seed_origin(0, 1);
	cluster_shared_config = true;
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 201, &first), CLUSTER_CTRC_PREPARE_READY);
	before = *first.participant;
	receipt = *first.receipt;
	publication_fenced = true;
	publication_revision++;
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 201, &duplicate), CLUSTER_CTRC_PREPARE_DUPLICATE);
	UT_ASSERT_EQ(duplicate.receipt_index, first.receipt_index);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 202, &refused), CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT(!refused.valid);
	UT_ASSERT_EQ(memcmp(&before, first.participant, sizeof(before)), 0);
	UT_ASSERT_EQ(memcmp(&receipt, first.receipt, sizeof(receipt)), 0);
	for (unsigned kind = 0; kind < 4; kind++) {
		ClusterCtrcParticipantIdentity identity = origin->touched[0];
		ClusterCtrcPublicationIdV1 publication = receipt.publication;
		ClusterCtrcTargetV1 target = receipt.target;
		uint32 grant = origin->grant_generation;

		publication.journal_sequence = publication.key_sequence
			= publication.journal_slot_generation = 0;
		if (kind == 0)
			identity.boot_incarnation++;
		if (kind == 1)
			grant++;
		if (kind == 2)
			target.block_number++;
		if (kind == 3)
			publication.descriptor_hash++;
		UT_ASSERT_EQ(cluster_ctrc_receipt_prepare_shared(&origin->key, &identity, grant,
														 &publication, &target, &refused),
					 CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT(!refused.valid);
		UT_ASSERT_EQ(memcmp(&before, first.participant, sizeof(before)), 0);
		UT_ASSERT_EQ(memcmp(&receipt, first.receipt, sizeof(receipt)), 0);
	}
	UT_ASSERT(cluster_ctrc_receipt_cancel_shared(&first));
	UT_ASSERT_EQ(first.receipt->state, CTRC_RECEIPT_CANCELLED);
}

UT_TEST(test_object_receipt_gate_does_not_change_private_or_other_tier)
{
	for (unsigned kind = 0; kind < 3; kind++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle handle;

		reset_fixture();
		origin = seed_origin(0, 1);
		publication_fenced = true;
		cluster_shared_config = kind != 0;
		publication_smgr = kind == 1 ? 0 : 1;
		cluster_interconnect_tier = kind == 2 ? CLUSTER_IC_TIER_2 : CLUSTER_IC_TIER_1;
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, 201, &handle), CLUSTER_CTRC_PREPARE_READY);
		UT_ASSERT(handle.valid);
	}
}

static bool
seed_applied_read_scope(ClusterCtrcParticipantEntry *participant, ClusterCtrcReceipt *receipt,
						uint64 *participant_index, uint64 *receipt_index)
{
	ClusterCtrcOriginEntry *origin = seed_origin(0, 1);
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcApplyToken token;
	ClusterCtrcTargetV1 target;

	if (prepare_fixture_receipt(origin, 81, &handle) != CLUSTER_CTRC_PREPARE_READY)
		return false;
	target = handle.receipt->target;
	target.kind = CTRC_TARGET_EXACT_ITL_SLOT;
	target.itl_xid = origin->key.xid;
	target.itl_class = 1;
	target.itl_slot_wrap = 1;
	target.uba[0] = 1;
	target.planned_predecessor_sha256[0] = 1;
	target.planned_successor_sha256[0] = 2;
	if (cluster_ctrc_receipt_apply_shared(&handle, &target, &token) != CLUSTER_CTRC_APPLY_APPLIED
		|| cluster_ctrc_participant_close(handle.participant, &origin->touched[0],
										  origin->grant_generation, origin->seal_generation)
			   != CLUSTER_CTRC_CLOSE_PENDING_DRAIN)
		return false;
	*participant = *handle.participant;
	*receipt = *handle.receipt;
	*participant_index = handle.participant_index;
	*receipt_index = handle.receipt_index;
	CtrcWorkerId = 0;
	MyBackendType = B_UNDO_CLEANER;
	MyAuxProcType = UndoCleanerProcess;
	return true;
}

UT_TEST(test_original_cleaner_scope_binds_one_receipt_and_its_space_read)
{
	ClusterCtrcParticipantEntry participant;
	ClusterCtrcReceipt receipt;
	ClusterCtrcCleanerReadScopeV3 proof;
	uint64 pi, ri, serial = 0;
	RelFileLocator locator;

	reset_fixture();
	UT_ASSERT(seed_applied_read_scope(&participant, &receipt, &pi, &ri));
	locator = (RelFileLocator){ receipt.target.spc_oid, receipt.target.db_oid,
								receipt.target.rel_number };
	UT_ASSERT(!cluster_ctrc_cleaner_read_scope_snapshot_v3(locator, MAIN_FORKNUM, 44, &proof));
	UT_ASSERT(ctrc_cleaner_read_scope_begin(&participant, &receipt, pi, ri, &serial));
	UT_ASSERT(serial > 0);
	UT_ASSERT(cluster_ctrc_cleaner_read_scope_snapshot_v3(locator, MAIN_FORKNUM, 44, &proof));
	UT_ASSERT_EQ(proof.pid, MyProcPid);
	UT_ASSERT_EQ(proof.serial, serial);
	UT_ASSERT_EQ(proof.formation_epoch, participant.identity.formation_epoch);
	UT_ASSERT(cluster_ctrc_cleaner_read_scope_current_v3(&proof, locator, MAIN_FORKNUM, 44));
	UT_ASSERT(cluster_ctrc_cleaner_read_scope_snapshot_v3(locator, SPACE_FORKNUM, 0, &proof));
	UT_ASSERT(!cluster_ctrc_cleaner_read_scope_snapshot_v3(locator, SPACE_FORKNUM, 1, &proof));
	UT_ASSERT(!cluster_ctrc_cleaner_read_scope_snapshot_v3(locator, MAIN_FORKNUM, 45, &proof));
	UT_ASSERT(!cluster_ctrc_cleaner_read_scope_snapshot_v3(locator, FSM_FORKNUM, 44, &proof));
	locator.relNumber++;
	UT_ASSERT(!cluster_ctrc_cleaner_read_scope_snapshot_v3(locator, MAIN_FORKNUM, 44, &proof));
	locator.relNumber--;
	UT_ASSERT(!ctrc_cleaner_read_scope_end(serial + 1));
	UT_ASSERT(ctrc_cleaner_read_scope_end(serial));
	UT_ASSERT(!cluster_ctrc_cleaner_read_scope_current_v3(&proof, locator, SPACE_FORKNUM, 0));
	UT_ASSERT_EQ(ctrc_receipt_entries()[ri].state, CTRC_RECEIPT_APPLIED);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_cleaner_scope_rejects_wrong_owner_and_receipt_drift)
{
	for (unsigned kind = 0; kind < 12; kind++) {
		ClusterCtrcParticipantEntry participant;
		ClusterCtrcReceipt receipt;
		uint64 pi, ri, serial = 0;
		reset_fixture();
		UT_ASSERT(seed_applied_read_scope(&participant, &receipt, &pi, &ri));
		switch (kind) {
		case 0:
			MyBackendType = B_BACKEND;
			break;
		case 1:
			MyAuxProcType = CheckpointerProcess;
			break;
		case 2:
			CtrcWorkerId = 1;
			break;
		case 3:
			participant.seal_generation++;
			break;
		case 4:
			participant.identity.boot_incarnation++;
			break;
		case 5:
			receipt.publication.journal_slot_generation++;
			break;
		case 6:
			receipt.target.block_number++;
			break;
		case 7:
			ctrc_receipt_entries()[ri].state = CTRC_RECEIPT_CLEANED;
			break;
		case 8:
			ctrc_participant_entries()[pi].state = CTRC_PARTICIPANT_OPEN;
			break;
		case 9:
			ctrc_receipt_links()[ri].participant_plus_one = pi + 2;
			break;
		case 10:
			CtrcReadSerial = UINT64_MAX;
			break;
		case 11:
			MyProcPid = 0;
			break;
		}
		UT_ASSERT(!ctrc_cleaner_read_scope_begin(&participant, &receipt, pi, ri, &serial));
		UT_ASSERT_EQ(serial, 0);
		UT_ASSERT(!CtrcReadScope.active);
		UT_ASSERT_EQ(held_count, 0);
		MyProcPid = 2901;
		CtrcReadSerial = 0;
	}
}

UT_TEST(test_cleaner_scope_current_is_local_and_expires_with_original_attempt)
{
	ClusterCtrcParticipantEntry participant;
	ClusterCtrcReceipt receipt;
	ClusterCtrcCleanerReadScopeV3 proof;
	uint64 pi, ri, serial = 0, second = 0;
	RelFileLocator locator;
	unsigned before;

	reset_fixture();
	UT_ASSERT(seed_applied_read_scope(&participant, &receipt, &pi, &ri));
	locator = (RelFileLocator){ receipt.target.spc_oid, receipt.target.db_oid,
								receipt.target.rel_number };
	UT_ASSERT(ctrc_cleaner_read_scope_begin(&participant, &receipt, pi, ri, &serial));
	UT_ASSERT(!ctrc_cleaner_read_scope_begin(&participant, &receipt, pi, ri, &second));
	UT_ASSERT(cluster_ctrc_cleaner_read_scope_snapshot_v3(locator, MAIN_FORKNUM, 44, &proof));
	before = sleepable_acquisitions;
	UT_ASSERT(cluster_ctrc_cleaner_read_scope_current_v3(&proof, locator, MAIN_FORKNUM, 44));
	UT_ASSERT_EQ(sleepable_acquisitions, before);
	MyProcPid++;
	UT_ASSERT(!cluster_ctrc_cleaner_read_scope_current_v3(&proof, locator, MAIN_FORKNUM, 44));
	MyProcPid--;
	UT_ASSERT(ctrc_cleaner_read_scope_end(serial));
	UT_ASSERT(ctrc_cleaner_read_scope_begin(&participant, &receipt, pi, ri, &second));
	UT_ASSERT(second > serial);
	UT_ASSERT(!cluster_ctrc_cleaner_read_scope_current_v3(&proof, locator, MAIN_FORKNUM, 44));
	UT_ASSERT(ctrc_cleaner_read_scope_end(second));
}

UT_TEST(test_concurrent_original_discharge_does_not_end_running_cleaner_attempt)
{
	ClusterCtrcParticipantEntry participant;
	ClusterCtrcReceipt receipt;
	ClusterCtrcCleanerReadScopeV3 proof;
	ClusterCtrcDurability durability = { 0 };
	uint64 pi, ri, serial = 0;
	RelFileLocator locator;

	reset_fixture();
	UT_ASSERT(seed_applied_read_scope(&participant, &receipt, &pi, &ri));
	locator = (RelFileLocator){ receipt.target.spc_oid, receipt.target.db_oid,
								receipt.target.rel_number };
	UT_ASSERT(ctrc_cleaner_read_scope_begin(&participant, &receipt, pi, ri, &serial));
	durability.highest_local_lsn = durability.local_flush_lsn = 100;
	UT_ASSERT_EQ(cluster_ctrc_receipt_discharge_itl(&ctrc_participant_entries()[pi],
													&ctrc_receipt_entries()[ri],
													CTRC_ITL_TERMINAL_INDEPENDENT, &durability),
				 CLUSTER_CTRC_DISCHARGE_CLEANED);
	UT_ASSERT_EQ(ctrc_receipt_entries()[ri].state, CTRC_RECEIPT_CLEANED);
	UT_ASSERT(cluster_ctrc_cleaner_read_scope_snapshot_v3(locator, MAIN_FORKNUM, 44, &proof));
	UT_ASSERT_EQ(read_scope_entered, 1);
	UT_ASSERT_EQ(read_scope_left, 0);
	UT_ASSERT(ctrc_cleaner_read_scope_end(serial));
	UT_ASSERT_EQ(read_scope_left, 1);
	UT_ASSERT(!cluster_ctrc_cleaner_read_scope_current_v3(&proof, locator, MAIN_FORKNUM, 44));
	UT_ASSERT(!ctrc_cleaner_read_scope_begin(&participant, &receipt, pi, ri, &serial));
}

static unsigned read_driver_mode, read_driver_calls;

static bool
read_driver_physical(const ClusterCtrcParticipantEntry *participant pg_attribute_unused(),
					 const ClusterCtrcReceipt *receipt, uint64 pi pg_attribute_unused(),
					 uint64 ri pg_attribute_unused())
{
	ClusterCtrcCleanerReadScopeV3 proof;
	RelFileLocator locator
		= { receipt->target.spc_oid, receipt->target.db_oid, receipt->target.rel_number };

	read_driver_calls++;
	UT_ASSERT_EQ(read_scope_entered, 1);
	UT_ASSERT(cluster_ctrc_cleaner_read_scope_snapshot_v3(locator, receipt->target.fork_number,
														  receipt->target.block_number, &proof));
	if (read_driver_mode == 2)
		pg_re_throw();
	return read_driver_mode == 1;
}

#define ctrc_cleaner_clean_next_receipt read_driver_next
#define ctrc_cleaner_clean_itl_receipt read_driver_physical
#define ctrc_cleaner_clean_current_mx_receipt read_driver_physical
#include "test_cluster_ctrc_read_scope.inc"
#undef ctrc_cleaner_clean_next_receipt
#undef ctrc_cleaner_clean_itl_receipt
#undef ctrc_cleaner_clean_current_mx_receipt

UT_TEST(test_original_cleaner_driver_expires_read_scope_on_return_error_and_refusal)
{
	for (unsigned mode = 0; mode < 4; mode++) {
		ClusterCtrcParticipantEntry participant;
		ClusterCtrcReceipt receipt;
		uint64 pi, ri;
		volatile bool caught = false;
		volatile bool result = false;

		reset_fixture();
		UT_ASSERT(seed_applied_read_scope(&participant, &receipt, &pi, &ri));
		read_driver_mode = mode;
		read_driver_calls = 0;
		read_scope_enter_refused = mode == 3;
		PG_TRY();
		{
			result = read_driver_next();
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT_EQ(caught, mode == 2);
		UT_ASSERT_EQ(result, mode == 1);
		UT_ASSERT_EQ(read_driver_calls, mode == 3 ? 0 : 1);
		UT_ASSERT_EQ(read_scope_entered, mode == 3 ? 0 : 1);
		UT_ASSERT_EQ(read_scope_left, read_scope_entered);
		UT_ASSERT(!CtrcReadScope.active);
		UT_ASSERT_EQ(ctrc_receipt_entries()[ri].state, CTRC_RECEIPT_APPLIED);
		UT_ASSERT_EQ(held_count, 0);
	}
}

static bool
seed_cancelled_ack_at(unsigned origin_index, ClusterCtrcParticipantEntry *snapshot,
					  ClusterCtrcReceipt *receipt, ClusterCtrcLocalReleaseAckV1 *ack,
					  uint64 *participant_index, uint64 *receipt_index)
{
	ClusterCtrcOriginEntry *origin = seed_origin(origin_index, 1);
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcParticipantEntry *participant;
	ClusterCtrcDurability durability = { 0 };

	if (prepare_fixture_receipt(origin, 81, &handle) != CLUSTER_CTRC_PREPARE_READY || !handle.valid
		|| !cluster_ctrc_receipt_cancel_shared(&handle)
		|| !ctrc_participant_index(&origin->key, 0, participant_index))
		return false;
	*receipt_index = handle.receipt_index;
	participant = &ctrc_participant_entries()[*participant_index];
	if (cluster_ctrc_participant_close(participant, &origin->touched[0], origin->grant_generation,
									   origin->seal_generation)
		!= CLUSTER_CTRC_CLOSE_ACK_READY)
		return false;
	*snapshot = *participant;
	*receipt = ctrc_receipt_entries()[*receipt_index];
	return cluster_ctrc_participant_ack_from_snapshot(snapshot, receipt, 1, &durability, ack)
		   == CLUSTER_CTRC_ACK_RELEASED;
}

static bool
seed_cancelled_ack(ClusterCtrcParticipantEntry *snapshot, ClusterCtrcReceipt *receipt,
				   ClusterCtrcLocalReleaseAckV1 *ack, uint64 *participant_index,
				   uint64 *receipt_index)
{
	return seed_cancelled_ack_at(0, snapshot, receipt, ack, participant_index, receipt_index);
}

UT_TEST(test_shared_prepare_journal_uses_sleepable_exclusion)
{
	ClusterCtrcParticipantEntry snapshot;
	ClusterCtrcReceipt receipt;
	ClusterCtrcLocalReleaseAckV1 ack;
	uint64 participant_index;
	uint64 receipt_index;

	reset_fixture();
	UT_ASSERT(seed_cancelled_ack(&snapshot, &receipt, &ack, &participant_index, &receipt_index));
	UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT_EQ(receipt.state, CTRC_RECEIPT_CANCELLED);
	UT_ASSERT_EQ(snapshot.receipt_count, 1);
	UT_ASSERT_EQ(spin_acquisitions, 0);
	UT_ASSERT_EQ(sleepable_acquisitions, 4);
}

/* The real shared PREPARE must not serialize different canonical segments
 * on one participant mutex, while a segment in the same shard still must. */
UT_TEST(test_shared_prepare_isolates_participant_shards)
{
	ClusterCtrcParticipantEntry snapshot;
	ClusterCtrcReceipt receipt;
	ClusterCtrcLocalReleaseAckV1 ack;
	uint64 participant_index, receipt_index;
	const void *first;
	const void *second;

	reset_fixture();
	UT_ASSERT(
		seed_cancelled_ack_at(0, &snapshot, &receipt, &ack, &participant_index, &receipt_index));
	first = last_participant_lock;
	UT_ASSERT(seed_cancelled_ack_at(TT_SLOTS_PER_SEGMENT, &snapshot, &receipt, &ack,
									&participant_index, &receipt_index));
	second = last_participant_lock;
	UT_ASSERT(first != NULL && second != NULL && first != second);
	UT_ASSERT(seed_cancelled_ack_at(8 * TT_SLOTS_PER_SEGMENT, &snapshot, &receipt, &ack,
									&participant_index, &receipt_index));
	UT_ASSERT(last_participant_lock == first);
	UT_ASSERT_EQ(held_count, 0);
}

/* An ACK copy must visit its actual receipt, not every unrelated empty slot,
 * and it must leave the pool readable by another shard's independent copy. */
UT_TEST(test_ack_copy_is_indexed_and_pool_read_only)
{
	ClusterCtrcParticipantEntry snapshot;
	ClusterCtrcReceipt receipt, copy;
	ClusterCtrcLocalReleaseAckV1 ack;
	uint64 participant_index, receipt_index;

	reset_fixture();
	UT_ASSERT(seed_cancelled_ack(&snapshot, &receipt, &ack, &participant_index, &receipt_index));
	MemSet(table_visits, 0, sizeof(table_visits));
	UT_ASSERT(ctrc_participant_copy_receipts(participant_index, &snapshot, &copy, 1));
	UT_ASSERT_EQ(memcmp(&copy, &receipt, sizeof(copy)), 0);
	UT_ASSERT_EQ(table_visits[1], 1);
	UT_ASSERT_EQ(last_pool_mode, LW_SHARED);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_shared_pool_capacity_is_not_a_per_shard_quota)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle handle, duplicate;
	uint64 participant_index;

	reset_fixture();
	origin = seed_origin(0, 1);
	UT_ASSERT(ctrc_participant_index(&origin->key, 0, &participant_index));
	for (uint64 i = 0; i < CtrcShared->receipt_entries; i++) {
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, i + 1, &handle), CLUSTER_CTRC_PREPARE_READY);
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, i + 1, &duplicate),
					 CLUSTER_CTRC_PREPARE_DUPLICATE);
		UT_ASSERT_EQ(duplicate.receipt_index, handle.receipt_index);
		UT_ASSERT(cluster_ctrc_receipt_cancel_shared(&handle));
	}
	UT_ASSERT_EQ(ctrc_participant_entries()[participant_index].receipt_count,
				 CtrcShared->receipt_entries);
	UT_ASSERT(ctrc_receipt_chain_exact_locked(participant_index, false));
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, CtrcShared->receipt_entries + 1, &handle),
				 CLUSTER_CTRC_PREPARE_CAPACITY);
	UT_ASSERT(!handle.valid);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_prepare_does_not_overwrite_a_corrupt_empty_locator)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle handle;
	CtrcReceiptLink *links;

	reset_fixture();
	origin = seed_origin(0, 1);
	links = ctrc_receipt_links();
	/* Corrupt all empty locator rows so this does not depend on the product
	 * hash function choosing a particular slot. No receipt exists yet. */
	for (uint64 i = 0; i < CtrcShared->receipt_entries; i++)
		links[i].next_plus_one = 1;
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 1, &handle), CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT(!handle.valid);
	UT_ASSERT(ctrc_bytes_zero(ctrc_receipt_entries(),
							  CtrcShared->receipt_entries * sizeof(ClusterCtrcReceipt)));
}

UT_TEST(test_nonempty_ack_copy_and_freeze_use_sleepable_exclusion)
{
	ClusterCtrcParticipantEntry snapshot;
	ClusterCtrcReceipt receipt;
	ClusterCtrcReceipt copied;
	ClusterCtrcLocalReleaseAckV1 ack;
	uint64 participant_index;
	uint64 receipt_index;

	reset_fixture();
	UT_ASSERT(seed_cancelled_ack(&snapshot, &receipt, &ack, &participant_index, &receipt_index));
	spin_acquisitions = sleepable_acquisitions = 0;
	UT_ASSERT(ctrc_participant_copy_receipts(participant_index, &snapshot, &copied, 1));
	UT_ASSERT_EQ(memcmp(&copied, &receipt, sizeof(receipt)), 0);
	UT_ASSERT(ctrc_participant_freeze_ack_exact(participant_index, &snapshot, &copied, 1, &ack));
	UT_ASSERT_EQ(ctrc_receipt_entries()[receipt_index].state, CTRC_RECEIPT_ACK_FROZEN);
	UT_ASSERT_EQ(ctrc_participant_entries()[participant_index].state, CTRC_PARTICIPANT_ACK_FROZEN);
	UT_ASSERT_EQ(memcmp(&ctrc_participant_ack_entries()[participant_index], &ack, sizeof(ack)), 0);
	UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT_EQ(spin_acquisitions, 0);
	UT_ASSERT_EQ(sleepable_acquisitions, 4);
}

UT_TEST(test_stale_ack_snapshot_releases_without_publication)
{
	ClusterCtrcParticipantEntry snapshot;
	ClusterCtrcParticipantEntry before;
	ClusterCtrcReceipt receipt;
	ClusterCtrcLocalReleaseAckV1 ack;
	uint64 participant_index;
	uint64 receipt_index;

	reset_fixture();
	UT_ASSERT(seed_cancelled_ack(&snapshot, &receipt, &ack, &participant_index, &receipt_index));
	before = snapshot;
	snapshot.grant_generation++;
	UT_ASSERT(!ctrc_participant_copy_receipts(participant_index, &snapshot, &receipt, 1));
	UT_ASSERT(!ctrc_participant_freeze_ack_exact(participant_index, &snapshot, &receipt, 1, &ack));
	UT_ASSERT_EQ(memcmp(&ctrc_participant_entries()[participant_index], &before, sizeof(before)),
				 0);
	UT_ASSERT_EQ(ctrc_receipt_entries()[receipt_index].state, CTRC_RECEIPT_CANCELLED);
	UT_ASSERT(ctrc_bytes_zero(&ctrc_participant_ack_entries()[participant_index], sizeof(ack)));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_receipt_drift_retains_bytes_and_blocks_ack)
{
	ClusterCtrcParticipantEntry snapshot;
	ClusterCtrcReceipt receipt;
	ClusterCtrcReceipt changed;
	ClusterCtrcLocalReleaseAckV1 ack;
	uint64 participant_index;
	uint64 receipt_index;

	reset_fixture();
	UT_ASSERT(seed_cancelled_ack(&snapshot, &receipt, &ack, &participant_index, &receipt_index));
	ctrc_receipt_entries()[receipt_index].target.predecessor_page_scn++;
	changed = ctrc_receipt_entries()[receipt_index];
	UT_ASSERT(!ctrc_participant_freeze_ack_exact(participant_index, &snapshot, &receipt, 1, &ack));
	UT_ASSERT_EQ(ctrc_participant_entries()[participant_index].state, CTRC_PARTICIPANT_BLOCKED);
	UT_ASSERT_EQ(memcmp(&ctrc_receipt_entries()[receipt_index], &changed, sizeof(changed)), 0);
	UT_ASSERT(ctrc_bytes_zero(&ctrc_participant_ack_entries()[participant_index], sizeof(ack)));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_sleepable_header_requires_exact_layout_and_tranches)
{
	ClusterCtrcCapacity capacity;

	reset_fixture();
	UT_ASSERT(cluster_ctrc_capacity_compute(NBuffers, MaxBackends, 4, &capacity));
	UT_ASSERT(cluster_ctrc_shmem_ready());
	UT_ASSERT_EQ(CtrcShared->total_bytes, capacity.total_bytes);
	UT_ASSERT_EQ(CtrcShared->origin_offset, MAXALIGN(sizeof(*CtrcShared)));
	UT_ASSERT_EQ(CtrcShared->origin_lock.tranche, LWTRANCHE_CLUSTER_CTRC_ORIGIN);
	for (unsigned i = 0; i < CLUSTER_CTRC_CLEANER_WORKERS; i++)
		UT_ASSERT_EQ(CtrcShared->participant_locks[i].lock.tranche,
					 LWTRANCHE_CLUSTER_CTRC_PARTICIPANT);
	UT_ASSERT_EQ(CtrcShared->receipt_lock.tranche, LWTRANCHE_CLUSTER_CTRC_RECEIPT);
	CtrcShared->version--;
	UT_ASSERT(!cluster_ctrc_shmem_ready());
	CtrcShared->version++;
	CtrcShared->total_bytes--;
	UT_ASSERT(!cluster_ctrc_shmem_ready());
	CtrcShared->total_bytes++;
	UT_ASSERT(cluster_ctrc_shmem_ready());
}

static void
seed_reclaim_batch(ClusterCtrcReclaimWork *work, ClusterCtrcReceipt *rows, uint8 *states,
				   Size capacity, Size count)
{
	MemSet(work, 0, count * sizeof(*work));
	MemSet(rows, 0, capacity * sizeof(*rows));
	MemSet(states, 0, capacity);
	for (Size i = 0; i < count; i++) {
		work[i].key = seed_origin(i, 0)->key;
		work[i].expected_count = 2;
		for (Size j = 0; j < 2; j++) {
			Size slot = 2 * i + j;
			rows[slot].key = work[i].key;
			rows[slot].state = CTRC_RECEIPT_ACK_FROZEN;
			states[slot] = CTRC_RECEIPT_PROBE_OCCUPIED;
		}
	}
}

UT_TEST(test_reclaim_batch_validates_table_once_for_eight_keys)
{
	ClusterCtrcReclaimWork work[8];
	ClusterCtrcReceipt rows[32];
	uint8 states[32];

	reset_fixture();
	seed_reclaim_batch(work, rows, states, lengthof(rows), lengthof(work));
	MemSet(table_visits, 0, sizeof(table_visits));
	UT_ASSERT(cluster_ctrc_receipts_reclaim_batch_locked(work, lengthof(work), rows, states,
														 lengthof(rows)));
	for (Size i = 0; i < lengthof(work); i++) {
		UT_ASSERT(work[i].reclaimed);
		UT_ASSERT_EQ(work[i].found, 2);
	}
	UT_ASSERT(ctrc_bytes_zero(rows, sizeof(rows)));
	UT_ASSERT(ctrc_bytes_zero(states, sizeof(states)));
	UT_ASSERT_EQ(table_visits[0], lengthof(rows));
}

UT_TEST(test_reclaim_batch_bad_key_retains_its_whole_set_only)
{
	ClusterCtrcReclaimWork work[3];
	ClusterCtrcReceipt rows[16];
	ClusterCtrcReceipt retained[2];
	uint8 states[16];

	reset_fixture();
	seed_reclaim_batch(work, rows, states, lengthof(rows), lengthof(work));
	rows[3].state = CTRC_RECEIPT_APPLIED;
	memcpy(retained, &rows[2], sizeof(retained));
	UT_ASSERT(cluster_ctrc_receipts_reclaim_batch_locked(work, lengthof(work), rows, states,
														 lengthof(rows)));
	UT_ASSERT(work[0].reclaimed && work[2].reclaimed);
	UT_ASSERT(!work[1].reclaimed);
	UT_ASSERT_EQ(memcmp(retained, &rows[2], sizeof(retained)), 0);
	UT_ASSERT_EQ(states[2], CTRC_RECEIPT_PROBE_OCCUPIED);
	UT_ASSERT_EQ(states[3], CTRC_RECEIPT_PROBE_OCCUPIED);
}

UT_TEST(test_reclaim_batch_all_empty_bytes_guard_before_any_delete)
{
	ClusterCtrcReclaimWork work[2];
	ClusterCtrcReceipt rows[8];
	ClusterCtrcReceipt before[8];
	uint8 states[8];
	uint8 states_before[8];

	reset_fixture();
	seed_reclaim_batch(work, rows, states, lengthof(rows), lengthof(work));
	for (Size byte = 0; byte < sizeof(rows[7]); byte++) {
		((uint8 *)&rows[7])[byte] = 0x80;
		memcpy(before, rows, sizeof(rows));
		memcpy(states_before, states, sizeof(states));
		(void)cluster_ctrc_receipts_reclaim_batch_locked(work, lengthof(work), rows, states,
														 lengthof(rows));
		UT_ASSERT(!work[0].reclaimed && !work[1].reclaimed);
		UT_ASSERT_EQ(memcmp(before, rows, sizeof(rows)), 0);
		UT_ASSERT_EQ(memcmp(states_before, states, sizeof(states)), 0);
		((uint8 *)&rows[7])[byte] = 0;
	}
}

UT_TEST(test_reclaim_batch_duplicate_and_missing_member_retain_exactly)
{
	ClusterCtrcReclaimWork work[2];
	ClusterCtrcReceipt rows[8];
	ClusterCtrcReceipt before[8];
	uint8 states[8];

	reset_fixture();
	seed_reclaim_batch(work, rows, states, lengthof(rows), lengthof(work));
	memcpy(before, rows, sizeof(rows));
	work[1].key = work[0].key;
	UT_ASSERT(!cluster_ctrc_receipts_reclaim_batch_locked(work, lengthof(work), rows, states,
														  lengthof(rows)));
	UT_ASSERT_EQ(memcmp(before, rows, sizeof(rows)), 0);
	work[1].key = rows[2].key;
	work[0].expected_count++;
	UT_ASSERT(cluster_ctrc_receipts_reclaim_batch_locked(work, lengthof(work), rows, states,
														 lengthof(rows)));
	UT_ASSERT(!work[0].reclaimed && work[1].reclaimed);
	UT_ASSERT_EQ(memcmp(before, rows, 2 * sizeof(rows[0])), 0);
}

UT_TEST(test_zero_bytes_exact_at_every_offset_and_protected_end)
{
	uint8 bytes[608];
	long page_size = sysconf(_SC_PAGESIZE);
	uint8 *guard;

	UT_ASSERT(!ctrc_bytes_zero(NULL, 0));
	UT_ASSERT(!ctrc_bytes_zero(NULL, 1));
	for (Size offset = 0; offset < 8; offset++)
		for (Size length = 0; length <= 592; length++) {
			MemSet(bytes, 0, sizeof(bytes));
			bytes[offset + length] = 0x80;
			UT_ASSERT(ctrc_bytes_zero(bytes + offset, length));
			for (Size changed = 0; changed < length; changed++) {
				bytes[offset + changed] = 1;
				UT_ASSERT(!ctrc_bytes_zero(bytes + offset, length));
				bytes[offset + changed] = 0;
			}
		}
	UT_ASSERT(page_size > 592);
	guard = mmap(NULL, 2 * page_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANON, -1, 0);
	UT_ASSERT(guard != MAP_FAILED);
	UT_ASSERT_EQ(mprotect(guard + page_size, page_size, PROT_NONE), 0);
	for (Size length = 0; length <= 592; length++)
		UT_ASSERT(ctrc_bytes_zero(guard + page_size - length, length));
	UT_ASSERT_EQ(munmap(guard, 2 * page_size), 0);
}

UT_TEST(test_reclaim_empty_range_preserves_failed_and_collapses_success)
{
	ClusterCtrcReclaimWork work = { 0 };
	ClusterCtrcReceipt rows[8] = { { 0 } };
	uint8 states[8] = { 0 };
	uint8 before[8];

	reset_fixture();
	work.key = seed_origin(0, 0)->key;
	work.expected_count = 1;
	states[6] = CTRC_RECEIPT_PROBE_TOMBSTONE;
	memcpy(before, states, sizeof(states));
	UT_ASSERT(cluster_ctrc_receipts_reclaim_batch_locked(&work, 1, rows, states, lengthof(rows)));
	UT_ASSERT(!work.reclaimed);
	UT_ASSERT_EQ(memcmp(before, states, sizeof(states)), 0);
	work.expected_count = 0;
	UT_ASSERT(cluster_ctrc_receipts_reclaim_batch_locked(&work, 1, rows, states, lengthof(rows)));
	UT_ASSERT(work.reclaimed);
	UT_ASSERT(ctrc_bytes_zero(states, sizeof(states)));
}

static bool
seed_frozen_certificate(unsigned index, ClusterCtrcCloseDispatch *dispatch,
						uint64 *participant_index, uint64 *receipt_index)
{
	ClusterCtrcParticipantEntry snapshot;
	ClusterCtrcReceipt receipt;
	ClusterCtrcLocalReleaseAckV1 ack;

	if (!seed_cancelled_ack_at(index, &snapshot, &receipt, &ack, participant_index, receipt_index)
		|| !ctrc_participant_freeze_ack_exact(*participant_index, &snapshot, &receipt, 1, &ack))
		return false;
	MemSet(dispatch, 0, sizeof(*dispatch));
	dispatch->key = snapshot.key;
	dispatch->participant = snapshot.identity;
	dispatch->grant_generation = snapshot.grant_generation;
	dispatch->seal_generation = snapshot.seal_generation;
	dispatch->suboperation = CTRC_SEAL_CERTIFICATE_COMMITTED;
	dispatch->request_id = 1234 + index;
	return true;
}

UT_TEST(test_shared_certificate_batch_uses_one_real_validation)
{
	ClusterCtrcCloseDispatch dispatches[8];
	ClusterCtrcSealReplyResult results[8];
	uint64 participant_indices[8];
	uint64 receipt_indices[8];
	uint64 progress;

	reset_fixture();
	for (Size i = 0; i < lengthof(dispatches); i++)
		UT_ASSERT(seed_frozen_certificate(i, &dispatches[i], &participant_indices[i],
										  &receipt_indices[i]));
	MemSet(table_visits, 0, sizeof(table_visits));
	sleepable_acquisitions = 0;
	progress = cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS);
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(dispatches, lengthof(dispatches),
																results));
	for (Size i = 0; i < lengthof(dispatches); i++) {
		UT_ASSERT_EQ(results[i], CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
		UT_ASSERT(ctrc_bytes_zero(&ctrc_participant_entries()[participant_indices[i]],
								  sizeof(ClusterCtrcParticipantEntry)));
		UT_ASSERT(ctrc_bytes_zero(&ctrc_receipt_entries()[receipt_indices[i]],
								  sizeof(ClusterCtrcReceipt)));
	}
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS) - progress, 8);
	UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT_EQ(table_visits[0], CtrcShared->receipt_entries);
	/* One key-shard hold plus pool S validation and pool X publication. */
	UT_ASSERT_EQ(sleepable_acquisitions, 3);
}

UT_TEST(test_shared_certificate_batch_identity_and_receipt_faults_are_isolated)
{
	for (int fault = 0; fault < 6; fault++) {
		ClusterCtrcCloseDispatch dispatches[2];
		ClusterCtrcSealReplyResult results[2];
		uint64 participant_indices[2];
		uint64 receipt_indices[2];
		ClusterCtrcReceipt retained;
		ClusterCtrcLocalReleaseAckV1 ack_retained;

		reset_fixture();
		for (Size i = 0; i < 2; i++)
			UT_ASSERT(seed_frozen_certificate(i, &dispatches[i], &participant_indices[i],
											  &receipt_indices[i]));
		if (fault == 0)
			dispatches[0].participant.boot_incarnation++;
		else if (fault == 1)
			dispatches[0].grant_generation++;
		else if (fault == 2)
			dispatches[0].seal_generation++;
		else if (fault == 3)
			dispatches[0].key.xid++;
		else if (fault == 4)
			ctrc_receipt_entries()[receipt_indices[0]].state = CTRC_RECEIPT_APPLIED;
		else
			ctrc_participant_entries()[participant_indices[0]].receipt_count++;
		retained = ctrc_receipt_entries()[receipt_indices[0]];
		ack_retained = ctrc_participant_ack_entries()[participant_indices[0]];
		UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(dispatches, 2, results));
		UT_ASSERT_EQ(results[0], CTRC_SEAL_REPLY_BLOCKED_RETAIN);
		UT_ASSERT_EQ(results[1], CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
		UT_ASSERT_EQ(
			memcmp(&retained, &ctrc_receipt_entries()[receipt_indices[0]], sizeof(retained)), 0);
		UT_ASSERT_EQ(memcmp(&ack_retained, &ctrc_participant_ack_entries()[participant_indices[0]],
							sizeof(ack_retained)),
					 0);
		UT_ASSERT_EQ(ctrc_participant_entries()[participant_indices[0]].state,
					 fault < 4 ? CTRC_PARTICIPANT_ACK_FROZEN : CTRC_PARTICIPANT_BLOCKED);
		UT_ASSERT(ctrc_bytes_zero(&ctrc_receipt_entries()[receipt_indices[1]], sizeof(retained)));
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_shared_certificate_global_corruption_and_alias_never_partially_clear)
{
	ClusterCtrcCloseDispatch dispatches[2];
	ClusterCtrcSealReplyResult results[2];
	uint64 participant_indices[2];
	uint64 receipt_indices[2];
	ClusterCtrcReceipt retained[2];
	Size empty = 0;
	uint64 progress;

	reset_fixture();
	for (Size i = 0; i < 2; i++) {
		UT_ASSERT(seed_frozen_certificate(i, &dispatches[i], &participant_indices[i],
										  &receipt_indices[i]));
		retained[i] = ctrc_receipt_entries()[receipt_indices[i]];
	}
	progress = cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS);
	dispatches[1] = dispatches[0];
	UT_ASSERT(!cluster_ctrc_participant_certificate_batch_shared(dispatches, 2, results));
	UT_ASSERT_EQ(ctrc_participant_entries()[participant_indices[0]].state,
				 CTRC_PARTICIPANT_ACK_FROZEN);
	dispatches[1].key = ctrc_participant_entries()[participant_indices[1]].key;
	dispatches[1].seal_generation
		= ctrc_participant_entries()[participant_indices[1]].seal_generation;
	while (ctrc_receipt_probe_states()[empty] != CTRC_RECEIPT_PROBE_EMPTY)
		empty++;
	ctrc_receipt_entries()[empty].reserved8[2] = 1;
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(dispatches, 2, results));
	for (Size i = 0; i < 2; i++) {
		UT_ASSERT_EQ(results[i], CTRC_SEAL_REPLY_BLOCKED_RETAIN);
		UT_ASSERT_EQ(
			memcmp(&retained[i], &ctrc_receipt_entries()[receipt_indices[i]], sizeof(retained[i])),
			0);
		UT_ASSERT_EQ(ctrc_participant_entries()[participant_indices[i]].state,
					 CTRC_PARTICIPANT_BLOCKED);
	}
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS), progress);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_shared_reclaim_validates_read_only_and_clears_locators)
{
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcSealReplyResult result;
	uint64 participant_index, receipt_index;

	reset_fixture();
	UT_ASSERT(seed_frozen_certificate(0, &dispatch, &participant_index, &receipt_index));
	MemSet(table_visits, 0, sizeof(table_visits));
	shared_validation_writer_visits = 0;
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &result));
	UT_ASSERT_EQ(result, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
	UT_ASSERT_EQ(table_visits[0], CtrcShared->receipt_entries);
	UT_ASSERT_EQ(shared_validation_writer_visits, 0);
	UT_ASSERT_EQ(ctrc_participant_receipt_heads()[participant_index], 0);
	UT_ASSERT(ctrc_bytes_zero(&ctrc_receipt_links()[receipt_index], sizeof(CtrcReceiptLink)));
}

/* Fill the original pool, so deleting the last occupied row leaves no EMPTY
 * probe as a shortcut. Reuse every physical address with another transaction
 * and replay an old handle against an actually occupied replacement row. */
UT_TEST(test_shared_whole_pool_reclaim_and_old_handle_replay)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcParticipantEntry snapshot;
	ClusterCtrcReceiptHandle handle, old_handle;
	ClusterCtrcReceipt *copies;
	ClusterCtrcReceipt replacement;
	ClusterCtrcLocalReleaseAckV1 ack;
	ClusterCtrcDurability durability = { 0 };
	ClusterCtrcCloseDispatch dispatch = { 0 };
	ClusterCtrcSealReplyResult result;
	uint64 participant_index;

	reset_fixture();
	origin = seed_origin(0, 1);
	UT_ASSERT(ctrc_participant_index(&origin->key, 0, &participant_index));
	for (uint64 i = 0; i < CtrcShared->receipt_entries; i++) {
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, i + 1, &handle), CLUSTER_CTRC_PREPARE_READY);
		if (i == 0)
			old_handle = handle;
		UT_ASSERT(cluster_ctrc_receipt_cancel_shared(&handle));
	}
	UT_ASSERT_EQ(cluster_ctrc_participant_close(&ctrc_participant_entries()[participant_index],
												&origin->touched[0], origin->grant_generation,
												origin->seal_generation),
				 CLUSTER_CTRC_CLOSE_ACK_READY);
	snapshot = ctrc_participant_entries()[participant_index];
	copies = palloc_extended(CtrcShared->receipt_entries * sizeof(*copies), 0);
	UT_ASSERT(copies != NULL);
	UT_ASSERT(ctrc_participant_copy_receipts(participant_index, &snapshot, copies,
											 CtrcShared->receipt_entries));
	UT_ASSERT_EQ(cluster_ctrc_participant_ack_from_snapshot(
					 &snapshot, copies, CtrcShared->receipt_entries, &durability, &ack),
				 CLUSTER_CTRC_ACK_RELEASED);
	UT_ASSERT(ctrc_participant_freeze_ack_exact(participant_index, &snapshot, copies,
												CtrcShared->receipt_entries, &ack));
	pfree(copies);
	dispatch.key = snapshot.key;
	dispatch.participant = snapshot.identity;
	dispatch.grant_generation = snapshot.grant_generation;
	dispatch.seal_generation = snapshot.seal_generation;
	dispatch.suboperation = CTRC_SEAL_CERTIFICATE_COMMITTED;
	dispatch.request_id = 8123;
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &result));
	UT_ASSERT_EQ(result, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
	UT_ASSERT(
		ctrc_bytes_zero(ctrc_receipt_entries(), CtrcShared->receipt_entries * sizeof(*copies)));
	UT_ASSERT(ctrc_bytes_zero(ctrc_receipt_links(),
							  CtrcShared->receipt_entries * sizeof(CtrcReceiptLink)));
	UT_ASSERT(ctrc_bytes_zero(ctrc_receipt_probe_states(), CtrcShared->receipt_entries));
	UT_ASSERT(!cluster_ctrc_receipt_cancel_shared(&old_handle));

	origin = seed_origin(TT_SLOTS_PER_SEGMENT, 1);
	for (uint64 i = 0; i < CtrcShared->receipt_entries; i++)
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, i + 1, &handle), CLUSTER_CTRC_PREPARE_READY);
	replacement = *old_handle.receipt;
	UT_ASSERT_EQ(replacement.state, CTRC_RECEIPT_PREPARED);
	UT_ASSERT(replacement.publication.journal_slot_generation
			  != old_handle.journal_slot_generation);
	UT_ASSERT(!cluster_ctrc_receipt_cancel_shared(&old_handle));
	UT_ASSERT_EQ(memcmp(&replacement, old_handle.receipt, sizeof(replacement)), 0);
	UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT_EQ(allocated, 0);
}

UT_TEST(test_shared_reclaim_rejects_incomplete_cyclic_and_stale_locators)
{
	for (unsigned fault = 0; fault < 4; fault++) {
		ClusterCtrcCloseDispatch dispatches[2];
		ClusterCtrcSealReplyResult results[2];
		uint64 participant_indices[2], receipt_indices[2];
		ClusterCtrcReceipt before;

		reset_fixture();
		for (unsigned i = 0; i < 2; i++)
			UT_ASSERT(seed_frozen_certificate(i, &dispatches[i], &participant_indices[i],
											  &receipt_indices[i]));
		if (fault == 0)
			ctrc_participant_receipt_heads()[participant_indices[0]] = 0;
		else if (fault == 1)
			ctrc_receipt_links()[receipt_indices[0]].next_plus_one = receipt_indices[0] + 1;
		else if (fault == 2)
			ctrc_receipt_links()[receipt_indices[0]].journal_generation++;
		else
			ctrc_receipt_links()[receipt_indices[0]].participant_plus_one++;
		before = ctrc_receipt_entries()[receipt_indices[0]];
		UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(dispatches, 2, results));
		UT_ASSERT_EQ(results[0], CTRC_SEAL_REPLY_BLOCKED_RETAIN);
		UT_ASSERT_EQ(results[1], CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
		UT_ASSERT_EQ(memcmp(&before, &ctrc_receipt_entries()[receipt_indices[0]], sizeof(before)),
					 0);
		UT_ASSERT_EQ(held_count, 0);
	}
}

static ClusterCtrcOriginEntry *interleave_origin;
static ClusterCtrcCloseDispatch interleave_dispatch;
static ClusterCtrcReceiptHandle interleave_handle;
static unsigned interleave_mode;
static unsigned interleave_completed;

/* Deterministic scheduling boundary, not a substitute for PostgreSQL's lock
 * implementation: the suspended actor's actual held locks remain forbidden
 * to the second actor while it executes the real shared producer/consumer. */
static void
run_other_key_during_pool_upgrade(void)
{
	ClusterCtrcSealReplyResult result;

	if (held_count != 1 || held_locks[0] != &CtrcShared->participant_locks[0].lock)
		abort();
	pool_upgrade_hook = NULL;
	paused_actor_count = held_count;
	memcpy(paused_actor_locks, held_locks, sizeof(held_locks));
	MemSet(held_locks, 0, sizeof(held_locks));
	held_count = 0;
	if (interleave_mode == 0) {
		if (prepare_fixture_receipt(interleave_origin, 99, &interleave_handle)
				!= CLUSTER_CTRC_PREPARE_READY
			|| !cluster_ctrc_receipt_cancel_shared(&interleave_handle))
			abort();
	} else if (!cluster_ctrc_participant_certificate_batch_shared(&interleave_dispatch, 1, &result)
			   || result != CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED)
		abort();
	if (held_count != 0)
		abort();
	memcpy(held_locks, paused_actor_locks, sizeof(held_locks));
	held_count = paused_actor_count;
	paused_actor_count = 0;
	interleave_completed++;
}

UT_TEST(test_reclaim_upgrade_preserves_other_key_prepare_and_reclaim)
{
	for (unsigned mode = 0; mode < 2; mode++) {
		ClusterCtrcCloseDispatch dispatch;
		ClusterCtrcSealReplyResult result;
		uint64 participant_index, receipt_index, other_participant, other_receipt;

		reset_fixture();
		UT_ASSERT(seed_frozen_certificate(0, &dispatch, &participant_index, &receipt_index));
		if (mode == 0)
			interleave_origin = seed_origin(TT_SLOTS_PER_SEGMENT, 1);
		else
			UT_ASSERT(seed_frozen_certificate(TT_SLOTS_PER_SEGMENT, &interleave_dispatch,
											  &other_participant, &other_receipt));
		interleave_mode = mode;
		interleave_completed = 0;
		pool_upgrade_hook = run_other_key_during_pool_upgrade;
		UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &result));
		UT_ASSERT_EQ(result, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
		UT_ASSERT_EQ(interleave_completed, 1);
		UT_ASSERT_EQ(held_count, 0);
		UT_ASSERT(
			ctrc_bytes_zero(&ctrc_receipt_entries()[receipt_index], sizeof(ClusterCtrcReceipt)));
		if (mode == 0) {
			UT_ASSERT_EQ(interleave_handle.receipt->state, CTRC_RECEIPT_CANCELLED);
			UT_ASSERT(ctrc_receipt_chain_exact_locked(interleave_handle.participant_index, false));
		} else
			UT_ASSERT(ctrc_bytes_zero(&ctrc_receipt_entries()[other_receipt],
									  sizeof(ClusterCtrcReceipt)));
	}
}

static void
throw_before_pool_write(void)
{
	if (held_count != 1 || held_locks[0] != &CtrcShared->participant_locks[0].lock)
		abort();
	pg_re_throw();
}

UT_TEST(test_reclaim_error_before_write_keeps_exact_set)
{
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcSealReplyResult result;
	uint64 participant_index, receipt_index;
	ClusterCtrcParticipantEntry participant;
	ClusterCtrcReceipt receipt;
	ClusterCtrcLocalReleaseAckV1 ack;
	volatile bool caught = false;

	reset_fixture();
	UT_ASSERT(seed_frozen_certificate(0, &dispatch, &participant_index, &receipt_index));
	participant = ctrc_participant_entries()[participant_index];
	receipt = ctrc_receipt_entries()[receipt_index];
	ack = ctrc_participant_ack_entries()[participant_index];
	pool_upgrade_hook = throw_before_pool_write;
	PG_TRY();
	{
		(void)cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &result);
	}
	PG_CATCH();
	{
		caught = true;
		/* Model PostgreSQL's error cleanup of the still-held LWLocks. */
		while (held_count != 0)
			LWLockRelease((LWLock *)held_locks[held_count - 1]);
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(
		memcmp(&participant, &ctrc_participant_entries()[participant_index], sizeof(participant)),
		0);
	UT_ASSERT_EQ(memcmp(&receipt, &ctrc_receipt_entries()[receipt_index], sizeof(receipt)), 0);
	UT_ASSERT_EQ(memcmp(&ack, &ctrc_participant_ack_entries()[participant_index], sizeof(ack)), 0);
	UT_ASSERT(ctrc_receipt_chain_exact_locked(participant_index, true));
	pool_upgrade_hook = NULL;
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &result));
	UT_ASSERT_EQ(result, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
}

UT_TEST(test_ack_batch_keeps_independent_copies_and_complete_final_census)
{
	CtrcAckWork work[8] = { { 0 } };
	ClusterCtrcReceipt copies[8];
	ClusterCtrcReceipt originals[8];
	ClusterCtrcLocalReleaseAckV1 initial_ack;
	ClusterCtrcDurability durability = { 0 };
	uint64 receipt_indices[8];

	reset_fixture();
	for (Size i = 0; i < 8; i++) {
		UT_ASSERT(seed_cancelled_ack_at(i, &work[i].participant, &originals[i], &initial_ack,
										&work[i].participant_index, &receipt_indices[i]));
		work[i].eligible = true;
		work[i].receipts = &copies[i];
		work[i].sorted_receipts = &copies[i];
		work[i].receipt_count = 1;
	}
	MemSet(table_visits, 0, sizeof(table_visits));
	ctrc_participant_copy_ack_batch(work, 8);
	for (Size i = 0; i < 8; i++) {
		UT_ASSERT(work[i].eligible);
		UT_ASSERT_EQ(memcmp(work[i].receipts, &originals[i], sizeof(originals[i])), 0);
		UT_ASSERT_EQ(cluster_ctrc_participant_ack_from_snapshot(&work[i].participant,
																work[i].receipts, 1, &durability,
																&work[i].first_ack),
					 CLUSTER_CTRC_ACK_RELEASED);
	}
	ctrc_participant_copy_ack_batch(work, 8);
	for (Size i = 0; i < 8; i++) {
		UT_ASSERT(work[i].eligible);
		UT_ASSERT_EQ(cluster_ctrc_participant_ack_from_snapshot(&work[i].participant,
																work[i].receipts, 1, &durability,
																&work[i].second_ack),
					 CLUSTER_CTRC_ACK_RELEASED);
		UT_ASSERT_EQ(memcmp(&work[i].first_ack, &work[i].second_ack, sizeof(initial_ack)), 0);
	}
	ctrc_participant_freeze_ack_batch_exact(work, 8);
	for (Size i = 0; i < 8; i++) {
		UT_ASSERT(work[i].frozen);
		UT_ASSERT_EQ(ctrc_receipt_entries()[receipt_indices[i]].state, CTRC_RECEIPT_ACK_FROZEN);
		UT_ASSERT_EQ(memcmp(&ctrc_participant_ack_entries()[work[i].participant_index],
							&work[i].second_ack, sizeof(initial_ack)),
					 0);
	}
	UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT_EQ(table_visits[1], 16);
	UT_ASSERT_EQ(table_visits[2], CtrcShared->receipt_entries);
	UT_ASSERT_EQ(table_visits[3], 8);
}

UT_TEST(test_real_ack_driver_shares_scans_and_keeps_durability_and_barrier)
{
	ClusterCtrcParticipantEntry participants[8];
	ClusterCtrcReceipt receipts[8];
	ClusterCtrcLocalReleaseAckV1 acks[8];
	uint64 participant_indices[8], receipt_indices[8];

	reset_fixture();
	for (Size i = 0; i < 8; i++)
		UT_ASSERT(seed_cancelled_ack_at(i, &participants[i], &receipts[i], &acks[i],
										&participant_indices[i], &receipt_indices[i]));
	CtrcBatch.active = true;
	CtrcBatch.remaining[CTRC_SCAN_ACK] = CtrcShared->participant_key_entries;
	MemSet(table_visits, 0, sizeof(table_visits));
	UT_ASSERT(cluster_ctrc_test_barrier_control(CTRC_TEST_BARRIER_ACK_DURABLE, true));
	wake_count = 0;
	UT_ASSERT_EQ(ctrc_participant_freeze_ack_batch_shared(8), 8);
	CtrcBatch.active = false;
	for (Size i = 0; i < 8; i++) {
		UT_ASSERT_EQ(ctrc_participant_entries()[participant_indices[i]].state,
					 CTRC_PARTICIPANT_ACK_FROZEN);
		UT_ASSERT_EQ(memcmp(&ctrc_participant_ack_entries()[participant_indices[i]], &acks[i],
							sizeof(acks[i])),
					 0);
	}
	UT_ASSERT_EQ(durability_calls, 16);
	UT_ASSERT_EQ(wake_count, 8);
	UT_ASSERT_EQ(barrier_calls, 1);
	UT_ASSERT_EQ(allocated, 0);
	UT_ASSERT_EQ(table_visits[1], 16);
	UT_ASSERT_EQ(table_visits[2], CtrcShared->receipt_entries);
	UT_ASSERT_EQ(table_visits[3], 8);
}

static uint64 drift_receipt_index;
static unsigned drift_at_capture;

static void
drift_during_capture(unsigned call)
{
	if (call == drift_at_capture)
		ctrc_receipt_entries()[drift_receipt_index].target.block_number++;
}

static void
drift_during_barrier(void)
{
	ctrc_receipt_entries()[drift_receipt_index].target.block_number++;
}

static void
throw_during_capture(unsigned call)
{
	if (call == 2)
		pg_re_throw();
}

static void
throw_during_barrier(void)
{
	pg_re_throw();
}

UT_TEST(test_real_ack_driver_independent_capture_and_final_drift_retain_one_key)
{
	for (int phase = 0; phase < 3; phase++) {
		ClusterCtrcParticipantEntry snapshots[2];
		ClusterCtrcReceipt receipts[2];
		ClusterCtrcLocalReleaseAckV1 acks[2];
		uint64 participants[2], indices[2];

		reset_fixture();
		for (Size i = 0; i < 2; i++)
			UT_ASSERT(seed_cancelled_ack_at(i, &snapshots[i], &receipts[i], &acks[i],
											&participants[i], &indices[i]));
		drift_receipt_index = indices[0];
		drift_at_capture = phase == 0 ? 2 : 4;
		if (phase < 2)
			durability_hook = drift_during_capture;
		else {
			barrier_hook = drift_during_barrier;
			UT_ASSERT(cluster_ctrc_test_barrier_control(CTRC_TEST_BARRIER_ACK_DURABLE, true));
		}
		CtrcBatch.active = true;
		CtrcBatch.remaining[CTRC_SCAN_ACK] = CtrcShared->participant_key_entries;
		UT_ASSERT_EQ(ctrc_participant_freeze_ack_batch_shared(2), 1);
		CtrcBatch.active = false;
		UT_ASSERT_EQ(ctrc_participant_entries()[participants[0]].state,
					 phase == 0 ? CTRC_PARTICIPANT_ACK_READY : CTRC_PARTICIPANT_BLOCKED);
		UT_ASSERT_EQ(ctrc_receipt_entries()[indices[0]].state, CTRC_RECEIPT_CANCELLED);
		UT_ASSERT(
			ctrc_bytes_zero(&ctrc_participant_ack_entries()[participants[0]], sizeof(acks[0])));
		UT_ASSERT_EQ(ctrc_participant_entries()[participants[1]].state,
					 CTRC_PARTICIPANT_ACK_FROZEN);
		UT_ASSERT_EQ(ctrc_receipt_entries()[indices[1]].state, CTRC_RECEIPT_ACK_FROZEN);
		UT_ASSERT_EQ(allocated, 0);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_real_ack_driver_exception_and_allocation_failure_never_publish)
{
	for (int phase = 0; phase < 3; phase++) {
		ClusterCtrcParticipantEntry snapshots[2];
		ClusterCtrcReceipt receipts[2];
		ClusterCtrcLocalReleaseAckV1 acks[2];
		uint64 participants[2], indices[2];
		volatile bool caught = false;

		reset_fixture();
		for (Size i = 0; i < 2; i++)
			UT_ASSERT(seed_cancelled_ack_at(i, &snapshots[i], &receipts[i], &acks[i],
											&participants[i], &indices[i]));
		if (phase == 0)
			durability_hook = throw_during_capture;
		else if (phase == 1) {
			barrier_hook = throw_during_barrier;
			UT_ASSERT(cluster_ctrc_test_barrier_control(CTRC_TEST_BARRIER_ACK_DURABLE, true));
		} else
			allocation_failure = true;
		CtrcBatch.active = true;
		CtrcBatch.remaining[CTRC_SCAN_ACK] = CtrcShared->participant_key_entries;
		PG_TRY();
		{
			UT_ASSERT_EQ(ctrc_participant_freeze_ack_batch_shared(2), 0);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		CtrcBatch.active = false;
		UT_ASSERT_EQ(caught, phase != 2);
		UT_ASSERT_EQ(allocated, 0);
		UT_ASSERT_EQ(held_count, 0);
		for (Size i = 0; i < 2; i++) {
			UT_ASSERT_EQ(memcmp(&ctrc_participant_entries()[participants[i]], &snapshots[i],
								sizeof(snapshots[i])),
						 0);
			UT_ASSERT_EQ(
				memcmp(&ctrc_receipt_entries()[indices[i]], &receipts[i], sizeof(receipts[i])), 0);
			UT_ASSERT(
				ctrc_bytes_zero(&ctrc_participant_ack_entries()[participants[i]], sizeof(acks[i])));
		}
	}
}

UT_TEST(test_ack_batch_final_count_summary_and_identity_faults_are_isolated)
{
	for (int fault = 0; fault < 7; fault++) {
		CtrcAckWork work[2] = { { 0 } };
		ClusterCtrcReceipt copies[2], originals[2];
		ClusterCtrcLocalReleaseAckV1 ack;
		uint64 indices[2];
		Size unused = 0;

		reset_fixture();
		for (Size i = 0; i < 2; i++) {
			UT_ASSERT(seed_cancelled_ack_at(i, &work[i].participant, &originals[i], &ack,
											&work[i].participant_index, &indices[i]));
			work[i].receipts = &copies[i];
			work[i].sorted_receipts = &copies[i];
			work[i].receipt_count = 1;
			work[i].eligible = true;
			work[i].second_ack = ack;
		}
		ctrc_participant_copy_ack_batch(work, 2);
		if (fault == 0)
			ctrc_receipt_entries()[indices[0]].state = CTRC_RECEIPT_APPLIED;
		if (fault == 1)
			ctrc_participant_entries()[work[0].participant_index].seal_generation++;
		if (fault == 2)
			ctrc_participant_ack_entries()[work[0].participant_index].crc32c = 1;
		if (fault == 3)
			ctrc_participant_entries()[work[0].participant_index].receipt_count++;
		if (fault == 4)
			MemSet(&ctrc_receipt_entries()[indices[0]], 0, sizeof(ClusterCtrcReceipt));
		if (fault == 5) {
			while (unused == indices[0] || unused == indices[1])
				unused++;
			ctrc_receipt_entries()[unused] = originals[0];
		}
		if (fault == 6)
			ctrc_receipt_entries()[indices[0]].publication.key_sequence = 2;
		originals[0] = ctrc_receipt_entries()[indices[0]];
		ack = ctrc_participant_ack_entries()[work[0].participant_index];
		ctrc_participant_freeze_ack_batch_exact(work, 2);
		UT_ASSERT(!work[0].frozen);
		UT_ASSERT(work[1].frozen);
		UT_ASSERT_EQ(
			memcmp(&ctrc_receipt_entries()[indices[0]], &originals[0], sizeof(originals[0])), 0);
		UT_ASSERT_EQ(
			memcmp(&ctrc_participant_ack_entries()[work[0].participant_index], &ack, sizeof(ack)),
			0);
		UT_ASSERT_EQ(held_count, 0);
	}
}

/* Compile the exact top-level batch body, keeping its real shared selection
 * and finally cleanup. Only physical I/O/network leaves are fixture inputs. */
static bool driver_other_progress;
static bool driver_interrupt;
static int driver_final_reason = -1;

static bool
driver_no_receipt(void)
{
	return false;
}

static bool
driver_no_certificate(const ClusterCtrcOriginCertificateSnapshot *snapshot pg_attribute_unused())
{
	return false;
}

static bool
driver_no_terminal(const ClusterCtrcTxnKeyV1 *key pg_attribute_unused(),
				   ClusterCtrcTerminalStatus *status pg_attribute_unused(),
				   SCN *scn pg_attribute_unused())
{
	return false;
}

static void
driver_dispatch_boundary(const ClusterCtrcCloseDispatch *dispatches pg_attribute_unused(),
						 Size count pg_attribute_unused())
{
	origin_dispatch_calls++;
	if (origin_driver_pending)
		for (Size i = 0; i < count; i++)
			UT_ASSERT(cluster_ctrc_origin_note_close_reply_shared(dispatches[i].request_id,
				dispatches[i].participant.node_id, CTRC_SEAL_REPLY_PENDING_DRAIN));
	if (driver_other_progress)
		cluster_ctrc_stat_bump(CTRC_STAT_SEMANTIC_PROGRESS);
	if (driver_interrupt)
		pg_re_throw();
	if (driver_final_reason >= 0)
		cluster_ctrc_cleaner_reason_set((ClusterCtrcCleanerReason)driver_final_reason);
	origin_dispatch_returned = true;
}

bool ctrc_fixture_run_pass(void);
#undef cluster_ctrc_cleaner_run_pass
#define cluster_ctrc_cleaner_run_pass ctrc_fixture_run_pass
#define ctrc_cleaner_clean_next_receipt driver_no_receipt
#define ctrc_cleaner_publish_certificate driver_no_certificate
#define ctrc_cleaner_terminal_sample_exact driver_no_terminal
#define cluster_gcs_ctrc_dispatch_batch driver_dispatch_boundary
#ifndef CLUSTER_CTRC_DRIVER_BODY
#define CLUSTER_CTRC_DRIVER_BODY "test_cluster_ctrc_run_pass.inc"
#endif
#include CLUSTER_CTRC_DRIVER_BODY
#undef cluster_ctrc_cleaner_run_pass
#undef ctrc_cleaner_clean_next_receipt
#undef ctrc_cleaner_publish_certificate
#undef ctrc_cleaner_terminal_sample_exact
#undef cluster_gcs_ctrc_dispatch_batch

static bool
bind_test_worker(unsigned worker)
{
	return cluster_ctrc_cleaner_bind_worker(worker);
}

UT_TEST(test_cleaner_dispatch_has_one_canonical_segment_owner)
{
	static const unsigned segments[] = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 256 };
	static const unsigned owners[] = { 0, 1, 2, 3, 4, 5, 6, 7, 0, 7 };

	for (unsigned worker = 0; worker < 8; worker++) {
		unsigned selected = 0;
		unsigned expected = 0;
		ClusterCtrcCloseDispatch dispatch;

		reset_fixture();
		for (unsigned i = 0; i < lengthof(segments); i++) {
			seed_origin((segments[i] - 1) * TT_SLOTS_PER_SEGMENT, 1);
			if (owners[i] == worker)
				expected++;
		}
		UT_ASSERT(bind_test_worker(worker));
		ctrc_dispatch_batch_collect();
		CtrcBatch.active = true;
		while (cluster_ctrc_origin_next_close_dispatch_shared(&dispatch)) {
			unsigned i;

			for (i = 0; i < lengthof(segments); i++)
				if (segments[i] == dispatch.key.segment_id)
					break;
			UT_ASSERT(i < lengthof(segments));
			UT_ASSERT_EQ(owners[i], worker);
			selected++;
		}
		CtrcBatch.active = false;
		UT_ASSERT_EQ(selected, expected);
		for (unsigned i = 0; i < lengthof(segments); i++) {
			ClusterCtrcOriginEntry *origin
				= &ctrc_origin_entries()[(segments[i] - 1) * TT_SLOTS_PER_SEGMENT];

			if (owners[i] != worker)
				UT_ASSERT_EQ(origin->close_dispatched_bitmap, 0);
		}
	}
}

UT_TEST(test_ack_scan_does_not_advance_foreign_shard)
{
	ClusterCtrcParticipantEntry snapshot;
	ClusterCtrcParticipantEntry before;
	ClusterCtrcReceipt receipt;
	ClusterCtrcLocalReleaseAckV1 ack;
	uint64 participant_index, receipt_index, selected_index;

	reset_fixture();
	UT_ASSERT(seed_cancelled_ack_at(TT_SLOTS_PER_SEGMENT, &snapshot, &receipt, &ack,
									&participant_index, &receipt_index));
	ctrc_participant_entries()[participant_index].state = CTRC_PARTICIPANT_CLOSED_DRAINING;
	before = ctrc_participant_entries()[participant_index];
	UT_ASSERT(bind_test_worker(0));
	UT_ASSERT(!ctrc_participant_find_ack_ready(&snapshot, &selected_index));
	UT_ASSERT_EQ(memcmp(&before, &ctrc_participant_entries()[participant_index], sizeof(before)),
				 0);
}

UT_TEST(test_worker_binding_and_bad_keys_never_change_ownership)
{
	ClusterCtrcTxnKeyV1 key;

	reset_fixture();
	key = seed_origin(0, 0)->key;
	UT_ASSERT(!bind_test_worker(8));
	UT_ASSERT_EQ(CtrcWorkerId, -1);
	UT_ASSERT(bind_test_worker(0));
	UT_ASSERT(bind_test_worker(0));
	UT_ASSERT(!bind_test_worker(1));
	UT_ASSERT(!bind_test_worker(UINT_MAX));
	UT_ASSERT(ctrc_cleaner_owns_key(&key));
	key.owner_instance = 0;
	UT_ASSERT(!ctrc_cleaner_owns_key(&key));
	key.owner_instance = 1;
	key.segment_id = 0;
	UT_ASSERT(!ctrc_cleaner_owns_key(&key));
	key.segment_id = 257;
	UT_ASSERT(!ctrc_cleaner_owns_key(&key));
	key.segment_id = 1;
	key.reserved[0] = 1;
	UT_ASSERT(!ctrc_cleaner_owns_key(&key));
	key.reserved[0] = 0;
	/* A foreign origin's participant uses its canonical segment ordinal,
	 * not this node's segment range or its slot number. */
	key.owner_instance = 2;
	key.segment_id = CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
	key.origin_node_id = 1;
	key.segment_id = 257;
	UT_ASSERT(ctrc_cleaner_owns_key(&key));
	key.segment_id = 258;
	UT_ASSERT(!ctrc_cleaner_owns_key(&key));
	UT_ASSERT_EQ(CtrcWorkerId, 0);
}

UT_TEST(test_open_and_certificate_scans_preserve_foreign_bytes)
{
	for (unsigned worker = 0; worker < 8; worker++) {
		ClusterCtrcTxnKeyV1 selected;
		ClusterCtrcOriginCertificateSnapshot certificate;
		ClusterCtrcOriginEntry foreign[8];

		reset_fixture();
		for (unsigned i = 0; i < 8; i++) {
			ClusterCtrcOriginEntry *origin = seed_origin(i * TT_SLOTS_PER_SEGMENT, 0);

			origin->state = CTRC_ORIGIN_OPEN;
			origin->seal_generation = 0;
			foreign[i] = *origin;
		}
		UT_ASSERT(bind_test_worker(worker));
		UT_ASSERT(cluster_ctrc_origin_next_open_shared(&selected));
		UT_ASSERT_EQ(selected.segment_id, worker + 1);
		for (unsigned i = 0; i < 8; i++)
			UT_ASSERT_EQ(memcmp(&foreign[i], &ctrc_origin_entries()[i * TT_SLOTS_PER_SEGMENT],
								sizeof(foreign[i])),
						 0);
		for (unsigned i = 0; i < 8; i++) {
			ClusterCtrcOriginEntry *origin = &ctrc_origin_entries()[i * TT_SLOTS_PER_SEGMENT];

			UT_ASSERT(cluster_ctrc_origin_begin_seal_entry(origin, 800 + i));
			origin->state = CTRC_ORIGIN_CERTIFYING;
			foreign[i] = *origin;
		}
		UT_ASSERT(ctrc_origin_next_certificate_snapshot_shared(&certificate));
		UT_ASSERT_EQ(certificate.origin_index, worker * TT_SLOTS_PER_SEGMENT);
		for (unsigned i = 0; i < 8; i++)
			UT_ASSERT_EQ(memcmp(&foreign[i], &ctrc_origin_entries()[i * TT_SLOTS_PER_SEGMENT],
								sizeof(foreign[i])),
						 0);
		/* An old-generation selected snapshot cannot certify its replacement. */
		ctrc_origin_entries()[certificate.origin_index].key.segment_generation++;
		UT_ASSERT(!ctrc_origin_certificate_snapshot_matches_shared(&certificate));
	}
}

UT_TEST(test_receipt_and_ack_select_only_canonical_worker)
{
	for (unsigned worker = 0; worker < 8; worker++) {
		ClusterCtrcParticipantEntry selected;
		ClusterCtrcReceipt receipt;
		uint64 participant_index, receipt_index;

		reset_fixture();
		for (unsigned i = 0; i < 8; i++) {
			ClusterCtrcOriginEntry *origin = seed_origin(i * TT_SLOTS_PER_SEGMENT, 1);
			ClusterCtrcParticipantEntry *participant;

			UT_ASSERT(ctrc_participant_index(&origin->key, 0, &participant_index));
			participant = &ctrc_participant_entries()[participant_index];
			UT_ASSERT_EQ(cluster_ctrc_participant_open(participant, &origin->key,
													   origin->grant_generation,
													   &origin->touched[0]),
						 CLUSTER_CTRC_PARTICIPANT_OPENED);
			participant->state = CTRC_PARTICIPANT_CLOSED_DRAINING;
			participant->applied_count = participant->receipt_count = 1;
			participant->seal_generation = origin->seal_generation;
			ctrc_receipt_entries()[i].key = origin->key;
			ctrc_receipt_entries()[i].publication.grant_generation = origin->grant_generation;
			ctrc_receipt_entries()[i].state = CTRC_RECEIPT_APPLIED;
		}
		UT_ASSERT(bind_test_worker(worker));
		UT_ASSERT(ctrc_cleaner_next_applied_receipt(&selected, &receipt, &participant_index,
													&receipt_index));
		UT_ASSERT_EQ(receipt.key.segment_id, worker + 1);
		for (unsigned i = 0; i < 8; i++) {
			ClusterCtrcParticipantEntry *participant;

			UT_ASSERT(
				ctrc_participant_index(&ctrc_receipt_entries()[i].key, 0, &participant_index));
			participant = &ctrc_participant_entries()[participant_index];
			participant->state = CTRC_PARTICIPANT_ACK_READY;
			participant->applied_count = 0;
			participant->cleaned_count = 1;
		}
		UT_ASSERT(ctrc_participant_find_ack_ready(&selected, &participant_index));
		UT_ASSERT_EQ(selected.key.segment_id, worker + 1);
	}
}

UT_TEST(test_foreign_progress_and_observations_cannot_drive_local_work)
{
	ClusterCtrcCleanerWorkerObservation row;
	ClusterCtrcOriginEntry before;
	uint64 global;

	reset_fixture();
	seed_origin(0, 1);
	seed_origin(TT_SLOTS_PER_SEGMENT, 1);
	UT_ASSERT(bind_test_worker(0));
	ctrc_dispatch_batch_collect();
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_DISPATCH_BACKLOG), 2);
	UT_ASSERT(cluster_ctrc_cleaner_worker_observation(0, &row));
	UT_ASSERT_EQ(row.dispatch_backlog, 1);
	/* Model the private address space of the second process, preserving all
	 * shared rows. This is not a product rebind or a shared-owner handoff. */
	CtrcWorkerId = -1;
	CtrcLocalProgress = CtrcLocalPasses = 0;
	UT_ASSERT(bind_test_worker(1));
	ctrc_dispatch_batch_collect();
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_DISPATCH_BACKLOG), 2);
	UT_ASSERT(cluster_ctrc_cleaner_worker_observation(1, &row));
	UT_ASSERT_EQ(row.dispatch_backlog, 1);
	cluster_ctrc_cleaner_reason_set(CTRC_CLEANER_REASON_RESOURCE_X);
	UT_ASSERT_EQ(cluster_ctrc_cleaner_reason_get(), CTRC_CLEANER_REASON_NONE);
	UT_ASSERT_EQ(cluster_ctrc_cleaner_worker_reason(1), CTRC_CLEANER_REASON_RESOURCE_X);
	global = cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS);
	cluster_ctrc_stat_bump(CTRC_STAT_SEMANTIC_PROGRESS);
	UT_ASSERT_EQ(cluster_ctrc_cleaner_local_progress(), 0);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS), global + 1);
	ctrc_origin_entries()[0].state = CTRC_ORIGIN_SEALED;
	before = ctrc_origin_entries()[0];
	UT_ASSERT(!ctrc_origin_dispatchable_locked(&ctrc_origin_entries()[0]));
	UT_ASSERT_EQ(memcmp(&before, &ctrc_origin_entries()[0], sizeof(before)), 0);
	UT_ASSERT_EQ(cluster_ctrc_cleaner_local_progress(), 0);
	ctrc_origin_entries()[TT_SLOTS_PER_SEGMENT].state = CTRC_ORIGIN_SEALED;
	ctrc_origin_entries()[TT_SLOTS_PER_SEGMENT].close_confirmed_bitmap = 1;
	ctrc_origin_entries()[TT_SLOTS_PER_SEGMENT].close_dispatched_bitmap = 1;
	UT_ASSERT(ctrc_origin_dispatchable_locked(&ctrc_origin_entries()[TT_SLOTS_PER_SEGMENT]));
	UT_ASSERT_EQ(cluster_ctrc_cleaner_local_progress(), 1);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS), global + 2);
	UT_ASSERT(!cluster_ctrc_cleaner_worker_observation(8, &row));
}

UT_TEST(test_actual_driver_ignores_other_progress_and_clears_error_batch)
{
	volatile bool caught = false;

	reset_fixture();
	driver_other_progress = true;
	driver_interrupt = false;
	UT_ASSERT(!ctrc_fixture_run_pass());
	UT_ASSERT_EQ(cluster_ctrc_cleaner_local_passes(), 0);
	UT_ASSERT(bind_test_worker(0));
	UT_ASSERT(!ctrc_fixture_run_pass());
	UT_ASSERT_EQ(cluster_ctrc_cleaner_local_passes(), 1);
	UT_ASSERT_EQ(cluster_ctrc_cleaner_local_progress(), 0);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS), 1);
	seed_origin(0, 0);
	UT_ASSERT(ctrc_fixture_run_pass());
	UT_ASSERT_EQ(cluster_ctrc_cleaner_local_progress(), 1);
	UT_ASSERT_EQ(cluster_ctrc_cleaner_local_passes(), 2);
	seed_origin(1, 0);
	driver_interrupt = true;
	PG_TRY();
	{
		(void)ctrc_fixture_run_pass();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(cluster_ctrc_cleaner_local_progress(), 2);
	UT_ASSERT_EQ(cluster_ctrc_cleaner_local_passes(), 2);
	UT_ASSERT(ctrc_bytes_zero(&CtrcBatch, sizeof(CtrcBatch)));
	UT_ASSERT_EQ(held_count, 0);
	driver_interrupt = driver_other_progress = false;
}

UT_TEST(test_normal_stop_uninitialized_and_empty_observation)
{
	ClusterCtrcNormalStopObservation observed;
	ClusterCtrcSharedHeader *saved;

	reset_fixture();
	saved = CtrcShared;
	CtrcShared = NULL;
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT_EQ(observed.reason, CTRC_STOP_REASON_UNINITIALIZED);
	CtrcShared = saved;
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(NULL), CLUSTER_NORMAL_STOP_INVALID);
	/* Generations, scheduling hints and allocator tombstones are not debt. */
	CtrcShared->global_journal_generation = 456;
	CtrcShared->global_seal_generation = 789;
	ctrc_receipt_probe_states()[3] = CTRC_RECEIPT_PROBE_TOMBSTONE;
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(observed.result, CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(observed.reason, CTRC_STOP_REASON_NONE);
	UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT_EQ(flush_calls + durability_calls + wake_count, 0);
}

UT_TEST(test_normal_stop_reserved_origin_is_not_empty)
{
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginReservation reservation;
	ClusterCtrcNormalStopObservation observed;

	reset_fixture();
	key = seed_origin(3, 0)->key;
	reset_fixture();
	test_my_proc.xid = key.xid;
	test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
							U64FromFullTransactionId(test_top_full));
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
		CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	UT_ASSERT_EQ(ctrc_origin_entries()[3].state, CTRC_ORIGIN_EMPTY);
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT_EQ(observed.domain, CTRC_STOP_DOMAIN_ORIGIN);
	UT_ASSERT_EQ(observed.reason, CTRC_STOP_REASON_RESERVED);
	UT_ASSERT_EQ(observed.object_index, 3);
	UT_ASSERT_EQ(memcmp(&observed.key, &key, sizeof(key)), 0);
	UT_ASSERT(cluster_ctrc_origin_cancel_pre_bind(&reservation));
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_READY);
}

UT_TEST(test_normal_stop_origin_phases_and_invalid_override_pending)
{
	ClusterCtrcNormalStopObservation observed;
	ClusterCtrcOriginEntry *origin;

	for (unsigned state = CTRC_ORIGIN_OPEN; state <= CTRC_ORIGIN_RELEASE_PROVEN; state++) {
		reset_fixture();
		origin = seed_origin(0, 0);
		origin->state = state;
		if (state == CTRC_ORIGIN_OPEN)
			origin->seal_generation = 0;
		UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_PENDING);
		UT_ASSERT_EQ(observed.state, state);
		/* A later malformed/blocked object cannot hide behind the first debt. */
		seed_origin(1, 0)->state = CTRC_ORIGIN_BLOCKED;
		UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_INVALID);
		UT_ASSERT_EQ(observed.object_index, 1);
		UT_ASSERT_EQ(observed.reason, CTRC_STOP_REASON_BLOCKED);
	}
	reset_fixture();
	seed_origin(0, 0)->key.segment_id++;
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT_EQ(observed.reason, CTRC_STOP_REASON_MALFORMED);
	reset_fixture();
	ctrc_origin_ack_entries()[4].grant_generation = 1;
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT_EQ(observed.domain, CTRC_STOP_DOMAIN_ORIGIN_ACK);
}

UT_TEST(test_normal_stop_live_receipts_and_corrupt_links_are_never_ready)
{
	ClusterCtrcNormalStopObservation observed;
	ClusterCtrcReceiptHandle handle;

	for (unsigned state = CTRC_RECEIPT_PREPARED; state <= CTRC_RECEIPT_RETARGETING; state++) {
		reset_fixture();
		UT_ASSERT_EQ(prepare_fixture_receipt(seed_origin(0, 1), 123, &handle),
					 CLUSTER_CTRC_PREPARE_READY);
		/* Exercise the poll's phase classification, not a release transition. */
		handle.receipt->state = state;
		UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), state == CTRC_RECEIPT_BLOCKED
																   ? CLUSTER_NORMAL_STOP_INVALID
																   : CLUSTER_NORMAL_STOP_PENDING);
		UT_ASSERT_EQ(held_count, 0);
	}
	for (unsigned fault = 0; fault < 8; fault++) {
		reset_fixture();
		UT_ASSERT_EQ(prepare_fixture_receipt(seed_origin(0, 1), 123, &handle),
					 CLUSTER_CTRC_PREPARE_READY);
		switch (fault) {
		case 0:
			handle.receipt->state = CTRC_RECEIPT_FREE;
			break;
		case 1:
			ctrc_receipt_links()[handle.receipt_index].next_plus_one = handle.receipt_index + 1;
			break;
		case 2:
			ctrc_receipt_links()[handle.receipt_index].journal_generation++;
			break;
		case 3:
			ctrc_participant_receipt_heads()[handle.participant_index] = 0;
			break;
		case 4:
			handle.participant->identity.boot_incarnation = 0;
			break;
		case 5:
			handle.participant->state = CTRC_PARTICIPANT_BLOCKED;
			break;
		case 6:
			ctrc_participant_ack_entries()[handle.participant_index].grant_generation = 7;
			break;
		case 7:
			ctrc_receipt_probe_states()[handle.receipt_index] = CTRC_RECEIPT_PROBE_EMPTY;
			break;
		}
		UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_INVALID);
		UT_ASSERT_EQ(held_count, 0);
	}
	reset_fixture();
	ctrc_receipt_links()[2].journal_generation = 10;
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT_EQ(observed.domain, CTRC_STOP_DOMAIN_RECEIPT);
	reset_fixture();
	ctrc_receipt_entries()[2].publication.journal_sequence = 9;
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_INVALID);
}

UT_TEST(test_normal_stop_requires_actual_certificate_notification_reclaim)
{
	ClusterCtrcNormalStopObservation observed;
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcSealReplyResult result;
	ClusterCtrcOriginCertificateSnapshot certificate;
	ClusterCtrcOriginEntry *origin;
	uint64 participant_index, receipt_index;

	reset_fixture();
	UT_ASSERT(seed_frozen_certificate(0, &dispatch, &participant_index, &receipt_index));
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_PENDING);
	origin = &ctrc_origin_entries()[0];
	UT_ASSERT(cluster_ctrc_origin_arm_close_entry(origin, 0, 501));
	UT_ASSERT(cluster_ctrc_origin_ack_land_shared(
		501, &ctrc_participant_ack_entries()[participant_index]));
	LWLockAcquire(&CtrcShared->origin_lock, LW_EXCLUSIVE);
	(void)ctrc_origin_dispatchable_locked(origin);
	LWLockRelease(&CtrcShared->origin_lock);
	UT_ASSERT(ctrc_origin_certificate_snapshot_index_locked(0, &certificate));
	/* Exercise the actual in-memory edge AFTER the independently verified
	 * block-0 durable boundary; this fixture does not prove disk durability. */
	UT_ASSERT(cluster_ctrc_origin_certificate_commit_entry(origin, &certificate));
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT_EQ(observed.state, CTRC_ORIGIN_RELEASE_PROVEN);
	UT_ASSERT(cluster_ctrc_origin_arm_certificate_entry(origin, 0, dispatch.request_id));
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &result));
	UT_ASSERT_EQ(result, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id, 0, result));
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(held_count, 0);
	/* READY is not cached: a later legal producer revokes the observation. */
	seed_origin(1, 0);
	UT_ASSERT_EQ(cluster_ctrc_normal_stop_poll(&observed), CLUSTER_NORMAL_STOP_PENDING);
}

UT_TEST(test_normal_stop_cleaner_idle_is_local_ownership_not_progress)
{
	reset_fixture();
	UT_ASSERT(!cluster_ctrc_cleaner_local_idle());
	UT_ASSERT(cluster_ctrc_cleaner_bind_worker(7));
	UT_ASSERT(cluster_ctrc_cleaner_local_idle());
	CtrcBatch.active = true;
	UT_ASSERT(!cluster_ctrc_cleaner_local_idle());
	CtrcBatch.active = false;
	CtrcBatch.dispatch_count = 2;
	CtrcBatch.dispatch_next = 1;
	UT_ASSERT(!cluster_ctrc_cleaner_local_idle());
	CtrcBatch.dispatch_next = 2;
	UT_ASSERT(cluster_ctrc_cleaner_local_idle());
	CtrcBatch.dispatch_next = 3;
	UT_ASSERT(!cluster_ctrc_cleaner_local_idle());
	CtrcBatch.dispatch_next = 2;
	UT_ASSERT(!ctrc_fixture_run_pass());
	UT_ASSERT(cluster_ctrc_cleaner_local_idle());
}

UT_TEST(test_normal_stop_new_close_tombstone_is_not_retained_completion)
{
	const BackendType services[] = { B_LMON, B_LMS, B_LMS_WORKER, B_SINVAL_BCAST };
	for (unsigned i = 0; i < lengthof(services); i++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcParticipantEntry *participant;
		ClusterCtrcLocalReleaseAckV1 *summary, ack, frozen;
		uint64 index;
		uint16 reason;
		reset_fixture();
		origin = seed_origin(0, 1);
		UT_ASSERT(ctrc_participant_index(&origin->key, 0, &index));
		participant = &ctrc_participant_entries()[index];
		summary = &ctrc_participant_ack_entries()[index];
		MyBackendType = services[i];
		allow_new_service_participant = false;
		UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(
						 &origin->key, &origin->touched[0], origin->grant_generation,
						 origin->seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack),
					 CTRC_SEAL_REPLY_DENIED);
		UT_ASSERT(ctrc_bytes_zero(participant, sizeof(*participant)));
		UT_ASSERT(ctrc_bytes_zero(summary, sizeof(*summary)));
		UT_ASSERT(ctrc_bytes_zero(&ack, sizeof(ack)));
		UT_ASSERT_EQ(new_service_participant_calls, 1);
		UT_ASSERT_EQ(wake_count, 0);
		UT_ASSERT_EQ(held_count, 0);
		allow_new_service_participant = true;
		UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(
						 &origin->key, &origin->touched[0], origin->grant_generation,
						 origin->seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack),
					 CTRC_SEAL_REPLY_LOCAL_RELEASE_ACK);
		frozen = ack;
		allow_new_service_participant = false;
		UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(
						 &origin->key, &origin->touched[0], origin->grant_generation,
						 origin->seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack),
					 CTRC_SEAL_REPLY_LOCAL_RELEASE_ACK);
		UT_ASSERT(memcmp(&ack, &frozen, sizeof(ack)) == 0);
		UT_ASSERT_EQ(new_service_participant_calls, 2);
		/* Actual shared certificate census retires the owned zero-range ACK.
		 * A later CLOSE cannot recreate that responsibility after sealing. */
		UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(
						 &origin->key, &origin->touched[0], origin->grant_generation,
						 origin->seal_generation, CTRC_SEAL_CERTIFICATE_COMMITTED, &reason, &ack),
					 CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
		UT_ASSERT_EQ(new_service_participant_calls, 2);
		UT_ASSERT(ctrc_bytes_zero(participant, sizeof(*participant)));
		UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(
						 &origin->key, &origin->touched[0], origin->grant_generation,
						 origin->seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack),
					 CTRC_SEAL_REPLY_DENIED);
		UT_ASSERT_EQ(new_service_participant_calls, 3);
		UT_ASSERT(ctrc_bytes_zero(participant, sizeof(*participant)));
		UT_ASSERT(ctrc_bytes_zero(summary, sizeof(*summary)));
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_normal_stop_close_validation_and_local_caller_are_not_service_admission)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcLocalReleaseAckV1 ack;
	uint16 reason;
	reset_fixture();
	origin = seed_origin(0, 1);
	allow_new_service_participant = false;
	MyBackendType = B_LMS;
	UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(&origin->key, &origin->touched[0], 0,
														 origin->seal_generation,
														 CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack),
				 CTRC_SEAL_REPLY_BLOCKED_RETAIN);
	UT_ASSERT_EQ(new_service_participant_calls, 0);
	MyBackendType = B_BACKEND;
	/* Foreground/cleaner local calls belong to the native exit/park barrier.
	 * Do not forge a service bracket while Smart shutdown waits for them. */
	UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(
					 &origin->key, &origin->touched[0], origin->grant_generation,
					 origin->seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack),
				 CTRC_SEAL_REPLY_LOCAL_RELEASE_ACK);
	UT_ASSERT_EQ(new_service_participant_calls, 0);
	UT_ASSERT_EQ(held_count, 0);
}

/* Exercise the original fixed tables and real scanner, not a copied reducer. */
static void
finish_active_scan(ClusterCtrcActiveScan *scan)
{
	unsigned slices = 0;

	while (scan->status == CTRC_ACTIVE_SCAN_INCOMPLETE) {
		cluster_ctrc_active_scan_step(scan);
		if (++slices > 1000)
			abort();
	}
}

UT_TEST(test_active_scan_covers_fixed_arrays_in_bounded_slices)
{
	ClusterCtrcActiveScan scan;
	uint64 before, slices = 0;
	FullTransactionId reference = FullTransactionIdFromEpochAndXid(7, 10000);

	reset_fixture();
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, reference));
	UT_ASSERT_EQ(scan.total_entries, UINT64_C(61440));
	do {
		before = scan.next_index;
		cluster_ctrc_active_scan_step(&scan);
		UT_ASSERT_EQ(scan.next_index - before, 64);
		UT_ASSERT_EQ(held_count, 0);
		slices++;
	} while (scan.status == CTRC_ACTIVE_SCAN_INCOMPLETE);
	UT_ASSERT_EQ(slices, 960);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(U64FromFullTransactionId(scan.min_full), U64FromFullTransactionId(reference));
	before = conditional_calls;
	cluster_ctrc_active_scan_step(&scan);
	UT_ASSERT_EQ(conditional_calls, before);
	UT_ASSERT_EQ(wake_count, 0);
	UT_ASSERT_EQ(flush_calls, 0);
	UT_ASSERT_EQ(durability_calls, 0);
}

UT_TEST(test_active_scan_keeps_reserved_and_all_unretired_origin_states)
{
	ClusterCtrcActiveScan scan;
	ClusterCtrcOriginReservation reservation;
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginEntry *origin;

	reset_fixture();
	origin = seed_origin(0, 0);
	key = origin->key;
	MemSet(origin, 0, sizeof(*origin));
	test_my_proc.xid = key.xid;
	test_top_full = FullTransactionIdFromEpochAndXid(7, 7001);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
							U64FromFullTransactionId(test_top_full));
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
				 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	UT_ASSERT_EQ(origin->state, CTRC_ORIGIN_EMPTY);
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(7, 10000)));
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(U64FromFullTransactionId(scan.min_full),
				 U64FromFullTransactionId(FullTransactionIdFromEpochAndXid(7, key.xid)));
	for (unsigned state = CTRC_ORIGIN_OPEN; state <= CTRC_ORIGIN_BLOCKED; state++) {
		origin->state = state;
		UT_ASSERT(
			cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(7, 10000)));
		finish_active_scan(&scan);
		UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
		UT_ASSERT_EQ(XidFromFullTransactionId(scan.min_full), key.xid);
	}
}

UT_TEST(test_active_scan_keeps_participants_outside_worker_zero_shard)
{
	ClusterCtrcActiveScan scan;
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcParticipantEntry *last;

	reset_fixture();
	UT_ASSERT(cluster_ctrc_cleaner_bind_worker(0));
	origin = seed_origin(0, 0);
	last = &ctrc_participant_entries()[CtrcShared->participant_key_entries - 1];
	last->key = origin->key;
	last->key.xid = 6017;
	MemSet(origin, 0, sizeof(*origin));
	UT_ASSERT_NE(ctrc_participant_lock_mask(CtrcShared->participant_key_entries - 1), 1);
	for (unsigned state = CTRC_PARTICIPANT_OPEN; state <= CTRC_PARTICIPANT_BLOCKED; state++) {
		last->state = state;
		UT_ASSERT(
			cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(7, 10000)));
		finish_active_scan(&scan);
		UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
		UT_ASSERT_EQ(XidFromFullTransactionId(scan.min_full), 6017);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_active_scan_busy_lock_retains_exact_position_and_minimum)
{
	ClusterCtrcActiveScan scan;

	reset_fixture();
	seed_origin(0, 0);
	seed_origin(1, 0)->key.xid = 6001;
	ctrc_origin_entries()[1].original_full_xid = FullTransactionIdFromEpochAndXid(7, 6001);
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(7, 10000)));
	conditional_refuse_call = 2;
	cluster_ctrc_active_scan_step(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_INCOMPLETE);
	UT_ASSERT(scan.lock_busy);
	UT_ASSERT_EQ(scan.next_index, 1);
	UT_ASSERT_EQ(XidFromFullTransactionId(scan.min_full), 7001);
	UT_ASSERT_EQ(held_count, 0);
	conditional_refuse_call = 0;
	cluster_ctrc_active_scan_step(&scan);
	UT_ASSERT(!scan.lock_busy);
	UT_ASSERT_EQ(scan.next_index, 65);
	UT_ASSERT_EQ(XidFromFullTransactionId(scan.min_full), 6001);
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
}

UT_TEST(test_active_scan_corrupt_empty_entry_invalidates_sample)
{
	ClusterCtrcActiveScan scan;

	reset_fixture();
	ctrc_origin_entries()[1].reservation_generation = 9;
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(7, 10000)));
	cluster_ctrc_active_scan_step(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_INVALID);
	UT_ASSERT_EQ(scan.next_index, 1);
	UT_ASSERT(!FullTransactionIdIsValid(scan.min_full));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_active_scan_fresh_begin_discards_previous_partial_sample)
{
	ClusterCtrcActiveScan scan;

	reset_fixture();
	seed_origin(0, 0);
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(7, 10000)));
	cluster_ctrc_active_scan_step(&scan);
	UT_ASSERT_EQ(scan.next_index, 64);
	MemSet(&ctrc_origin_entries()[0], 0, sizeof(ClusterCtrcOriginEntry));
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(7, 11000)));
	UT_ASSERT_EQ(scan.next_index, 0);
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(XidFromFullTransactionId(scan.min_full), 11000);
}

UT_TEST(test_active_scan_uses_original_origin_identity_after_pgproc_exit)
{
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginReservation reservation;
	ClusterCtrcActiveScan scan;
	uint32 grant;

	reset_fixture();
	key = fresh_origin_key();
	test_my_proc.xid = key.xid;
	test_top_full = FullTransactionIdFromEpochAndXid(3, 7001);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
							U64FromFullTransactionId(test_top_full));
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
				 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	UT_ASSERT(cluster_ctrc_origin_open_reserved(&reservation, &grant));
	test_my_proc.xid = InvalidTransactionId;
	test_top_full = InvalidFullTransactionId;
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
							U64FromFullTransactionId(test_top_full));
	for (unsigned state = CTRC_ORIGIN_OPEN; state <= CTRC_ORIGIN_BLOCKED; state++) {
		ctrc_origin_entries()[0].state = state;
		UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
		finish_active_scan(&scan);
		UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
		UT_ASSERT_EQ(U64FromFullTransactionId(scan.min_full),
					 U64FromFullTransactionId(FullTransactionIdFromEpochAndXid(3, 7001)));
		UT_ASSERT_EQ(held_count, 0);
	}
	UT_ASSERT_EQ(top_full_reads, 1);
	UT_ASSERT_EQ(flush_calls, 0);
	UT_ASSERT_EQ(durability_calls, 0);
}

/* A later exact local origin does not retroactively identify receipts that
 * were registered without original FullXid provenance.  Admission is kept,
 * but that older participant must remain unqualified for the census. */
UT_TEST(test_local_receipt_does_not_backfill_older_unknown_receipts)
{
	for (unsigned duplicate = 0; duplicate < 2; duplicate++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle first, later;
		ClusterCtrcActiveScan scan;
		FullTransactionId original;

		reset_fixture();
		origin = seed_origin(0, 1);
		original = origin->original_full_xid;
		/* Controlled legacy/unknown ingress. The real original protection
		 * predicate still owns the exact raw key/touch, without an epoch. */
		origin->original_full_xid = InvalidFullTransactionId;
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, 701, &first), CLUSTER_CTRC_PREPARE_READY);
		UT_ASSERT(!FullTransactionIdIsValid(first.participant->original_full_xid));
		UT_ASSERT(!FullTransactionIdIsValid(first.original_full_xid));
		origin->original_full_xid = original;
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, duplicate ? 701 : 702, &later),
					 duplicate ? CLUSTER_CTRC_PREPARE_DUPLICATE : CLUSTER_CTRC_PREPARE_READY);
		UT_ASSERT(later.valid);
		UT_ASSERT_EQ(later.participant, first.participant);
		UT_ASSERT(!FullTransactionIdIsValid(later.participant->original_full_xid));
		UT_ASSERT(!FullTransactionIdIsValid(later.original_full_xid));
		UT_ASSERT_EQ(later.participant->receipt_count, duplicate ? 1 : 2);
		UT_ASSERT_EQ(later.participant->prepared_count, duplicate ? 1 : 2);
		UT_ASSERT_EQ(first.receipt->state, CTRC_RECEIPT_PREPARED);
		UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
		finish_active_scan(&scan);
		UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
		UT_ASSERT_EQ(scan.unqualified_entries, 1);
		UT_ASSERT(FullTransactionIdEquals(scan.min_full, original));
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_local_receipt_hands_original_identity_to_retained_participant)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcActiveScan scan;
	FullTransactionId original;

	reset_fixture();
	origin = seed_origin(0, 1);
	original = FullTransactionIdFromEpochAndXid(3, origin->key.xid);
	origin->original_full_xid = original;
	watched_receipt = &handle;
	guarded_original_identity_publications = 0;
	external_lock_hook = observe_receipt_origin_guard;
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 301, &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(FullTransactionIdEquals(handle.participant->original_full_xid, original));
	UT_ASSERT(FullTransactionIdEquals(handle.original_full_xid, original));
	UT_ASSERT_EQ(guarded_original_identity_publications, 1);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 301, &handle), CLUSTER_CTRC_PREPARE_DUPLICATE);
	UT_ASSERT_EQ(guarded_original_identity_publications, 2);
	external_lock_hook = NULL;
	watched_receipt = NULL;
	/* Source retirement is a fixture interleaving, not a release certificate.
	 * The receiver must retain the original epoch after that source is gone. */
	MemSet(origin, 0, sizeof(*origin));
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT(FullTransactionIdEquals(scan.min_full, original));
	UT_ASSERT_EQ(top_full_reads, 0);
	UT_ASSERT_EQ(held_count, 0);
}

static void
receipt_handle_identity_fault(ClusterCtrcReceiptHandle *handle, unsigned fault)
{
	/* Isolate consumer sensitivity from the separate producer-copy test. */
	handle->original_full_xid = FullTransactionIdFromEpochAndXid(3, handle->key.xid);
	switch (fault) {
		case 0:
			handle->original_full_xid = FullTransactionIdFromEpochAndXid(4, handle->key.xid);
			break;
		case 1:
			handle->original_full_xid = FullTransactionIdFromEpochAndXid(3, handle->key.xid + 1);
			break;
		case 2:
			handle->original_full_xid = FullTransactionIdFromU64(1);
			break;
		case 3:
			handle->participant->original_full_xid = FullTransactionIdFromEpochAndXid(4, handle->key.xid);
			break;
		case 4:
			handle->participant->original_full_xid = InvalidFullTransactionId;
			break;
	}
}

UT_TEST(test_receipt_known_handle_identity_conflict_cannot_cancel)
{
	for (unsigned fault = 0; fault < 5; fault++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle handle;
		ClusterCtrcParticipantEntry participant_before;
		ClusterCtrcReceipt receipt_before;

		reset_fixture();
		origin = seed_origin(0, 1);
		origin->original_full_xid = FullTransactionIdFromEpochAndXid(3, origin->key.xid);
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, 301, &handle), CLUSTER_CTRC_PREPARE_READY);
		receipt_handle_identity_fault(&handle, fault);
		participant_before = *handle.participant;
		receipt_before = *handle.receipt;
		UT_ASSERT(!cluster_ctrc_receipt_cancel_shared(&handle));
		UT_ASSERT(memcmp(&participant_before, handle.participant, sizeof(participant_before)) == 0);
		UT_ASSERT(memcmp(&receipt_before, handle.receipt, sizeof(receipt_before)) == 0);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_receipt_known_handle_identity_conflict_cannot_apply)
{
	for (unsigned fault = 0; fault < 5; fault++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle handle;
		ClusterCtrcParticipantEntry participant_before;
		ClusterCtrcReceipt receipt_before;
		ClusterCtrcApplyToken token, zero = { 0 };
		ClusterCtrcTargetV1 target;

		reset_fixture();
		origin = seed_origin(0, 1);
		origin->original_full_xid = FullTransactionIdFromEpochAndXid(3, origin->key.xid);
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, 301, &handle), CLUSTER_CTRC_PREPARE_READY);
		target = handle.receipt->target;
		target.kind = CTRC_TARGET_EXACT_ITL_SLOT;
		target.itl_xid = origin->key.xid;
		target.itl_class = 1;
		target.itl_slot_wrap = 1;
		target.uba[0] = 1;
		target.planned_predecessor_sha256[0] = 1;
		target.planned_successor_sha256[0] = 2;
		receipt_handle_identity_fault(&handle, fault);
		participant_before = *handle.participant;
		receipt_before = *handle.receipt;
		memset(&token, 0xa5, sizeof(token));
		UT_ASSERT_EQ(cluster_ctrc_receipt_apply_shared(&handle, &target, &token),
					 CLUSTER_CTRC_APPLY_FAIL_CLOSED);
		UT_ASSERT(memcmp(&token, &zero, sizeof(token)) == 0);
		UT_ASSERT(memcmp(&participant_before, handle.participant, sizeof(participant_before)) == 0);
		UT_ASSERT(memcmp(&receipt_before, handle.receipt, sizeof(receipt_before)) == 0);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_receipt_unknown_handle_remains_unknown_after_later_exact_local_source)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle unknown, duplicate;
	FullTransactionId original;

	reset_fixture();
	origin = seed_origin(0, 1);
	original = FullTransactionIdFromEpochAndXid(3, origin->key.xid);
	origin->original_full_xid = InvalidFullTransactionId;
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 301, &unknown), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(!FullTransactionIdIsValid(unknown.original_full_xid));
	origin->original_full_xid = original;
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 301, &duplicate), CLUSTER_CTRC_PREPARE_DUPLICATE);
	UT_ASSERT(!FullTransactionIdIsValid(duplicate.original_full_xid));
	UT_ASSERT(!FullTransactionIdIsValid(duplicate.participant->original_full_xid));
	UT_ASSERT(!FullTransactionIdIsValid(unknown.original_full_xid));
	/* The original pending publisher can still finish/cancel. Unknown is
	 * never retrospectively promoted to qualified FullXid provenance. */
	UT_ASSERT(cluster_ctrc_receipt_cancel_shared(&unknown));
	UT_ASSERT(!FullTransactionIdIsValid(unknown.original_full_xid));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_local_receipt_refuses_conflicting_retained_original_identity)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle first, refused;
	ClusterCtrcParticipantEntry before;
	ClusterCtrcReceipt receipt_before;

	reset_fixture();
	origin = seed_origin(0, 1);
	origin->original_full_xid = FullTransactionIdFromEpochAndXid(3, origin->key.xid);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 301, &first), CLUSTER_CTRC_PREPARE_READY);
	first.participant->original_full_xid = origin->original_full_xid;
	before = *first.participant;
	receipt_before = *first.receipt;
	origin->original_full_xid = FullTransactionIdFromEpochAndXid(4, origin->key.xid);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 302, &refused), CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT(ctrc_bytes_zero(&refused, sizeof(refused)));
	UT_ASSERT(memcmp(first.participant, &before, sizeof(before)) == 0);
	UT_ASSERT(memcmp(first.receipt, &receipt_before, sizeof(receipt_before)) == 0);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_receipt_never_guesses_missing_or_foreign_original_identity)
{
	for (unsigned foreign = 0; foreign < 2; foreign++) {
		ClusterCtrcOriginEntry *origin, request;
		ClusterCtrcReceiptHandle handle;

		reset_fixture();
		origin = seed_origin(0, 1);
		request = *origin;
		if (foreign) {
			MemSet(origin, 0, sizeof(*origin));
			request.key.owner_instance = 2;
			request.key.origin_node_id = 1;
			request.key.segment_id = CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
			request.key.origin_boot_incarnation = 1102;
			origin = &request;
		} else
			origin->original_full_xid = InvalidFullTransactionId;
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, 301, &handle), CLUSTER_CTRC_PREPARE_READY);
		UT_ASSERT(!FullTransactionIdIsValid(handle.participant->original_full_xid));
		UT_ASSERT(!FullTransactionIdIsValid(handle.original_full_xid));
		UT_ASSERT_EQ(top_full_reads, 0);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_active_scan_refuses_malformed_known_participant_identity)
{
	for (unsigned fault = 0; fault < 2; fault++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcParticipantEntry *participant;
		ClusterCtrcActiveScan scan;

		reset_fixture();
		origin = seed_origin(0, 0);
		participant = &ctrc_participant_entries()[0];
		participant->key = origin->key;
		participant->state = CTRC_PARTICIPANT_OPEN;
		participant->original_full_xid = FullTransactionIdFromEpochAndXid(
			3, fault == 0 ? FrozenTransactionId : origin->key.xid + 1);
		MemSet(origin, 0, sizeof(*origin));
		UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
		finish_active_scan(&scan);
		UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_INVALID);
		UT_ASSERT(!FullTransactionIdIsValid(scan.min_full));
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_active_scan_refuses_unknown_or_mismatched_origin_fullxid)
{
	for (unsigned fault = 0; fault < 3; fault++) {
		ClusterCtrcActiveScan scan;
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcOriginEntry before;

		reset_fixture();
		origin = seed_origin(0, 0);
		origin->original_full_xid = fault == 0 ? InvalidFullTransactionId
			: FullTransactionIdFromEpochAndXid(7, fault == 1 ? FrozenTransactionId : 7002);
		before = *origin;
		UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
		cluster_ctrc_active_scan_step(&scan);
		UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_INVALID);
		UT_ASSERT(!FullTransactionIdIsValid(scan.min_full));
		UT_ASSERT_EQ(scan.next_index, 0);
		UT_ASSERT(memcmp(origin, &before, sizeof(before)) == 0);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_active_scan_participant_widens_old_epoch_and_rejects_unrepresentable_xids)
{
	ClusterCtrcActiveScan scan;
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcParticipantEntry *participant;

	reset_fixture();
	origin = seed_origin(0, 0);
	participant = &ctrc_participant_entries()[0];
	participant->key = origin->key;
	participant->state = CTRC_PARTICIPANT_OPEN;
	MemSet(origin, 0, sizeof(*origin));
	participant->key.xid = UINT32_MAX - 5;
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(7, 100)));
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(U64FromFullTransactionId(scan.min_full),
				 U64FromFullTransactionId(FullTransactionIdFromEpochAndXid(6, UINT32_MAX - 5)));
	participant->key.xid = UINT32_C(0x80000000) + 100;
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(7, 100)));
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_INVALID);
	UT_ASSERT(!FullTransactionIdIsValid(scan.min_full));
	UT_ASSERT_EQ(held_count, 0);
	participant->key.xid = 5;
	UT_ASSERT(cluster_ctrc_active_scan_begin(
		&scan, FullTransactionIdFromEpochAndXid(UINT32_MAX, UINT32_MAX - 10)));
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_INVALID);
	UT_ASSERT(!FullTransactionIdIsValid(scan.min_full));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_active_scan_counts_raw_only_identity_coverage)
{
	ClusterCtrcActiveScan scan;
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcParticipantEntry *known, *unknown;
	uint64 index;

	reset_fixture();
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(scan.unqualified_entries, 0);
	origin = seed_origin(0, 0);
	UT_ASSERT(ctrc_participant_index(&origin->key, 0, &index));
	known = &ctrc_participant_entries()[index];
	known->key = origin->key;
	known->state = CTRC_PARTICIPANT_OPEN;
	known->original_full_xid = FullTransactionIdFromEpochAndXid(3, origin->key.xid);
	MemSet(origin, 0, sizeof(*origin));
	origin = seed_origin(1, 0);
	UT_ASSERT(ctrc_participant_index(&origin->key, 0, &index));
	unknown = &ctrc_participant_entries()[index];
	unknown->key = origin->key;
	unknown->state = CTRC_PARTICIPANT_OPEN;
	MemSet(origin, 0, sizeof(*origin));
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(scan.unqualified_entries, 1);
	UT_ASSERT(FullTransactionIdEquals(scan.min_full, known->original_full_xid));
	unknown->original_full_xid = FullTransactionIdFromEpochAndXid(3, unknown->key.xid);
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(scan.unqualified_entries, 0);
	UT_ASSERT_EQ(held_count, 0);
}


/* Exercise the shared scanner with the worker's original semantic source cut.
 * The lease first-owner incarnation is deliberately absent from this input. */
static ClusterSemanticActiveSampleFence
active_source_for_key(const ClusterCtrcTxnKeyV1 *key)
{
	ClusterSemanticActiveSampleFence source;

	MemSet(&source, 0, sizeof(source));
	source.system_identifier = key->system_identifier;
	source.record_generation = key->admission_record_generation;
	source.formation_epoch = key->formation_epoch;
	source.local_boot_incarnation = key->origin_boot_incarnation;
	source.local_node_id = key->origin_node_id;
	source.admitted_members_lo = UINT64_C(1) << key->origin_node_id;
	source.admitted_incarnation[key->origin_node_id] = key->origin_boot_incarnation;
	return source;
}

static void
finish_source_active_scan(ClusterCtrcActiveScan *scan,
						  const ClusterSemanticActiveSampleFence *source)
{
	unsigned slices = 0;

	while (scan->status == CTRC_ACTIVE_SCAN_INCOMPLETE) {
		cluster_ctrc_active_scan_step_source(scan, source);
		if (++slices > 1000)
			abort();
	}
}

/* Compose the original registration and release owners, rather than seeding
 * an OPEN row or clearing it to simulate source retirement.  PGPROC removal
 * and block-0 certificate durability remain controlled fixture boundaries. */
/* Native PGPROC locks are observed separately and may never nest with any
 * shared census lock. Scheduling and compact membership remain test leaves. */
static bool
observe_native_source_lock(LWLock *lock, LWLockMode mode, bool acquire)
{
	/* The original CTRC checker continues to reject every unknown lock.
	 * Observe the separate cleaner owner here without admitting lock nesting. */
	if (native_publish_source && lock == &native_cleaner_state.lwlock) {
		if (held_count != 0 || native_lock_held)
			abort();
		if (acquire) {
			if (native_cleaner_lock_held)
				abort();
			native_cleaner_lock_held = true;
			native_cleaner_lock_acquires++;
		} else {
			if (!native_cleaner_lock_held)
				abort();
			native_cleaner_lock_held = false;
			native_cleaner_lock_releases++;
		}
		return true;
	}
	if (native_cleaner_lock_held)
		abort();
	/* Only the opt-in source-handoff compositions admit the original native
	 * ProcArray-X -> XidGen-X pair. No shared census lock may be nested. */
	if ((native_prepared_source_exit || native_reused_source_exit) && (lock == native_xidgen_lock
		|| lock == native_procarray_lock || lock == native_twophase_lock)) {
		if (!native_source_exit || held_count != 0)
			abort();
		if (acquire) {
			if (native_prepared_depth >= lengthof(native_prepared_locks)
				|| (native_prepared_depth == 0
					? (lock == native_xidgen_lock ? mode != LW_SHARED
						: lock == native_twophase_lock && mode != LW_EXCLUSIVE)
					: native_prepared_depth != 1
					  || native_prepared_locks[0] != native_procarray_lock
					  || native_prepared_modes[0] != LW_EXCLUSIVE
					  || lock != native_xidgen_lock || mode != LW_EXCLUSIVE))
				abort();
			native_prepared_locks[native_prepared_depth] = lock;
			native_prepared_modes[native_prepared_depth++] = mode;
			native_lock_acquires++;
		} else {
			if (native_prepared_depth == 0
				|| native_prepared_locks[native_prepared_depth - 1] != lock)
				abort();
			native_prepared_depth--;
			native_lock_releases++;
		}
		native_lock_held = native_prepared_depth != 0;
		native_held_lock = native_lock_held
			? native_prepared_locks[native_prepared_depth - 1] : NULL;
		native_lock_mode = native_lock_held
			? native_prepared_modes[native_prepared_depth - 1] : LW_SHARED;
		return true;
	}
	if (lock != native_xidgen_lock && lock != native_procarray_lock) {
		if (native_lock_held)
			abort();
		return false;
	}
	if (!native_source_exit || held_count != 0)
		abort();
	if (acquire) {
		if (native_grouped_source_exit && lock == native_procarray_lock
			&& mode == LW_EXCLUSIVE) {
			FullTransactionId reference;
			FullTransactionId future;
			ClusterXidStripeSampleFence fence;

			/* Queue placement is a controlled scheduling leaf; the original
			 * leader below must clear and wake both actual PGPROC records. */
			if (native_multi_member_exit) {
				PGPROC *member = &native_proc_slots[1];
				uint32 first = 0;

				if (member->procArrayGroupMember || !TransactionIdIsValid(member->xid))
					abort();
				member->procArrayGroupMember = true;
				member->procArrayGroupMemberXid = member->xid + 2;
				pg_atomic_write_u32(&member->procArrayGroupNext, 0);
				if (!pg_atomic_compare_exchange_u32(&native_procs.procArrayGroupFirst, &first, 1))
					abort();
			}
			/* Before content ownership, the real sampler must still see
			 * the original oldest native identity in this complete queue. */
			if (native_lock_held || !MyProc->procArrayGroupMember
				|| pg_atomic_read_u32(&native_procs.procArrayGroupFirst) != (native_multi_member_exit ? 1 : 0)
				|| !native_procarray_sample(&reference, &future,
					&native_group_wait_minimum, &fence))
				abort();
			native_group_wait_observations++;
		}
		if (native_lock_held || (lock == native_xidgen_lock && mode != LW_SHARED))
			abort();
		native_lock_held = true;
		native_held_lock = lock;
		native_lock_mode = mode;
		native_lock_acquires++;
	} else {
		if (!native_lock_held || lock != native_held_lock)
			abort();
		native_lock_held = false;
		native_held_lock = NULL;
		native_lock_releases++;
	}
	return true;
}

static void
initialize_native_source(FullTransactionId original, FullTransactionId reference)
{
	MemSet(&native_variables, 0, sizeof(native_variables));
	MemSet(&native_procs, 0, sizeof(native_procs));
	MemSet(&native_proc_slots[1], 0, sizeof(native_proc_slots[1]));
	MemSet(native_xids, 0, sizeof(native_xids));
	MemSet(native_array_storage, 0, sizeof(native_array_storage));
	MemSet(native_subxids, 0, sizeof(native_subxids));
	MemSet(native_status_flags, 0, sizeof(native_status_flags));
	native_variables.nextXid = reference;
	native_future = FullTransactionIdFromU64(U64FromFullTransactionId(reference) + 16);
	native_xids[0] = XidFromFullTransactionId(original);
	native_procs.xids = native_xids;
	native_procs.allProcs = &test_my_proc;
	native_procs.subxidStates = native_subxids;
	native_procs.statusFlags = native_status_flags;
	procArray->numProcs = procArray->maxProcs = 1;
	procArray->pgprocnos[0] = 0;
	test_my_proc.pgxactoff = 0;
	test_my_proc.lxid = 23;
	test_my_proc.xmin = XidFromFullTransactionId(original);
	pg_atomic_write_u64(&test_my_proc.cluster_read_scn_atomic, 17);
	test_my_proc.subxidStatus.count = native_subxids[0].count = 2;
	test_my_proc.subxidStatus.overflowed = native_subxids[0].overflowed = true;
	test_my_proc.subxids.xids[0] = native_xids[0] + 1;
	test_my_proc.subxids.xids[1] = native_xids[0] + 2;
	native_lock_held = false;
	native_held_lock = NULL;
	native_lock_acquires = native_lock_releases = native_future_reads = 0;
	native_group_refusals = 0;
	native_group_wakeups = 0;
	native_group_wait_observations = 0;
	native_group_wait_minimum = InvalidFullTransactionId;
	test_my_proc.pgprocno = 0;
	test_my_proc.procArrayGroupMember = false;
	pg_atomic_init_u32(&native_procs.procArrayGroupFirst, INVALID_PGPROCNO);
	pg_atomic_init_u32(&test_my_proc.procArrayGroupNext, INVALID_PGPROCNO);
	native_completed_xid = InvalidTransactionId;
	native_prepared_depth = 0;
	native_locked_gxact = NULL;
	if (native_prepared_source_exit)
		procArray->maxProcs = 2;
	native_group_wake_minimum = InvalidFullTransactionId;
	if (native_multi_member_exit) {
		PGPROC *member = &native_proc_slots[1];
		FullTransactionId other = FullTransactionIdFromU64(U64FromFullTransactionId(original) + 64);

		*member = test_my_proc;
		member->pgprocno = member->pgxactoff = 1;
		member->pid = MyProcPid + 1;
		member->xid = member->xmin = native_xids[1] = XidFromFullTransactionId(other);
		member->lxid = 24;
		member->sem = (PGSemaphore)member;
		member->subxids.xids[0] = member->xid + 1;
		member->subxids.xids[1] = member->xid + 2;
		native_subxids[1] = member->subxidStatus;
		native_status_flags[1] = member->statusFlags;
		pg_atomic_write_u64(&member->cluster_top_full_xid_atomic, U64FromFullTransactionId(other));
		procArray->numProcs = procArray->maxProcs = 2;
		procArray->pgprocnos[1] = 1;
	}
	external_lock_hook = observe_native_source_lock;
}

static FullTransactionId
assert_native_source_minimum(FullTransactionId expected)
{
	FullTransactionId reference, future, minimum;
	ClusterXidStripeSampleFence fence;
	VariableCacheData before = native_variables;
	unsigned acquires = native_lock_acquires;
	unsigned reads = native_future_reads;

	UT_ASSERT(native_procarray_sample(&reference, &future, &minimum, &fence));
	UT_ASSERT(FullTransactionIdEquals(reference, native_variables.nextXid));
	UT_ASSERT(FullTransactionIdEquals(future, native_future));
	UT_ASSERT(FullTransactionIdEquals(minimum, expected));
	UT_ASSERT_EQ(memcmp(&native_variables, &before, sizeof(before)), 0);
	UT_ASSERT_EQ(native_future_reads, reads + 1);
	UT_ASSERT_EQ(native_lock_acquires, acquires + 2);
	UT_ASSERT_EQ(native_lock_acquires, native_lock_releases);
	UT_ASSERT(!native_lock_held);
	UT_ASSERT_EQ(held_count, 0);
	return minimum;
}

/* Execute the original native PREPARE/retirement owners. The terminal
 * caller's WAL/CLOG and completed-XID value remain controlled boundaries. */
static void
exercise_native_prepared_retirement(FullTransactionId original, TransactionId latest)
{
	GlobalTransactionData gxact = { 0 };
	PGPROC before;
	PGPROC *dummy = &native_proc_slots[1];
	TransactionId children[2] = { MyProc->xid + 1, MyProc->xid + 2 };

	UT_ASSERT(native_prepared_source_exit && !native_grouped_source_exit);
	gxact.pgprocno = 1;
	LWLockAcquire(native_twophase_lock, LW_EXCLUSIVE);
	MarkAsPreparingGuts(&gxact, MyProc->xid, "original-retained", 123, 456, 789);
	GXactLoadSubxactData(&gxact, lengthof(children), children);
	LWLockRelease(native_twophase_lock);
	UT_ASSERT(native_locked_gxact == &gxact && !gxact.valid);
	UT_ASSERT_EQ(procArray->numProcs, 1);
	UT_ASSERT_EQ(pg_atomic_read_u64(&dummy->cluster_top_full_xid_atomic),
		U64FromFullTransactionId(original));
	assert_native_source_minimum(original);
	MarkAsPrepared(&gxact, false);
	UT_ASSERT(gxact.valid);
	UT_ASSERT_EQ(procArray->numProcs, 2);
	UT_ASSERT_EQ(procArray->pgprocnos[1], 1);
	UT_ASSERT_EQ(native_subxids[1].count, 2);
	UT_ASSERT_EQ(dummy->subxids.xids[1], latest);
	assert_native_source_minimum(original);
	native_procarray_clear(MyProc);
	UT_ASSERT_EQ(native_xids[0], InvalidTransactionId);
	UT_ASSERT_EQ(native_xids[1], XidFromFullTransactionId(original));
	UT_ASSERT_EQ(pg_atomic_read_u64(&MyProc->cluster_top_full_xid_atomic), 0);
	UT_ASSERT_EQ(native_variables.xactCompletionCount, 1);
	assert_native_source_minimum(original);
	memcpy(&before, dummy, sizeof(before));
	native_procarray_remove(dummy, latest);
	UT_ASSERT_EQ(procArray->numProcs, 1);
	UT_ASSERT_EQ(procArray->pgprocnos[0], 0);
	UT_ASSERT_EQ(procArray->pgprocnos[1], -1);
	UT_ASSERT_EQ(memcmp(dummy, &before, sizeof(before)), 0);
	UT_ASSERT_EQ(native_variables.xactCompletionCount, 2);
	UT_ASSERT_EQ(native_prepared_depth, 0);
	UT_ASSERT(!native_lock_held);
	/* The complete FinishPreparedTransaction caller is outside this test. */
	native_locked_gxact = NULL;
	native_prepared_retirements++;
}

/* The allocator identity assignment and timing are controlled; both native
 * membership transitions and the shared retention fold are original bodies. */
static void
exercise_native_slot_reuse(FullTransactionId original, FullTransactionId reference,
	const ClusterSemanticActiveSampleFence *source)
{
	FullTransactionId replacement = FullTransactionIdFromEpochAndXid(
		EpochFromFullTransactionId(reference), XidFromFullTransactionId(original));
	unsigned acquires = native_lock_acquires;

	UT_ASSERT(native_reused_source_exit && !native_prepared_source_exit
		&& !native_grouped_source_exit);
	UT_ASSERT(FullTransactionIdPrecedes(original, replacement));
	UT_ASSERT(FullTransactionIdPrecedes(replacement, reference));
	UT_ASSERT_EQ(pg_atomic_read_u64(&MyProc->cluster_top_full_xid_atomic), 0);
	native_procarray_remove(MyProc, InvalidTransactionId);
	UT_ASSERT_EQ(procArray->numProcs, 0);
	UT_ASSERT_EQ(procArray->pgprocnos[0], -1);
	UT_ASSERT_EQ(native_variables.xactCompletionCount, 1);
	for (unsigned stage = 0; stage < 2; stage++) {
		ClusterCtrcActiveScan scan;
		FullTransactionId minimum;

		if (stage == 1) {
			/* Reuse this exact PGPROC and raw xid with a different original
			 * epoch, before any old shared debt is discharged. */
			MyProc->xid = MyProc->xmin = XidFromFullTransactionId(replacement);
			MyProc->lxid = 24;
			pg_atomic_write_u64(&MyProc->cluster_top_full_xid_atomic,
				U64FromFullTransactionId(replacement));
			test_top_full = replacement;
			native_procarray_add(MyProc);
			UT_ASSERT_EQ(procArray->numProcs, 1);
			UT_ASSERT_EQ(procArray->pgprocnos[0], 0);
			UT_ASSERT_EQ(native_xids[0], XidFromFullTransactionId(original));
		}
		minimum = assert_native_source_minimum(stage == 0 ? native_future : replacement);
		UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, reference));
		scan.future_full = native_future;
		scan.min_full = minimum;
		finish_source_active_scan(&scan, source);
		UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
		UT_ASSERT_EQ(scan.unqualified_entries, 0);
		UT_ASSERT(cluster_ctrc_active_scan_registration_current(&scan));
		UT_ASSERT(FullTransactionIdEquals(scan.min_full, original));
	}
	/* Retire only the new native producer. The old shared receipt/origin
	 * then continue through their original independent cleanup below. */
	native_procarray_end_transaction(MyProc, MyProc->xid + 2);
	native_procarray_remove(MyProc, InvalidTransactionId);
	test_top_full = InvalidFullTransactionId;
	UT_ASSERT_EQ(procArray->numProcs, 0);
	UT_ASSERT_EQ(native_xids[0], InvalidTransactionId);
	UT_ASSERT_EQ(pg_atomic_read_u64(&MyProc->cluster_top_full_xid_atomic), 0);
	UT_ASSERT_EQ(native_variables.xactCompletionCount, 2);
	assert_native_source_minimum(native_future);
	UT_ASSERT_EQ(native_lock_acquires, acquires + 13);
	UT_ASSERT_EQ(native_lock_acquires, native_lock_releases);
	UT_ASSERT_EQ(native_prepared_depth, 0);
	native_reused_source_publications++;
}

/* The semaphore is a leaf. Its caller is the real post-unlock leader tail. */
static void
native_group_wakeup(PGSemaphore sema)
{
	PGPROC *member = &native_proc_slots[1];
	FullTransactionId reference, future, minimum;
	ClusterXidStripeSampleFence fence;
	ClusterCtrcActiveScan scan;

	if (!native_multi_member_exit || !native_grouped_source_exit
		|| native_lock_held || native_cleaner_lock_held || held_count != 0
		|| sema != member->sem || native_group_wakeups != 0
		|| member->procArrayGroupMember
		|| pg_atomic_read_u32(&member->procArrayGroupNext) != INVALID_PGPROCNO
		|| TransactionIdIsValid(member->xid) || TransactionIdIsValid(MyProc->xid)
		|| TransactionIdIsValid(native_xids[0]) || TransactionIdIsValid(native_xids[1])
		|| pg_atomic_read_u64(&member->cluster_top_full_xid_atomic) != 0
		|| pg_atomic_read_u64(&MyProc->cluster_top_full_xid_atomic) != 0)
		abort();
	if (!native_procarray_sample(&reference, &future, &minimum, &fence)
		|| !FullTransactionIdEquals(minimum, native_future)
		|| !cluster_ctrc_active_scan_begin(&scan, reference))
		abort();
	scan.future_full = future;
	scan.min_full = minimum;
	finish_source_active_scan(&scan, &native_group_wake_source);
	if (scan.status != CTRC_ACTIVE_SCAN_COMPLETE || scan.unqualified_entries != 0
		|| !FullTransactionIdEquals(scan.min_full, native_group_wake_expected))
		abort();
	native_group_wake_minimum = scan.min_full;
	native_group_wakeups++;
}

/* Reenter the original worker0 lifecycle with the same numeric PID. Time,
 * broadcast and admission capture are leaves; native/census scans are real. */
static void
exercise_same_pid_worker_respawn(const ClusterUndoCleanerActiveSample *old,
	const ClusterSemanticActiveSampleFence *source)
{
	ClusterUndoCleanerActiveSample sample, zero = { 0 };
	ClusterCtrcActiveScan abandoned;
	FullTransactionId reference, future, minimum;
	ClusterXidStripeSampleFence lease;
	unsigned broadcasts = native_status_broadcasts;
	unsigned reads = native_future_reads;

	UT_ASSERT(native_worker_respawn && native_worker_respawns == 0);
	UT_ASSERT_EQ(old->worker_pid, MyProcPid);
	UT_ASSERT_EQ(native_cleaner_state.active_sample_sequence, old->sample_id);
	/* Keep an actual next-round partial scan beside the last complete image,
	 * exactly the state that must not survive a worker0 incarnation. */
	UT_ASSERT(cluster_ctrc_active_scan_begin(&abandoned, old->scan.reference_full));
	abandoned.future_full = old->scan.future_full;
	cluster_ctrc_active_scan_step_source(&abandoned, source);
	UT_ASSERT_EQ(abandoned.status, CTRC_ACTIVE_SCAN_INCOMPLETE);
	UT_ASSERT(abandoned.next_index != 0);
	undo_cleaner_active_scan = abandoned;
	undo_cleaner_active_scan_pending = true;
	undo_cleaner_publish_active_sample();
	UT_ASSERT_EQ(memcmp(&native_cleaner_state.active_sample, old, sizeof(*old)), 0);
	undo_cleaner_publish_status(UNDO_CLEANER_SPAWNING);
	UT_ASSERT_EQ(native_cleaner_state.workers[0].status, UNDO_CLEANER_SPAWNING);
	UT_ASSERT_EQ(native_cleaner_state.workers[0].pid, old->worker_pid);
	UT_ASSERT_EQ(memcmp(&native_cleaner_state.active_sample, &zero, sizeof(zero)), 0);
	UT_ASSERT_EQ(native_cleaner_state.active_sample_sequence, old->sample_id);
	UT_ASSERT(!undo_cleaner_active_scan_pending);
	UT_ASSERT_EQ(undo_cleaner_active_scan.next_index, 0);
	UT_ASSERT_EQ(undo_cleaner_active_scan.total_entries, 0);
	UT_ASSERT(!FullTransactionIdIsValid(undo_cleaner_active_scan.reference_full));
	UT_ASSERT(!native_cleaner_sample_current(old));
	MemSet(&sample, 0xa5, sizeof(sample));
	UT_ASSERT(!native_cleaner_sample(&sample));
	UT_ASSERT_EQ(memcmp(&sample, &zero, sizeof(zero)), 0);
	undo_cleaner_publish_status(UNDO_CLEANER_READY);
	/* Restore the same admitted source to show rejection is not merely a
	 * missing leaf fence. Numeric PID reuse cannot restore the old image. */
	undo_cleaner_active_admission_fence = *source;
	undo_cleaner_active_lease_fence = old->lease_fence;
	UT_ASSERT(!native_cleaner_sample_current(old));
	UT_ASSERT(!native_cleaner_sample(&sample));
	UT_ASSERT_EQ(memcmp(&sample, &zero, sizeof(zero)), 0);
	UT_ASSERT_EQ(native_status_broadcasts, broadcasts + 2);
	UT_ASSERT(native_procarray_sample(&reference, &future, &minimum, &lease));
	UT_ASSERT_EQ(native_future_reads, reads + 1);
	UT_ASSERT(FullTransactionIdEquals(minimum, native_future));
	UT_ASSERT(cluster_ctrc_active_scan_begin(&undo_cleaner_active_scan, reference));
	UT_ASSERT_EQ(undo_cleaner_active_scan.next_index, 0);
	undo_cleaner_active_scan.future_full = future;
	undo_cleaner_active_scan.min_full = minimum;
	undo_cleaner_active_lease_fence = lease;
	finish_source_active_scan(&undo_cleaner_active_scan, source);
	UT_ASSERT_EQ(undo_cleaner_active_scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(undo_cleaner_active_scan.next_index, undo_cleaner_active_scan.total_entries);
	UT_ASSERT(FullTransactionIdEquals(undo_cleaner_active_scan.min_full, old->scan.min_full));
	undo_cleaner_publish_active_sample();
	UT_ASSERT(native_cleaner_sample(&sample));
	UT_ASSERT(native_cleaner_sample_current(&sample));
	UT_ASSERT_EQ(sample.worker_pid, old->worker_pid);
	UT_ASSERT_EQ(sample.sample_id, old->sample_id + 1);
	UT_ASSERT(!native_cleaner_sample_current(old));
	UT_ASSERT(!native_cleaner_lock_held && !native_lock_held && held_count == 0);
	UT_ASSERT_EQ(native_cleaner_lock_acquires, native_cleaner_lock_releases);
	native_worker_respawns++;
	native_published_samples++;
}

/* Optional observer used only by the original lifecycle-to-wire composition.
 * All existing component cases leave it NULL. It runs after the completed
 * publication and its locks/current assertions, never in a shared lock. */
static void (*original_worker_publication_observer)(const ClusterUndoCleanerActiveSample *);
static bool original_retention_report_peer;
static void (*original_worker_pre_exit_observer)(void);

static void
assert_original_worker_publication(const ClusterCtrcActiveScan *scan,
								  const ClusterSemanticActiveSampleFence *source)
{
	ClusterUndoCleanerActiveSample before = native_cleaner_state.active_sample;
	ClusterUndoCleanerActiveSample sample;

	undo_cleaner_active_scan = *scan;
	undo_cleaner_active_admission_fence = *source;
	undo_cleaner_publish_active_sample();
	if (scan->status == CTRC_ACTIVE_SCAN_INCOMPLETE) {
		UT_ASSERT_EQ(memcmp(&before, &native_cleaner_state.active_sample, sizeof(before)), 0);
		MemSet(&sample, 0xa5, sizeof(sample));
		if (before.sample_id == 0) {
			UT_ASSERT(!native_cleaner_sample(&sample));
			UT_ASSERT_EQ(sample.sample_id, 0);
			UT_ASSERT(!FullTransactionIdIsValid(sample.scan.min_full));
		} else {
			UT_ASSERT(native_cleaner_sample(&sample));
			UT_ASSERT_EQ(memcmp(&sample, &before, sizeof(sample)), 0);
		}
		UT_ASSERT(!native_cleaner_lock_held);
		UT_ASSERT_EQ(native_cleaner_lock_acquires, native_cleaner_lock_releases);
		return;
	}
	UT_ASSERT_EQ(scan->status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT(native_cleaner_sample(&sample));
	UT_ASSERT(native_cleaner_sample_current(&sample));
	UT_ASSERT_EQ(sample.sample_id, before.sample_id + 1);
	UT_ASSERT_EQ(sample.worker_pid, MyProcPid);
	UT_ASSERT_EQ(memcmp(&sample.scan, scan, sizeof(*scan)), 0);
	if (before.sample_id != 0)
		UT_ASSERT(!native_cleaner_sample_current(&before));
	UT_ASSERT(!native_cleaner_lock_held);
	UT_ASSERT_EQ(native_cleaner_lock_acquires, native_cleaner_lock_releases);
	native_published_samples++;
	if (original_worker_publication_observer != NULL)
		original_worker_publication_observer(&sample);
	if (native_worker_respawn && native_worker_respawns == 0)
		exercise_same_pid_worker_respawn(&sample, source);
}

static void
exercise_original_producer_retention_lifecycle(bool applied)
{
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginReservation reservation;
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcParticipantIdentity identity = { 0 };
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcParticipantEntry snapshot;
	ClusterCtrcReceipt copied;
	ClusterCtrcDurability durability = { 0 };
	ClusterCtrcLocalReleaseAckV1 ack;
	ClusterCtrcOriginCertificateSnapshot certificate = { 0 };
	ClusterCtrcCloseDispatch dispatch = { 0 };
	ClusterCtrcSealReplyResult reply;
	ClusterCtrcActiveScan retained, fresh, registration_cut, retirement_cut;
	ClusterSemanticActiveSampleFence source;
	FullTransactionId original, reference = FullTransactionIdFromEpochAndXid(9, 10000);
	FullTransactionId native_minimum = InvalidFullTransactionId;
	uint32 grant;
	uint16 reason;

	reset_fixture();
	key = fresh_origin_key();
	key.formation_epoch = key.cluster_epoch;
	source = active_source_for_key(&key);
	/* The lifecycle-to-wire composition fixes its required peer before any
	 * native/shared sampling or publication, not on an already complete cut. */
	if (original_retention_report_peer) {
		source.admitted_members_lo |= UINT64CONST(1) << 1;
		source.admitted_incarnation[1] = 1102;
	}
	original = FullTransactionIdFromEpochAndXid(7, key.xid);
	test_my_proc.xid = key.xid;
	test_top_full = original;
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
						U64FromFullTransactionId(original));
	if (native_source_exit) {
		initialize_native_source(original, reference);
		native_minimum = assert_native_source_minimum(original);
	}
	if (native_publish_source) {
		MemSet(&native_cleaner_state, 0, sizeof(native_cleaner_state));
		native_cleaner_lock_held = false;
		native_cleaner_lock_acquires = native_cleaner_lock_releases = 0;
		MemSet(&undo_cleaner_active_lease_fence, 0, sizeof(undo_cleaner_active_lease_fence));
		undo_cleaner_worker = 0;
		native_cleaner_state.workers[0].status = UNDO_CLEANER_READY;
		native_cleaner_state.workers[0].pid = MyProcPid;
		LWLockInitialize(&native_cleaner_state.lwlock, 0);
	}
	/* Pause the real cursor before any entry, then publish through the
	 * original reservation/receipt owners before retiring PGPROC. */
	UT_ASSERT(cluster_ctrc_active_scan_begin(&registration_cut, reference));
	if (native_source_exit) {
		/* Keep the native pre-census cut, as the original worker does. */
		registration_cut.future_full = native_future;
		registration_cut.min_full = native_minimum;
	}
	conditional_refuse_call = conditional_calls + 1;
	cluster_ctrc_active_scan_step_source(&registration_cut, &source);
	UT_ASSERT_EQ(registration_cut.status, CTRC_ACTIVE_SCAN_INCOMPLETE);
	UT_ASSERT(registration_cut.lock_busy);
	UT_ASSERT_EQ(registration_cut.next_index, 0);
	conditional_refuse_call = 0;
	if (native_publish_source)
		assert_original_worker_publication(&registration_cut, &source);
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
				 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	origin = &ctrc_origin_entries()[reservation.origin_index];
	UT_ASSERT(cluster_ctrc_active_scan_begin(&retained, reference));
	finish_source_active_scan(&retained, &source);
	UT_ASSERT_EQ(retained.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(retained.unqualified_entries, 0);
	UT_ASSERT(FullTransactionIdEquals(retained.min_full, original));
	UT_ASSERT(cluster_ctrc_origin_open_reserved(&reservation, &grant));
	identity.node_id = key.origin_node_id;
	identity.boot_incarnation = key.origin_boot_incarnation;
	identity.capability_record_generation = test_capability_generation;
	identity.formation_epoch = key.formation_epoch;
	identity.admission_record_generation = key.admission_record_generation;
	UT_ASSERT_EQ(cluster_ctrc_origin_touch_exact(&key, &identity, CTRC_PROOF_ACTIVE, &grant),
				 CLUSTER_CTRC_TOUCH_RECORDED);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 701, &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(FullTransactionIdEquals(handle.original_full_xid, original));
	UT_ASSERT(FullTransactionIdEquals(handle.participant->original_full_xid, original));
	/* Only after both actual shared owners retain the source may this
	 * controlled backend retire its original transaction protection. */
	if (native_source_exit) {
		ClusterCtrcOriginEntry before_origin = *origin;
		ClusterCtrcParticipantEntry before_participant = *handle.participant;
		TransactionId latest = key.xid + 2;
		unsigned acquires = native_lock_acquires;

		native_group_wake_source = source;
		native_group_wake_expected = original;
		/* Both original ordinary native end branches run only after the
		 * actual shared owners already retain this same FullXid. */
		if (native_prepared_source_exit)
			exercise_native_prepared_retirement(original, latest);
		else
			native_procarray_end_transaction(MyProc, latest);
		UT_ASSERT_EQ(native_group_refusals, native_grouped_source_exit ? 1 : 0);
		UT_ASSERT_EQ(native_group_wait_observations, native_grouped_source_exit ? 1 : 0);
		if (native_grouped_source_exit) {
			UT_ASSERT(FullTransactionIdEquals(native_group_wait_minimum, original));
			UT_ASSERT(!MyProc->procArrayGroupMember);
			UT_ASSERT_EQ(pg_atomic_read_u32(&MyProc->procArrayGroupNext), INVALID_PGPROCNO);
			UT_ASSERT_EQ(pg_atomic_read_u32(&native_procs.procArrayGroupFirst), INVALID_PGPROCNO);
		}
		UT_ASSERT_EQ(native_completed_xid, latest);
		UT_ASSERT_EQ(native_variables.xactCompletionCount,
			(native_multi_member_exit || native_prepared_source_exit
			 || (native_reused_source_exit && native_reused_source_publications != 0)) ? 2 : 1);
		UT_ASSERT_EQ(native_xids[0], InvalidTransactionId);
		UT_ASSERT_EQ(test_my_proc.xid, InvalidTransactionId);
		UT_ASSERT_EQ(test_my_proc.xmin, InvalidTransactionId);
		UT_ASSERT_EQ(test_my_proc.lxid, InvalidLocalTransactionId);
		UT_ASSERT_EQ(pg_atomic_read_u64(&test_my_proc.cluster_top_full_xid_atomic), 0);
		UT_ASSERT_EQ(pg_atomic_read_u64(&test_my_proc.cluster_read_scn_atomic), 0);
		UT_ASSERT_EQ(test_my_proc.subxidStatus.count, 0);
		UT_ASSERT(!test_my_proc.subxidStatus.overflowed);
		UT_ASSERT_EQ(native_subxids[0].count, 0);
		UT_ASSERT(!native_subxids[0].overflowed);
		if (native_multi_member_exit) {
			PGPROC *member = &native_proc_slots[1];

			UT_ASSERT_EQ(native_group_wakeups, 1);
			UT_ASSERT(FullTransactionIdEquals(native_group_wake_minimum, original));
			UT_ASSERT_EQ(member->xid, InvalidTransactionId);
			UT_ASSERT_EQ(member->xmin, InvalidTransactionId);
			UT_ASSERT_EQ(member->lxid, InvalidLocalTransactionId);
			UT_ASSERT_EQ(native_xids[1], InvalidTransactionId);
			UT_ASSERT_EQ(pg_atomic_read_u64(&member->cluster_read_scn_atomic), 0);
			UT_ASSERT_EQ(member->subxidStatus.count, 0);
			UT_ASSERT(!member->subxidStatus.overflowed);
			UT_ASSERT_EQ(native_subxids[1].count, 0);
			UT_ASSERT(!native_subxids[1].overflowed);
			UT_ASSERT(!member->procArrayGroupMember);
			UT_ASSERT_EQ(pg_atomic_read_u32(&member->procArrayGroupNext), INVALID_PGPROCNO);
		}
		UT_ASSERT_EQ(native_lock_acquires,
			acquires + (native_prepared_source_exit ? 13
				: native_grouped_source_exit ? (native_multi_member_exit ? 5 : 3) : 1));
		UT_ASSERT_EQ(native_lock_acquires, native_lock_releases);
		UT_ASSERT(!native_lock_held);
		UT_ASSERT_EQ(memcmp(origin, &before_origin, sizeof(before_origin)), 0);
		UT_ASSERT_EQ(memcmp(handle.participant, &before_participant,
						  sizeof(before_participant)), 0);
		test_top_full = InvalidFullTransactionId;
		assert_native_source_minimum(native_future);
		if (native_reused_source_exit)
			exercise_native_slot_reuse(original, reference, &source);
	} else {
		test_my_proc.xid = InvalidTransactionId;
		test_top_full = InvalidFullTransactionId;
		pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic, 0);
	}
	finish_source_active_scan(&registration_cut, &source);
	UT_ASSERT_EQ(registration_cut.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(registration_cut.unqualified_entries, 0);
	UT_ASSERT(cluster_ctrc_active_scan_registration_current(&registration_cut));
	UT_ASSERT(FullTransactionIdEquals(registration_cut.min_full, original));
	if (native_publish_source)
		assert_original_worker_publication(&registration_cut, &source);
	/* Pause immediately after this origin entry was sampled.  Its original
	 * minimum must survive receipt cleanup and final source retirement. */
	UT_ASSERT(cluster_ctrc_active_scan_begin(&retirement_cut, reference));
	while (reservation.origin_index - retirement_cut.next_index
		   >= CLUSTER_CTRC_ACTIVE_SCAN_SLICE)
		cluster_ctrc_active_scan_step_source(&retirement_cut, &source);
	conditional_refuse_call = conditional_calls
		+ (reservation.origin_index - retirement_cut.next_index) + 2;
	do {
		cluster_ctrc_active_scan_step_source(&retirement_cut, &source);
	} while (retirement_cut.status == CTRC_ACTIVE_SCAN_INCOMPLETE
			 && !retirement_cut.lock_busy);
	UT_ASSERT_EQ(retirement_cut.status, CTRC_ACTIVE_SCAN_INCOMPLETE);
	UT_ASSERT(retirement_cut.lock_busy);
	UT_ASSERT_EQ(retirement_cut.next_index, reservation.origin_index + 1);
	UT_ASSERT(FullTransactionIdEquals(retirement_cut.min_full, original));
	conditional_refuse_call = 0;
	UT_ASSERT(cluster_ctrc_origin_begin_seal_shared(&key));
	if (applied) {
		ClusterCtrcTargetV1 target = handle.receipt->target;
		ClusterCtrcItlTargetIdentity expected = { 0 };
		ClusterCtrcApplyToken token;

		target.kind = CTRC_TARGET_EXACT_ITL_SLOT;
		target.itl_xid = key.xid;
		target.itl_class = 1;
		target.itl_slot_wrap = 1;
		target.uba[0] = 1;
		target.planned_predecessor_sha256[0] = 1;
		target.planned_successor_sha256[0] = 2;
		UT_ASSERT_EQ(cluster_ctrc_receipt_apply_shared(&handle, &target, &token),
					 CLUSTER_CTRC_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(
						 &key, &identity, grant, origin->seal_generation,
						 CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack),
					 CTRC_SEAL_REPLY_PENDING_DRAIN);
		expected.spc_oid = target.spc_oid;
		expected.db_oid = target.db_oid;
		expected.rel_number = target.rel_number;
		expected.fork_number = target.fork_number;
		expected.block_number = target.block_number;
		expected.itl_xid = target.itl_xid;
		expected.itl_slot_index = target.itl_slot_index;
		expected.itl_slot_wrap = target.itl_slot_wrap;
		expected.itl_class = target.itl_class;
		expected.needs_wal = target.needs_wal;
		memcpy(expected.uba, target.uba, sizeof(expected.uba));
		/* No durable rewrite witness: the actual shared discharge must
		 * retain APPLIED debt and the original source minimum. */
		UT_ASSERT_EQ(cluster_ctrc_receipt_discharge_itl_shared(
						 &handle, &expected, CTRC_ITL_TERMINAL_INDEPENDENT, &durability),
					 CLUSTER_CTRC_DISCHARGE_RETAIN);
		UT_ASSERT_EQ(handle.receipt->state, CTRC_RECEIPT_APPLIED);
		UT_ASSERT(cluster_ctrc_active_scan_begin(&fresh, reference));
	if (native_publish_source) {
		fresh.future_full = native_future;
		fresh.min_full = assert_native_source_minimum(native_future);
		assert_original_worker_publication(&fresh, &source);
	}
		finish_source_active_scan(&fresh, &source);
		UT_ASSERT_EQ(fresh.status, CTRC_ACTIVE_SCAN_COMPLETE);
		UT_ASSERT_EQ(fresh.unqualified_entries, 0);
		UT_ASSERT(FullTransactionIdEquals(fresh.min_full, original));
		/* Controlled durability leaf, not a real page/WAL rewrite. */
		durability.highest_local_lsn = durability.local_flush_lsn = 100;
		UT_ASSERT_EQ(cluster_ctrc_receipt_discharge_itl_shared(
						 &handle, &expected, CTRC_ITL_TERMINAL_INDEPENDENT, &durability),
					 CLUSTER_CTRC_DISCHARGE_CLEANED);
	} else
		UT_ASSERT(cluster_ctrc_receipt_cancel_shared(&handle));
	UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(
					 &key, &identity, grant, origin->seal_generation,
					 CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack),
				 CTRC_SEAL_REPLY_PENDING_DRAIN);
	/* Nonempty ranges require the original cleaner copy/hash/double-sample
	 * ACK producer; CLOSE alone cannot skip it. */
	snapshot = *handle.participant;
	UT_ASSERT(ctrc_participant_copy_receipts(handle.participant_index, &snapshot, &copied, 1));
	UT_ASSERT_EQ(cluster_ctrc_participant_ack_from_snapshot(&snapshot, &copied, 1, &durability, &ack),
				 CLUSTER_CTRC_ACK_RELEASED);
	UT_ASSERT(ctrc_participant_freeze_ack_exact(handle.participant_index, &snapshot, &copied, 1, &ack));
	UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(
					 &key, &identity, grant, origin->seal_generation,
					 CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack),
				 CTRC_SEAL_REPLY_LOCAL_RELEASE_ACK);
	UT_ASSERT(cluster_ctrc_origin_arm_close_entry(origin, identity.node_id, 501));
	UT_ASSERT(cluster_ctrc_origin_ack_land_shared(501, &ack));
	LWLockAcquire(&CtrcShared->origin_lock, LW_EXCLUSIVE);
	(void)ctrc_origin_dispatchable_locked(origin);
	LWLockRelease(&CtrcShared->origin_lock);
	UT_ASSERT(ctrc_origin_certificate_snapshot_index_locked(reservation.origin_index, &certificate));

	/* Neither a closed receipt nor the local ACK is final reclamation. */
	UT_ASSERT(cluster_ctrc_active_scan_begin(&fresh, reference));
	if (native_publish_source) {
		fresh.future_full = native_future;
		fresh.min_full = assert_native_source_minimum(native_future);
		assert_original_worker_publication(&fresh, &source);
	}
	finish_source_active_scan(&fresh, &source);
	UT_ASSERT_EQ(fresh.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(fresh.unqualified_entries, 0);
	UT_ASSERT(FullTransactionIdEquals(fresh.min_full, original));
	/* Actual volatile commit edge after the fixture's durable boundary;
	 * this does not establish a real block-0 write or flush. */
	UT_ASSERT(cluster_ctrc_origin_certificate_commit_entry(origin, &certificate));
	dispatch.key = key;
	dispatch.participant = identity;
	dispatch.grant_generation = grant;
	dispatch.seal_generation = origin->seal_generation;
	dispatch.suboperation = CTRC_SEAL_CERTIFICATE_COMMITTED;
	dispatch.request_id = 1234;
	UT_ASSERT(cluster_ctrc_origin_arm_certificate_entry(origin, identity.node_id, dispatch.request_id));
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &reply));
	UT_ASSERT_EQ(reply, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
	UT_ASSERT(ctrc_bytes_zero(handle.participant, sizeof(*handle.participant)));
	UT_ASSERT(cluster_ctrc_active_scan_begin(&fresh, reference));
	if (native_publish_source) {
		fresh.future_full = native_future;
		fresh.min_full = assert_native_source_minimum(native_future);
		assert_original_worker_publication(&fresh, &source);
	}
	finish_source_active_scan(&fresh, &source);
	UT_ASSERT_EQ(fresh.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(fresh.unqualified_entries, 0);
	UT_ASSERT(FullTransactionIdEquals(fresh.min_full, original));
	UT_ASSERT_EQ(origin->state, CTRC_ORIGIN_RELEASE_PROVEN);
	if (native_publish_source)
		assert_original_worker_publication(&fresh, &source);

	{
		ClusterCtrcOriginEntry before = *origin;

		UT_ASSERT(!cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id + 1,
																	  identity.node_id, reply));
		UT_ASSERT(memcmp(origin, &before, sizeof(before)) == 0);
	}
	UT_ASSERT(cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id,
																 identity.node_id, reply));
	UT_ASSERT(ctrc_bytes_zero(origin, sizeof(*origin)));
	finish_source_active_scan(&retirement_cut, &source);
	UT_ASSERT_EQ(retirement_cut.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(retirement_cut.unqualified_entries, 0);
	UT_ASSERT(cluster_ctrc_active_scan_registration_current(&retirement_cut));
	UT_ASSERT(FullTransactionIdEquals(retirement_cut.min_full, original));
	/* A completed observation stays conservative after retirement; only a
	 * fresh full cover can advance to the original reference. */
	UT_ASSERT(cluster_ctrc_active_scan_registration_current(&retained));
	UT_ASSERT(FullTransactionIdEquals(retained.min_full, original));
	UT_ASSERT(cluster_ctrc_active_scan_begin(&fresh, reference));
	if (native_publish_source) {
		fresh.future_full = native_future;
		fresh.min_full = assert_native_source_minimum(native_future);
		assert_original_worker_publication(&fresh, &source);
	}
	finish_source_active_scan(&fresh, &source);
	UT_ASSERT_EQ(fresh.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(fresh.unqualified_entries, 0);
	UT_ASSERT(FullTransactionIdEquals(fresh.min_full,
									 native_publish_source ? native_future : reference));
	if (native_publish_source)
		assert_original_worker_publication(&fresh, &source);
	UT_ASSERT_EQ(top_full_reads, 1);
	UT_ASSERT_EQ(held_count, 0);
	if (native_source_exit) {
		assert_native_source_minimum(native_future);
		UT_ASSERT_EQ(native_variables.xactCompletionCount,
			(native_multi_member_exit || native_prepared_source_exit
			 || (native_reused_source_exit && native_reused_source_publications != 0)) ? 2 : 1);
		external_lock_hook = NULL;
	}
}

UT_TEST(test_original_cancelled_producer_retains_fullxid_until_final_certificate_reply)
{
	exercise_original_producer_retention_lifecycle(false);
}

UT_TEST(test_original_applied_producer_retains_fullxid_until_final_certificate_reply)
{
	exercise_original_producer_retention_lifecycle(true);
}

UT_TEST(test_active_scan_source_matches_original_not_reference_epoch)
{
	ClusterCtrcActiveScan scan;
	ClusterCtrcOriginEntry *origin;
	ClusterSemanticActiveSampleFence source;

	reset_fixture();
	origin = seed_origin(0, 0);
	origin->key.cluster_epoch = (uint32)origin->key.formation_epoch;
	origin->original_full_xid = FullTransactionIdFromEpochAndXid(3, origin->key.xid);
	source = active_source_for_key(&origin->key);
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_source_active_scan(&scan, &source);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(scan.unqualified_entries, 0);
	UT_ASSERT(FullTransactionIdEquals(scan.min_full, origin->original_full_xid));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_active_scan_source_mismatch_retains_original_minimum)
{
	unsigned mismatch;

	for (mismatch = 0; mismatch < 6; mismatch++) {
		ClusterCtrcActiveScan scan;
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcTxnKeyV1 before;
		ClusterSemanticActiveSampleFence source;

		reset_fixture();
		origin = seed_origin(0, 0);
		origin->key.cluster_epoch = (uint32)origin->key.formation_epoch;
		origin->original_full_xid = FullTransactionIdFromEpochAndXid(3, origin->key.xid);
		before = origin->key;
		source = active_source_for_key(&origin->key);
		switch (mismatch) {
		case 0: source.system_identifier++; break;
		case 1: source.record_generation++; break;
		case 2: source.formation_epoch++; break;
		case 3:
			source.local_boot_incarnation++;
			source.admitted_incarnation[source.local_node_id]++;
			break;
		case 4:
			source.admitted_members_lo = 0;
			source.local_node_id = (source.local_node_id + 1) % 4;
			source.admitted_members_lo = UINT64_C(1) << source.local_node_id;
			source.admitted_incarnation[source.local_node_id] = source.local_boot_incarnation;
			break;
		case 5:
			/* A valid key can retain an older cluster epoch. It still constrains F. */
			origin->key.cluster_epoch++;
			before = origin->key;
			break;
		}
		UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
		finish_source_active_scan(&scan, &source);
		UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
		UT_ASSERT_EQ(scan.unqualified_entries, 1);
		UT_ASSERT(FullTransactionIdEquals(scan.min_full, origin->original_full_xid));
		UT_ASSERT_EQ(memcmp(&before, &origin->key, sizeof(before)), 0);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_active_scan_unknown_and_foreign_source_count_once)
{
	ClusterCtrcActiveScan scan;
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcParticipantEntry *entry;
	ClusterSemanticActiveSampleFence source;
	uint64 index;

	reset_fixture();
	origin = seed_origin(0, 0);
	origin->key.cluster_epoch = (uint32)origin->key.formation_epoch;
	UT_ASSERT(ctrc_participant_index(&origin->key, 0, &index));
	entry = &ctrc_participant_entries()[index];
	entry->key = origin->key;
	entry->state = CTRC_PARTICIPANT_OPEN;
	source = active_source_for_key(&origin->key);
	source.local_boot_incarnation++;
	source.admitted_incarnation[source.local_node_id]++;
	MemSet(origin, 0, sizeof(*origin));
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_source_active_scan(&scan, &source);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(scan.unqualified_entries, 1);
	UT_ASSERT(!FullTransactionIdIsValid(entry->original_full_xid));
	UT_ASSERT_EQ(XidFromFullTransactionId(scan.min_full), entry->key.xid);
	entry->original_full_xid = FullTransactionIdFromEpochAndXid(3, entry->key.xid);
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_source_active_scan(&scan, &source);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(scan.unqualified_entries, 1);
	UT_ASSERT(FullTransactionIdEquals(scan.min_full, entry->original_full_xid));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_active_scan_foreign_origin_uses_original_cohort_member)
{
	ClusterCtrcActiveScan scan;
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcParticipantEntry *entry;
	ClusterCtrcTxnKeyV1 key;
	ClusterSemanticActiveSampleFence source;
	uint64 index;

	reset_fixture();
	origin = seed_origin(0, 0);
	origin->key.cluster_epoch = (uint32)origin->key.formation_epoch;
	source = active_source_for_key(&origin->key);
	key = origin->key;
	key.owner_instance = 2;
	key.segment_id = CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
	key.origin_node_id = 1;
	key.origin_boot_incarnation = 5100;
	UT_ASSERT(ctrc_participant_index(&key, 0, &index));
	entry = &ctrc_participant_entries()[index];
	entry->key = key;
	entry->state = CTRC_PARTICIPANT_OPEN;
	entry->original_full_xid = FullTransactionIdFromEpochAndXid(3, key.xid);
	MemSet(origin, 0, sizeof(*origin));
	source.admitted_members_lo |= UINT64_C(2);
	source.admitted_incarnation[1] = 5100;
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_source_active_scan(&scan, &source);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(scan.unqualified_entries, 0);
	UT_ASSERT(FullTransactionIdEquals(scan.min_full, entry->original_full_xid));
	source.admitted_incarnation[1]++;
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_source_active_scan(&scan, &source);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(scan.unqualified_entries, 1);
	UT_ASSERT(FullTransactionIdEquals(scan.min_full, entry->original_full_xid));
	source.admitted_members_lo &= ~UINT64_C(2);
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_source_active_scan(&scan, &source);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(scan.unqualified_entries, 1);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_active_scan_missing_source_refuses_before_shared_locks)
{
	unsigned missing;

	for (missing = 0; missing < 8; missing++) {
		ClusterCtrcActiveScan scan;
		ClusterSemanticActiveSampleFence source;
		ClusterCtrcOriginEntry *origin;
		unsigned before;

		reset_fixture();
		origin = seed_origin(0, 0);
		origin->key.cluster_epoch = (uint32)origin->key.formation_epoch;
		origin->original_full_xid = FullTransactionIdFromEpochAndXid(3, origin->key.xid);
		source = active_source_for_key(&origin->key);
		switch (missing) {
		case 0: source.system_identifier = 0; break;
		case 1: source.record_generation = 0; break;
		case 2: source.formation_epoch = 0; break;
		case 3: source.local_boot_incarnation = 0; break;
		case 4: source.local_node_id = -1; break;
		case 5: source.local_node_id = CLUSTER_MAX_NODES; break;
		case 6: source.formation_epoch = (uint64)UINT32_MAX + 1; break;
		case 7: break;
		}
		UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
		before = conditional_calls;
		cluster_ctrc_active_scan_step_source(&scan, missing == 7 ? NULL : &source);
		UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_INVALID);
		UT_ASSERT_EQ(scan.next_index, 0);
		UT_ASSERT(!FullTransactionIdIsValid(scan.min_full));
		UT_ASSERT_EQ(conditional_calls, before);
		UT_ASSERT_EQ(held_count, 0);
	}
}


/* Real shared producers may install a foreign key behind a sliced cursor.
 * The fixture supplies the remote grant identity, never its original epoch. */
static ClusterCtrcOriginEntry
late_foreign_request(void)
{
	ClusterCtrcOriginEntry *origin = seed_origin(0, 1);
	ClusterCtrcOriginEntry request = *origin;

	MemSet(origin, 0, sizeof(*origin));
	request.key.owner_instance = 2;
	request.key.origin_node_id = 1;
	request.key.segment_id = CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
	request.key.origin_boot_incarnation = 1102;
	return request;
}

static void
scan_past_participant(ClusterCtrcActiveScan *scan, const ClusterCtrcTxnKeyV1 *key)
{
	uint64 index;

	if (!ctrc_participant_index(key, 0, &index))
		abort();
	index += CtrcShared->origin_key_entries;
	while (scan->next_index <= index && scan->status == CTRC_ACTIVE_SCAN_INCOMPLETE)
		cluster_ctrc_active_scan_step(scan);
	if (scan->status != CTRC_ACTIVE_SCAN_INCOMPLETE)
		abort();
}

UT_TEST(test_late_unknown_receipt_invalidates_scanned_identity_coverage)
{
	ClusterCtrcOriginEntry request;
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcActiveScan scan;
	uint64 cursor;

	reset_fixture();
	request = late_foreign_request();
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	scan_past_participant(&scan, &request.key);
	cursor = scan.next_index;
	UT_ASSERT_EQ(scan.unqualified_entries, 0);
	UT_ASSERT_EQ(prepare_fixture_receipt(&request, 401, &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(!FullTransactionIdIsValid(handle.original_full_xid));
	cluster_ctrc_active_scan_step(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_INVALID);
	UT_ASSERT_EQ(scan.next_index, cursor);
	UT_ASSERT(!FullTransactionIdIsValid(scan.min_full));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_late_unknown_close_tombstone_invalidates_scanned_identity_coverage)
{
	ClusterCtrcOriginEntry request;
	ClusterCtrcActiveScan scan;
	ClusterCtrcLocalReleaseAckV1 ack;
	uint16 reason;

	reset_fixture();
	request = late_foreign_request();
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	scan_past_participant(&scan, &request.key);
	UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(
		&request.key, &request.touched[0], request.grant_generation, 1,
		CTRC_SEAL_CLOSE_AND_CLEAN, &reason, &ack), CTRC_SEAL_REPLY_LOCAL_RELEASE_ACK);
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_INVALID);
	UT_ASSERT(!FullTransactionIdIsValid(scan.min_full));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_exact_local_receipt_handoff_keeps_original_scan_progress)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcActiveScan scan;
	FullTransactionId original;

	reset_fixture();
	origin = seed_origin(0, 1);
	original = FullTransactionIdFromEpochAndXid(3, origin->key.xid);
	origin->original_full_xid = original;
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	scan_past_participant(&scan, &origin->key);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 401, &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(FullTransactionIdEquals(handle.original_full_xid, original));
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT(FullTransactionIdEquals(scan.min_full, original));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_existing_unknown_receipt_duplicate_does_not_restart_scan)
{
	ClusterCtrcOriginEntry request;
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcActiveScan scan;

	reset_fixture();
	request = late_foreign_request();
	UT_ASSERT_EQ(prepare_fixture_receipt(&request, 401, &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	scan_past_participant(&scan, &request.key);
	UT_ASSERT_EQ(prepare_fixture_receipt(&request, 401, &handle), CLUSTER_CTRC_PREPARE_DUPLICATE);
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(scan.unqualified_entries, 1);
	UT_ASSERT_EQ(held_count, 0);
}


UT_TEST(test_complete_scan_registration_cut_revoked_and_recaptured)
{
	ClusterCtrcOriginEntry request;
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcActiveScan scan, fresh;

	reset_fixture();
	request = late_foreign_request();
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_active_scan(&scan);
	UT_ASSERT(cluster_ctrc_active_scan_registration_current(&scan));
	UT_ASSERT_EQ(prepare_fixture_receipt(&request, 401, &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(!cluster_ctrc_active_scan_registration_current(&scan));
	UT_ASSERT(cluster_ctrc_active_scan_begin(&fresh, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_active_scan(&fresh);
	UT_ASSERT(cluster_ctrc_active_scan_registration_current(&fresh));
	UT_ASSERT_EQ(fresh.unqualified_entries, 1);
	UT_ASSERT_EQ(flush_calls, 0);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_unknown_registration_sequence_saturates_without_changing_prepare)
{
	ClusterCtrcOriginEntry request;
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcActiveScan scan;

	reset_fixture();
	request = late_foreign_request();
	pg_atomic_write_u64(&CtrcShared->unqualified_registration_generation, UINT64_MAX - 1);
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	UT_ASSERT_EQ(prepare_fixture_receipt(&request, 401, &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT_EQ(pg_atomic_read_u64(&CtrcShared->unqualified_registration_generation), UINT64_MAX);
	UT_ASSERT(!cluster_ctrc_active_scan_registration_current(&scan));
	request.key.slot_offset++;
	request.key.xid++;
	UT_ASSERT_EQ(prepare_fixture_receipt(&request, 402, &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT_EQ(pg_atomic_read_u64(&CtrcShared->unqualified_registration_generation), UINT64_MAX);
	UT_ASSERT(!cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_INVALID);
	UT_ASSERT(!FullTransactionIdIsValid(scan.min_full));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_unknown_registration_zero_and_absent_source_never_current)
{
	ClusterCtrcActiveScan scan;
	ClusterCtrcSharedHeader *saved;

	reset_fixture();
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	UT_ASSERT(!cluster_ctrc_active_scan_registration_current(NULL));
	saved = CtrcShared;
	CtrcShared = NULL;
	UT_ASSERT(!cluster_ctrc_active_scan_registration_current(&scan));
	CtrcShared = saved;
	pg_atomic_write_u64(&CtrcShared->unqualified_registration_generation, 0);
	UT_ASSERT(!cluster_ctrc_active_scan_registration_current(&scan));
	UT_ASSERT(!cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	UT_ASSERT(!FullTransactionIdIsValid(scan.min_full));
	UT_ASSERT_EQ(held_count, 0);
}


static ClusterCtrcOriginEntry final_slice_request;
static unsigned final_slice_registrations;

static bool
register_unknown_on_scan_unlock(LWLock *lock, LWLockMode mode, bool acquire)
{
	ClusterCtrcReceiptHandle handle;

	if (acquire || lock->tranche != LWTRANCHE_CLUSTER_CTRC_PARTICIPANT)
		return false;
	(void)mode;
	external_lock_hook = NULL;
	/* Schedule the producer after releasing the scanner's original lock.
	 * The original caller then skips this already modelled release. */
	test_lock_leave(lock);
	if (prepare_fixture_receipt(&final_slice_request, 401, &handle) != CLUSTER_CTRC_PREPARE_READY)
		abort();
	final_slice_registrations++;
	return true;
}

UT_TEST(test_last_slice_registration_cannot_publish_complete_old_cut)
{
	ClusterCtrcActiveScan scan;

	reset_fixture();
	final_slice_request = late_foreign_request();
	final_slice_registrations = 0;
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	while (scan.next_index < scan.total_entries - CLUSTER_CTRC_ACTIVE_SCAN_SLICE)
		cluster_ctrc_active_scan_step(&scan);
	external_lock_hook = register_unknown_on_scan_unlock;
	cluster_ctrc_active_scan_step(&scan);
	UT_ASSERT_EQ(final_slice_registrations, 1);
	UT_ASSERT_EQ(scan.next_index, scan.total_entries);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_INVALID);
	UT_ASSERT(!cluster_ctrc_active_scan_registration_current(&scan));
	UT_ASSERT(!FullTransactionIdIsValid(scan.min_full));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_receipt_observation_exact_prepare_is_read_only)
{
#ifdef CLUSTER_CTRC_RECEIPT_OBSERVER_PRESENT
	ClusterCtrcReceiptHandle h;
	ClusterCtrcReceiptObservation seen;
	ClusterCtrcParticipantEntry before_part;
	ClusterCtrcReceipt before_receipt;
	reset_fixture();
	UT_ASSERT_EQ(prepare_fixture_receipt(seed_origin(0, 1), 123, &h), CLUSTER_CTRC_PREPARE_READY);
	before_part = *h.participant; before_receipt = *h.receipt;
	UT_ASSERT(cluster_ctrc_receipt_observe_shared(&h, &seen));
	UT_ASSERT_EQ(seen.state_before, CTRC_RECEIPT_PREPARED);
	UT_ASSERT_EQ(seen.state_after, CTRC_RECEIPT_PREPARED);
	UT_ASSERT_EQ(seen.publication.operation_id, 123);
	UT_ASSERT(seen.publication.journal_sequence != 0);
	UT_ASSERT(seen.publication.key_sequence != 0);
	UT_ASSERT_EQ(seen.publication.journal_slot_generation, h.journal_slot_generation);
	UT_ASSERT_EQ(seen.prepared_count, 1);
	UT_ASSERT_EQ(seen.target.rel_number, 9001);
	UT_ASSERT_EQ(memcmp(&seen.key, &h.key, sizeof(h.key)), 0);
	UT_ASSERT_EQ(memcmp(&seen.publication, &before_receipt.publication, sizeof(seen.publication)), 0);
	UT_ASSERT_EQ(memcmp(&seen.participant, &before_part.identity, sizeof(seen.participant)), 0);
	UT_ASSERT_EQ(memcmp(h.participant, &before_part, sizeof(before_part)), 0);
	UT_ASSERT_EQ(memcmp(h.receipt, &before_receipt, sizeof(before_receipt)), 0);
	UT_ASSERT_EQ(last_pool_mode, LW_SHARED);
	UT_ASSERT_EQ(held_count, 0);
#else
	UT_ASSERT(false); /* Parent lacks the diagnostic, not a substitute verdict. */
#endif
}

UT_TEST(test_receipt_observation_real_cancel_keeps_publication_binding)
{
#ifdef CLUSTER_CTRC_RECEIPT_OBSERVER_PRESENT
	ClusterCtrcReceiptHandle h;
	ClusterCtrcReceiptObservation seen;
	reset_fixture();
	UT_ASSERT_EQ(prepare_fixture_receipt(seed_origin(0, 1), 124, &h), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(cluster_ctrc_receipt_cancel_shared(&h));
	UT_ASSERT(cluster_ctrc_receipt_observe_shared(&h, &seen));
	UT_ASSERT_EQ(seen.state_before, CTRC_RECEIPT_CANCELLED);
	UT_ASSERT_EQ(seen.state_after, CTRC_RECEIPT_CANCELLED);
	UT_ASSERT_EQ(seen.prepared_count, 0);
	UT_ASSERT_EQ(seen.cancelled_count, 1);
	UT_ASSERT_EQ(seen.disposition, CTRC_RELEASE_CANCELLED_PREMUTATION);
	UT_ASSERT_EQ(seen.publication.operation_id, 124);
	UT_ASSERT_EQ(held_count, 0);
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_receipt_observation_duplicate_keeps_same_shared_sequence)
{
#ifdef CLUSTER_CTRC_RECEIPT_OBSERVER_PRESENT
	ClusterCtrcReceiptHandle a, b;
	ClusterCtrcReceiptObservation x, y;
	ClusterCtrcOriginEntry *origin;
	reset_fixture(); origin = seed_origin(0, 1);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 125, &a), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(cluster_ctrc_receipt_observe_shared(&a, &x));
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 125, &b), CLUSTER_CTRC_PREPARE_DUPLICATE);
	UT_ASSERT(cluster_ctrc_receipt_observe_shared(&b, &y));
	UT_ASSERT_EQ(x.publication.journal_sequence, y.publication.journal_sequence);
	UT_ASSERT_EQ(x.publication.key_sequence, y.publication.key_sequence);
	UT_ASSERT_EQ(y.receipt_count, 1);
	UT_ASSERT_EQ(held_count, 0);
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_receipt_observation_stale_or_foreign_handle_never_borrows_state)
{
#ifdef CLUSTER_CTRC_RECEIPT_OBSERVER_PRESENT
	for (int leg = 0; leg < 4; leg++) {
		ClusterCtrcReceiptHandle h, bad;
		ClusterCtrcReceiptObservation seen, zero = {0};
		reset_fixture();
		UT_ASSERT_EQ(prepare_fixture_receipt(seed_origin(0, 1), 126, &h), CLUSTER_CTRC_PREPARE_READY);
		bad = h;
		if (leg == 0) bad.key.slot_wrap++;
		if (leg == 1) bad.journal_slot_generation++;
		if (leg == 2) bad.receipt = (ClusterCtrcReceipt *)(uintptr_t)1;
		if (leg == 3) bad.participant_index = UINT64_MAX;
		memset(&seen, 0x7f, sizeof(seen));
		UT_ASSERT(!cluster_ctrc_receipt_observe_shared(&bad, &seen));
		UT_ASSERT_EQ(memcmp(&seen, &zero, sizeof(seen)), 0);
		UT_ASSERT_EQ(h.receipt->state, CTRC_RECEIPT_PREPARED);
		UT_ASSERT_EQ(held_count, 0);
	}
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_receipt_observation_busy_locks_return_unknown_without_wait)
{
#ifdef CLUSTER_CTRC_RECEIPT_OBSERVER_PRESENT
	for (int leg = 1; leg <= 2; leg++) {
		ClusterCtrcReceiptHandle h;
		ClusterCtrcReceiptObservation seen, zero = {0};
		reset_fixture();
		UT_ASSERT_EQ(prepare_fixture_receipt(seed_origin(0, 1), 127, &h), CLUSTER_CTRC_PREPARE_READY);
		observe_busy_kind = leg;
		memset(&seen, 0x7f, sizeof(seen));
		UT_ASSERT(!cluster_ctrc_receipt_observe_shared(&h, &seen));
		UT_ASSERT_EQ(memcmp(&seen, &zero, sizeof(seen)), 0);
		UT_ASSERT_EQ(held_count, 0);
		observe_busy_kind = 0;
		UT_ASSERT(cluster_ctrc_receipt_observe_shared(&h, &seen));
		UT_ASSERT_EQ(held_count, 0);
	}
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_receipt_observation_critical_or_held_lock_does_not_acquire)
{
#ifdef CLUSTER_CTRC_RECEIPT_OBSERVER_PRESENT
	ClusterCtrcReceiptHandle h;
	ClusterCtrcReceiptObservation seen;
	reset_fixture();
	UT_ASSERT_EQ(prepare_fixture_receipt(seed_origin(0, 1), 128, &h), CLUSTER_CTRC_PREPARE_READY);
	observe_conditional_calls = 0;
	CritSectionCount = 1;
	UT_ASSERT(!cluster_ctrc_receipt_observe_shared(&h, &seen));
	CritSectionCount = 0;
	LWLockAcquire(&CtrcShared->origin_lock, LW_SHARED);
	UT_ASSERT(!cluster_ctrc_receipt_observe_shared(&h, &seen));
	UT_ASSERT_EQ(observe_conditional_calls, 0);
	LWLockRelease(&CtrcShared->origin_lock);
	UT_ASSERT_EQ(held_count, 0);
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_receipt_observation_does_not_turn_sample_into_apply_authority)
{
#ifdef CLUSTER_CTRC_RECEIPT_OBSERVER_PRESENT
	ClusterCtrcReceiptHandle h;
	ClusterCtrcReceiptObservation seen;
	ClusterCtrcApplyToken token;
	reset_fixture();
	UT_ASSERT_EQ(prepare_fixture_receipt(seed_origin(0, 1), 129, &h), CLUSTER_CTRC_PREPARE_READY);
	h.participant->grant_generation++;
	UT_ASSERT(cluster_ctrc_receipt_observe_shared(&h, &seen));
	UT_ASSERT(seen.grant_generation != seen.publication.grant_generation);
	UT_ASSERT_EQ(cluster_ctrc_receipt_apply_shared(&h, &h.receipt->target, &token),
				 CLUSTER_CTRC_APPLY_FAIL_CLOSED);
	UT_ASSERT(!token.valid);
	UT_ASSERT_EQ(h.receipt->state, CTRC_RECEIPT_PREPARED);
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_receipt_observation_unattached_or_invalid_output_stays_unknown)
{
#ifdef CLUSTER_CTRC_RECEIPT_OBSERVER_PRESENT
	ClusterCtrcReceiptHandle h;
	ClusterCtrcReceiptObservation seen, zero = {0};
	void *saved;
	reset_fixture();
	UT_ASSERT_EQ(prepare_fixture_receipt(seed_origin(0, 1), 130, &h), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(!cluster_ctrc_receipt_observe_shared(&h, NULL));
	UT_ASSERT(!cluster_ctrc_receipt_observe_shared(NULL, &seen));
	memset(&seen, 0x7f, sizeof(seen));
	saved = CtrcShared; CtrcShared = NULL;
	UT_ASSERT(!cluster_ctrc_receipt_observe_shared(&h, &seen));
	CtrcShared = saved;
	UT_ASSERT_EQ(memcmp(&seen, &zero, sizeof(seen)), 0);
	UT_ASSERT_EQ(held_count, 0);
#else
	UT_ASSERT(false);
#endif
}


static ClusterCtrcOriginEntry *
origin_trace_fixture(ClusterCtrcCloseDispatch *dispatch)
{
	ClusterCtrcOriginEntry *origin;
	reset_fixture(); origin = seed_origin(0, 1); UT_ASSERT(bind_test_worker(0));
	UT_ASSERT(cluster_ctrc_origin_next_close_dispatch_shared(dispatch));
	origin_log_enabled = cluster_trace_normal_stop = true;
	return origin;
}

UT_TEST(test_origin_dispatch_trace_off_keeps_original_batch_effects)
{
	reset_fixture(); seed_origin(0, 1); UT_ASSERT(bind_test_worker(0));
	origin_log_enabled = true; cluster_trace_normal_stop = false;
	(void)ctrc_fixture_run_pass();
	UT_ASSERT_EQ(origin_dispatch_calls, 1); UT_ASSERT_EQ(origin_log_count, 0);
	UT_ASSERT_EQ(ctrc_origin_entries()[0].close_dispatched_bitmap, 1);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_origin_dispatch_trace_exact_row_is_passive_and_constant_scope)
{
#ifdef CLUSTER_CTRC_ORIGIN_DISPATCH_TRACE_PRESENT
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcOriginEntry *origin = origin_trace_fixture(&dispatch), before = *origin;
	uint64 visits[sizeof(table_visits) / sizeof(table_visits[0])];
	uint64 progress = CtrcLocalProgress;
	unsigned conditionals = observe_conditional_calls;
	memcpy(visits, table_visits, sizeof(visits));
	ctrc_origin_dispatch_trace(&dispatch, 0, 1);
	UT_ASSERT_EQ(origin_log_count, 1);
	UT_ASSERT_EQ(memcmp(origin, &before, sizeof(before)), 0);
	UT_ASSERT_EQ(memcmp(visits, table_visits, sizeof(visits)), 0);
	UT_ASSERT_EQ(CtrcLocalProgress, progress);
	UT_ASSERT_EQ(observe_conditional_calls, conditionals + 1);
	UT_ASSERT(strstr(origin_last_log, "origin_sample_available=1 origin_binding_match=1") != NULL);
	UT_ASSERT(strstr(origin_last_log, "origin_predicate=snapshot.matches") != NULL);
	UT_ASSERT(strstr(origin_last_log, "origin_ack=0") != NULL);
	UT_ASSERT(strstr(origin_last_log, "delivery_known=0 ack_receipt_known=0 authoritative=0") != NULL);
	UT_ASSERT_EQ(held_count, 0);
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_origin_dispatch_trace_busy_is_unknown_without_wait_or_write)
{
#ifdef CLUSTER_CTRC_ORIGIN_DISPATCH_TRACE_PRESENT
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcOriginEntry *origin = origin_trace_fixture(&dispatch), before = *origin;
	unsigned conditionals = observe_conditional_calls;
	observe_busy_kind = 3;
	ctrc_origin_dispatch_trace(&dispatch, 0, 1);
	UT_ASSERT_EQ(origin_log_count, 1); UT_ASSERT_EQ(observe_conditional_calls, conditionals + 1);
	UT_ASSERT(strstr(origin_last_log, "origin_sample_available=0 origin_binding_match=0") != NULL);
	UT_ASSERT(strstr(origin_last_log, "origin_predicate=snapshot.lock_busy") != NULL);
	UT_ASSERT_EQ(memcmp(origin, &before, sizeof(before)), 0); UT_ASSERT_EQ(held_count, 0);
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_origin_dispatch_trace_unsafe_gaps_do_not_touch_registry)
{
#ifdef CLUSTER_CTRC_ORIGIN_DISPATCH_TRACE_PRESENT
	ClusterCtrcCloseDispatch dispatch;
	unsigned conditionals;
	(void)origin_trace_fixture(&dispatch);
	conditionals = observe_conditional_calls;
	CritSectionCount = 1; ctrc_origin_dispatch_trace(&dispatch, 0, 1); CritSectionCount = 0;
	LWLockAcquire(&CtrcShared->receipt_lock, LW_SHARED);
	ctrc_origin_dispatch_trace(&dispatch, 0, 1); LWLockRelease(&CtrcShared->receipt_lock);
	UT_ASSERT_EQ(origin_log_count, 0); UT_ASSERT_EQ(observe_conditional_calls, conditionals);
	ctrc_origin_dispatch_trace(&dispatch, 0, 1);
	UT_ASSERT(strstr(origin_last_log, "critical_skipped=1 lwlock_skipped=1") != NULL);
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_origin_dispatch_trace_reused_key_is_not_bound_to_old_dispatch)
{
#ifdef CLUSTER_CTRC_ORIGIN_DISPATCH_TRACE_PRESENT
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcOriginEntry *origin = origin_trace_fixture(&dispatch);
	origin->key.slot_wrap++;
	ctrc_origin_dispatch_trace(&dispatch, 0, 1);
	UT_ASSERT(strstr(origin_last_log, "origin_sample_available=1 origin_binding_match=0") != NULL);
	UT_ASSERT(strstr(origin_last_log, "origin_predicate=snapshot.key") != NULL);
	UT_ASSERT(strstr(origin_last_log, "expected_tt_wrap=1") != NULL);
	UT_ASSERT(strstr(origin_last_log, "actual_tt_wrap=2") != NULL);
	UT_ASSERT_EQ(origin->key.slot_wrap, 2);
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_origin_dispatch_trace_driver_returns_after_real_pending_landing)
{
#ifdef CLUSTER_CTRC_ORIGIN_DISPATCH_TRACE_PRESENT
	reset_fixture(); seed_origin(0, 1); UT_ASSERT(bind_test_worker(0));
	origin_log_enabled = cluster_trace_normal_stop = true;
	origin_driver_pending = origin_require_dispatch_return = true;
	(void)ctrc_fixture_run_pass();
	UT_ASSERT_EQ(origin_dispatch_calls, 1); UT_ASSERT(origin_dispatch_returned);
	UT_ASSERT_EQ(origin_log_count, 1);
	UT_ASSERT(strstr(origin_last_log, "event=dispatch.batch_return") != NULL);
	UT_ASSERT(strstr(origin_last_log, "origin_close_confirmed=1 origin_ack=0") != NULL);
	UT_ASSERT_EQ(ctrc_origin_entries()[0].close_confirmed_bitmap, 1);
	UT_ASSERT(!CtrcBatch.active);
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_origin_dispatch_trace_log_error_keeps_shared_owner_and_clears_hints)
{
#ifdef CLUSTER_CTRC_ORIGIN_DISPATCH_TRACE_PRESENT
	volatile bool caught = false;
	reset_fixture(); seed_origin(0, 1); UT_ASSERT(bind_test_worker(0));
	origin_log_enabled = cluster_trace_normal_stop = origin_log_throw = true;
	PG_TRY();
	{
		(void)ctrc_fixture_run_pass();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught); UT_ASSERT_EQ(origin_log_count, 1); UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT(ctrc_bytes_zero(&CtrcBatch, sizeof(CtrcBatch)));
	UT_ASSERT_EQ(ctrc_origin_entries()[0].close_dispatched_bitmap, 1);
	UT_ASSERT(ctrc_origin_entries()[0].close_request_id[0] != 0);
	UT_ASSERT_EQ(CtrcLocalPasses, 0);
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_origin_dispatch_trace_detached_and_bad_namespace_stay_unknown)
{
#ifdef CLUSTER_CTRC_ORIGIN_DISPATCH_TRACE_PRESENT
	ClusterCtrcCloseDispatch dispatch;
	void *saved;
	(void)origin_trace_fixture(&dispatch);
	saved = CtrcShared; CtrcShared = NULL;
	ctrc_origin_dispatch_trace(&dispatch, 0, 1);
	CtrcShared = saved;
	UT_ASSERT(strstr(origin_last_log, "origin_predicate=snapshot.detached") != NULL);
	UT_ASSERT(strstr(origin_last_log, "origin_sample_available=0") != NULL);
	dispatch.key.owner_instance = 0;
	ctrc_origin_dispatch_trace(&dispatch, 0, 1);
	UT_ASSERT(strstr(origin_last_log, "origin_predicate=snapshot.key_shape") != NULL);
	UT_ASSERT_EQ(held_count, 0);
#else
	UT_ASSERT(false);
#endif
}

static ClusterCtrcOriginEntry *
reply_trace_fixture(ClusterCtrcLocalReleaseAckV1 *ack)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcParticipantEntry participant = {0};
	ClusterCtrcLocalReleaseAckV1 summary = {0};
	uint16 reason;
	reset_fixture(); origin = seed_origin(0, 1);
	UT_ASSERT(cluster_ctrc_origin_arm_close_entry(origin, 0, 701));
	UT_ASSERT_EQ(cluster_ctrc_participant_request_apply(
		&participant, &summary, &origin->key, &origin->touched[0],
		origin->grant_generation, origin->seal_generation,
		CTRC_SEAL_CLOSE_AND_CLEAN, &reason, ack), CTRC_SEAL_REPLY_LOCAL_RELEASE_ACK);
	origin_log_enabled = true;
	return origin;
}

UT_TEST(test_reply_trace_off_preserves_ack)
{
	ClusterCtrcLocalReleaseAckV1 ack;
	ClusterCtrcOriginEntry *origin = reply_trace_fixture(&ack);
	UT_ASSERT(cluster_ctrc_origin_ack_land_shared(701, &ack));
	UT_ASSERT_EQ(origin->ack_bitmap, 1); UT_ASSERT_EQ(reply_log_count, 0);
}
UT_TEST(test_reply_trace_ack_landing_is_original_locked_transition)
{
#ifdef CLUSTER_CTRC_ORIGIN_REPLY_TRACE_PRESENT
	ClusterCtrcLocalReleaseAckV1 ack;
	ClusterCtrcOriginEntry *origin = reply_trace_fixture(&ack);
	cluster_trace_normal_stop = true;
	UT_ASSERT(cluster_ctrc_origin_ack_land_shared(701, &ack));
	UT_ASSERT_EQ(reply_log_count, 1); UT_ASSERT_EQ(origin->ack_bitmap, 1);
	UT_ASSERT(strstr(reply_last_log, "event=ack.land") != NULL);
	UT_ASSERT(strstr(reply_last_log, "accepted=1 progressed=1") != NULL);
	UT_ASSERT(strstr(reply_last_log, "before_ack=0 after_ack=1") != NULL);
	UT_ASSERT(strstr(reply_last_log, "system_identifier=42") != NULL);
	UT_ASSERT(strstr(reply_last_log, "authoritative=0") != NULL);
	UT_ASSERT_EQ(held_count, 0);
#else
	UT_ASSERT(false);
#endif
}
UT_TEST(test_reply_trace_duplicate_is_not_new_progress)
{
#ifdef CLUSTER_CTRC_ORIGIN_REPLY_TRACE_PRESENT
	ClusterCtrcLocalReleaseAckV1 ack;
	unsigned wakes;
	(void)reply_trace_fixture(&ack); cluster_trace_normal_stop = true;
	UT_ASSERT(cluster_ctrc_origin_ack_land_shared(701, &ack)); wakes = wake_count;
	UT_ASSERT(cluster_ctrc_origin_ack_land_shared(701, &ack));
	UT_ASSERT_EQ(reply_log_count, 2); UT_ASSERT_EQ(wake_count, wakes);
	UT_ASSERT(strstr(reply_last_log, "accepted=1 progressed=0") != NULL);
	UT_ASSERT(strstr(reply_last_log, "before_ack=1 after_ack=1") != NULL);
#else
	UT_ASSERT(false);
#endif
}
UT_TEST(test_reply_trace_refusal_does_not_become_ack)
{
#ifdef CLUSTER_CTRC_ORIGIN_REPLY_TRACE_PRESENT
	ClusterCtrcLocalReleaseAckV1 ack;
	ClusterCtrcOriginEntry *origin = reply_trace_fixture(&ack);
	cluster_trace_normal_stop = true; ack.seal_generation++;
	UT_ASSERT(!cluster_ctrc_origin_ack_land_shared(701, &ack));
	UT_ASSERT_EQ(origin->ack_bitmap, 0); UT_ASSERT_EQ(origin->state, CTRC_ORIGIN_BLOCKED);
	UT_ASSERT(strstr(reply_last_log, "accepted=0 progressed=0") != NULL);
	UT_ASSERT(strstr(reply_last_log, "input_key_matches_before=1") != NULL);
	UT_ASSERT(strstr(reply_last_log, "input_seal_matches_before=0") != NULL);
#else
	UT_ASSERT(false);
#endif
}
UT_TEST(test_reply_trace_pending_close_is_not_ack)
{
#ifdef CLUSTER_CTRC_ORIGIN_REPLY_TRACE_PRESENT
	ClusterCtrcLocalReleaseAckV1 ack;
	(void)reply_trace_fixture(&ack); cluster_trace_normal_stop = true;
	UT_ASSERT(cluster_ctrc_origin_note_close_reply_shared(701, 0, CTRC_SEAL_REPLY_PENDING_DRAIN));
	UT_ASSERT_EQ(reply_log_count, 1);
	UT_ASSERT(strstr(reply_last_log, "event=close.reply") != NULL);
	UT_ASSERT(strstr(reply_last_log, "before_ack=0 after_ack=0") != NULL);
#else
	UT_ASSERT(false);
#endif
}
UT_TEST(test_reply_trace_certificate_reclaim_keeps_before_identity)
{
#ifdef CLUSTER_CTRC_ORIGIN_REPLY_TRACE_PRESENT
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcOriginCertificateSnapshot certificate;
	ClusterCtrcSealReplyResult result;
	uint64 participant, receipt;
	ClusterCtrcOriginEntry *origin;
	reset_fixture(); UT_ASSERT(seed_frozen_certificate(0, &dispatch, &participant, &receipt));
	origin = &ctrc_origin_entries()[0];
	UT_ASSERT(cluster_ctrc_origin_arm_close_entry(origin, 0, 501));
	UT_ASSERT(cluster_ctrc_origin_ack_land_shared(501, &ctrc_participant_ack_entries()[participant]));
	LWLockAcquire(&CtrcShared->origin_lock, LW_EXCLUSIVE);
	(void)ctrc_origin_dispatchable_locked(origin); LWLockRelease(&CtrcShared->origin_lock);
	UT_ASSERT(ctrc_origin_certificate_snapshot_index_locked(0, &certificate));
	UT_ASSERT(cluster_ctrc_origin_certificate_commit_entry(origin, &certificate));
	UT_ASSERT(cluster_ctrc_origin_arm_certificate_entry(origin, 0, dispatch.request_id));
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &result));
	origin_log_enabled = cluster_trace_normal_stop = true;
	UT_ASSERT(cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id, 0, result));
	UT_ASSERT_EQ(reply_log_count, 1); UT_ASSERT(ctrc_bytes_zero(origin, sizeof(*origin)));
	UT_ASSERT(strstr(reply_last_log, "event=certificate.reply") != NULL);
	UT_ASSERT(strstr(reply_last_log, "after_row_zero=1") != NULL);
	UT_ASSERT(strstr(reply_last_log, "system_identifier=42") != NULL);
#else
	UT_ASSERT(false);
#endif
}
UT_TEST(test_reply_trace_unsafe_context_is_gap_not_log)
{
#ifdef CLUSTER_CTRC_ORIGIN_REPLY_TRACE_PRESENT
	ClusterCtrcLocalReleaseAckV1 ack;
	(void)reply_trace_fixture(&ack); cluster_trace_normal_stop = true;
	CritSectionCount = 1;
	UT_ASSERT(cluster_ctrc_origin_ack_land_shared(701, &ack));
	CritSectionCount = 0; UT_ASSERT_EQ(reply_log_count, 0);
	UT_ASSERT(cluster_ctrc_origin_ack_land_shared(701, &ack));
	UT_ASSERT(strstr(reply_last_log, "unsafe_skipped=1") != NULL);
#else
	UT_ASSERT(false);
#endif
}
UT_TEST(test_reply_trace_log_error_does_not_undo_ack_or_hold_lock)
{
#ifdef CLUSTER_CTRC_ORIGIN_REPLY_TRACE_PRESENT
	ClusterCtrcLocalReleaseAckV1 ack;
	ClusterCtrcOriginEntry *origin = reply_trace_fixture(&ack);
	volatile bool caught = false;
	cluster_trace_normal_stop = origin_log_throw = true;
	PG_TRY(); { (void)cluster_ctrc_origin_ack_land_shared(701, &ack); }
	PG_CATCH(); { caught = true; } PG_END_TRY();
	origin_log_throw = false;
	UT_ASSERT(caught); UT_ASSERT_EQ(origin->ack_bitmap, 1); UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT_EQ(reply_log_count, 1); UT_ASSERT(wake_count > 0);
#else
	UT_ASSERT(false);
#endif
}

UT_TEST(test_receipt_observed_identity_refusal_precedes_chain_blocking)
{
	ClusterCtrcPreparePath path = CLUSTER_CTRC_PREPARE_PATH_UNKNOWN;
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle first, refused;
	ClusterCtrcParticipantEntry before;
	ClusterCtrcReceipt receipt_before;
	uint64 participant_index;

	reset_fixture();
	origin = seed_origin(0, 1);
	origin->original_full_xid = FullTransactionIdFromEpochAndXid(3, origin->key.xid);
	UT_ASSERT_EQ(prepare_fixture_receipt_observed(origin, 301, &first, &path), CLUSTER_CTRC_PREPARE_READY);
	participant_index = first.participant - ctrc_participant_entries();
	before = *first.participant;
	receipt_before = *first.receipt;
	/* A later chain check would BLOCK this owner. Identity must refuse first. */
	ctrc_participant_receipt_heads()[participant_index] = UINT64_MAX;
	origin->original_full_xid = FullTransactionIdFromEpochAndXid(4, origin->key.xid);
	UT_ASSERT_EQ(prepare_fixture_receipt_observed(origin, 302, &refused, &path), CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT(ctrc_bytes_zero(&refused, sizeof(refused)));
	UT_ASSERT_EQ(memcmp(first.participant, &before, sizeof(before)), 0);
	UT_ASSERT_EQ(memcmp(first.receipt, &receipt_before, sizeof(receipt_before)), 0);
	UT_ASSERT_EQ(ctrc_participant_receipt_heads()[participant_index], UINT64_MAX);
	UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT_EQ(path, CLUSTER_CTRC_PREPARE_PATH_ORIGINAL_FULL_XID);
}

UT_TEST(test_receipt_original_identity_refusal_precedes_chain_blocking)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle first, refused;
	ClusterCtrcParticipantEntry before;
	ClusterCtrcReceipt receipt_before;
	uint64 participant_index;

	reset_fixture();
	origin = seed_origin(0, 1);
	origin->original_full_xid = FullTransactionIdFromEpochAndXid(3, origin->key.xid);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 301, &first), CLUSTER_CTRC_PREPARE_READY);
	participant_index = first.participant - ctrc_participant_entries();
	before = *first.participant;
	receipt_before = *first.receipt;
	/* A later chain check would BLOCK this owner. Identity must refuse first. */
	ctrc_participant_receipt_heads()[participant_index] = UINT64_MAX;
	origin->original_full_xid = FullTransactionIdFromEpochAndXid(4, origin->key.xid);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 302, &refused), CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT(ctrc_bytes_zero(&refused, sizeof(refused)));
	UT_ASSERT_EQ(memcmp(first.participant, &before, sizeof(before)), 0);
	UT_ASSERT_EQ(memcmp(first.receipt, &receipt_before, sizeof(receipt_before)), 0);
	UT_ASSERT_EQ(ctrc_participant_receipt_heads()[participant_index], UINT64_MAX);
	UT_ASSERT_EQ(held_count, 0);
}



UT_TEST(test_native_source_exit_keeps_cancelled_receipt_and_certificate_retention)
{
	native_source_exit = true;
	exercise_original_producer_retention_lifecycle(false);
	native_source_exit = false;
}

UT_TEST(test_native_source_exit_keeps_applied_receipt_and_certificate_retention)
{
	native_source_exit = true;
	exercise_original_producer_retention_lifecycle(true);
	native_source_exit = false;
}

UT_TEST(test_native_group_exit_keeps_cancelled_receipt_and_certificate_retention)
{
	native_source_exit = native_grouped_source_exit = true;
	exercise_original_producer_retention_lifecycle(false);
	native_source_exit = native_grouped_source_exit = false;
}

UT_TEST(test_native_group_exit_keeps_applied_receipt_and_certificate_retention)
{
	native_source_exit = native_grouped_source_exit = true;
	exercise_original_producer_retention_lifecycle(true);
	native_source_exit = native_grouped_source_exit = false;
}

UT_TEST(test_original_worker_publication_keeps_cancelled_native_source_retention)
{
	native_source_exit = native_publish_source = true;
	native_published_samples = 0;
	exercise_original_producer_retention_lifecycle(false);
	UT_ASSERT_EQ(native_published_samples, 3);
	native_source_exit = native_publish_source = false;
}

UT_TEST(test_original_worker_publication_keeps_applied_group_source_retention)
{
	native_source_exit = native_grouped_source_exit = native_publish_source = true;
	native_published_samples = 0;
	exercise_original_producer_retention_lifecycle(true);
	UT_ASSERT_EQ(native_published_samples, 3);
	native_source_exit = native_grouped_source_exit = native_publish_source = false;
}

UT_TEST(test_multi_member_group_cancel_keeps_original_retention_through_wakeup)
{
	native_source_exit = native_grouped_source_exit = native_publish_source = true;
	native_multi_member_exit = true;
	native_published_samples = 0;
	exercise_original_producer_retention_lifecycle(false);
	UT_ASSERT_EQ(native_group_wakeups, 1);
	UT_ASSERT_EQ(native_published_samples, 3);
	native_multi_member_exit = false;
	native_source_exit = native_grouped_source_exit = native_publish_source = false;
}

UT_TEST(test_multi_member_group_applied_keeps_original_retention_through_wakeup)
{
	native_source_exit = native_grouped_source_exit = native_publish_source = true;
	native_multi_member_exit = true;
	native_published_samples = 0;
	exercise_original_producer_retention_lifecycle(true);
	UT_ASSERT_EQ(native_group_wakeups, 1);
	UT_ASSERT_EQ(native_published_samples, 3);
	native_multi_member_exit = false;
	native_source_exit = native_grouped_source_exit = native_publish_source = false;
}

UT_TEST(test_prepared_cancel_keeps_original_shared_retention_after_native_removal)
{
	native_source_exit = native_publish_source = native_prepared_source_exit = true;
	native_prepared_retirements = native_published_samples = 0;
	exercise_original_producer_retention_lifecycle(false);
	UT_ASSERT_EQ(native_prepared_retirements, 1);
	UT_ASSERT_EQ(native_published_samples, 3);
	native_source_exit = native_publish_source = native_prepared_source_exit = false;
}

UT_TEST(test_prepared_applied_keeps_original_shared_retention_after_native_removal)
{
	native_source_exit = native_publish_source = native_prepared_source_exit = true;
	native_prepared_retirements = native_published_samples = 0;
	exercise_original_producer_retention_lifecycle(true);
	UT_ASSERT_EQ(native_prepared_retirements, 1);
	UT_ASSERT_EQ(native_published_samples, 3);
	native_source_exit = native_publish_source = native_prepared_source_exit = false;
}

UT_TEST(test_reused_native_slot_cancel_retains_old_fullxid_after_same_raw_publication)
{
	native_source_exit = native_publish_source = native_reused_source_exit = true;
	native_reused_source_publications = native_published_samples = 0;
	exercise_original_producer_retention_lifecycle(false);
	UT_ASSERT_EQ(native_reused_source_publications, 1);
	UT_ASSERT_EQ(native_published_samples, 3);
	native_source_exit = native_publish_source = native_reused_source_exit = false;
}

UT_TEST(test_reused_native_slot_applied_retains_old_fullxid_after_same_raw_publication)
{
	native_source_exit = native_publish_source = native_reused_source_exit = true;
	native_reused_source_publications = native_published_samples = 0;
	exercise_original_producer_retention_lifecycle(true);
	UT_ASSERT_EQ(native_reused_source_publications, 1);
	UT_ASSERT_EQ(native_published_samples, 3);
	native_source_exit = native_publish_source = native_reused_source_exit = false;
}

UT_TEST(test_same_pid_worker_respawn_cancel_restarts_scan_with_shared_retention)
{
	native_source_exit = native_publish_source = native_worker_respawn = true;
	native_worker_respawns = native_published_samples = 0;
	exercise_original_producer_retention_lifecycle(false);
	UT_ASSERT_EQ(native_worker_respawns, 1);
	UT_ASSERT_EQ(native_published_samples, 4);
	native_source_exit = native_publish_source = native_worker_respawn = false;
}

UT_TEST(test_same_pid_worker_respawn_applied_restarts_scan_with_shared_retention)
{
	native_source_exit = native_publish_source = native_worker_respawn = true;
	native_worker_respawns = native_published_samples = 0;
	exercise_original_producer_retention_lifecycle(true);
	UT_ASSERT_EQ(native_worker_respawns, 1);
	UT_ASSERT_EQ(native_published_samples, 4);
	native_source_exit = native_publish_source = native_worker_respawn = false;
}

/* Execute the original worker0 sampler/continuation/publisher sequence with
 * actual native PGPROC and census owners. Scheduling and source-current
 * refusal injection remain explicit leaves, not a backend worker run. */
static void
exercise_worker_active_pass(unsigned fault)
{
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginReservation reservation;
	ClusterCtrcParticipantIdentity identity = { 0 };
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle receipt;
	ClusterUndoCleanerActiveSample first, second, zero = { 0 };
	FullTransactionId original, reference = FullTransactionIdFromEpochAndXid(9, 10000);
	uint32 grant;
	unsigned captures, reads, slices = 0;

	reset_fixture();
	native_source_exit = native_publish_source = native_pass_mode = true;
	native_pass_capture_allowed = native_pass_lease_valid = native_pass_admission_valid = true;
	native_pass_captures = 0;
	key = fresh_origin_key();
	key.formation_epoch = key.cluster_epoch;
	original = FullTransactionIdFromEpochAndXid(7, key.xid);
	test_my_proc.xid = key.xid;
	test_top_full = original;
	initialize_native_source(original, reference);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
						U64FromFullTransactionId(original));
	native_pass_source = active_source_for_key(&key);
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
				 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	origin = &ctrc_origin_entries()[reservation.origin_index];
	UT_ASSERT(cluster_ctrc_origin_open_reserved(&reservation, &grant));
	identity.node_id = key.origin_node_id;
	identity.boot_incarnation = key.origin_boot_incarnation;
	identity.capability_record_generation = test_capability_generation;
	identity.formation_epoch = key.formation_epoch;
	identity.admission_record_generation = key.admission_record_generation;
	UT_ASSERT_EQ(cluster_ctrc_origin_touch_exact(&key, &identity, CTRC_PROOF_ACTIVE, &grant),
				 CLUSTER_CTRC_TOUCH_RECORDED);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 701, &receipt), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(FullTransactionIdEquals(receipt.original_full_xid, original));
	if (original_worker_pre_exit_observer != NULL)
		original_worker_pre_exit_observer();
	/* Real native protection retires only after the original shared owners
	 * retain this exact FullXid. The coordinator must find it in the census. */
	native_procarray_end_transaction(MyProc, key.xid + 2);
	UT_ASSERT_EQ(native_xids[0], InvalidTransactionId);
	MemSet(&native_cleaner_state, 0, sizeof(native_cleaner_state));
	MemSet(&undo_cleaner_active_scan, 0, sizeof(undo_cleaner_active_scan));
	MemSet(&undo_cleaner_active_lease_fence, 0, sizeof(undo_cleaner_active_lease_fence));
	MemSet(&undo_cleaner_active_admission_fence, 0, sizeof(undo_cleaner_active_admission_fence));
	undo_cleaner_active_scan_pending = native_cleaner_lock_held = false;
	native_cleaner_lock_acquires = native_cleaner_lock_releases = 0;
	undo_cleaner_worker = 0;
	native_cleaner_state.workers[0].status = UNDO_CLEANER_READY;
	native_cleaner_state.workers[0].pid = MyProcPid;
	LWLockInitialize(&native_cleaner_state.lwlock, 0);

	if (fault == 3) {
		native_pass_capture_allowed = false;
		undo_cleaner_sample_active_pass();
		UT_ASSERT_EQ(undo_cleaner_active_scan.status, CTRC_ACTIVE_SCAN_INVALID);
		UT_ASSERT(!undo_cleaner_active_scan_pending);
		UT_ASSERT_EQ(native_future_reads, 0);
		UT_ASSERT(!native_cleaner_sample(&first));
		UT_ASSERT_EQ(memcmp(&first, &zero, sizeof(first)), 0);
		native_pass_capture_allowed = true;
	}
	conditional_refuse_call = conditional_calls + 1;
	undo_cleaner_sample_active_pass();
	conditional_refuse_call = 0;
	UT_ASSERT_EQ(undo_cleaner_active_scan.status, CTRC_ACTIVE_SCAN_INCOMPLETE);
	UT_ASSERT(undo_cleaner_active_scan_pending && undo_cleaner_active_scan.lock_busy);
	UT_ASSERT_EQ(undo_cleaner_active_scan.next_index, 0);
	UT_ASSERT(FullTransactionIdEquals(undo_cleaner_active_scan.min_full, native_future));
	UT_ASSERT_EQ(native_future_reads, 1);
	UT_ASSERT_EQ(native_pass_captures, fault == 3 ? 2 : 1);
	UT_ASSERT(!native_cleaner_sample(&first));
	UT_ASSERT_EQ(memcmp(&first, &zero, sizeof(first)), 0);

	if (fault == 1 || fault == 2) {
		native_pass_lease_valid = fault != 1;
		native_pass_admission_valid = fault != 2;
		undo_cleaner_sample_active_pass();
		UT_ASSERT_EQ(undo_cleaner_active_scan.status, CTRC_ACTIVE_SCAN_INVALID);
		UT_ASSERT(!undo_cleaner_active_scan_pending);
		UT_ASSERT_EQ(undo_cleaner_active_scan.next_index, 0);
		UT_ASSERT_EQ(native_future_reads, 1);
		UT_ASSERT(!native_cleaner_sample(&first));
		UT_ASSERT_EQ(memcmp(&first, &zero, sizeof(first)), 0);
		native_pass_lease_valid = native_pass_admission_valid = true;
		undo_cleaner_sample_active_pass();
		UT_ASSERT_EQ(native_future_reads, 2);
		UT_ASSERT_EQ(native_pass_captures, 2);
	}
	captures = native_pass_captures;
	reads = native_future_reads;
	while (undo_cleaner_active_scan.status == CTRC_ACTIVE_SCAN_INCOMPLETE) {
		undo_cleaner_sample_active_pass();
		UT_ASSERT(++slices <= 1000);
		UT_ASSERT_EQ(native_pass_captures, captures);
		UT_ASSERT_EQ(native_future_reads, reads);
	}
	UT_ASSERT(slices > 1);
	UT_ASSERT_EQ(undo_cleaner_active_scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT(!undo_cleaner_active_scan_pending);
	UT_ASSERT_EQ(undo_cleaner_active_scan.next_index, undo_cleaner_active_scan.total_entries);
	UT_ASSERT(native_cleaner_sample(&first));
	UT_ASSERT(native_cleaner_sample_current(&first));
	UT_ASSERT(FullTransactionIdEquals(first.scan.min_full, original));
	UT_ASSERT_EQ(first.scan.unqualified_entries, 0);
	UT_ASSERT_EQ(first.sample_id, 1);

	/* A completed round starts with a fresh native observation; an incomplete
	 * successor retains the old complete publication until full coverage. */
	native_future = FullTransactionIdFromU64(U64FromFullTransactionId(native_future) + 16);
	undo_cleaner_sample_active_pass();
	UT_ASSERT_EQ(native_pass_captures, captures + 1);
	UT_ASSERT_EQ(native_future_reads, reads + 1);
	UT_ASSERT(undo_cleaner_active_scan_pending);
	UT_ASSERT(native_cleaner_sample(&second));
	UT_ASSERT_EQ(memcmp(&first, &second, sizeof(first)), 0);
	while (undo_cleaner_active_scan.status == CTRC_ACTIVE_SCAN_INCOMPLETE) {
		undo_cleaner_sample_active_pass();
		UT_ASSERT(++slices <= 2000);
	}
	UT_ASSERT(native_cleaner_sample(&second));
	UT_ASSERT_EQ(second.sample_id, first.sample_id + 1);
	UT_ASSERT(FullTransactionIdEquals(second.scan.min_full, original));
	UT_ASSERT(FullTransactionIdEquals(second.scan.future_full, native_future));
	UT_ASSERT(!native_cleaner_sample_current(&first));
	UT_ASSERT(native_cleaner_sample_current(&second));
	UT_ASSERT_EQ(native_pass_captures, captures + 1);
	UT_ASSERT_EQ(native_future_reads, reads + 1);
	UT_ASSERT_EQ(native_cleaner_lock_acquires, native_cleaner_lock_releases);
	UT_ASSERT_EQ(native_lock_acquires, native_lock_releases);
	UT_ASSERT(!native_cleaner_lock_held && !native_lock_held);
	UT_ASSERT_EQ(held_count, 0);
	native_source_exit = native_publish_source = native_pass_mode = false;
}

UT_TEST(test_actual_worker_active_pass_keeps_old_shared_fullxid_across_slices)
{
	exercise_worker_active_pass(0);
}

UT_TEST(test_actual_worker_active_pass_restarts_after_original_lease_refusal)
{
	exercise_worker_active_pass(1);
}

UT_TEST(test_actual_worker_active_pass_restarts_after_original_source_refusal)
{
	exercise_worker_active_pass(2);
}

UT_TEST(test_actual_worker_active_pass_does_not_sample_native_without_source)
{
	exercise_worker_active_pass(3);
}

/* These execute the original shared CLOSE and asynchronous ACK producer.
 * The logger is only a process boundary; assertions above reject locked output. */
UT_TEST(test_participant_stop_trace_reports_prepared_and_applied_pending)
{
	for (unsigned applied = 0; applied < 2; applied++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle handle;
		ClusterCtrcLocalReleaseAckV1 ack;
		ClusterCtrcApplyToken token;
		ClusterCtrcTargetV1 target;
		uint16 reason;

		reset_fixture(); origin = seed_origin(0, 1);
		UT_ASSERT_EQ(prepare_fixture_receipt(origin, 901, &handle), CLUSTER_CTRC_PREPARE_READY);
		if (applied) {
			target = handle.receipt->target;
			target.kind = CTRC_TARGET_EXACT_ITL_SLOT; target.itl_xid = origin->key.xid;
			target.itl_class = 1; target.itl_slot_wrap = 1; target.uba[0] = 1;
			target.planned_predecessor_sha256[0] = 1; target.planned_successor_sha256[0] = 2;
			UT_ASSERT_EQ(cluster_ctrc_receipt_apply_shared(&handle, &target, &token),
						 CLUSTER_CTRC_APPLY_APPLIED);
		}
		origin_log_enabled = cluster_trace_normal_stop = true;
		UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(&origin->key, &origin->touched[0],
			origin->grant_generation, origin->seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN,
			&reason, &ack), CTRC_SEAL_REPLY_PENDING_DRAIN);
		UT_ASSERT_EQ(reason, applied ? CTRC_SEAL_REASON_CLEANOUT : CTRC_SEAL_REASON_PREPARED);
		UT_ASSERT_EQ(participant_log_count, 1);
		UT_ASSERT(strstr(participant_logs[0], "event=request.reply ") != NULL);
		UT_ASSERT(strstr(participant_logs[0], applied ? "after_prepared=0 after_applied=1 "
													: "after_prepared=1 after_applied=0 ") != NULL);
		UT_ASSERT(strstr(participant_logs[0], applied ? "first_failed=applied_drain "
													: "first_failed=prepared_drain ") != NULL);
		UT_ASSERT(strstr(participant_logs[0], "request_id_known=0 ") != NULL);
		UT_ASSERT(strstr(participant_logs[0], "shared_atomic_graph=0 ") != NULL);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_participant_stop_trace_distinguishes_nonempty_ack_wait_and_frozen_reply)
{
	ClusterCtrcParticipantEntry snapshot;
	ClusterCtrcReceipt receipt;
	ClusterCtrcLocalReleaseAckV1 expected, ack;
	uint64 index, receipt_index;
	uint16 reason;

	reset_fixture(); UT_ASSERT(seed_cancelled_ack(&snapshot, &receipt, &expected, &index, &receipt_index));
	origin_log_enabled = cluster_trace_normal_stop = true;
	UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(&snapshot.key, &snapshot.identity,
		snapshot.grant_generation, snapshot.seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN,
		&reason, &ack), CTRC_SEAL_REPLY_PENDING_DRAIN);
	UT_ASSERT_EQ(reason, CTRC_SEAL_REASON_CLEANOUT);
	UT_ASSERT(strstr(participant_logs[0], "first_failed=ack_freeze_pending ") != NULL);
	UT_ASSERT(strstr(participant_logs[0], "after_prepared=0 after_applied=0 ") != NULL);
	UT_ASSERT(strstr(participant_logs[0], "after_cancelled=1 after_cleaned=0 after_ack_frozen=0 ") != NULL);
	UT_ASSERT(strstr(participant_logs[0], "summary_present=0 ") != NULL);
	UT_ASSERT_EQ(ctrc_participant_freeze_ack_batch_shared(1), 1);
	UT_ASSERT_EQ(participant_log_count, 2);
	UT_ASSERT(strstr(participant_logs[1], "event=ack.freeze ") != NULL);
	UT_ASSERT(strstr(participant_logs[1], "first_failed=none ") != NULL);
	UT_ASSERT(strstr(participant_logs[1], "frozen=1 ") != NULL);
	UT_ASSERT(strstr(participant_logs[1], "summary_present=1 summary_tuple_matches=1 ") != NULL);
	UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(&snapshot.key, &snapshot.identity,
		snapshot.grant_generation, snapshot.seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN,
		&reason, &ack), CTRC_SEAL_REPLY_LOCAL_RELEASE_ACK);
	UT_ASSERT_EQ(reason, 0);
	UT_ASSERT_EQ(memcmp(&ack, &expected, sizeof(ack)), 0);
	UT_ASSERT(strstr(participant_logs[2], "after_ack_frozen=1 ") != NULL);
}

UT_TEST(test_participant_stop_trace_exposes_frozen_ack_identity_refusal)
{
	ClusterCtrcParticipantEntry snapshot, before;
	ClusterCtrcReceipt receipt;
	ClusterCtrcLocalReleaseAckV1 expected, ack;
	uint64 index, receipt_index;
	uint16 reason;

	reset_fixture(); UT_ASSERT(seed_cancelled_ack(&snapshot, &receipt, &expected, &index, &receipt_index));
	UT_ASSERT_EQ(ctrc_participant_freeze_ack_batch_shared(1), 1);
	ctrc_participant_ack_entries()[index].participant_boot_incarnation++;
	before = ctrc_participant_entries()[index];
	origin_log_enabled = cluster_trace_normal_stop = true;
	UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(&snapshot.key, &snapshot.identity,
		snapshot.grant_generation, snapshot.seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN,
		&reason, &ack), CTRC_SEAL_REPLY_BLOCKED_RETAIN);
	UT_ASSERT_EQ(reason, CTRC_SEAL_REASON_ACK_UNAVAILABLE);
	UT_ASSERT_EQ(memcmp(&before, &ctrc_participant_entries()[index], sizeof(before)), 0);
	UT_ASSERT(strstr(participant_logs[0], "summary_present=1 summary_tuple_matches=0 ") != NULL);
	UT_ASSERT(strstr(participant_logs[0], "first_failed=ack_unavailable ") != NULL);
}

UT_TEST(test_participant_stop_trace_ack_first_failure_is_not_overwritten)
{
	const char *failures[] = {"first.snapshot_released", "second.ack_equal", "freeze.receipt_exact"};
	for (unsigned phase = 0; phase < lengthof(failures); phase++) {
		ClusterCtrcParticipantEntry snapshot;
		ClusterCtrcReceipt receipt;
		ClusterCtrcLocalReleaseAckV1 expected;
		uint64 index, receipt_index;
		char field[128];

		reset_fixture(); UT_ASSERT(seed_cancelled_ack(&snapshot, &receipt, &expected, &index, &receipt_index));
		drift_receipt_index = receipt_index; drift_at_capture = 1;
		if (phase == 0) ctrc_receipt_entries()[receipt_index].required_lsn[1] = 1;
		else if (phase == 1) durability_hook = drift_during_capture;
		else {
			barrier_hook = drift_during_barrier;
			UT_ASSERT(cluster_ctrc_test_barrier_control(CTRC_TEST_BARRIER_ACK_DURABLE, true));
		}
		origin_log_enabled = cluster_trace_normal_stop = true;
		UT_ASSERT_EQ(ctrc_participant_freeze_ack_batch_shared(1), 0);
		UT_ASSERT_EQ(participant_log_count, 1);
		snprintf(field, sizeof(field), "first_failed=%s ", failures[phase]);
		UT_ASSERT(strstr(participant_logs[0], field) != NULL);
		UT_ASSERT(strstr(participant_logs[0], "frozen=0 ") != NULL);
		UT_ASSERT_EQ(ctrc_receipt_entries()[receipt_index].state, CTRC_RECEIPT_CANCELLED);
		UT_ASSERT(ctrc_bytes_zero(&ctrc_participant_ack_entries()[index], sizeof(expected)));
		UT_ASSERT_EQ(allocated, 0); UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_participant_stop_trace_toggle_preserves_original_shared_effects)
{
	ClusterCtrcParticipantEntry participants[2];
	ClusterCtrcReceipt receipts[2];
	ClusterCtrcLocalReleaseAckV1 summaries[2];
	unsigned locks[2];
	Size visits[2][6];

	for (unsigned enabled = 0; enabled < 2; enabled++) {
		ClusterCtrcParticipantEntry snapshot;
		ClusterCtrcReceipt receipt;
		ClusterCtrcLocalReleaseAckV1 expected, ack;
		uint64 index, receipt_index;
		uint16 reason;

		reset_fixture(); UT_ASSERT(seed_cancelled_ack(&snapshot, &receipt, &expected, &index, &receipt_index));
		origin_log_enabled = true; cluster_trace_normal_stop = enabled;
		MemSet(table_visits, 0, sizeof(table_visits));
		UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(&snapshot.key, &snapshot.identity,
			snapshot.grant_generation, snapshot.seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN,
			&reason, &ack), CTRC_SEAL_REPLY_PENDING_DRAIN);
		UT_ASSERT_EQ(ctrc_participant_freeze_ack_batch_shared(1), 1);
		UT_ASSERT_EQ(participant_log_count, enabled ? 2 : 0);
		participants[enabled] = ctrc_participant_entries()[index];
		receipts[enabled] = ctrc_receipt_entries()[receipt_index];
		summaries[enabled] = ctrc_participant_ack_entries()[index];
		locks[enabled] = sleepable_acquisitions;
		memcpy(visits[enabled], table_visits, sizeof(table_visits));
	}
	UT_ASSERT_EQ(memcmp(&participants[0], &participants[1], sizeof(participants[0])), 0);
	UT_ASSERT_EQ(memcmp(&receipts[0], &receipts[1], sizeof(receipts[0])), 0);
	UT_ASSERT_EQ(memcmp(&summaries[0], &summaries[1], sizeof(summaries[0])), 0);
	UT_ASSERT_EQ(locks[0], locks[1]);
	/* ACK-ready scan cursor is process-local and deliberately persists; all
	 * receipt-copy/final-freeze table visits must nevertheless be identical. */
	for (unsigned kind = 1; kind < lengthof(table_visits); kind++)
		UT_ASSERT_EQ(visits[0][kind], visits[1][kind]);
}

UT_TEST(test_participant_stop_trace_unsafe_context_suppresses_output)
{
	for (unsigned kind = 0; kind < 2; kind++) {
		ClusterCtrcParticipantEntry snapshot;
		ClusterCtrcReceipt receipt;
		ClusterCtrcLocalReleaseAckV1 expected, ack;
		uint64 index, receipt_index;
		uint16 reason;
		reset_fixture(); UT_ASSERT(seed_cancelled_ack(&snapshot, &receipt, &expected, &index, &receipt_index));
		origin_log_enabled = cluster_trace_normal_stop = true;
		if (kind == 0) CritSectionCount = 1;
		else LWLockAcquire(&CtrcShared->origin_lock, LW_SHARED);
		UT_ASSERT_EQ(cluster_ctrc_participant_request_shared(&snapshot.key, &snapshot.identity,
			snapshot.grant_generation, snapshot.seal_generation, CTRC_SEAL_CLOSE_AND_CLEAN,
			&reason, &ack), CTRC_SEAL_REPLY_PENDING_DRAIN);
		if (kind == 0) CritSectionCount = 0;
		else LWLockRelease(&CtrcShared->origin_lock);
		UT_ASSERT_EQ(participant_log_count, 0);
		UT_ASSERT_EQ(ctrc_participant_entries()[index].state, CTRC_PARTICIPANT_ACK_READY);
	}
}

UT_TEST(test_participant_stop_trace_exception_releases_only_observation_owner)
{
	for (unsigned at_log = 0; at_log < 2; at_log++) {
		ClusterCtrcParticipantEntry snapshot;
		ClusterCtrcReceipt receipt;
		ClusterCtrcLocalReleaseAckV1 expected;
		uint64 index, receipt_index;
		volatile bool caught = false;

		reset_fixture(); UT_ASSERT(seed_cancelled_ack(&snapshot, &receipt, &expected, &index, &receipt_index));
		origin_log_enabled = cluster_trace_normal_stop = true;
		if (at_log) origin_log_throw = true;
		else durability_hook = throw_during_capture;
		PG_TRY();
		{
			(void)ctrc_participant_freeze_ack_batch_shared(1);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(allocated, 0); UT_ASSERT_EQ(held_count, 0);
		UT_ASSERT_EQ(ctrc_participant_entries()[index].state,
			at_log ? CTRC_PARTICIPANT_ACK_FROZEN : CTRC_PARTICIPANT_ACK_READY);
		UT_ASSERT_EQ(ctrc_receipt_entries()[receipt_index].state,
			at_log ? CTRC_RECEIPT_ACK_FROZEN : CTRC_RECEIPT_CANCELLED);
		if (at_log)
			UT_ASSERT_EQ(memcmp(&ctrc_participant_ack_entries()[index], &expected, sizeof(expected)), 0);
		else
			UT_ASSERT(ctrc_bytes_zero(&ctrc_participant_ack_entries()[index], sizeof(expected)));

		/* A later real pass must acquire a fresh observation owner after either
		 * native durability error or diagnostic output error, with no retry. */
		reset_fixture(); UT_ASSERT(seed_cancelled_ack(&snapshot, &receipt, &expected, &index, &receipt_index));
		origin_log_enabled = cluster_trace_normal_stop = true;
		UT_ASSERT_EQ(ctrc_participant_freeze_ack_batch_shared(1), 1);
		UT_ASSERT_EQ(participant_log_count, 1);
		UT_ASSERT(strstr(participant_logs[0], "first_failed=none ") != NULL);
		UT_ASSERT(strstr(participant_logs[0], "capture_phase=freeze.exact ") != NULL);
		UT_ASSERT_EQ(allocated, 0);
	}
}

/* On the parent these are observation no-ops, never product-success stubs.
 * The original scope/selector/physical bodies still execute for RED. */
#ifndef CLUSTER_CTRC_CLEANER_OBSERVATION_PRESENT
static void
ctrc_cleaner_observation_begin(const ClusterCtrcParticipantEntry *p pg_attribute_unused(),
	const ClusterCtrcReceipt *r pg_attribute_unused(), uint64 pi pg_attribute_unused(),
	uint64 ri pg_attribute_unused())
{
}
static void
ctrc_cleaner_observation_leave(uint64 serial pg_attribute_unused(),
	bool ended pg_attribute_unused(), bool normal pg_attribute_unused())
{
}
static void
ctrc_cleaner_observation_emit(bool cleaned pg_attribute_unused())
{
}
#endif

UT_TEST(test_cleaner_observation_records_actual_scope_first_failure)
{
	static const char *failures[] = {
		"scope.owner", "scope.seal", "scope.participant_snapshot",
		"scope.receipt_snapshot", "scope.link_participant", "scope.serial_available",
		"scope.ko_enter"
	};
	for (unsigned fault = 0; fault < lengthof(failures); fault++) {
		ClusterCtrcParticipantEntry p;
		ClusterCtrcReceipt r;
		uint64 pi, ri, serial = 0;
		char expected_failure[128];
		reset_fixture();
		UT_ASSERT(seed_applied_read_scope(&p, &r, &pi, &ri));
		switch (fault) {
		case 0: MyBackendType = B_BACKEND; break;
		case 1: p.seal_generation = 0; break;
		case 2: p.seal_generation++; break;
		case 3: ctrc_receipt_entries()[ri].target.block_number++; break;
		case 4: ctrc_receipt_links()[ri].participant_plus_one++; break;
		case 5: CtrcReadSerial = UINT64_MAX; break;
		case 6: read_scope_enter_refused = true; break;
		}
		origin_log_enabled = cluster_trace_normal_stop = true;
		ctrc_cleaner_observation_begin(&p, &r, pi, ri);
		UT_ASSERT(!ctrc_cleaner_read_scope_begin(&p, &r, pi, ri, &serial));
		ctrc_cleaner_observation_leave(serial, ctrc_cleaner_read_scope_end(serial), true);
		ctrc_cleaner_observation_emit(false);
		UT_ASSERT_EQ(cleaner_log_count, 1);
		snprintf(expected_failure, sizeof(expected_failure), "first_failed=%s ", failures[fault]);
		UT_ASSERT(strstr(cleaner_last_log, expected_failure) != NULL);
		UT_ASSERT(strstr(cleaner_last_log, "proc_generation_known=0 ") != NULL);
		UT_ASSERT(strstr(cleaner_last_log, "discharge_known=0 ") != NULL);
		UT_ASSERT(!CtrcReadScope.active);
		UT_ASSERT_EQ(held_count, 0);
		printf("# original-scope-observation %s\n", cleaner_last_log);
	}
}

UT_TEST(test_cleaner_observation_original_driver_results_and_unwind)
{
	for (unsigned mode = 0; mode < 4; mode++) {
		ClusterCtrcParticipantEntry p;
		ClusterCtrcReceipt r;
		uint64 pi, ri;
		volatile bool caught = false, result = false;
		reset_fixture();
		UT_ASSERT(seed_applied_read_scope(&p, &r, &pi, &ri));
		read_driver_mode = mode; read_driver_calls = 0;
		read_scope_enter_refused = mode == 3;
		origin_log_enabled = cluster_trace_normal_stop = true;
		PG_TRY(); { result = read_driver_next(); }
		PG_CATCH(); { caught = true; }
		PG_END_TRY();
		UT_ASSERT_EQ(caught, mode == 2);
		UT_ASSERT_EQ(result, mode == 1);
		UT_ASSERT_EQ(cleaner_log_count, mode == 2 ? 0 : 1);
		if (mode != 2) {
			UT_ASSERT(strstr(cleaner_last_log, "scan_known=1 ") != NULL);
			UT_ASSERT(strstr(cleaner_last_log, mode == 1 ? "first_failed=none "
				: mode == 3 ? "first_failed=scope.ko_enter " : "first_failed=physical.return ") != NULL);
		} else {
			read_driver_mode = 1; read_driver_calls = 0;
			read_scope_entered = read_scope_left = 0;
			UT_ASSERT(read_driver_next());
			UT_ASSERT(strstr(cleaner_last_log, "error_dropped=1 ") != NULL);
			UT_ASSERT(strstr(cleaner_last_log, "first_failed=none ") != NULL);
		}
		UT_ASSERT_EQ(read_scope_entered, read_scope_left);
		UT_ASSERT(!CtrcReadScope.active);
		UT_ASSERT_EQ(ctrc_receipt_entries()[ri].state, CTRC_RECEIPT_APPLIED);
	}
}

UT_TEST(test_cleaner_observation_late_key_and_receipt_have_independent_budgets)
{
	ClusterCtrcParticipantEntry p;
	ClusterCtrcReceipt r;
	uint64 pi, ri;
	unsigned before;
	reset_fixture();
	UT_ASSERT(seed_applied_read_scope(&p, &r, &pi, &ri));
	read_driver_mode = 0; read_driver_calls = 0;
	origin_log_enabled = cluster_trace_normal_stop = true;
	for (unsigned i = 0; i < 160; i++) {
		read_scope_entered = read_scope_left = 0;
		UT_ASSERT(!read_driver_next());
		UT_ASSERT_EQ(read_scope_entered, read_scope_left);
	}
	UT_ASSERT(cleaner_log_count > 0 && cleaner_log_count < 32);
	UT_ASSERT(strstr(cleaner_last_log, "sample_kind=drop_summary ") != NULL);
	printf("# exhausted-signature %s\n", cleaner_last_log);
	before = cleaner_log_count;
	/* Controlled valid namespace input; execute the real scope checks again.
	 * This is not a claim that a native transaction was created here. */
	p.key.xid++; r.key = p.key; r.target.itl_xid = p.key.xid;
	ctrc_participant_entries()[pi] = p;
	ctrc_receipt_entries()[ri] = r;
	read_scope_entered = read_scope_left = 0;
	UT_ASSERT(!read_driver_next());
	UT_ASSERT_EQ(cleaner_log_count, before + 1);
	UT_ASSERT(strstr(cleaner_last_log, "sample_kind=detail ") != NULL);
	printf("# late-key-observation %s\n", cleaner_last_log);
	before = cleaner_log_count;
	/* Same key, a distinct actual receipt-generation tuple must not inherit
	 * the previous receipt's exhausted diagnostic signature. */
	r.publication.journal_slot_generation++;
	ctrc_receipt_entries()[ri] = r;
	ctrc_receipt_links()[ri].journal_generation = r.publication.journal_slot_generation;
	read_scope_entered = read_scope_left = 0;
	UT_ASSERT(!read_driver_next());
	UT_ASSERT_EQ(cleaner_log_count, before + 1);
	UT_ASSERT(strstr(cleaner_last_log, "sample_kind=detail ") != NULL);
	UT_ASSERT_EQ(read_scope_entered, read_scope_left);
}

UT_TEST(test_cleaner_observation_disabled_and_enabled_preserve_original_bytes_and_locks)
{
	ClusterCtrcParticipantEntry final_p[2];
	ClusterCtrcReceipt final_r[2];
	unsigned locks[2];
	uint64 remaining[2];
	for (unsigned enabled = 0; enabled < 2; enabled++) {
		ClusterCtrcParticipantEntry p;
		ClusterCtrcReceipt r;
		uint64 pi, ri;
		reset_fixture();
		UT_ASSERT(seed_applied_read_scope(&p, &r, &pi, &ri));
		read_driver_mode = 0; read_driver_calls = 0;
		origin_log_enabled = true; cluster_trace_normal_stop = enabled;
		CtrcBatch.active = true;
		CtrcBatch.remaining[CTRC_SCAN_RECEIPT] = CtrcShared->receipt_entries;
		locks[enabled] = sleepable_acquisitions;
		UT_ASSERT(!read_driver_next());
		locks[enabled] = sleepable_acquisitions - locks[enabled];
		remaining[enabled] = CtrcBatch.remaining[CTRC_SCAN_RECEIPT];
		MemSet(&CtrcBatch, 0, sizeof(CtrcBatch));
		final_p[enabled] = ctrc_participant_entries()[pi];
		final_r[enabled] = ctrc_receipt_entries()[ri];
		UT_ASSERT_EQ(memcmp(&final_p[enabled], &p, sizeof(p)), 0);
		UT_ASSERT_EQ(memcmp(&final_r[enabled], &r, sizeof(r)), 0);
		UT_ASSERT_EQ(cleaner_log_count, enabled);
		UT_ASSERT_EQ(read_scope_entered, read_scope_left);
	}
	UT_ASSERT_EQ(memcmp(&final_p[0], &final_p[1], sizeof(final_p[0])), 0);
	UT_ASSERT_EQ(memcmp(&final_r[0], &final_r[1], sizeof(final_r[0])), 0);
	UT_ASSERT_EQ(locks[0], locks[1]);
	UT_ASSERT_EQ(remaining[0], remaining[1]);
}

UT_TEST(test_cleaner_observation_selector_first_rejection_is_an_actual_visit)
{
	ClusterCtrcParticipantEntry p, out_p;
	ClusterCtrcReceipt r, out_r;
	uint64 pi, ri, out_pi, out_ri;
	char expected[96];
	reset_fixture();
	UT_ASSERT(seed_applied_read_scope(&p, &r, &pi, &ri));
	ctrc_participant_entries()[pi].state = CTRC_PARTICIPANT_OPEN;
	ctrc_participant_entries()[pi].applied_count = 0;
	ctrc_participant_entries()[pi].grant_generation++;
	p = ctrc_participant_entries()[pi];
	origin_log_enabled = cluster_trace_normal_stop = true;
	UT_ASSERT(!ctrc_cleaner_next_applied_receipt(&out_p, &out_r, &out_pi, &out_ri));
	UT_ASSERT_EQ(cleaner_log_count, 1);
	UT_ASSERT(strstr(cleaner_last_log, "selected=0 first_failed=selector.participant_state ") != NULL);
	snprintf(expected, sizeof(expected), "scan_visited=" UINT64_FORMAT " ", CtrcShared->receipt_entries);
	UT_ASSERT(strstr(cleaner_last_log, expected) != NULL);
	snprintf(expected, sizeof(expected), "receipt_index=" UINT64_FORMAT " ", ri);
	UT_ASSERT(strstr(cleaner_last_log, expected) != NULL);
	UT_ASSERT_EQ(out_pi, UINT64_MAX); UT_ASSERT_EQ(out_ri, UINT64_MAX);
	UT_ASSERT_EQ(memcmp(&p, &ctrc_participant_entries()[pi], sizeof(p)), 0);
	UT_ASSERT_EQ(memcmp(&r, &ctrc_receipt_entries()[ri], sizeof(r)), 0);
	UT_ASSERT_EQ(read_scope_entered, 0); UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_cleaner_observation_late_key_survives_bucket_collisions)
{
	ClusterCtrcParticipantEntry p;
	ClusterCtrcReceipt r;
	uint64 pi, ri;
	bool eviction_seen = false;
	reset_fixture();
	UT_ASSERT(seed_applied_read_scope(&p, &r, &pi, &ri));
	read_driver_mode = 0; read_driver_calls = 0;
	origin_log_enabled = cluster_trace_normal_stop = true;
	for (unsigned i = 0; i < 80; i++) {
		const char *counter;
		p.key.xid++; r.key = p.key; r.target.itl_xid = p.key.xid;
		ctrc_participant_entries()[pi] = p; ctrc_receipt_entries()[ri] = r;
		read_scope_entered = read_scope_left = 0;
		UT_ASSERT(!read_driver_next());
		UT_ASSERT_EQ(cleaner_log_count, i + 1);
		UT_ASSERT(strstr(cleaner_last_log, "sample_kind=detail ") != NULL);
		counter = strstr(cleaner_last_log, "bucket_evictions=");
		UT_ASSERT(counter != NULL);
		if (counter != NULL && strtoull(counter + strlen("bucket_evictions="), NULL, 10) != 0)
			eviction_seen = true;
	}
	UT_ASSERT(eviction_seen);
	printf("# collision-observation %s\n", cleaner_last_log);
#ifdef CLUSTER_CTRC_CLEANER_OBSERVATION_PRESENT
	printf("# cleaner-observation-storage buckets=%zu candidates=%zu current=%zu scan=%zu touched=%zu\n",
		sizeof(CtrcCleanerBuckets), sizeof(CtrcCleanerCandidates), sizeof(CtrcCleanerObservation),
		sizeof(CtrcCleanerScan), sizeof(CtrcCleanerTouched));
#endif
}

UT_TEST(test_cleaner_observation_unsafe_gap_and_log_error_do_not_leak_scope)
{
	ClusterCtrcParticipantEntry p;
	ClusterCtrcReceipt r;
	uint64 pi, ri;
	volatile bool caught = false;
	reset_fixture();
	UT_ASSERT(seed_applied_read_scope(&p, &r, &pi, &ri));
	origin_log_enabled = cluster_trace_normal_stop = true;
	ctrc_cleaner_observation_begin(&p, &r, pi, ri);
	ctrc_cleaner_observation_leave(0, false, true);
	CritSectionCount = 1;
	ctrc_cleaner_observation_emit(false);
	CritSectionCount = 0;
	UT_ASSERT_EQ(cleaner_log_count, 0);
	read_driver_mode = 1; read_driver_calls = 0;
	origin_log_throw = true;
	PG_TRY(); { (void)read_driver_next(); }
	PG_CATCH(); { caught = true; }
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(read_scope_entered, read_scope_left);
	UT_ASSERT(!CtrcReadScope.active);
	origin_log_throw = false;
	read_scope_entered = read_scope_left = 0;
	UT_ASSERT(read_driver_next());
	UT_ASSERT(strstr(cleaner_last_log, "unsafe_dropped=1 ") != NULL);
	UT_ASSERT_EQ(held_count, 0);
}

/* Missing counters, global-progress confusion, ERROR counting and reading
 * worker0 instead of the executing worker must all fail these tests. */
UT_TEST(test_no_progress_counts_only_normally_completed_local_passes)
{
	ClusterCtrcNoProgressStats stats = { 0 };
	bool caught = false;

	reset_fixture();
	driver_other_progress = true;
	driver_interrupt = false;
	driver_final_reason = -1;
	UT_ASSERT(!ctrc_fixture_run_pass());
	UT_ASSERT(cluster_ctrc_no_progress_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.by_reason[CTRC_CLEANER_REASON_NONE], 0);
	UT_ASSERT(bind_test_worker(0));
	UT_ASSERT(!ctrc_fixture_run_pass());
	UT_ASSERT(cluster_ctrc_no_progress_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.by_reason[CTRC_CLEANER_REASON_NONE], 1);
	UT_ASSERT_EQ(CtrcLocalProgress, 0);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS), 1);
	seed_origin(0, 0);
	UT_ASSERT(ctrc_fixture_run_pass());
	UT_ASSERT(cluster_ctrc_no_progress_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.by_reason[CTRC_CLEANER_REASON_NONE], 1);
	driver_interrupt = true;
	PG_TRY();
	{
		(void)ctrc_fixture_run_pass();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(CtrcLocalProgress, 1);
	UT_ASSERT(cluster_ctrc_no_progress_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.by_reason[CTRC_CLEANER_REASON_NONE], 1);
	UT_ASSERT_EQ(CtrcLocalPasses, 2);
	UT_ASSERT_EQ(CtrcBatch.active, false);
	UT_ASSERT_EQ(held_count, 0);
	driver_interrupt = driver_other_progress = false;
}

UT_TEST(test_no_progress_uses_executing_workers_original_final_reason)
{
	ClusterCtrcNoProgressStats stats = { 0 };

	reset_fixture();
	cluster_ctrc_cleaner_reason_set(CTRC_CLEANER_REASON_RESOURCE_X);
	UT_ASSERT(bind_test_worker(1));
	for (int reason = 0; reason < CTRC_CLEANER_REASON_COUNT; reason++) {
		driver_final_reason = reason;
		UT_ASSERT(!ctrc_fixture_run_pass());
		UT_ASSERT(cluster_ctrc_no_progress_stats_snapshot(&stats));
		for (int i = 0; i < CTRC_CLEANER_REASON_COUNT; i++)
			UT_ASSERT_EQ(stats.by_reason[i], i <= reason ? 1 : 0);
		UT_ASSERT_EQ(cluster_ctrc_cleaner_reason_get(), CTRC_CLEANER_REASON_RESOURCE_X);
	}
	driver_final_reason = CTRC_CLEANER_REASON_PARTICIPANT_ACK;
	UT_ASSERT(!ctrc_fixture_run_pass());
	UT_ASSERT(cluster_ctrc_no_progress_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.by_reason[CTRC_CLEANER_REASON_PARTICIPANT_ACK], 2);
	driver_final_reason = -1;
}

UT_TEST(test_no_progress_snapshot_preserves_unavailable_zero_and_attach_lifetime)
{
	ClusterCtrcNoProgressStats stats, before;
	ClusterCtrcSharedHeader *saved;
	int saved_node = cluster_node_id;

	reset_fixture();
	cluster_node_id = 3;
	memset(&stats, 0xa5, sizeof(stats));
	UT_ASSERT(cluster_ctrc_no_progress_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.origin_node_id, 3);
	for (int i = 0; i < CTRC_CLEANER_REASON_COUNT; i++)
		UT_ASSERT_EQ(stats.by_reason[i], 0);
#ifdef CLUSTER_CTRC_NO_PROGRESS_STATS_V1
	pg_atomic_write_u64(&CtrcShared->cleaner_no_progress[CTRC_CLEANER_REASON_NONE], UINT64_MAX);
	pg_atomic_write_u64(&CtrcShared->cleaner_no_progress[CTRC_CLEANER_REASON_BLOCKED],
						UINT64_C(9223372036854775809));
#endif
	test_shmem_attach = true;
	cluster_ctrc_shmem_init();
	test_shmem_attach = false;
	UT_ASSERT(cluster_ctrc_no_progress_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.by_reason[CTRC_CLEANER_REASON_NONE], UINT64_MAX);
	UT_ASSERT_EQ(stats.by_reason[CTRC_CLEANER_REASON_BLOCKED], UINT64_C(9223372036854775809));
	memset(&stats, 0xa5, sizeof(stats));
	memcpy(&before, &stats, sizeof(before));
	UT_ASSERT(!cluster_ctrc_no_progress_stats_snapshot(NULL));
	cluster_node_id = -1;
	UT_ASSERT(!cluster_ctrc_no_progress_stats_snapshot(&stats));
	UT_ASSERT(memcmp(&stats, &before, sizeof(stats)) == 0);
	cluster_node_id = CLUSTER_CTRC_MAX_PARTICIPANTS;
	UT_ASSERT(!cluster_ctrc_no_progress_stats_snapshot(&stats));
	UT_ASSERT(memcmp(&stats, &before, sizeof(stats)) == 0);
	cluster_node_id = 0;
	UT_ASSERT(bind_test_worker(0));
	saved = CtrcShared;
	CtrcShared = NULL;
	UT_ASSERT(!ctrc_fixture_run_pass());
	UT_ASSERT(!cluster_ctrc_no_progress_stats_snapshot(&stats));
	UT_ASSERT(memcmp(&stats, &before, sizeof(stats)) == 0);
	CtrcShared = saved;
	CtrcShared->magic = 0;
	UT_ASSERT(!cluster_ctrc_no_progress_stats_snapshot(&stats));
	UT_ASSERT(memcmp(&stats, &before, sizeof(stats)) == 0);
	CtrcShared->magic = CLUSTER_CTRC_SHMEM_MAGIC;
	cluster_node_id = saved_node;
}

/* The original physical block0 durability boundary is assumed here, as in
 * the existing shared notification tests; no disk durability is certified. */
static void
completion_prepare_original_origin(unsigned index, ClusterCtrcCloseDispatch *dispatch)
{
	ClusterCtrcOriginCertificateSnapshot certificate;
	ClusterCtrcOriginEntry *origin;
	uint64 participant_index, receipt_index;

	UT_ASSERT(seed_frozen_certificate(index, dispatch, &participant_index, &receipt_index));
	origin = &ctrc_origin_entries()[index];
	UT_ASSERT(cluster_ctrc_origin_arm_close_entry(origin, 0, 501 + index));
	UT_ASSERT(cluster_ctrc_origin_ack_land_shared(
		501 + index, &ctrc_participant_ack_entries()[participant_index]));
	LWLockAcquire(&CtrcShared->origin_lock, LW_EXCLUSIVE);
	(void)ctrc_origin_dispatchable_locked(origin);
	UT_ASSERT(ctrc_origin_certificate_snapshot_index_locked(index, &certificate));
	LWLockRelease(&CtrcShared->origin_lock);
	UT_ASSERT(ctrc_origin_certificate_commit_shared(&certificate));
	UT_ASSERT(cluster_ctrc_origin_arm_certificate_entry(origin, 0, dispatch->request_id));
}

UT_TEST(test_completion_count_requires_final_origin_notification_and_is_not_progress)
{
	ClusterCtrcCompletionStats stats = { 0 };
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcSealReplyResult result;

	reset_fixture();
	completion_prepare_original_origin(0, &dispatch);
	UT_ASSERT(cluster_ctrc_stat_get(CTRC_STAT_SEMANTIC_PROGRESS) > 0);
	UT_ASSERT(cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.real_completion_count, 0);
	UT_ASSERT_EQ(ctrc_origin_entries()[0].state, CTRC_ORIGIN_RELEASE_PROVEN);
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &result));
	UT_ASSERT_EQ(result, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
	UT_ASSERT(cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.real_completion_count, 0);
	UT_ASSERT(
		!cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id + 1, 0, result));
	UT_ASSERT(cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.real_completion_count, 0);
	UT_ASSERT(cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id, 0, result));
	UT_ASSERT(cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.real_completion_count, 1);
	UT_ASSERT(ctrc_bytes_zero(&ctrc_origin_entries()[0], sizeof(ClusterCtrcOriginEntry)));
	UT_ASSERT(!cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id, 0, result));
	UT_ASSERT(cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.real_completion_count, 1);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_completion_count_covers_original_batch_and_zero_touch_retirement_once)
{
	ClusterCtrcCompletionStats stats = { 0 };
	ClusterCtrcCloseDispatch dispatches[2];
	ClusterCtrcSealReplyResult results[2];
	ClusterCtrcOriginCertificateSnapshot certificate;
	ClusterCtrcOriginEntry *empty_touch;

	reset_fixture();
	for (unsigned i = 0; i < 2; i++)
		completion_prepare_original_origin(i, &dispatches[i]);
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(dispatches, 2, results));
	UT_ASSERT(cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.real_completion_count, 0);
	UT_ASSERT(cluster_ctrc_origin_note_local_certificate_batch_shared(dispatches, results, 2));
	UT_ASSERT(cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.real_completion_count, 2);
	UT_ASSERT(cluster_ctrc_origin_note_local_certificate_batch_shared(dispatches, results, 2));
	UT_ASSERT(cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.real_completion_count, 2);
	empty_touch = seed_origin(2, 0);
	LWLockAcquire(&CtrcShared->origin_lock, LW_EXCLUSIVE);
	(void)ctrc_origin_dispatchable_locked(empty_touch);
	UT_ASSERT(ctrc_origin_certificate_snapshot_index_locked(2, &certificate));
	LWLockRelease(&CtrcShared->origin_lock);
	UT_ASSERT(ctrc_origin_certificate_commit_shared(&certificate));
	UT_ASSERT(cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.real_completion_count, 3);
	UT_ASSERT(!ctrc_origin_certificate_commit_shared(&certificate));
	LWLockAcquire(&CtrcShared->origin_lock, LW_EXCLUSIVE);
	UT_ASSERT(!ctrc_origin_release_reclaim_locked(2));
	UT_ASSERT(!ctrc_origin_release_reclaim_locked(CtrcShared->origin_key_entries));
	LWLockRelease(&CtrcShared->origin_lock);
	UT_ASSERT(cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.real_completion_count, 3);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_completion_snapshot_preserves_unavailable_zero_origin_and_attach_counts)
{
	ClusterCtrcCompletionStats stats, before;
	ClusterCtrcSharedHeader *saved;
	int saved_node = cluster_node_id;

	reset_fixture();
	cluster_node_id = 3;
	memset(&stats, 0xa5, sizeof(stats));
	UT_ASSERT(cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.origin_node_id, 3);
	UT_ASSERT_EQ(stats.real_completion_count, 0);
#ifdef CLUSTER_CTRC_COMPLETION_STATS_V1
	pg_atomic_write_u64(&CtrcShared->real_completion_count, UINT64_MAX);
#endif
	test_shmem_attach = true;
	cluster_ctrc_shmem_init();
	test_shmem_attach = false;
	UT_ASSERT(cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT_EQ(stats.real_completion_count, UINT64_MAX);
	memset(&stats, 0xa5, sizeof(stats));
	memcpy(&before, &stats, sizeof(stats));
	UT_ASSERT(!cluster_ctrc_completion_stats_snapshot(NULL));
	cluster_node_id = -1;
	UT_ASSERT(!cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT(memcmp(&stats, &before, sizeof(stats)) == 0);
	cluster_node_id = CLUSTER_CTRC_MAX_PARTICIPANTS;
	UT_ASSERT(!cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT(memcmp(&stats, &before, sizeof(stats)) == 0);
	cluster_node_id = 0;
	saved = CtrcShared;
	CtrcShared = NULL;
	UT_ASSERT(!cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT(memcmp(&stats, &before, sizeof(stats)) == 0);
	CtrcShared = saved;
	CtrcShared->magic = 0;
	UT_ASSERT(!cluster_ctrc_completion_stats_snapshot(&stats));
	UT_ASSERT(memcmp(&stats, &before, sizeof(stats)) == 0);
	CtrcShared->magic = CLUSTER_CTRC_SHMEM_MAGIC;
	cluster_node_id = saved_node;
}

/* On the parent, still execute the original real snapshot; absent new
 * diagnostic fields mean unavailable rather than a fabricated count. */
static bool
publisher_read_actual_snapshot(uint64 *count, int32 *origin)
{
	ClusterCtrcDebugSnapshot snapshot;

	if (!cluster_ctrc_debug_snapshot(&snapshot))
		return false;
#ifdef CLUSTER_CTRC_PUBLISHER_STATS_V1
	if (snapshot.publisher_stats_available) {
		*count = snapshot.publisher_pending_count;
		*origin = snapshot.publisher_origin_node_id;
		return true;
	}
#endif
	return false;
}

UT_TEST(test_publisher_gauge_observes_original_certifying_until_shared_handoff)
{
	ClusterCtrcOriginEntry *first, *second;
	ClusterCtrcOriginEntry before;
	ClusterCtrcOriginCertificateSnapshot certificate;
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcDebugSnapshot old;
	uint64 count = UINT64_MAX;
	int32 origin = -1;

	reset_fixture();
	UT_ASSERT(publisher_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT_EQ(origin, 0);
	first = seed_origin(0, 0);
	UT_ASSERT(publisher_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 0);
	LWLockAcquire(&CtrcShared->origin_lock, LW_EXCLUSIVE);
	(void)ctrc_origin_dispatchable_locked(first);
	LWLockRelease(&CtrcShared->origin_lock);
	UT_ASSERT(publisher_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 1);
	/* RELEASE_PROVEN still awaits notifications, but its original shared
	 * publication handoff has completed. Disk durability is a boundary. */
	completion_prepare_original_origin(1, &dispatch);
	UT_ASSERT(publisher_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT(cluster_ctrc_debug_snapshot(&old));
	UT_ASSERT_EQ(old.origin_release_proven, 1);
	second = seed_origin(2, 0);
	LWLockAcquire(&CtrcShared->origin_lock, LW_EXCLUSIVE);
	(void)ctrc_origin_dispatchable_locked(second);
	LWLockRelease(&CtrcShared->origin_lock);
	before = *second;
	UT_ASSERT(publisher_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 2);
	UT_ASSERT(memcmp(second, &before, sizeof(before)) == 0);
	first->state = CTRC_ORIGIN_BLOCKED;
	UT_ASSERT(publisher_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 1);
	LWLockAcquire(&CtrcShared->origin_lock, LW_EXCLUSIVE);
	UT_ASSERT(ctrc_origin_certificate_snapshot_index_locked(2, &certificate));
	LWLockRelease(&CtrcShared->origin_lock);
	UT_ASSERT(ctrc_origin_certificate_commit_shared(&certificate));
	UT_ASSERT(publisher_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT(cluster_ctrc_debug_snapshot(&old));
	UT_ASSERT_EQ(old.origin_release_proven, 1);
	UT_ASSERT_EQ(old.origin_blocked, 1);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_publisher_gauge_availability_preserves_original_snapshot_contract)
{
	ClusterCtrcDebugSnapshot snapshot;
	ClusterCtrcSharedHeader *saved;
	uint64 count = UINT64_MAX;
	int32 origin = -1;
	int saved_node = cluster_node_id;

	reset_fixture();
	printf("# publisher_snapshot_bytes=%zu\n", sizeof(ClusterCtrcDebugSnapshot));
	cluster_node_id = 3;
	UT_ASSERT(publisher_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT_EQ(origin, 3);
	for (int i = 0; i < 2; i++) {
		cluster_node_id = i == 0 ? -1 : CLUSTER_CTRC_MAX_PARTICIPANTS;
		count = UINT64_MAX;
		origin = -1;
		UT_ASSERT(cluster_ctrc_debug_snapshot(&snapshot));
		UT_ASSERT(!publisher_read_actual_snapshot(&count, &origin));
		UT_ASSERT_EQ(count, UINT64_MAX);
		UT_ASSERT_EQ(origin, -1);
	}
	cluster_node_id = 0;
	pg_atomic_write_u32(&CtrcShared->test_barrier_phase, CTRC_TEST_BARRIER_COUNT);
	UT_ASSERT(!publisher_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, UINT64_MAX);
	UT_ASSERT_EQ(origin, -1);
	pg_atomic_write_u32(&CtrcShared->test_barrier_phase, CTRC_TEST_BARRIER_NONE);
	saved = CtrcShared;
	CtrcShared = NULL;
	UT_ASSERT(!publisher_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, UINT64_MAX);
	UT_ASSERT_EQ(origin, -1);
	CtrcShared = saved;
	cluster_node_id = saved_node;
	UT_ASSERT_EQ(held_count, 0);
}

static bool
unsettled_read_actual_snapshot(uint64 *count, int32 *origin)
{
	ClusterCtrcDebugSnapshot snapshot;

	if (!cluster_ctrc_debug_snapshot(&snapshot))
		return false;
#ifdef CLUSTER_CTRC_UNSETTLED_STATS_V1
	if (snapshot.unsettled_stats_available) {
		*count = snapshot.unsettled_count;
		*origin = snapshot.unsettled_origin_node_id;
		return true;
	}
#endif
	return false;
}

UT_TEST(test_unsettled_gauge_keeps_shared_responsibilities_until_original_retirement)
{
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcSealReplyResult result;
	ClusterCtrcOriginEntry before;
	uint64 count = UINT64_MAX;
	int32 origin = -1;

	reset_fixture();
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 0);
	/* Uses the original shared handoff and ACK-frozen receipt producer;
	 * the independent physical block0 durability boundary is assumed. */
	completion_prepare_original_origin(0, &dispatch);
	before = ctrc_origin_entries()[0];
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 3);
	UT_ASSERT_EQ(origin, 0);
	UT_ASSERT(memcmp(&before, &ctrc_origin_entries()[0], sizeof(before)) == 0);
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &result));
	UT_ASSERT_EQ(result, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT_EQ(ctrc_origin_entries()[0].state, CTRC_ORIGIN_RELEASE_PROVEN);
	UT_ASSERT(cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id, 0, result));
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT(!cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id, 0, result));
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_unsettled_gauge_retains_reservations_phases_and_opaque_occupancy)
{
	static const uint8 origin_states[] = { CTRC_ORIGIN_OPEN,	   CTRC_ORIGIN_SEALING,
										   CTRC_ORIGIN_SEALED,	   CTRC_ORIGIN_CLEANING,
										   CTRC_ORIGIN_CERTIFYING, CTRC_ORIGIN_RELEASE_PROVEN,
										   CTRC_ORIGIN_BLOCKED,	   UINT8_MAX,
										   CTRC_ORIGIN_EMPTY };
	static const uint8 participant_states[]
		= { CTRC_PARTICIPANT_OPEN,		CTRC_PARTICIPANT_CLOSED_DRAINING,
			CTRC_PARTICIPANT_ACK_READY, CTRC_PARTICIPANT_ACK_FROZEN,
			CTRC_PARTICIPANT_BLOCKED,	UINT8_MAX };
	static const uint32 receipt_states[] = { CTRC_RECEIPT_PREPARED,	   CTRC_RECEIPT_APPLIED,
											 CTRC_RECEIPT_CLEANED,	   CTRC_RECEIPT_CANCELLED,
											 CTRC_RECEIPT_ACK_FROZEN,  CTRC_RECEIPT_BLOCKED,
											 CTRC_RECEIPT_RETARGETING, UINT32_MAX };
	ClusterCtrcOriginReservation reservation;
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginEntry *entry;
	ClusterCtrcParticipantEntry *participant;
	ClusterCtrcReceipt *receipt;
	uint64 count = UINT64_MAX;
	int32 origin = -1;

	reset_fixture();
	key = fresh_origin_key();
	test_my_proc.xid = key.xid;
	test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
						U64FromFullTransactionId(test_top_full));
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
				 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	UT_ASSERT_EQ(ctrc_origin_entries()[0].state, CTRC_ORIGIN_EMPTY);
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT(cluster_ctrc_origin_cancel_pre_bind(&reservation));
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 0);
	entry = seed_origin(0, 0);
	for (unsigned i = 0; i < lengthof(origin_states); i++) {
		entry->state = origin_states[i];
		UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
		UT_ASSERT_EQ(count, 1);
	}
	MemSet(entry, 0, sizeof(*entry));
	participant = &ctrc_participant_entries()[0];
	for (unsigned i = 0; i < lengthof(participant_states); i++) {
		participant->state = participant_states[i];
		UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
		UT_ASSERT_EQ(count, 1);
	}
	participant->state = CTRC_PARTICIPANT_EMPTY;
	participant->key.xid = FirstNormalTransactionId;
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 1);
	MemSet(participant, 0, sizeof(*participant));
	receipt = &ctrc_receipt_entries()[0];
	for (unsigned i = 0; i < lengthof(receipt_states); i++) {
		receipt->state = receipt_states[i];
		UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
		UT_ASSERT_EQ(count, 1);
	}
	receipt->state = CTRC_RECEIPT_FREE;
	ctrc_receipt_probe_states()[0] = CTRC_RECEIPT_PROBE_OCCUPIED;
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 1);
	ctrc_receipt_probe_states()[0] = UINT8_MAX;
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 1);
	ctrc_receipt_probe_states()[0] = CTRC_RECEIPT_PROBE_TOMBSTONE;
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 0);
	ctrc_receipt_probe_states()[0] = CTRC_RECEIPT_PROBE_EMPTY;
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_unsettled_gauge_availability_requires_original_snapshot_success)
{
	ClusterCtrcDebugSnapshot snapshot;
	ClusterCtrcSharedHeader *saved;
	uint64 count = UINT64_MAX;
	int32 origin = -1;
	int saved_node = cluster_node_id;

	reset_fixture();
	printf("# unsettled_snapshot_bytes=%zu shared_header=%zu shared_region=" UINT64_FORMAT "\n",
		   sizeof(snapshot), sizeof(*CtrcShared), CtrcShared->total_bytes);
	cluster_node_id = 3;
	UT_ASSERT(unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT_EQ(origin, 3);
	for (int i = 0; i < 2; i++) {
		cluster_node_id = i == 0 ? -1 : CLUSTER_CTRC_MAX_PARTICIPANTS;
		count = UINT64_MAX;
		origin = -1;
		UT_ASSERT(cluster_ctrc_debug_snapshot(&snapshot));
		UT_ASSERT(!unsettled_read_actual_snapshot(&count, &origin));
		UT_ASSERT_EQ(count, UINT64_MAX);
		UT_ASSERT_EQ(origin, -1);
	}
	cluster_node_id = 0;
	pg_atomic_write_u32(&CtrcShared->test_barrier_phase, CTRC_TEST_BARRIER_COUNT);
	UT_ASSERT(!unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, UINT64_MAX);
	UT_ASSERT_EQ(origin, -1);
	pg_atomic_write_u32(&CtrcShared->test_barrier_phase, CTRC_TEST_BARRIER_NONE);
	saved = CtrcShared;
	CtrcShared = NULL;
	UT_ASSERT(!unsettled_read_actual_snapshot(&count, &origin));
	UT_ASSERT_EQ(count, UINT64_MAX);
	UT_ASSERT_EQ(origin, -1);
	CtrcShared = saved;
	cluster_node_id = saved_node;
	UT_ASSERT_EQ(held_count, 0);
}

/* The parent still executes its real snapshot. Missing age metadata is
 * unavailable; it is never synthesized from a pending-worker hint. */
static bool
oldest_read_actual_snapshot(uint64 *age, uint64 *count, int32 *origin)
{
	ClusterCtrcDebugSnapshot snapshot;

	if (!cluster_ctrc_debug_snapshot(&snapshot))
		return false;
#ifdef CLUSTER_CTRC_UNSETTLED_AGE_STATS_V1
	if (snapshot.unsettled_stats_available && snapshot.oldest_unsettled_age_available) {
		*age = snapshot.oldest_unsettled_age_ms;
		*count = snapshot.unsettled_count;
		*origin = snapshot.unsettled_origin_node_id;
		return true;
	}
#endif
	return false;
}

UT_TEST(test_oldest_age_keeps_reservation_start_until_cancel_or_original_retirement)
{
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginReservation reservation, duplicate;
	ClusterCtrcOriginEntry before;
	uint64 age = UINT64_MAX, count = UINT64_MAX;
	uint32 grant;
	int32 origin = -1;

	reset_fixture();
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 0);
	UT_ASSERT_EQ(count, 0);
	key = fresh_origin_key();
	test_my_proc.xid = key.xid;
	test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
						U64FromFullTransactionId(test_top_full));
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
				 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	test_now_us = UINT64_C(4000999);
	before = ctrc_origin_entries()[0];
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 3000);
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT_EQ(origin, 0);
	UT_ASSERT_EQ(memcmp(&before, &ctrc_origin_entries()[0], sizeof(before)), 0);
	UT_ASSERT(cluster_ctrc_origin_cancel_pre_bind(&reservation));
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 0);
	UT_ASSERT_EQ(count, 0);

	test_now_us = UINT64_C(6000000);
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
				 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	test_now_us = UINT64_C(7000000);
	UT_ASSERT(cluster_ctrc_origin_open_reserved(&reservation, &grant));
	test_now_us = UINT64_C(9000000);
	before = ctrc_origin_entries()[0];
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &duplicate),
				 CLUSTER_CTRC_ORIGIN_RESERVED_EXISTING_OPEN);
	UT_ASSERT_EQ(memcmp(&before, &ctrc_origin_entries()[0], sizeof(before)), 0);
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 3000);
	ctrc_origin_entries()[0].state = CTRC_ORIGIN_BLOCKED;
	test_now_us = UINT64_C(10000000);
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 4000);
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_oldest_age_observes_each_domain_and_never_turns_missing_birth_into_zero)
{
	ClusterCtrcOriginEntry *entry;
	ClusterCtrcReceiptHandle receipt, duplicate;
	ClusterCtrcDebugSnapshot snapshot;
	uint64 age = UINT64_MAX, count = UINT64_MAX;
	int32 origin = -1;

	reset_fixture();
	entry = seed_origin(0, 1);
	test_now_us = UINT64_C(3000000);
	UT_ASSERT_EQ(prepare_fixture_receipt(entry, 801, &receipt), CLUSTER_CTRC_PREPARE_READY);
	test_now_us = UINT64_C(5000000);
	UT_ASSERT_EQ(prepare_fixture_receipt(entry, 801, &duplicate), CLUSTER_CTRC_PREPARE_DUPLICATE);
	test_now_us = UINT64_C(8000000);
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 7000);
	UT_ASSERT_EQ(count, 3);
	/* Materialized per-domain observation inputs, not legal lifecycle steps
 * or an orphan-reclamation proof. The real retirement path is below. */
	MemSet(entry, 0, sizeof(*entry));
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 5000);
	UT_ASSERT_EQ(count, 2);
	MemSet(receipt.participant, 0, sizeof(*receipt.participant));
	receipt.receipt->state = CTRC_RECEIPT_BLOCKED;
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 5000);
	UT_ASSERT_EQ(count, 1);

	for (unsigned domain = 0; domain < 3; domain++) {
#ifdef CLUSTER_CTRC_UNSETTLED_AGE_STATS_V1
		uint64 *born;
#endif

		reset_fixture();
		entry = seed_origin(0, 1);
		UT_ASSERT_EQ(prepare_fixture_receipt(entry, 802, &receipt), CLUSTER_CTRC_PREPARE_READY);
		test_now_us = UINT64_C(8000000);
		UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
#ifdef CLUSTER_CTRC_UNSETTLED_AGE_STATS_V1
		born = domain == 0	 ? &entry->diagnostic_born_us
			   : domain == 1 ? &receipt.participant->diagnostic_born_us
							 : &receipt.receipt->diagnostic_born_us;

		*born = 0;
#endif
		age = count = UINT64_MAX;
		origin = -1;
		UT_ASSERT(!oldest_read_actual_snapshot(&age, &count, &origin));
		UT_ASSERT_EQ(age, UINT64_MAX);
		UT_ASSERT_EQ(count, UINT64_MAX);
		UT_ASSERT_EQ(origin, -1);
		UT_ASSERT(cluster_ctrc_debug_snapshot(&snapshot));
		UT_ASSERT(snapshot.unsettled_stats_available);
		UT_ASSERT_EQ(snapshot.unsettled_count, 3);
#ifdef CLUSTER_CTRC_UNSETTLED_AGE_STATS_V1
		*born = UINT64_C(9000000);
#endif
		UT_ASSERT(!oldest_read_actual_snapshot(&age, &count, &origin));
		UT_ASSERT_EQ(age, UINT64_MAX);
	}
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_oldest_age_keeps_real_certificate_tail_and_zero_receipt_close)
{
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcSealReplyResult result;
	ClusterCtrcOriginEntry model;
	uint64 age = UINT64_MAX, count = UINT64_MAX, participant_index;
	int32 origin = -1;

	reset_fixture();
	completion_prepare_original_origin(0, &dispatch);
	test_now_us = UINT64_C(7000000);
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 6000);
	UT_ASSERT_EQ(count, 3);
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &result));
	UT_ASSERT_EQ(result, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
	test_now_us = UINT64_C(8000000);
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 7000);
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT(cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id, 0, result));
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 0);
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT(!cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id, 0, result));

	reset_fixture();
	model = *seed_origin(1, 1);
	MemSet(&ctrc_origin_entries()[1], 0, sizeof(model));
	UT_ASSERT(ctrc_participant_index(&model.key, 0, &participant_index));
	test_now_us = UINT64_C(3000000);
	/* Invoke the real empty-participant CLOSE producer under its original
 * lock. The incoming wire/admission and remote origin are boundaries. */
	ctrc_participant_locks_acquire(ctrc_participant_lock_mask(participant_index));
	UT_ASSERT_EQ(cluster_ctrc_participant_close_or_tombstone(
					 &ctrc_participant_entries()[participant_index], &model.key, &model.touched[0],
					 model.grant_generation, model.seal_generation),
				 CLUSTER_CTRC_CLOSE_ACK_READY);
	ctrc_participant_locks_release(ctrc_participant_lock_mask(participant_index));
	test_now_us = UINT64_C(9000000);
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 6000);
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_oldest_age_requires_original_snapshot_clock_and_layout)
{
	ClusterCtrcSharedHeader *saved;
	ClusterCtrcDebugSnapshot snapshot;
	uint64 age = UINT64_MAX, count = UINT64_MAX;
	int32 origin = -1;
	int saved_node = cluster_node_id;

	reset_fixture();
	cluster_node_id = 3;
	UT_ASSERT(oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT_EQ(age, 0);
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT_EQ(origin, 3);
	printf("# age_layout origin=%zu participant=%zu receipt=%zu snapshot=%zu region=" UINT64_FORMAT
		   "\n",
		   sizeof(ClusterCtrcOriginEntry), sizeof(ClusterCtrcParticipantEntry),
		   sizeof(ClusterCtrcReceipt), sizeof(snapshot), CtrcShared->total_bytes);
	for (unsigned fault = 0; fault < 7; fault++) {
		age = count = UINT64_MAX;
		origin = -1;
		saved = CtrcShared;
		if (fault == 0)
			cluster_node_id = -1;
		else if (fault == 1)
			cluster_node_id = CLUSTER_CTRC_MAX_PARTICIPANTS;
		else if (fault == 2)
			CtrcShared = NULL;
		else if (fault == 3)
			CtrcShared->version--;
		else if (fault == 4)
			CtrcShared->total_bytes--;
		else if (fault == 5)
			pg_atomic_write_u32(&CtrcShared->test_barrier_phase, CTRC_TEST_BARRIER_COUNT);
		else
			test_now_us = 0;
		UT_ASSERT(!oldest_read_actual_snapshot(&age, &count, &origin));
		UT_ASSERT_EQ(age, UINT64_MAX);
		UT_ASSERT_EQ(count, UINT64_MAX);
		UT_ASSERT_EQ(origin, -1);
		CtrcShared = saved;
		if (fault == 3)
			CtrcShared->version++;
		if (fault == 4)
			CtrcShared->total_bytes++;
		pg_atomic_write_u32(&CtrcShared->test_barrier_phase, CTRC_TEST_BARRIER_NONE);
		cluster_node_id = 3;
		test_now_us = UINT64_C(1000000);
	}
	cluster_node_id = 0;
	test_now_us = 0;
	(void)seed_origin(0, 0);
	test_now_us = UINT64_C(8000000);
	UT_ASSERT(!oldest_read_actual_snapshot(&age, &count, &origin));
	UT_ASSERT(cluster_ctrc_debug_snapshot(&snapshot));
	UT_ASSERT(snapshot.unsettled_stats_available);
	UT_ASSERT_EQ(snapshot.unsettled_count, 1);
	cluster_node_id = saved_node;
	UT_ASSERT_EQ(held_count, 0);
}

static ClusterUndoCapacityChangeFence *capacity_test_fence;
static unsigned capacity_test_wakeups;

static void
capacity_test_wakeup_observer(void)
{
	uint64 sequence;

	UT_ASSERT_EQ(pg_atomic_read_u64(&capacity_test_fence->inflight_writers), 1);
	UT_ASSERT(!cluster_undo_capacity_change_sample(&sequence));
	capacity_test_wakeups++;
}

UT_TEST(test_capacity_fence_receipt_apply_cancel_and_reclaim_use_original_producers)
{
	ClusterUndoCapacityChangeFence fence;
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcTargetV1 target;
	ClusterCtrcApplyToken token;
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcSealReplyResult reply;
	uint64 sequence, participant_index, receipt_index;

	reset_fixture();
	origin = seed_origin(0, 1);
	cluster_undo_capacity_fence_init(&fence);
	cluster_undo_capacity_fence_attach(&fence);
	UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 81, &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(!cluster_undo_capacity_change_current(sequence));
	UT_ASSERT_EQ(pg_atomic_read_u64(&fence.change_sequence), sequence + 2);
	target = handle.receipt->target;
	target.kind = CTRC_TARGET_EXACT_ITL_SLOT;
	target.itl_xid = origin->key.xid;
	target.itl_class = 1;
	target.itl_slot_wrap = 1;
	target.uba[0] = 1;
	target.planned_predecessor_sha256[0] = 1;
	target.planned_successor_sha256[0] = 2;
	UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	UT_ASSERT_EQ(cluster_ctrc_receipt_apply_shared(&handle, &target, &token),
				 CLUSTER_CTRC_APPLY_APPLIED);
	UT_ASSERT(!cluster_undo_capacity_change_current(sequence));
	UT_ASSERT_EQ(pg_atomic_read_u64(&fence.change_sequence), sequence + 2);
	UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	UT_ASSERT_EQ(cluster_ctrc_receipt_apply_shared(&handle, &target, &token),
				 CLUSTER_CTRC_APPLY_APPLIED);
	UT_ASSERT(!cluster_ctrc_receipt_cancel_shared(&handle));
	UT_ASSERT(cluster_undo_capacity_change_current(sequence));
	cluster_undo_capacity_fence_attach(NULL);

	reset_fixture();
	origin = seed_origin(0, 1);
	UT_ASSERT_EQ(prepare_fixture_receipt(origin, 81, &handle), CLUSTER_CTRC_PREPARE_READY);
	cluster_undo_capacity_fence_attach(&fence);
	capacity_test_fence = &fence;
	capacity_test_wakeups = 0;
	wakeup_hook = capacity_test_wakeup_observer;
	UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	UT_ASSERT(cluster_ctrc_receipt_cancel_shared(&handle));
	UT_ASSERT(!cluster_undo_capacity_change_current(sequence));
	UT_ASSERT_EQ(capacity_test_wakeups, 1);
	UT_ASSERT_EQ(pg_atomic_read_u64(&fence.inflight_writers), 0);
	UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	UT_ASSERT(!cluster_ctrc_receipt_cancel_shared(&handle));
	UT_ASSERT(cluster_undo_capacity_change_current(sequence));
	wakeup_hook = NULL;
	cluster_undo_capacity_fence_attach(NULL);

	reset_fixture();
	UT_ASSERT(seed_frozen_certificate(0, &dispatch, &participant_index, &receipt_index));
	cluster_undo_capacity_fence_attach(&fence);
	UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &reply));
	UT_ASSERT_EQ(reply, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
	UT_ASSERT(!cluster_undo_capacity_change_current(sequence));
	UT_ASSERT_EQ(pg_atomic_read_u64(&fence.change_sequence), sequence + 2);
	UT_ASSERT_EQ(pg_atomic_read_u64(&fence.inflight_writers), 0);
	UT_ASSERT(ctrc_bytes_zero(&ctrc_participant_entries()[participant_index],
							  sizeof(ClusterCtrcParticipantEntry)));
	UT_ASSERT(ctrc_bytes_zero(&ctrc_receipt_entries()[receipt_index], sizeof(ClusterCtrcReceipt)));
	cluster_undo_capacity_fence_attach(NULL);
}

UT_TEST(test_capacity_fence_empty_selector_exception_retires_lazy_scope)
{
	ClusterUndoCapacityChangeFence fence;
	ClusterCtrcTxnKeyV1 key;
	uint64 sequence;
	volatile bool caught = false;

	reset_fixture();
	cluster_undo_capacity_fence_init(&fence);
	cluster_undo_capacity_fence_attach(&fence);
	UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	InterruptPending = 1;
	PG_TRY();
	{
		(void)cluster_ctrc_origin_next_open_shared(&key);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	InterruptPending = 0;
	UT_ASSERT(caught);
	UT_ASSERT(cluster_undo_capacity_change_current(sequence));
	UT_ASSERT_EQ(pg_atomic_read_u64(&fence.inflight_writers), 0);
	UT_ASSERT_EQ(held_count, 0);
	/* Attach asserts no leaked process-local scope after siglongjmp. */
	cluster_undo_capacity_fence_attach(NULL);
}

/* The production reservation/OPEN/CANCEL producers invalidate the same fence
 * sampled by capacity readers. Empty selectors and private preflight copies
 * must leave an otherwise current observation intact. */
UT_TEST(test_capacity_fence_tracks_actual_origin_producers_only)
{
	ClusterUndoCapacityChangeFence fence;
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginReservation reservation;
	ClusterCtrcOriginEntry private_origin = { 0 };
	uint64 sequence;
	uint32 grant;

	reset_fixture();
	cluster_undo_capacity_fence_init(&fence);
	cluster_undo_capacity_fence_attach(&fence);
	key = fresh_origin_key();
	test_my_proc.xid = key.xid;
	test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
						U64FromFullTransactionId(test_top_full));
	UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
				 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	UT_ASSERT(!cluster_undo_capacity_change_current(sequence));
	UT_ASSERT_EQ(pg_atomic_read_u64(&fence.inflight_writers), 0);
	UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	UT_ASSERT(cluster_ctrc_origin_open_reserved(&reservation, &grant));
	UT_ASSERT(!cluster_undo_capacity_change_current(sequence));
	UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	UT_ASSERT(cluster_ctrc_origin_open_reserved(&reservation, &grant));
	UT_ASSERT(cluster_undo_capacity_change_current(sequence));
	/* A raw private entry is never a shared producer, even nested inside an
	 * actual outer writer's lazy scope. */
	{
		bool entered = cluster_undo_capacity_write_scope_begin();
		UT_ASSERT_EQ(cluster_ctrc_origin_open_active(&private_origin, &key, 7),
					 CLUSTER_CTRC_ORIGIN_OPENED);
		cluster_undo_capacity_write_scope_end(entered);
	}
	UT_ASSERT(cluster_undo_capacity_change_current(sequence));
	cluster_undo_capacity_fence_attach(NULL);

	reset_fixture();
	cluster_undo_capacity_fence_attach(&fence);
	UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	UT_ASSERT(!cluster_ctrc_origin_next_open_shared(&key));
	UT_ASSERT(cluster_undo_capacity_change_current(sequence));
	key = fresh_origin_key();
	test_my_proc.xid = key.xid;
	test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
						U64FromFullTransactionId(test_top_full));
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
				 CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	UT_ASSERT(cluster_ctrc_origin_cancel_pre_bind(&reservation));
	UT_ASSERT(!cluster_undo_capacity_change_current(sequence));
	UT_ASSERT_EQ(pg_atomic_read_u64(&fence.inflight_writers), 0);
	cluster_undo_capacity_fence_attach(NULL);
}


/* Keep executor headers after the product include so instr_time uses the
 * fixture clock_gettime boundary established above. */
#include "funcapi.h"

/* The SQL row sink and allocation are leaves; shared snapshots, complete
 * dump_ctrc and its numeric formatters below are the original product bodies. */
static struct {
	char key[128];
	char value[128];
} ctrc_display_rows[256];
static char ctrc_display_formats[256][128];
static unsigned ctrc_display_count, ctrc_display_format_count;

char *
psprintf(const char *format, ...)
{
	char *result;
	va_list args;
	int size;

	UT_ASSERT(ctrc_display_format_count < lengthof(ctrc_display_formats));
	if (ctrc_display_format_count >= lengthof(ctrc_display_formats))
		return (char *)"";
	result = ctrc_display_formats[ctrc_display_format_count++];
	va_start(args, format);
	size = vsnprintf(result, sizeof(ctrc_display_formats[0]), format, args);
	va_end(args);
	UT_ASSERT(size >= 0 && size < (int)sizeof(ctrc_display_formats[0]));
	return result;
}

static void
emit_row(ReturnSetInfo *rsinfo, const char *category, const char *key, const char *value)
{
	UT_ASSERT(rsinfo == NULL);
	UT_ASSERT_STR_EQ(category, "ctrc");
	UT_ASSERT_EQ(held_count, 0);
	UT_ASSERT(ctrc_display_count < lengthof(ctrc_display_rows));
	if (ctrc_display_count >= lengthof(ctrc_display_rows))
		return;
	UT_ASSERT(strlen(key) < sizeof(ctrc_display_rows[0].key));
	UT_ASSERT(strlen(value) < sizeof(ctrc_display_rows[0].value));
	snprintf(ctrc_display_rows[ctrc_display_count].key,
			 sizeof(ctrc_display_rows[0].key), "%s", key);
	snprintf(ctrc_display_rows[ctrc_display_count++].value,
			 sizeof(ctrc_display_rows[0].value), "%s", value);
}

#include "test_cluster_ctrc_counter_display.inc"

static void
ctrc_display_dump(void)
{
	ctrc_display_count = ctrc_display_format_count = 0;
	UT_ASSERT_EQ(held_count, 0);
	dump_ctrc(NULL);
	UT_ASSERT_EQ(held_count, 0);
}

static void
ctrc_display_expect(const char *key, const char *expected)
{
	unsigned matches = 0;

	for (unsigned i = 0; i < ctrc_display_count; i++)
		if (strcmp(ctrc_display_rows[i].key, key) == 0) {
			matches++;
			if (expected != NULL)
				UT_ASSERT_STR_EQ(ctrc_display_rows[i].value, expected);
		}
	UT_ASSERT_EQ(matches, expected != NULL ? 1 : 0);
}

static const char *const ctrc_display_reasons[] = {
	"ctrc_phase_no_progress_by_reason.NONE",
	"ctrc_phase_no_progress_by_reason.PREPARED_DRAIN",
	"ctrc_phase_no_progress_by_reason.RESOURCE_X",
	"ctrc_phase_no_progress_by_reason.PAGE_REVALIDATE",
	"ctrc_phase_no_progress_by_reason.WAL_DURABILITY",
	"ctrc_phase_no_progress_by_reason.PARTICIPANT_ACK",
	"ctrc_phase_no_progress_by_reason.BLOCK0_CERTIFICATE",
	"ctrc_phase_no_progress_by_reason.BLOCKED"
};

static void
ctrc_display_availability(bool available, const char *origin)
{
	static const char *const flags[] = {
		"ctrc_completion_stats_available", "ctrc_phase_no_progress_stats_available",
		"ctrc_publisher_stats_available", "ctrc_unsettled_stats_available",
		"ctrc_oldest_unsettled_age_stats_available"
	};
	static const char *const origins[] = {
		"ctrc_completion_origin_node_id", "ctrc_phase_no_progress_origin_node_id",
		"ctrc_publisher_origin_node_id", "ctrc_unsettled_origin_node_id"
	};
	static const char *const counts[] = {
		"ctrc_real_completion_count", "ctrc_publisher_pending_count",
		"ctrc_unsettled_count", "ctrc_oldest_unsettled_age_ms"
	};

	ctrc_display_dump();
	for (unsigned i = 0; i < lengthof(flags); i++)
		ctrc_display_expect(flags[i], available ? "true" : "false");
	for (unsigned i = 0; i < lengthof(origins); i++)
		ctrc_display_expect(origins[i], available ? origin : NULL);
	for (unsigned i = 0; i < lengthof(counts); i++)
		ctrc_display_expect(counts[i], available ? "0" : NULL);
	for (unsigned i = 0; i < lengthof(ctrc_display_reasons); i++)
		ctrc_display_expect(ctrc_display_reasons[i], available ? "0" : NULL);
}

UT_TEST(test_ctrc_display_preserves_unavailable_origins_and_available_zero)
{
	static const int invalid[] = { INT_MIN, -1, 16, 17, 127, 128, INT_MAX };
	ClusterCtrcSharedHeader *saved;

	reset_fixture();
	for (int node = 0; node < 16; node++) {
		char origin[8];

		cluster_node_id = node;
		snprintf(origin, sizeof(origin), "%d", node);
		ctrc_display_availability(true, origin);
	}
	for (unsigned i = 0; i < lengthof(invalid); i++) {
		cluster_node_id = invalid[i];
		ctrc_display_availability(false, NULL);
	}
	cluster_node_id = 0;
	saved = CtrcShared;
	CtrcShared = NULL;
	ctrc_display_availability(false, NULL);
	CtrcShared = saved;
	CtrcShared->version--;
	ctrc_display_availability(false, NULL);
	CtrcShared->version++;
	ctrc_display_availability(true, "0");
}

UT_TEST(test_ctrc_display_follows_real_completion_and_unsettled_retirement)
{
	ClusterCtrcCloseDispatch dispatch;
	ClusterCtrcSealReplyResult result;

	reset_fixture();
	/* Same real shared producer as the lifecycle tests above. The physical
	 * certificate durability/native boundary remains an explicit input. */
	completion_prepare_original_origin(0, &dispatch);
	test_now_us = UINT64_C(4000000);
	ctrc_display_dump();
	ctrc_display_expect("ctrc_real_completion_count", "0");
	ctrc_display_expect("ctrc_publisher_pending_count", "0");
	ctrc_display_expect("ctrc_unsettled_count", "3");
	ctrc_display_expect("ctrc_oldest_unsettled_age_ms", "3000");
	UT_ASSERT(cluster_ctrc_participant_certificate_batch_shared(&dispatch, 1, &result));
	UT_ASSERT_EQ(result, CTRC_SEAL_REPLY_CERTIFICATE_RECLAIMED);
	ctrc_display_dump();
	ctrc_display_expect("ctrc_real_completion_count", "0");
	ctrc_display_expect("ctrc_unsettled_count", "1");
	ctrc_display_expect("ctrc_oldest_unsettled_age_ms", "3000");
	UT_ASSERT(!cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id + 1, 0, result));
	UT_ASSERT(cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id, 0, result));
	ctrc_display_dump();
	ctrc_display_expect("ctrc_real_completion_count", "1");
	ctrc_display_expect("ctrc_unsettled_count", "0");
	ctrc_display_expect("ctrc_oldest_unsettled_age_ms", "0");
	UT_ASSERT(!cluster_ctrc_origin_note_certificate_reply_shared(dispatch.request_id, 0, result));
	ctrc_display_dump();
	ctrc_display_expect("ctrc_real_completion_count", "1");
}

UT_TEST(test_ctrc_display_keeps_publisher_until_real_shared_handoff)
{
	ClusterCtrcOriginCertificateSnapshot certificate;
	ClusterCtrcOriginEntry *entry;

	reset_fixture();
	entry = seed_origin(0, 0);
	ctrc_display_dump();
	ctrc_display_expect("ctrc_publisher_pending_count", "0");
	LWLockAcquire(&CtrcShared->origin_lock, LW_EXCLUSIVE);
	(void)ctrc_origin_dispatchable_locked(entry);
	UT_ASSERT(ctrc_origin_certificate_snapshot_index_locked(0, &certificate));
	LWLockRelease(&CtrcShared->origin_lock);
	ctrc_display_dump();
	ctrc_display_expect("ctrc_publisher_pending_count", "1");
	ctrc_display_expect("ctrc_real_completion_count", "0");
	ctrc_display_expect("ctrc_unsettled_count", "1");
	UT_ASSERT(ctrc_origin_certificate_commit_shared(&certificate));
	ctrc_display_dump();
	ctrc_display_expect("ctrc_publisher_pending_count", "0");
	ctrc_display_expect("ctrc_real_completion_count", "1");
	ctrc_display_expect("ctrc_unsettled_count", "0");
}

UT_TEST(test_ctrc_display_uses_actual_pass_reasons_and_excludes_error_exit)
{
	bool caught = false;

	reset_fixture();
	UT_ASSERT(bind_test_worker(1));
	for (int reason = 0; reason < 8; reason++) {
		driver_final_reason = reason;
		UT_ASSERT(!ctrc_fixture_run_pass());
		ctrc_display_dump();
		for (unsigned i = 0; i < lengthof(ctrc_display_reasons); i++)
			ctrc_display_expect(ctrc_display_reasons[i], i <= (unsigned)reason ? "1" : "0");
	}
	driver_interrupt = true;
	PG_TRY();
	{
		(void)ctrc_fixture_run_pass();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	driver_interrupt = false;
	driver_final_reason = -1;
	UT_ASSERT(caught);
	ctrc_display_dump();
	for (unsigned i = 0; i < lengthof(ctrc_display_reasons); i++)
		ctrc_display_expect(ctrc_display_reasons[i], "1");
}

UT_TEST(test_ctrc_display_preserves_unsigned_counts_and_unknown_age)
{
	ClusterCtrcOriginEntry *entry;

	reset_fixture();
	pg_atomic_write_u64(&CtrcShared->real_completion_count, UINT64_MAX);
	pg_atomic_write_u64(&CtrcShared->cleaner_no_progress[CTRC_CLEANER_REASON_NONE],
						UINT64_C(9223372036854775809));
	ctrc_display_dump();
	ctrc_display_expect("ctrc_real_completion_count", "18446744073709551615");
	ctrc_display_expect(ctrc_display_reasons[0], "9223372036854775809");
	entry = seed_origin(0, 0);
	/* Materialized malformed diagnostic metadata, not lifecycle authority. */
	entry->diagnostic_born_us = 0;
	ctrc_display_dump();
	ctrc_display_expect("ctrc_unsettled_count", "1");
	ctrc_display_expect("ctrc_oldest_unsettled_age_stats_available", "false");
	ctrc_display_expect("ctrc_oldest_unsettled_age_ms", NULL);
	entry->diagnostic_born_us = UINT64_C(1000000);
	test_now_us = 0;
	ctrc_display_dump();
	ctrc_display_expect("ctrc_oldest_unsettled_age_stats_available", "false");
	ctrc_display_expect("ctrc_oldest_unsettled_age_ms", NULL);
	test_now_us = UINT64_C(4000999);
	ctrc_display_dump();
	ctrc_display_expect("ctrc_oldest_unsettled_age_stats_available", "true");
	ctrc_display_expect("ctrc_oldest_unsettled_age_ms", "3000");
}

/* Capture and receiver publication use the real source and shared engine.
 * The origin transport authentication and native execution are boundaries. */
UT_TEST(test_origin_fullxid_v2_foreign_receiver_retains_source)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcParticipantIdentity receiver;
	ClusterCtrcPublicationIdV1 publication;
	ClusterCtrcTargetV1 target;
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcParticipantEntry saved_participant, *participant;
	ClusterCtrcReceipt saved_receipt, *receipt;
	ClusterCtrcActiveScan scan;
	FullTransactionId original;
	uint8 bytes[144];
	uint32 grant;

	reset_fixture();
	cluster_node_id = 0;
	origin = seed_origin(0, 2);
	key = origin->key;
	receiver = origin->touched[1];
	grant = origin->grant_generation;
	original = origin->original_full_xid;
	UT_ASSERT(cluster_ctrc_origin_fullxid_capture_v2(&key, &receiver, grant, bytes));
	fixture_receipt_inputs(origin, 901, &publication, &target);
	publication.requester_node_id = receiver.node_id;
	publication.requester_boot_incarnation = receiver.boot_incarnation;
	cluster_node_id = receiver.node_id;
	UT_ASSERT_EQ(cluster_ctrc_receipt_prepare_origin_v2(&key, &receiver, grant,
		&publication, &target, bytes, sizeof(bytes), &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(FullTransactionIdEquals(handle.original_full_xid, original));
	UT_ASSERT(FullTransactionIdEquals(handle.participant->original_full_xid, original));
	UT_ASSERT_EQ(cluster_ctrc_receipt_prepare_origin_v2(&key, &receiver, grant,
		&publication, &target, bytes, sizeof(bytes), &handle), CLUSTER_CTRC_PREPARE_DUPLICATE);
	participant = handle.participant;
	receipt = handle.receipt;
	saved_participant = *participant;
	saved_receipt = *receipt;
	/* Equal raw XID cannot replace this already retained original epoch. */
	bytes[12] ^= 1;
	UT_ASSERT_EQ(cluster_ctrc_receipt_prepare_origin_v2(&key, &receiver, grant,
		&publication, &target, bytes, sizeof(bytes), &handle), CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT(memcmp(&saved_participant, participant, sizeof(saved_participant)) == 0);
	UT_ASSERT(memcmp(&saved_receipt, receipt, sizeof(saved_receipt)) == 0);
	UT_ASSERT(!handle.valid);
	/* This source-retirement interleaving is not a release certificate. */
	MemSet(origin, 0, sizeof(*origin));
	UT_ASSERT(cluster_ctrc_active_scan_begin(&scan, FullTransactionIdFromEpochAndXid(9, 10000)));
	finish_active_scan(&scan);
	UT_ASSERT_EQ(scan.status, CTRC_ACTIVE_SCAN_COMPLETE);
	UT_ASSERT_EQ(scan.unqualified_entries, 0);
	UT_ASSERT(FullTransactionIdEquals(scan.min_full, original));
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_origin_fullxid_v2_rejects_missing_or_mismatched_identity)
{
	for (unsigned fault = 0; fault < 11; fault++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcParticipantIdentity receiver;
		ClusterCtrcPublicationIdV1 publication;
		ClusterCtrcTargetV1 target;
		ClusterCtrcReceiptHandle handle;
		ClusterCtrcSharedHeader before;
		uint8 bytes[144];
		Size length = sizeof(bytes);

		reset_fixture();
		cluster_node_id = 0;
		origin = seed_origin(0, 2);
		receiver = origin->touched[1];
		UT_ASSERT(cluster_ctrc_origin_fullxid_capture_v2(&origin->key, &receiver,
			origin->grant_generation, bytes));
		fixture_receipt_inputs(origin, 902, &publication, &target);
		publication.requester_node_id = receiver.node_id;
		publication.requester_boot_incarnation = receiver.boot_incarnation;
		switch (fault) {
		case 0: bytes[0] = 1; break;
		case 1: bytes[0] = 3; break;
		case 2: bytes[2]--; break;
		case 3: length--; break;
		case 4: bytes[4] ^= 1; break;
		case 5: MemSet(bytes + 8, 0, 8); break;
		case 6: MemSet(bytes + 8, 0xff, 8); break;
		case 7: bytes[8] ^= 1; break;
		case 8: bytes[48] ^= 1; break;
		case 9: bytes[120] ^= 1; break;
		case 10: MemSet(bytes, 0, sizeof(bytes)); break;
		}
		cluster_node_id = receiver.node_id;
		before = *CtrcShared;
		UT_ASSERT_EQ(cluster_ctrc_receipt_prepare_origin_v2(&origin->key, &receiver,
			origin->grant_generation, &publication, &target, bytes, length, &handle),
			CLUSTER_CTRC_PREPARE_REFUSED);
		UT_ASSERT(memcmp(&before, CtrcShared, sizeof(before)) == 0);
		UT_ASSERT(!handle.valid);
		UT_ASSERT_EQ(held_count, 0);
	}
}

UT_TEST(test_origin_fullxid_v2_refuses_raw_only_receiver_backfill)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcParticipantIdentity receiver;
	ClusterCtrcPublicationIdV1 publication;
	ClusterCtrcTargetV1 target;
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcParticipantEntry before, *saved;
	uint8 bytes[144];

	reset_fixture();
	cluster_node_id = 0;
	origin = seed_origin(0, 2);
	receiver = origin->touched[1];
	UT_ASSERT(cluster_ctrc_origin_fullxid_capture_v2(&origin->key, &receiver,
		origin->grant_generation, bytes));
	fixture_receipt_inputs(origin, 903, &publication, &target);
	publication.requester_node_id = receiver.node_id;
	publication.requester_boot_incarnation = receiver.boot_incarnation;
	cluster_node_id = receiver.node_id;
	UT_ASSERT_EQ(cluster_ctrc_receipt_prepare_shared(&origin->key, &receiver,
		origin->grant_generation, &publication, &target, &handle), CLUSTER_CTRC_PREPARE_READY);
	UT_ASSERT(!FullTransactionIdIsValid(handle.participant->original_full_xid));
	saved = handle.participant;
	before = *saved;
	UT_ASSERT_EQ(cluster_ctrc_receipt_prepare_origin_v2(&origin->key, &receiver,
		origin->grant_generation, &publication, &target, bytes, sizeof(bytes), &handle),
		CLUSTER_CTRC_PREPARE_REFUSED);
	UT_ASSERT(memcmp(&before, saved, sizeof(before)) == 0);
	UT_ASSERT_EQ(held_count, 0);
}


UT_TEST(test_reserved_original_fullxid_is_read_only_under_original_origin_lock)
{
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcOriginReservation reservation, replay;
	ClusterCtrcOriginEntry before;
	ClusterCtrcSharedHeader header_before;
	FullTransactionId full;
	uint32 grant;
	unsigned locks, reads;

	reset_fixture();
	cluster_node_id = 0;
	key = fresh_origin_key();
	test_my_proc.xid = key.xid;
	test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
	pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
		U64FromFullTransactionId(test_top_full));
	UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
		CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
	for (unsigned phase = 0; phase < 2; phase++) {
		if (phase) {
			UT_ASSERT(cluster_ctrc_origin_open_reserved(&reservation, &grant));
			UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &replay),
				CLUSTER_CTRC_ORIGIN_RESERVED_EXISTING_OPEN);
			reservation = replay;
		}
		before = ctrc_origin_entries()[0];
		header_before = *CtrcShared;
		locks = sleepable_acquisitions;
		reads = top_full_reads;
		full = InvalidFullTransactionId;
		UT_ASSERT(cluster_ctrc_origin_reserved_full_xid(&reservation, &full));
		UT_ASSERT(FullTransactionIdEquals(full, test_top_full));
		UT_ASSERT_EQ(sleepable_acquisitions, locks + 1);
		UT_ASSERT_EQ(top_full_reads, reads);
		UT_ASSERT_EQ(held_count, 0);
		UT_ASSERT(memcmp(&before, &ctrc_origin_entries()[0], sizeof(before)) == 0);
		UT_ASSERT(memcmp(&header_before, CtrcShared, sizeof(header_before)) == 0);
	}
}

UT_TEST(test_reserved_original_fullxid_refuses_stale_and_foreign_without_mutation)
{
	for (unsigned fault = 0; fault < 14; fault++) {
		ClusterCtrcTxnKeyV1 key;
		ClusterCtrcOriginReservation reservation;
		ClusterCtrcOriginEntry before;
		ClusterCtrcSharedHeader header_before;
		FullTransactionId full = FullTransactionIdFromU64(123);

		reset_fixture();
		cluster_node_id = 0;
		key = fresh_origin_key();
		test_my_proc.xid = key.xid;
		test_top_full = FullTransactionIdFromEpochAndXid(7, key.xid);
		pg_atomic_write_u64(&test_my_proc.cluster_top_full_xid_atomic,
			U64FromFullTransactionId(test_top_full));
		UT_ASSERT_EQ(cluster_ctrc_origin_reserve_active(&key, &reservation),
			CLUSTER_CTRC_ORIGIN_RESERVED_PENDING);
		switch (fault) {
		case 0: reservation.valid = false; break;
		case 1: reservation.kind = 99; break;
		case 2: reservation.reservation_generation++; break;
		case 3: reservation.origin_index++; break;
		case 4: reservation.key.origin_boot_incarnation++; break;
		case 5: reservation.original_full_xid = FullTransactionIdFromEpochAndXid(8, key.xid); break;
		case 6: reservation.reserved8[0] = 1; break;
		case 7: ctrc_origin_entries()[0].state = CTRC_ORIGIN_BLOCKED; break;
		case 8: ctrc_origin_entries()[0].grant_generation = 1; break;
		case 9: reservation.kind = CTRC_ORIGIN_RESERVATION_EXISTING_OPEN; break;
		case 10: cluster_node_id = 1; break;
		case 11: reservation.original_full_xid = FullTransactionIdFromU64(UINT64_MAX); break;
		case 12: break; /* NULL reservation */
		case 13: break; /* NULL output */
		}
		before = ctrc_origin_entries()[0];
		header_before = *CtrcShared;
		UT_ASSERT(!cluster_ctrc_origin_reserved_full_xid(fault == 12 ? NULL : &reservation,
			fault == 13 ? NULL : &full));
		if (fault != 13) UT_ASSERT_EQ(U64FromFullTransactionId(full), 0);
		UT_ASSERT(memcmp(&before, &ctrc_origin_entries()[0], sizeof(before)) == 0);
		UT_ASSERT(memcmp(&header_before, CtrcShared, sizeof(header_before)) == 0);
		UT_ASSERT_EQ(held_count, 0);
	}
}

int
main(void)
{
	ClusterCtrcCapacity capacity;

	if (!cluster_ctrc_capacity_compute(NBuffers, MaxBackends, 4, &capacity))
		abort();
	UT_PLAN(216);
	UT_RUN(test_capacity_fence_receipt_apply_cancel_and_reclaim_use_original_producers);
	UT_RUN(test_capacity_fence_empty_selector_exception_retires_lazy_scope);
	UT_RUN(test_capacity_fence_tracks_actual_origin_producers_only);
	UT_RUN(test_bounded_pool_selectors_observe_work_after_intervening_unlock);
	UT_RUN(test_empty_bounded_pool_scan_keeps_round_robin_position);
	UT_RUN(test_empty_pool_selectors_cancel_without_retaining_shared_locks);
	UT_RUN(test_empty_dispatch_pool_scan_cancels_without_retaining_origin_lock);
	UT_RUN(test_cleaner_observation_records_actual_scope_first_failure);
	UT_RUN(test_cleaner_observation_original_driver_results_and_unwind);
	UT_RUN(test_cleaner_observation_late_key_and_receipt_have_independent_budgets);
	UT_RUN(test_cleaner_observation_disabled_and_enabled_preserve_original_bytes_and_locks);
	UT_RUN(test_cleaner_observation_unsafe_gap_and_log_error_do_not_leak_scope);
	UT_RUN(test_cleaner_observation_selector_first_rejection_is_an_actual_visit);
	UT_RUN(test_cleaner_observation_late_key_survives_bucket_collisions);
	UT_RUN(test_participant_stop_trace_exception_releases_only_observation_owner);
	UT_RUN(test_participant_stop_trace_reports_prepared_and_applied_pending);
	UT_RUN(test_participant_stop_trace_distinguishes_nonempty_ack_wait_and_frozen_reply);
	UT_RUN(test_participant_stop_trace_exposes_frozen_ack_identity_refusal);
	UT_RUN(test_participant_stop_trace_ack_first_failure_is_not_overwritten);
	UT_RUN(test_participant_stop_trace_toggle_preserves_original_shared_effects);
	UT_RUN(test_participant_stop_trace_unsafe_context_suppresses_output);

	UT_RUN(test_native_zero_denial_is_gated_and_preserves_original_shared_owner);
	UT_RUN(test_shared_exact_zero_binds_original_handle_target_and_generation);
	UT_RUN(test_shared_failed_cas_and_later_equality_never_produce_zero);
	UT_RUN(test_receipt_observed_identity_refusal_precedes_chain_blocking);
	UT_RUN(test_receipt_original_identity_refusal_precedes_chain_blocking);
	UT_RUN(test_prepare_path_namespace_precedes_input_and_resets_output);
	UT_RUN(test_prepare_path_input_precedes_journal_exhaustion);
	UT_RUN(test_prepare_path_chain_precedes_locator_and_keeps_blocked_state);
	UT_RUN(test_prepare_path_object_existing_keeps_refusal_race_and_duplicate);
	UT_RUN(test_prepare_path_table_ready_duplicate_and_refusals);
	UT_RUN(test_table_path_input_short_circuits_participant_and_publication);
	UT_RUN(test_table_path_participant_refusal_precedes_publication);
	UT_RUN(test_table_path_publication_refusal_keeps_original_participant_open);
	UT_RUN(test_table_path_dirty_or_malformed_probe_keeps_bytes_and_blocks);
	UT_RUN(test_table_path_duplicate_conflict_does_not_publish_again);
	UT_RUN(test_table_path_sequence_capacity_and_tombstone_probe_order);
	UT_RUN(test_table_path_null_observer_preserves_original_table_effects);
	UT_RUN(test_prepare_path_null_observer_preserves_exact_shared_effects);
	UT_RUN(test_reply_trace_off_preserves_ack);
	UT_RUN(test_reply_trace_ack_landing_is_original_locked_transition);
	UT_RUN(test_reply_trace_duplicate_is_not_new_progress);
	UT_RUN(test_reply_trace_refusal_does_not_become_ack);
	UT_RUN(test_reply_trace_pending_close_is_not_ack);
	UT_RUN(test_reply_trace_certificate_reclaim_keeps_before_identity);
	UT_RUN(test_reply_trace_unsafe_context_is_gap_not_log);
	UT_RUN(test_reply_trace_log_error_does_not_undo_ack_or_hold_lock);

	UT_RUN(test_origin_dispatch_trace_off_keeps_original_batch_effects);
	UT_RUN(test_origin_dispatch_trace_exact_row_is_passive_and_constant_scope);
	UT_RUN(test_origin_dispatch_trace_busy_is_unknown_without_wait_or_write);
	UT_RUN(test_origin_dispatch_trace_unsafe_gaps_do_not_touch_registry);
	UT_RUN(test_origin_dispatch_trace_reused_key_is_not_bound_to_old_dispatch);
	UT_RUN(test_origin_dispatch_trace_driver_returns_after_real_pending_landing);
	UT_RUN(test_origin_dispatch_trace_log_error_keeps_shared_owner_and_clears_hints);
	UT_RUN(test_origin_dispatch_trace_detached_and_bad_namespace_stay_unknown);

	UT_RUN(test_receipt_observation_exact_prepare_is_read_only);
	UT_RUN(test_receipt_observation_real_cancel_keeps_publication_binding);
	UT_RUN(test_receipt_observation_duplicate_keeps_same_shared_sequence);
	UT_RUN(test_receipt_observation_stale_or_foreign_handle_never_borrows_state);
	UT_RUN(test_receipt_observation_busy_locks_return_unknown_without_wait);
	UT_RUN(test_receipt_observation_critical_or_held_lock_does_not_acquire);
	UT_RUN(test_receipt_observation_does_not_turn_sample_into_apply_authority);
	UT_RUN(test_receipt_observation_unattached_or_invalid_output_stays_unknown);

	printf("# CTRC header_bytes=%zu total_bytes=%zu\n", sizeof(ClusterCtrcSharedHeader),
		   capacity.total_bytes);
	UT_RUN(test_origin_reserve_requires_published_local_top_protection);
	UT_RUN(test_origin_reserve_requires_same_published_original_fullxid);
	UT_RUN(test_origin_reserve_protected_pending_can_cancel);
	UT_RUN(test_origin_reserve_open_replay_requires_live_original_protection);
	UT_RUN(test_origin_open_replay_refuses_missing_or_conflicting_original_fullxid);
	UT_RUN(test_origin_open_reserved_refuses_original_identity_drift);
	UT_RUN(test_origin_open_reserved_refuses_invalid_handle_identity);
	UT_RUN(test_origin_reserved_cleanup_refuses_original_identity_drift);
	UT_RUN(test_origin_open_reserved_keeps_protected_original_identity);
	UT_RUN(test_new_seals_do_not_starve_old_pending);
	UT_RUN(test_pending_participant_does_not_starve_peer);
	UT_RUN(test_duplicate_pending_is_accepted_without_wakeup);
	UT_RUN(test_uncorrelated_reply_cannot_progress);
	UT_RUN(test_batch_is_bounded_oldest_first_and_fair);
	UT_RUN(test_batch_hint_rechecks_current_identity);
	UT_RUN(test_scan_budget_prevents_same_pending_item_revisit);
	UT_RUN(test_observed_age_resets_without_releasing_authority);
	UT_RUN(test_participant_duplicate_pending_does_not_wake);
	UT_RUN(test_real_ack_and_certificate_consumers_are_idempotent);
	UT_RUN(test_receipt_and_ack_scans_do_not_retry_retained_entries);
	UT_RUN(test_certificate_scan_bounds_unpublished_candidates);
	UT_RUN(test_shared_prepare_journal_uses_sleepable_exclusion);
	UT_RUN(test_shared_prepare_isolates_participant_shards);
	UT_RUN(test_ack_copy_is_indexed_and_pool_read_only);
	UT_RUN(test_shared_pool_capacity_is_not_a_per_shard_quota);
	UT_RUN(test_prepare_does_not_overwrite_a_corrupt_empty_locator);
	UT_RUN(test_nonempty_ack_copy_and_freeze_use_sleepable_exclusion);
	UT_RUN(test_stale_ack_snapshot_releases_without_publication);
	UT_RUN(test_receipt_drift_retains_bytes_and_blocks_ack);
	UT_RUN(test_sleepable_header_requires_exact_layout_and_tranches);
	UT_RUN(test_reclaim_batch_validates_table_once_for_eight_keys);
	UT_RUN(test_reclaim_batch_bad_key_retains_its_whole_set_only);
	UT_RUN(test_reclaim_batch_all_empty_bytes_guard_before_any_delete);
	UT_RUN(test_reclaim_batch_duplicate_and_missing_member_retain_exactly);
	UT_RUN(test_zero_bytes_exact_at_every_offset_and_protected_end);
	UT_RUN(test_reclaim_empty_range_preserves_failed_and_collapses_success);
	UT_RUN(test_shared_certificate_batch_uses_one_real_validation);
	UT_RUN(test_shared_certificate_batch_identity_and_receipt_faults_are_isolated);
	UT_RUN(test_shared_certificate_global_corruption_and_alias_never_partially_clear);
	UT_RUN(test_shared_reclaim_validates_read_only_and_clears_locators);
	UT_RUN(test_shared_whole_pool_reclaim_and_old_handle_replay);
	UT_RUN(test_shared_reclaim_rejects_incomplete_cyclic_and_stale_locators);
	UT_RUN(test_reclaim_upgrade_preserves_other_key_prepare_and_reclaim);
	UT_RUN(test_reclaim_error_before_write_keeps_exact_set);
	UT_RUN(test_ack_batch_keeps_independent_copies_and_complete_final_census);
	UT_RUN(test_real_ack_driver_shares_scans_and_keeps_durability_and_barrier);
	UT_RUN(test_real_ack_driver_independent_capture_and_final_drift_retain_one_key);
	UT_RUN(test_real_ack_driver_exception_and_allocation_failure_never_publish);
	UT_RUN(test_ack_batch_final_count_summary_and_identity_faults_are_isolated);
	UT_RUN(test_cleaner_dispatch_has_one_canonical_segment_owner);
	UT_RUN(test_ack_scan_does_not_advance_foreign_shard);
	UT_RUN(test_worker_binding_and_bad_keys_never_change_ownership);
	UT_RUN(test_open_and_certificate_scans_preserve_foreign_bytes);
	UT_RUN(test_receipt_and_ack_select_only_canonical_worker);
	UT_RUN(test_foreign_progress_and_observations_cannot_drive_local_work);
	UT_RUN(test_actual_driver_ignores_other_progress_and_clears_error_batch);
	UT_RUN(test_normal_stop_uninitialized_and_empty_observation);
	UT_RUN(test_normal_stop_reserved_origin_is_not_empty);
	UT_RUN(test_normal_stop_origin_phases_and_invalid_override_pending);
	UT_RUN(test_normal_stop_live_receipts_and_corrupt_links_are_never_ready);
	UT_RUN(test_normal_stop_requires_actual_certificate_notification_reclaim);
	UT_RUN(test_normal_stop_cleaner_idle_is_local_ownership_not_progress);
	UT_RUN(test_normal_stop_new_close_tombstone_is_not_retained_completion);
	UT_RUN(test_normal_stop_close_validation_and_local_caller_are_not_service_admission);
	UT_RUN(test_original_cleaner_scope_binds_one_receipt_and_its_space_read);
	UT_RUN(test_cleaner_scope_rejects_wrong_owner_and_receipt_drift);
	UT_RUN(test_cleaner_scope_current_is_local_and_expires_with_original_attempt);
	UT_RUN(test_original_cleaner_driver_expires_read_scope_on_return_error_and_refusal);
	UT_RUN(test_concurrent_original_discharge_does_not_end_running_cleaner_attempt);
	UT_RUN(test_local_receipt_refuses_missing_or_aliased_origin_protection);
	UT_RUN(test_local_origin_protection_spans_receipt_and_handle_publication);
	UT_RUN(test_local_receipt_rechecks_origin_after_journal_allocation);
	UT_RUN(test_local_receipt_keeps_inflight_grant_until_participant_close);
	UT_RUN(test_remote_origin_receipt_does_not_require_local_origin_row);
	UT_RUN(test_object_fence_refuses_new_receipt_without_publishing_participant);
	UT_RUN(test_object_fence_retains_exact_duplicate_and_original_cancel);
	UT_RUN(test_object_receipt_gate_does_not_change_private_or_other_tier);
	UT_RUN(test_active_scan_covers_fixed_arrays_in_bounded_slices);
	UT_RUN(test_active_scan_keeps_reserved_and_all_unretired_origin_states);
	UT_RUN(test_active_scan_keeps_participants_outside_worker_zero_shard);
	UT_RUN(test_active_scan_busy_lock_retains_exact_position_and_minimum);
	UT_RUN(test_active_scan_corrupt_empty_entry_invalidates_sample);
	UT_RUN(test_active_scan_fresh_begin_discards_previous_partial_sample);
	UT_RUN(test_active_scan_uses_original_origin_identity_after_pgproc_exit);
	UT_RUN(test_local_receipt_does_not_backfill_older_unknown_receipts);
	UT_RUN(test_local_receipt_hands_original_identity_to_retained_participant);
	UT_RUN(test_receipt_known_handle_identity_conflict_cannot_cancel);
	UT_RUN(test_receipt_known_handle_identity_conflict_cannot_apply);
	UT_RUN(test_receipt_unknown_handle_remains_unknown_after_later_exact_local_source);
	UT_RUN(test_local_receipt_refuses_conflicting_retained_original_identity);
	UT_RUN(test_receipt_never_guesses_missing_or_foreign_original_identity);
	UT_RUN(test_active_scan_refuses_malformed_known_participant_identity);
	UT_RUN(test_active_scan_refuses_unknown_or_mismatched_origin_fullxid);
	UT_RUN(test_active_scan_participant_widens_old_epoch_and_rejects_unrepresentable_xids);
	UT_RUN(test_active_scan_counts_raw_only_identity_coverage);
	UT_RUN(test_original_cancelled_producer_retains_fullxid_until_final_certificate_reply);
	UT_RUN(test_original_applied_producer_retains_fullxid_until_final_certificate_reply);
	UT_RUN(test_active_scan_source_matches_original_not_reference_epoch);
	UT_RUN(test_active_scan_source_mismatch_retains_original_minimum);
	UT_RUN(test_active_scan_unknown_and_foreign_source_count_once);
	UT_RUN(test_active_scan_foreign_origin_uses_original_cohort_member);
	UT_RUN(test_active_scan_missing_source_refuses_before_shared_locks);
	UT_RUN(test_late_unknown_receipt_invalidates_scanned_identity_coverage);
	UT_RUN(test_late_unknown_close_tombstone_invalidates_scanned_identity_coverage);
	UT_RUN(test_exact_local_receipt_handoff_keeps_original_scan_progress);
	UT_RUN(test_existing_unknown_receipt_duplicate_does_not_restart_scan);
	UT_RUN(test_complete_scan_registration_cut_revoked_and_recaptured);
	UT_RUN(test_unknown_registration_sequence_saturates_without_changing_prepare);
	UT_RUN(test_unknown_registration_zero_and_absent_source_never_current);
	UT_RUN(test_last_slice_registration_cannot_publish_complete_old_cut);
	UT_RUN(test_native_source_exit_keeps_cancelled_receipt_and_certificate_retention);
	UT_RUN(test_native_source_exit_keeps_applied_receipt_and_certificate_retention);
	UT_RUN(test_native_group_exit_keeps_cancelled_receipt_and_certificate_retention);
	UT_RUN(test_native_group_exit_keeps_applied_receipt_and_certificate_retention);
	UT_RUN(test_original_worker_publication_keeps_cancelled_native_source_retention);
	UT_RUN(test_original_worker_publication_keeps_applied_group_source_retention);
	UT_RUN(test_multi_member_group_cancel_keeps_original_retention_through_wakeup);
	UT_RUN(test_multi_member_group_applied_keeps_original_retention_through_wakeup);
	UT_RUN(test_prepared_cancel_keeps_original_shared_retention_after_native_removal);
	UT_RUN(test_prepared_applied_keeps_original_shared_retention_after_native_removal);
	UT_RUN(test_reused_native_slot_cancel_retains_old_fullxid_after_same_raw_publication);
	UT_RUN(test_reused_native_slot_applied_retains_old_fullxid_after_same_raw_publication);
	UT_RUN(test_same_pid_worker_respawn_cancel_restarts_scan_with_shared_retention);
	UT_RUN(test_same_pid_worker_respawn_applied_restarts_scan_with_shared_retention);
	UT_RUN(test_actual_worker_active_pass_keeps_old_shared_fullxid_across_slices);
	UT_RUN(test_actual_worker_active_pass_restarts_after_original_lease_refusal);
	UT_RUN(test_actual_worker_active_pass_restarts_after_original_source_refusal);
	UT_RUN(test_actual_worker_active_pass_does_not_sample_native_without_source);
	UT_RUN(test_no_progress_counts_only_normally_completed_local_passes);
	UT_RUN(test_no_progress_uses_executing_workers_original_final_reason);
	UT_RUN(test_no_progress_snapshot_preserves_unavailable_zero_and_attach_lifetime);
	UT_RUN(test_completion_count_requires_final_origin_notification_and_is_not_progress);
	UT_RUN(test_completion_count_covers_original_batch_and_zero_touch_retirement_once);
	UT_RUN(test_completion_snapshot_preserves_unavailable_zero_origin_and_attach_counts);
	UT_RUN(test_publisher_gauge_observes_original_certifying_until_shared_handoff);
	UT_RUN(test_publisher_gauge_availability_preserves_original_snapshot_contract);
	UT_RUN(test_unsettled_gauge_keeps_shared_responsibilities_until_original_retirement);
	UT_RUN(test_unsettled_gauge_retains_reservations_phases_and_opaque_occupancy);
	UT_RUN(test_unsettled_gauge_availability_requires_original_snapshot_success);
	UT_RUN(test_oldest_age_keeps_reservation_start_until_cancel_or_original_retirement);
	UT_RUN(test_oldest_age_observes_each_domain_and_never_turns_missing_birth_into_zero);
	UT_RUN(test_oldest_age_keeps_real_certificate_tail_and_zero_receipt_close);
	UT_RUN(test_oldest_age_requires_original_snapshot_clock_and_layout);
	UT_RUN(test_ctrc_display_preserves_unavailable_origins_and_available_zero);
	UT_RUN(test_ctrc_display_follows_real_completion_and_unsettled_retirement);
	UT_RUN(test_ctrc_display_keeps_publisher_until_real_shared_handoff);
	UT_RUN(test_ctrc_display_uses_actual_pass_reasons_and_excludes_error_exit);
	UT_RUN(test_ctrc_display_preserves_unsigned_counts_and_unknown_age);
	UT_RUN(test_origin_fullxid_v2_foreign_receiver_retains_source);
	UT_RUN(test_origin_fullxid_v2_rejects_missing_or_mismatched_identity);
	UT_RUN(test_origin_fullxid_v2_refuses_raw_only_receiver_backfill);
	UT_RUN(test_reserved_original_fullxid_is_read_only_under_original_origin_lock);
	UT_RUN(test_reserved_original_fullxid_refuses_stale_and_foreign_without_mutation);
	free(CtrcShared);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

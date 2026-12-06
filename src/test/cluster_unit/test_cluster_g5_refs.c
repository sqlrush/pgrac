/*-------------------------------------------------------------------------
 *
 * test_cluster_g5_refs.c
 *	  Test directory references across holder retirement.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_g5_refs.c
 *
 * NOTES
 *	  The holder and retirement paths use the directory APIs directly.
 *
 *-------------------------------------------------------------------------
 */
int pcm_fixture_main(void);
#define main pcm_fixture_main
#define ConditionVariableTimedSleepWithCheck fixture_checked_delivery_sleep
#define ConditionVariableSleep fixture_delivery_sleep
#define ConditionVariableBroadcast fixture_delivery_broadcast
#define ConditionVariableTimedSleep fixture_timed_sleep
#define cluster_epoch_get_current fixture_ref_epoch
#define GetCurrentTimestamp fixture_timestamp
#define ProcessInterrupts fixture_interrupts
#include "test_cluster_pcm_lock.c"
#undef ConditionVariableTimedSleepWithCheck
#undef ConditionVariableSleep
#undef ConditionVariableBroadcast
#undef ConditionVariableTimedSleep
#undef GetCurrentTimestamp
#undef cluster_epoch_get_current
#include "cluster/cluster_pcm_wakeup.h"
#undef ProcessInterrupts
#undef main

extern ConditionVariableWaitResult ConditionVariableTimedSleepWithCheck(ConditionVariable *cv,
																		long timeout, uint32 event,
																		bool (*stop_wait)(void *),
																		void *arg);
extern void ConditionVariableSleep(ConditionVariable *cv, uint32 event);
extern void ConditionVariableBroadcast(ConditionVariable *cv);
extern bool ConditionVariableTimedSleep(ConditionVariable *cv, long ms, uint32 event);
extern TimestampTz GetCurrentTimestamp(void);
extern void ProcessInterrupts(void);
extern uint64 cluster_epoch_get_current(void);

static BufferTag capacity_holder;
static bool capacity_case, holder_released, holder_woke_waiter;
typedef enum G5CapacityCut {
	G5_RELEASE_WHILE_ENROLLED,
	G5_RELEASE_BEFORE_REGISTER,
	G5_BUFFER_DEADLINE,
	G5_TAG_LATE_RELEASE,
	G5_NATIVE_CANCEL,
	G5_BUFFER_CANNOT_SLEEP,
	G5_LAST_PIN,
	G5_LAST_TRANSPORT,
	G5_OTHER_SLOT,
	G5_X_TO_N,
	G5_GATE_FREEZE,
	G5_GATE_BLOCK,
	G5_EPOCH_CHANGE
} G5CapacityCut;
static G5CapacityCut capacity_cut;
static bool capacity_deferred, capacity_installed, cancel_pending;
static unsigned capacity_sleeps;
static TimestampTz capacity_clock;
static uint64 capacity_epoch;
static PcmEntryRef capacity_pin;
static PcmEntryTransportRef capacity_transport;
static ConditionVariable *delivery_wait_cv;
static int delivery_broadcasts;
static ConditionVariable *commit_cv;
static LWLock *commit_lock;
static unsigned commit_wakes;
static PGPROC capacity_procs[2];
static PROC_HDR capacity_proc_header;
static void (*holder_sleep_hook)(void);
static bool holder_wait_active;
static bool holder_gate_cut;
static ClusterWaitProbeReason observed_wait, observed_refusal;

void
cluster_wait_probe_report(const ClusterWaitProbeState *state, const ClusterWaitProbeReason *why)
{
	/* Pre-foundation objects pass the shorter original reason to their own
	 * sites. Only these new G5 sites carry the decision extension. */
	if (state->site != 9752 && state->site != 9783 && state->site != 7630 && state->site != 9260)
		return;
	if ((state->site == 9752 || state->site == 9260) && why->decision == CLUSTER_PCM_DECISION_WAIT)
		observed_wait = *why;
	if (why->decision == CLUSTER_PCM_DECISION_REFUSE)
		observed_refusal = *why;
}

uint64
cluster_epoch_get_current(void)
{
	return capacity_epoch != 0 ? capacity_epoch : fixture_ref_epoch();
}

TimestampTz
GetCurrentTimestamp(void)
{
	return capacity_case ? capacity_clock : fixture_timestamp();
}

void
ProcessInterrupts(void)
{
	if (cancel_pending && InterruptPending && InterruptHoldoffCount == 0) {
		cancel_pending = false;
		InterruptPending = false;
		ereport(ERROR,
				(errcode(ERRCODE_QUERY_CANCELED), errmsg("G5 backend processed query cancel")));
	}
	fixture_interrupts();
}

static void
release_capacity(void)
{
	PGPROC *reader = MyProc;

	holder_released = true;
	MyBackendId = 2;
	MyProc = &capacity_procs[1];
	my_wait_event_info = &MyProc->wait_event_info;
	if (capacity_cut == G5_X_TO_N)
		cluster_pcm_lock_downgrade(capacity_holder, PCM_LOCK_MODE_N, false);
	else
		cluster_pcm_lock_release_saved_tag_for_eviction(capacity_holder, PCM_LOCK_MODE_S);
	MyBackendId = 1;
	MyProc = reader;
	my_wait_event_info = &reader->wait_event_info;
}

void
ResetLatch(Latch *latch)
{
	UT_ASSERT(capacity_case && latch == &capacity_procs[0].procLatch);
	latch->is_set = false;
	if (capacity_cut == G5_RELEASE_BEFORE_REGISTER && !holder_released) {
		UT_ASSERT_EQ(fake_lwlock_depth, 0);
		UT_ASSERT_EQ(MyProc->wait_event_info, 0);
		release_capacity();
	}
}

int
WaitLatch(Latch *latch, int events, long ms, uint32 event)
{
	if (!capacity_case || capacity_sleeps != 0 || holder_released || fake_lwlock_depth != 0
		|| latch != &MyProc->procLatch || event != WAIT_EVENT_PCM_GRD_CAPACITY
		|| MyProc->wait_event_info != event)
		ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("invalid G5 capacity enrollment")));
	UT_ASSERT(events & WL_LATCH_SET);
	UT_ASSERT(events & WL_EXIT_ON_PM_DEATH);
	if (capacity_cut == G5_BUFFER_DEADLINE || capacity_cut == G5_LAST_PIN
		|| capacity_cut == G5_LAST_TRANSPORT || capacity_cut == G5_OTHER_SLOT) {
		UT_ASSERT(events & WL_TIMEOUT);
		UT_ASSERT_EQ(ms, capacity_cut == G5_BUFFER_DEADLINE ? 12 : 1250);
	} else
		UT_ASSERT((events & WL_TIMEOUT) == 0); /* tag-only has no retry owner */
	capacity_sleeps++;
	if (capacity_cut == G5_BUFFER_DEADLINE || capacity_cut == G5_TAG_LATE_RELEASE) {
		capacity_clock += 12001;
	}
	if (capacity_cut == G5_GATE_FREEZE || capacity_cut == G5_GATE_BLOCK
		|| capacity_cut == G5_EPOCH_CHANGE) {
		ResourceXGateSnapshot gate;
		ResourceXReconfigToken token;
		MyBackendId = 2;
		MyProc = &capacity_procs[1];
		my_wait_event_info = &MyProc->wait_event_info;
		if (capacity_cut == G5_EPOCH_CHANGE) {
			/* The epoch provider is a fixture leaf. Its production CAS
			 * paths publish using this same event-filtered PGPROC notifier. */
			capacity_epoch = 18;
			cluster_pcm_wake_gate_waiters();
		} else if (capacity_cut == G5_GATE_FREEZE)
			UT_ASSERT(cluster_resource_x_reconfig_freeze_pending(17, &token));
		else {
			UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
						 RESOURCE_X_APPLY_APPLIED);
		}
		MyBackendId = 1;
		MyProc = &capacity_procs[0];
		my_wait_event_info = &MyProc->wait_event_info;
	} else {
		release_capacity();
		if (capacity_cut == G5_LAST_PIN || capacity_cut == G5_LAST_TRANSPORT
			|| capacity_cut == G5_OTHER_SLOT) {
			unsigned before = source_drain_latch_wakes;
			PcmGrdLifecycleStats stats;
			cluster_pcm_grd_lifecycle_stats_snapshot(&stats);
			UT_ASSERT_EQ(stats.live_entries, capacity_cut == G5_OTHER_SLOT ? 2 : 1);
			MyBackendId = 2;
			MyProc = &capacity_procs[1];
			my_wait_event_info = &MyProc->wait_event_info;
			if (capacity_cut == G5_LAST_PIN || capacity_cut == G5_OTHER_SLOT) {
				UT_ASSERT(capacity_pin.pinned);
				pcm_entry_ref_release(&capacity_pin);
			} else {
				UT_ASSERT(capacity_transport.held);
				pcm_entry_transport_ref_end(&capacity_transport);
			}
			UT_ASSERT(source_drain_latch_wakes > before);
			MyBackendId = 1;
			MyProc = &capacity_procs[0];
			my_wait_event_info = &MyProc->wait_event_info;
		}
	}
	if (capacity_cut == G5_NATIVE_CANCEL) {
		InterruptPending = true;
		cancel_pending = true;
	}
	holder_woke_waiter = source_drain_woken_latch == latch && source_drain_latch_wakes >= 1;
	if (!holder_woke_waiter)
		ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED),
						errmsg("no completion event at first scheduling opportunity")));
	return holder_woke_waiter ? WL_LATCH_SET : WL_TIMEOUT;
}

void
ConditionVariableBroadcast(ConditionVariable *cv)
{
	if (cv == commit_cv) {
		UT_ASSERT(LWLockHeldByMeInMode(commit_lock, LW_EXCLUSIVE));
		commit_wakes++;
	}
	if (holder_wait_active && cv == delivery_wait_cv)
		delivery_broadcasts++;
	fixture_delivery_broadcast(cv);
}

static void
finish_delivery_at_wait(ConditionVariable *cv)
{
	if (holder_sleep_hook != NULL) {
		void (*hook)(void) = holder_sleep_hook;
		holder_sleep_hook = NULL;
		UT_ASSERT_EQ(fake_lwlock_depth, 0);
		UT_ASSERT(fake_cv_prepared);
		UT_ASSERT(cv == delivery_wait_cv);
		hook();
		if (delivery_broadcasts == 0)
			ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED),
							errmsg("exact delivery did not broadcast the enrolled CV")));
	} else if (holder_wait_active)
		ereport(ERROR,
				(errcode(ERRCODE_QUERY_CANCELED), errmsg("G5 repeated wait after delivery")));
}

void
ConditionVariableSleep(ConditionVariable *cv, uint32 event)
{
	finish_delivery_at_wait(cv);
	fixture_delivery_sleep(cv, event);
}

bool
ConditionVariableTimedSleep(ConditionVariable *cv, long ms, uint32 event)
{
	if (holder_wait_active)
		UT_ASSERT(false); /* a terminal delivery has a producer, no polling slice */
	finish_delivery_at_wait(cv);
	return fixture_timed_sleep(cv, ms, event);
}

ConditionVariableWaitResult
ConditionVariableTimedSleepWithCheck(ConditionVariable *cv, long timeout, uint32 event,
									 bool (*stop_wait)(void *), void *arg)
{
	if (!holder_wait_active)
		return fixture_checked_delivery_sleep(cv, timeout, event, stop_wait, arg);
	UT_ASSERT_EQ(timeout, -1);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_COMPATIBLE_STATE_WAIT);
	UT_ASSERT(stop_wait != NULL);
	if (holder_gate_cut) {
		ResourceXReconfigToken token;
		PGPROC *reader = MyProc;
		bool stopped;

		UT_ASSERT(cv == delivery_wait_cv && fake_cv_prepared);
		pgstat_report_wait_start(event);
		UT_ASSERT(!stop_wait(arg));
		MyProc = &capacity_procs[1];
		my_wait_event_info = &MyProc->wait_event_info;
		UT_ASSERT(cluster_resource_x_reconfig_freeze_pending(17, &token));
		MyProc = reader;
		my_wait_event_info = &reader->wait_event_info;
		UT_ASSERT_EQ(source_drain_latch_wakes, 1);
		UT_ASSERT(source_drain_woken_latch == &reader->procLatch);
		UT_ASSERT_EQ(delivery_broadcasts, 0);
		stopped = stop_wait(arg);
		pgstat_report_wait_end();
		fake_cv_sleep_count++;
		UT_ASSERT(stopped);
		return CV_WAIT_STOPPED;
	}
	if (stop_wait(arg))
		return CV_WAIT_STOPPED;
	finish_delivery_at_wait(cv);
	fixture_delivery_sleep(cv, event);
	return stop_wait(arg) ? CV_WAIT_STOPPED : CV_WAIT_SIGNALED;
}

typedef enum G5RefCall {
	G5_GRANT,
	G5_READ,
	G5_RELEASE,
	G5_UPGRADE,
	G5_DOWNGRADE,
	G5_BUFFER_READ,
	G5_OBSERVE_SELF
} G5RefCall;

/* Catch the actual product ERROR, including the PG_FINALLY in local acquire. */
static int
call_directory(G5RefCall call, BufferTag tag)
{
	bool trace = cluster_trace_tx_identity;

	memset(&observed_wait, 0, sizeof(observed_wait));
	memset(&observed_refusal, 0, sizeof(observed_refusal));
	cluster_trace_tx_identity = true;
	fake_last_sqlerrcode = 0;
	if (sigsetjmp(ut_ereport_jump, 1) == 0) {
		ut_ereport_jump_armed = true;
		switch (call) {
		case G5_GRANT:
			cluster_pcm_lock_master_grant_x_to(tag, 1, 100, (SCN)44, 71, 17);
			break;
		case G5_READ:
			cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_S);
			break;
		case G5_OBSERVE_SELF: {
			PcmLegacySelfXGrant source;

			(void)cluster_pcm_lock_observe_self_x(tag, &source);
			break;
		}
		case G5_BUFFER_READ: {
			BufferDesc buf = { 0 };

			buf.tag = tag;
			capacity_installed
				= cluster_pcm_lock_acquire_buffer(&buf, PCM_LOCK_MODE_S, &capacity_deferred);
			break;
		}
		case G5_RELEASE:
			cluster_pcm_lock_release_saved_tag_for_eviction(tag, PCM_LOCK_MODE_X);
			break;
		case G5_UPGRADE:
			cluster_pcm_lock_upgrade(tag);
			break;
		case G5_DOWNGRADE:
			cluster_pcm_lock_downgrade(tag, PCM_LOCK_MODE_S, true);
			break;
		}
		ut_ereport_jump_armed = false;
		cluster_trace_tx_identity = trace;
		return 0;
	}
	ut_ereport_jump_armed = false;
	cluster_trace_tx_identity = trace;
	return fake_last_sqlerrcode ? fake_last_sqlerrcode : ERRCODE_INTERNAL_ERROR;
}

static void
setup_directory_size(int capacity)
{
	reset_fake_pcm_runtime(capacity);
	MyBackendId = 1;
	capacity_case = holder_released = holder_woke_waiter = false;
	capacity_cut = G5_RELEASE_WHILE_ENROLLED;
	capacity_deferred = capacity_installed = cancel_pending = false;
	capacity_sleeps = 0;
	capacity_clock = 1000;
	capacity_epoch = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(17),
				 RESOURCE_X_APPLY_APPLIED);
}

static void
setup_directory(void)
{
	setup_directory_size(1);
}

static struct StopPcmEntryLayout *
entry_for(BufferTag tag)
{
	return hash_search((HTAB *)&fake_pcm_htab_token, &tag, HASH_FIND, NULL);
}

static void
assert_owner_prevents_retire(BufferTag tag, uint64 binding)
{
	PcmRetireRefusal why;

	UT_ASSERT(!pcm_entry_retire_classify_exact(&tag, binding, &why));
	UT_ASSERT_EQ(why, PCM_RETIRE_REFUSAL_PCM_MODE_NOT_N);
	UT_ASSERT(!pcm_entry_try_retire_exact(&tag, binding, PCM_RETIRE_REASON_BOUNDED_RECLAIM));
}

/* The transfer dispatcher starts with a directory X at this master. Its
 * existing binding consumes the only slot. No retirement of this X is legal. */
UT_TEST(p7630_full_directory_grants_original_x)
{
	BufferTag tag = make_tag(7630);
	uint64 binding;
	struct StopPcmEntryLayout *entry;

	setup_directory();
	cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_X);
	entry = entry_for(tag);
	UT_ASSERT_NOT_NULL(entry);
	if (!entry)
		return;
	binding = entry->binding_generation;
	assert_owner_prevents_retire(tag, binding);
	UT_ASSERT_EQ(call_directory(G5_GRANT, tag), 0);
	UT_ASSERT_EQ(entry->binding_generation, binding);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), PCM_STATE_X);
	UT_ASSERT_EQ(entry->x_holder_node, 1);
	UT_ASSERT_EQ(cluster_pcm_master_holder_node_by_tag(tag), 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->s_holders_bitmap), 0);
	UT_ASSERT_EQ(entry->pi_watermark_lsn, 100);
	UT_ASSERT_EQ(entry->pi_watermark_scn, 44);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pin_count), 0);
}

UT_TEST(p7630_missing_buffer_still_has_original_directory_x)
{
	BufferTag tag = make_tag(7630);
	PcmLegacySelfXGrant source = { 0 };
	PcmAuthoritySnapshot current;

	setup_directory();
	cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_X);
	UT_ASSERT(cluster_pcm_lock_observe_self_x(tag, &source));
	UT_ASSERT(cluster_pcm_lock_master_grant_observed_x(&source, 1, 100, 44, 71, 17));
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(tag, &current));
	UT_ASSERT_EQ(current.x_holder_node, 1);
	UT_ASSERT(!cluster_pcm_lock_master_grant_observed_x(&source, 2, 300, 99, 88, 17));
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(tag, &current));
	UT_ASSERT_EQ(current.x_holder_node, 1);
}

UT_TEST(p7630_old_copy_cannot_create_or_grant_rebound_x)
{
	BufferTag tag = make_tag(7630);
	BufferTag successor = make_tag(7631);
	PcmLegacySelfXGrant source = { 0 };
	PcmAuthoritySnapshot current;

	setup_directory();
	cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_X);
	UT_ASSERT(cluster_pcm_lock_observe_self_x(tag, &source));
	cluster_pcm_lock_release_saved_tag_for_eviction(tag, PCM_LOCK_MODE_X);
	UT_ASSERT(entry_for(tag) == NULL);
	UT_ASSERT(!cluster_pcm_lock_master_grant_observed_x(&source, 1, 100, 44, 71, 17));
	UT_ASSERT(entry_for(tag) == NULL);
	if (entry_for(tag) != NULL)
		return; /* The old writer has already made the forbidden grant. */
	cluster_pcm_lock_acquire(successor, PCM_LOCK_MODE_X);
	UT_ASSERT(!cluster_pcm_lock_master_grant_observed_x(&source, 1, 100, 44, 71, 17));
	UT_ASSERT(entry_for(tag) == NULL);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(successor, &current));
	UT_ASSERT_EQ(current.x_holder_node, 0);
	cluster_pcm_lock_release_saved_tag_for_eviction(successor, PCM_LOCK_MODE_X);
	cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_X);
	UT_ASSERT(entry_for(tag)->binding_generation != source.binding);
	UT_ASSERT(!cluster_pcm_lock_master_grant_observed_x(&source, 1, 100, 44, 71, 17));
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(tag, &current));
	UT_ASSERT_EQ(current.x_holder_node, 0);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
}

static void
exercise_last_s_grant(bool superseded)
{
	BufferTag tag = make_tag(7632);
	PcmLegacySelfXGrant source = { 0 };
	PcmAuthoritySnapshot current;

	setup_directory();
	cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_S);
	UT_ASSERT_EQ(cluster_pcm_lock_set_remote_grant_pending_x(tag, 1, 57, &source),
				 PCM_PENDING_X_RESERVE_OK);
	cluster_pcm_lock_cancel_remote_grant_pending_x(&source, 16);
	UT_ASSERT_EQ(cluster_pcm_lock_query_pending_x_requester(tag), 1);
	UT_ASSERT(cluster_pcm_lock_apply_gcs_transition(tag, PCM_TRANS_S_TO_N_INVALIDATE, 0));
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(tag, &current));
	UT_ASSERT_EQ(current.state, PCM_STATE_N);
	UT_ASSERT_EQ(current.pending_x_requester_node, 1);
	if (superseded) {
		UT_ASSERT(cluster_pcm_lock_clear_pending_x_if(tag, 1));
		/* Complete the old N binding's retirement and let another request
		 * of the same node take the same legacy mark on a new local S. */
		UT_ASSERT(
			pcm_entry_try_retire_exact(&tag, source.binding, PCM_RETIRE_REASON_BOUNDED_RECLAIM));
		cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_S);
		UT_ASSERT_EQ(cluster_pcm_lock_set_pending_x(tag, 1, 57), PCM_PENDING_X_RESERVE_OK);
		UT_ASSERT(!cluster_pcm_lock_master_grant_observed_x(&source, 1, 110, 44, 72, 17));
		cluster_pcm_lock_cancel_remote_grant_pending_x(&source, 17);
		UT_ASSERT(cluster_pcm_lock_authority_snapshot(tag, &current));
		UT_ASSERT_EQ(current.state, PCM_STATE_S);
		UT_ASSERT_EQ(current.s_holders_bitmap, 1);
		UT_ASSERT_EQ(current.pending_x_requester_node, 1);
		UT_ASSERT_EQ(current.pending_x_since_lsn, 57);
	} else {
		commit_cv = &entry_for(tag)->wait_cv;
		commit_lock = &entry_for(tag)->entry_lock.lock;
		commit_wakes = 0;
		UT_ASSERT(cluster_pcm_lock_master_grant_observed_x(&source, 1, 110, 44, 72, 17));
		UT_ASSERT_EQ(commit_wakes, 1);
		commit_cv = NULL;
		UT_ASSERT(cluster_pcm_lock_authority_snapshot(tag, &current));
		UT_ASSERT_EQ(current.state, PCM_STATE_X);
		UT_ASSERT_EQ(current.x_holder_node, 1);
		UT_ASSERT_EQ(current.pending_x_requester_node, -1);
	}
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
}

UT_TEST(p7630_data_copy_grants_after_original_last_s_revoke)
{
	exercise_last_s_grant(false);
}

UT_TEST(p7630_data_copy_cannot_clear_successor_with_same_pending_value)
{
	exercise_last_s_grant(true);
}

static void
reject_broken_registry(G5RefCall call, PcmLockMode mode, uint32 block)
{
	BufferTag tag = make_tag(block);
	struct StopPcmEntryLayout *entry;
	char *before;
	int result;

	setup_directory();
	cluster_shared_config = call == G5_READ;
	cluster_pcm_lock_acquire(tag, mode);
	entry = entry_for(tag);
	UT_ASSERT_NOT_NULL(entry);
	if (!entry)
		return;
	entry->registry_slot = UINT32_MAX; /* Deliberate corruption of an existing binding. */
	before = malloc(fake_pcm_entrysize);
	UT_ASSERT_NOT_NULL(before);
	if (!before)
		return;
	memcpy(before, entry, fake_pcm_entrysize);
	result = call_directory(call, tag);
	printf("# registry mismatch SQLSTATE=0x%x expected=0x%x\n", result, ERRCODE_DATA_CORRUPTED);
	UT_ASSERT_EQ(result, ERRCODE_DATA_CORRUPTED);
	UT_ASSERT_EQ(observed_refusal.result, RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_EQ(observed_refusal.id, call == G5_READ ? 9260 : 7630);
	UT_ASSERT_EQ(observed_refusal.actual, PCM_ENTRY_ACQUIRE_CORRUPT);
	if (call == G5_GRANT) {
		UT_ASSERT_EQ(call_directory(G5_OBSERVE_SELF, tag), ERRCODE_DATA_CORRUPTED);
		UT_ASSERT_EQ(observed_refusal.result, RESOURCE_X_APPLY_BAD_STATE);
	}
	UT_ASSERT_EQ(memcmp(before, entry, fake_pcm_entrysize), 0);
	UT_ASSERT(!cluster_pcm_lock_resource_x_gate_open_exact(17));
	UT_ASSERT_EQ(fake_cv_sleep_count, 0);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	free(before);
}

UT_TEST(p7630_broken_x_registry_rejects_grant)
{
	reject_broken_registry(G5_GRANT, PCM_LOCK_MODE_X, 7630);
}

static void
exercise_capacity(G5CapacityCut cut)
{
	BufferTag requested = make_tag(9260);
	PcmAuthoritySnapshot snapshot;
	PcmGrdLifecycleStats stats;
	int result;
	PROC_HDR *saved_header = ProcGlobal;
	PGPROC *saved_proc = MyProc;
	BackendType saved_backend = MyBackendType;
	uint32 *saved_wait = my_wait_event_info;
	int saved_timeout = cluster_gcs_reply_timeout_ms;
	uint64 binding;
	bool early = cut == G5_RELEASE_BEFORE_REGISTER;
	bool gate_cut = cut == G5_GATE_FREEZE || cut == G5_GATE_BLOCK || cut == G5_EPOCH_CHANGE;
	bool other = cut == G5_OTHER_SLOT;
	bool long_deadline = gate_cut || other || cut == G5_LAST_PIN || cut == G5_LAST_TRANSPORT;
	BufferTag survivor = make_tag(9262);

	setup_directory_size(other ? 2 : 1);
	memset(capacity_procs, 0, sizeof(capacity_procs));
	capacity_procs[0].pid = 100;
	capacity_procs[1].pid = 200;
	capacity_proc_header.allProcs = capacity_procs;
	capacity_proc_header.allProcCount = lengthof(capacity_procs);
	ProcGlobal = &capacity_proc_header;
	MyProc = &capacity_procs[1];
	my_wait_event_info = &MyProc->wait_event_info;
	MyBackendType = B_BACKEND;
	cluster_shared_config = cut != G5_X_TO_N;
	capacity_holder = make_tag(9261);
	/* Backend 2 acquired the only slot on this node. It evicts that
	 * residency while backend 1 is waiting to acquire a different tag. */
	MyBackendId = 2;
	cluster_pcm_lock_acquire(capacity_holder, cut == G5_X_TO_N ? PCM_LOCK_MODE_X : PCM_LOCK_MODE_S);
	if (other) {
		cluster_pcm_lock_acquire(survivor, PCM_LOCK_MODE_S);
		/* pcm_capacity_holder starts at registry index zero. Keep its
		 * first holder alive and release the other one instead. */
		if (entry_for(capacity_holder)->registry_slot < entry_for(survivor)->registry_slot) {
			BufferTag swap = capacity_holder;
			capacity_holder = survivor;
			survivor = swap;
		}
	}
	MyBackendId = 1;
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(capacity_holder, &snapshot));
	if (cut == G5_X_TO_N)
		UT_ASSERT_EQ(snapshot.x_holder_node, 0);
	else
		UT_ASSERT_EQ(snapshot.s_holders_bitmap, 1U << 0);
	binding = entry_for(other ? survivor : capacity_holder)->binding_generation;
	capacity_case = true;
	MyProc = &capacity_procs[0];
	my_wait_event_info = &MyProc->wait_event_info;
	source_drain_latch_wakes = 0;
	source_drain_woken_latch = NULL;
	capacity_cut = cut;
	if (other || cut == G5_LAST_PIN || cut == G5_LAST_TRANSPORT) {
		PcmEntryAcquireResult acquired;
		UT_ASSERT(pcm_entry_ref_acquire(&capacity_holder, false, &capacity_pin, &acquired));
		if (cut == G5_LAST_TRANSPORT) {
			UT_ASSERT(pcm_entry_transport_ref_begin(&capacity_pin, &capacity_transport));
			pcm_entry_ref_release(&capacity_pin);
		}
	}
	cluster_gcs_reply_timeout_ms = long_deadline ? 2000 : 100;
	/* The already active 12ms statement endpoint caps this acquisition.
	 * Clock passage and actual interrupt delivery are independent cuts. */
	fixture_statement_deadline = capacity_clock + (long_deadline ? 1250000 : 12000);
	if (cut == G5_BUFFER_CANNOT_SLEEP)
		HOLD_INTERRUPTS();
	result = call_directory(cut == G5_BUFFER_DEADLINE || cut == G5_BUFFER_CANNOT_SLEEP || other
									|| cut == G5_LAST_PIN || cut == G5_LAST_TRANSPORT
								? G5_BUFFER_READ
								: G5_READ,
							requested);
	if (cut == G5_BUFFER_CANNOT_SLEEP)
		RESUME_INTERRUPTS();
	fixture_statement_deadline = 0;
	cluster_gcs_reply_timeout_ms = saved_timeout;
	InterruptPending = false;
	capacity_case = false;
	capacity_epoch = 0;
	UT_ASSERT_EQ(MyProc->wait_event_info, 0);
	MyProc = saved_proc;
	MyBackendType = saved_backend;
	my_wait_event_info = saved_wait;
	ProcGlobal = saved_header;
	cluster_pcm_grd_lifecycle_stats_snapshot(&stats);
	printf("# reader SQLSTATE=0x%x released=%d notified=%d retries=%llu\n", result, holder_released,
		   holder_woke_waiter, (unsigned long long)stats.capacity_retry_count);
	if (long_deadline)
		UT_ASSERT_EQ(capacity_clock, 1000);
	if (gate_cut) {
		UT_ASSERT_EQ(result, ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE);
		UT_ASSERT(!holder_released && holder_woke_waiter);
		UT_ASSERT_EQ(capacity_sleeps, 1);
		UT_ASSERT_EQ(stats.live_entries, 1);
		UT_ASSERT_EQ(stats.reclaim_success_count, 0);
		UT_ASSERT(entry_for(requested) == NULL);
		return;
	}
	UT_ASSERT_EQ(result, cut == G5_NATIVE_CANCEL ? ERRCODE_QUERY_CANCELED : 0);
	if (cut == G5_BUFFER_CANNOT_SLEEP) {
		UT_ASSERT(capacity_deferred && !capacity_installed && !holder_released);
		UT_ASSERT_EQ(capacity_sleeps, 0);
		UT_ASSERT(entry_for(capacity_holder) != NULL && entry_for(requested) == NULL);
		UT_ASSERT_EQ(stats.reclaim_success_count, 0);
		return;
	}
	UT_ASSERT(holder_released);
	UT_ASSERT_EQ(holder_woke_waiter, !early);
	UT_ASSERT_EQ(capacity_sleeps, early ? 0 : 1);
	if (!early) {
		UT_ASSERT_EQ(observed_wait.decision, CLUSTER_PCM_DECISION_WAIT);
		UT_ASSERT_EQ(observed_wait.owner_generation, binding);
	}
	UT_ASSERT(entry_for(capacity_holder) == NULL);
	UT_ASSERT_EQ(capacity_deferred, cut == G5_BUFFER_DEADLINE);
	if (cut == G5_BUFFER_DEADLINE || cut == G5_NATIVE_CANCEL) {
		UT_ASSERT(!capacity_installed);
		UT_ASSERT(entry_for(requested) == NULL);
		UT_ASSERT_EQ(stats.live_entries, 0);
		UT_ASSERT_EQ(fake_lwlock_depth, 0);
		return;
	}
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(requested, &snapshot));
	UT_ASSERT_EQ(snapshot.state, PCM_STATE_S);
	UT_ASSERT_EQ(snapshot.s_holders_bitmap, 1U << 0);
	UT_ASSERT_EQ(stats.live_entries, other ? 2 : 1);
	if (other) {
		UT_ASSERT(cluster_pcm_lock_authority_snapshot(survivor, &snapshot));
		UT_ASSERT_EQ(snapshot.state, PCM_STATE_S);
		UT_ASSERT_EQ(entry_for(survivor)->binding_generation, binding);
	}
	UT_ASSERT_EQ(stats.reclaim_success_count, 1);
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_open_exact(17));
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
}

UT_TEST(p9260_holder_releases_capacity_for_local_reader)
{
	exercise_capacity(G5_RELEASE_WHILE_ENROLLED);
}

UT_TEST(p9260_retire_before_final_recheck)
{
	exercise_capacity(G5_RELEASE_BEFORE_REGISTER);
}

UT_TEST(p9260_expired_buffer_request_returns_retry_without_grant)
{
	exercise_capacity(G5_BUFFER_DEADLINE);
}

UT_TEST(p9260_tag_reader_accepts_late_retirement_without_cancel)
{
	exercise_capacity(G5_TAG_LATE_RELEASE);
}

UT_TEST(p9260_native_cancel_cleans_enrollment_without_grant)
{
	exercise_capacity(G5_NATIVE_CANCEL);
}

UT_TEST(p9260_buffer_with_interrupt_holdoff_returns_pregrant_retry)
{
	exercise_capacity(G5_BUFFER_CANNOT_SLEEP);
}

UT_TEST(p9260_epoch_change_wakes_even_if_gate_stays_open)
{
	exercise_capacity(G5_EPOCH_CHANGE);
}
UT_TEST(p9260_unrelated_witness_cannot_hide_released_slot)
{
	exercise_capacity(G5_OTHER_SLOT);
}
UT_TEST(p9260_downgrade_to_n_retires_at_commit)
{
	exercise_capacity(G5_X_TO_N);
}
UT_TEST(p9260_last_pin_wakes_current_capacity_waiter)
{
	exercise_capacity(G5_LAST_PIN);
}
UT_TEST(p9260_last_transport_wakes_current_capacity_waiter)
{
	exercise_capacity(G5_LAST_TRANSPORT);
}
UT_TEST(p9260_freeze_wakes_without_a_retirement)
{
	exercise_capacity(G5_GATE_FREEZE);
}
UT_TEST(p9260_block_wakes_without_a_retirement)
{
	exercise_capacity(G5_GATE_BLOCK);
}

/* Once the retire writer drops the directory lock the first lookup can
 * observe absence. A new read then takes a new binding with its own grant. */
UT_TEST(p9260_read_after_completed_retire_gets_new_binding)
{
	BufferTag tag = make_tag(9260);
	struct StopPcmEntryLayout *entry;
	PcmAuthoritySnapshot snapshot;
	uint64 original;

	setup_directory();
	cluster_shared_config = true;
	cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_S);
	entry = entry_for(tag);
	UT_ASSERT_NOT_NULL(entry);
	if (!entry)
		return;
	original = entry->binding_generation;
	cluster_pcm_lock_release_saved_tag_for_eviction(tag, PCM_LOCK_MODE_S);
	UT_ASSERT(entry_for(tag) == NULL);
	UT_ASSERT_EQ(call_directory(G5_READ, tag), 0);
	entry = entry_for(tag);
	UT_ASSERT_NOT_NULL(entry);
	if (!entry)
		return;
	UT_ASSERT(entry->binding_generation > original);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(tag, &snapshot));
	UT_ASSERT_EQ(snapshot.state, PCM_STATE_S);
	UT_ASSERT_EQ(snapshot.s_holders_bitmap, 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pin_count), 0);
}

UT_TEST(p9260_broken_s_registry_rejects_acquire)
{
	reject_broken_registry(G5_READ, PCM_LOCK_MODE_S, 9260);
}

/* A release, upgrade or downgrade starts with an actual holder. RETIRING
 * cannot coexist with it. Exercise the retire producer before each call. */
static void
current_holder_completes(G5RefCall call, uint32 block)
{
	BufferTag tag = make_tag(block);
	struct StopPcmEntryLayout *entry;
	PcmAuthoritySnapshot snapshot;
	uint64 original;

	setup_directory();
	cluster_pcm_lock_acquire(tag, call == G5_UPGRADE ? PCM_LOCK_MODE_S : PCM_LOCK_MODE_X);
	entry = entry_for(tag);
	UT_ASSERT_NOT_NULL(entry);
	if (!entry)
		return;
	original = entry->binding_generation;
	assert_owner_prevents_retire(tag, original);
	commit_cv = &entry->wait_cv;
	commit_lock = &entry->entry_lock.lock;
	commit_wakes = 0;
	UT_ASSERT_EQ(call_directory(call, tag), 0);
	if (call == G5_RELEASE || call == G5_DOWNGRADE)
		UT_ASSERT_EQ(commit_wakes, 1);
	commit_cv = NULL;
	if (call == G5_RELEASE) {
		UT_ASSERT(entry_for(tag) == NULL);
		UT_ASSERT_EQ(cluster_pcm_get_trans_x_to_n_release_count(), 1);
	} else {
		UT_ASSERT(cluster_pcm_lock_authority_snapshot(tag, &snapshot));
		UT_ASSERT_EQ(entry->binding_generation, original);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pin_count), 0);
		if (call == G5_UPGRADE) {
			UT_ASSERT_EQ(snapshot.state, PCM_STATE_X);
			UT_ASSERT_EQ(snapshot.x_holder_node, 0);
			UT_ASSERT_EQ(snapshot.s_holders_bitmap, 0);
		} else {
			UT_ASSERT_EQ(snapshot.state, PCM_STATE_S);
			UT_ASSERT_EQ(snapshot.x_holder_node, -1);
			UT_ASSERT_EQ(snapshot.s_holders_bitmap, 1);
			UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pi_holders_bitmap), 1);
		}
	}
	UT_ASSERT_EQ(fake_cv_sleep_count, 0);
}

/* Exercise both lookup outcomes behind a completed retirement. First the
 * binding is absent. Then the same slot and tag belong to a different owner. */
static void
retired_holder_cannot_mutate_successor(G5RefCall call, uint32 block)
{
	BufferTag tag = make_tag(block);
	PcmLockMode old = call == G5_UPGRADE ? PCM_LOCK_MODE_S : PCM_LOCK_MODE_X;
	PcmAuthoritySnapshot before, after;
	struct StopPcmEntryLayout *entry;
	uint64 original;

	setup_directory();
	cluster_pcm_lock_acquire(tag, old);
	entry = entry_for(tag);
	UT_ASSERT_NOT_NULL(entry);
	if (!entry)
		return;
	original = entry->binding_generation;
	cluster_pcm_lock_release_saved_tag_for_eviction(tag, old);
	UT_ASSERT(entry_for(tag) == NULL);
	UT_ASSERT_EQ(call_directory(call, tag), ERRCODE_DATA_CORRUPTED);
	UT_ASSERT(entry_for(tag) == NULL);

	UT_ASSERT_EQ(cluster_pcm_lock_apply_gcs_transition_result(
					 tag, old == PCM_LOCK_MODE_S ? PCM_TRANS_N_TO_S : PCM_TRANS_N_TO_X, 1),
				 PCM_GCS_TRANSITION_APPLIED);
	entry = entry_for(tag);
	UT_ASSERT_NOT_NULL(entry);
	if (!entry)
		return;
	UT_ASSERT(entry->binding_generation > original);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(tag, &before));
	UT_ASSERT_EQ(call_directory(call, tag), ERRCODE_DATA_CORRUPTED);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(tag, &after));
	UT_ASSERT_EQ(memcmp(&before, &after, sizeof(before)), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pin_count), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pi_holders_bitmap), 0);
	UT_ASSERT_EQ(fake_cv_sleep_count, 0);
}

UT_TEST(p9820_current_x_releases_after_refused_retire)
{
	current_holder_completes(G5_RELEASE, 9820);
}

UT_TEST(p9820_retired_x_cannot_release_successor)
{
	retired_holder_cannot_mutate_successor(G5_RELEASE, 9820);
}

UT_TEST(p10167_current_s_upgrades_after_refused_retire)
{
	current_holder_completes(G5_UPGRADE, 10167);
}

UT_TEST(p10167_retired_s_cannot_upgrade_successor)
{
	retired_holder_cannot_mutate_successor(G5_UPGRADE, 10167);
}

UT_TEST(p10268_current_x_downgrades_after_refused_retire)
{
	current_holder_completes(G5_DOWNGRADE, 10268);
}

UT_TEST(p10268_retired_x_cannot_downgrade_successor)
{
	retired_holder_cannot_mutate_successor(G5_DOWNGRADE, 10268);
}

/* The same node originates the request, receives it as master and grants X
 * from durable proof. Bind the real delivery token before T1/T2/T3. */
static bool
self_master_delivery(DeliveryObserverFixture *f)
{
	BufferTag tag = make_tag(9752);
	ResourceXDecodedFrame request, ack, assertion, grant;
	ResourceXAcquisitionRef terminal;
	ResourceXDurableProof durable = { 0 };
	ResourceXMasterSnapshot master;
	ResourceXInstallClaimJoinObservation observation;
	ResourceXDeliveryTarget target;
	ResourceXIntentSlot intent;
	ResourceXRequesterJoinSnapshot join;
	ResourceXBufferInstallProof install = { 0 };
	ResourceXBufferActivationProof activation = { 0 };
	ClusterPcmOwnSnapshot reserved;
	ResourceXWireReject reject;
	uint8 bytes[RESOURCE_X_PROOF_V1_BYTES];

	reset_fake_pcm_runtime(4);
	cluster_shared_config = holder_gate_cut;
	fake_gcs_master_node = cluster_node_id = 0;
	fake_pcm_clock_us = 100;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(17),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(resource_x_assertion_init(&tag, 0, &f->assertion));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_step_caller_exact(
					 &f->assertion, 0, 17, 31, 77, 51, 61, 4000, 900, 100, 50, 0, 0, true, true,
					 false, 0, &f->caller, &request, &terminal),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_bootstrap_request_exact(&request, 0, 61, 77, 31, 71, 31, &ack),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_bootstrap_round_accept_ack_exact(&ack, 0, 61, 77, 110,
																			  &assertion),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_ASSERT);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_assert_bootstrapped_exact(&assertion, 0, 61, 77, 31,
																	   71, 31, &master),
				 RESOURCE_X_APPLY_APPLIED);
	durable.assertion = f->assertion;
	durable.base_authority_generation = assertion.common.base_authority_generation;
	durable.resource_formation = 17;
	durable.master_session_incarnation = 31;
	durable.assertion_sequence = assertion.common.assertion_sequence;
	durable.requester_target_generation = durable.assertion_sequence;
	durable.page_scn_lsn = 82;
	durable.page_checksum = 0x12345678;
	durable.source_proof_crc32c = 0x87654321;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_durable_proof_exact(&durable, &master),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(master.phase, RESOURCE_X_MASTER_GRANT_COMMITTED);
	UT_ASSERT_EQ(cluster_pcm_master_holder_node_by_tag(tag), 0);
	if (ut_current_failed)
		return false;

	f->ref = make_resource_x_acquisition_ref(tag, 0, 17, durable.assertion_sequence);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_install_claim_join_observe_exact(
					 &f->assertion, 0, 17, 31, 77, 51, 61, &observation),
				 RESOURCE_X_APPLY_APPLIED);
	f->before.tag = tag;
	f->before.generation = 7;
	f->before.pcm_state = PCM_STATE_N;
	f->before.buffer_type = BUF_TYPE_CURRENT;
	f->before.semantic_buf_state = BM_TAG_VALID | BM_VALID;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_delivery_bind_target_exact(&observation, 1, &f->before,
																		&f->before),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_delivery_target_snapshot_exact(&f->ref, &observation, &target),
		RESOURCE_X_APPLY_APPLIED);
	fake_pcm_clock_us = 110;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_delivery_claim_begin_exact(
					 &f->ref, &target, RESOURCE_X_DELIVERY_NORMAL, 110, &f->delivery),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_grant_intent_snapshot_exact(&f->assertion, &intent,
																		 bytes, sizeof(bytes)),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, bytes, sizeof(bytes),
											 &grant, &reject));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_join_delivery_exact(&grant, 0, 61, 0, 61, 77,
																		   &f->delivery, &join),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT((join.flags & RESOURCE_X_REQUESTER_JOIN_READY) != 0);
	if (ut_current_failed)
		return false;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_t1_grant_delivery_exact(&f->ref, &f->delivery),
				 RESOURCE_X_APPLY_APPLIED);
	reserved = f->before;
	reserved.flags = PCM_OWN_FLAG_GRANT_PENDING;
	reserved.reservation_token = 1;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_install_claim_bind_t1_delivery_exact(
					 &f->ref, &reserved, &f->delivery),
				 RESOURCE_X_APPLY_APPLIED);
	install.ownership_generation = 8;
	install.writer_activation_token = 1;
	install.resource_x_activation_generation = f->ref.acquisition_generation;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_requester_apply_delivery_exact(&f->ref, &install, &f->delivery),
		RESOURCE_X_APPLY_APPLIED);
	activation.ownership_generation = 8;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_requester_activate_delivery_exact(&f->ref, &activation,
																			   &f->delivery),
				 RESOURCE_X_APPLY_APPLIED);
	f->installed = f->before;
	f->installed.generation = 8;
	f->installed.reservation_token = 1;
	f->installed.pcm_state = PCM_STATE_X;
	f->installed.buffer_type = BUF_TYPE_XCUR;
	return !ut_current_failed;
}

static DeliveryObserverFixture *held_delivery;
static bool replace_holder;
static uint64 replacement_generation;

static void
complete_delivery_while_holder_waits(void)
{
	BufferTag tag = held_delivery->assertion.resource;
	ResourceXDeliveryClaim wrong = held_delivery->delivery;
	ResourceXApplyResult done;

	wrong.executor_sequence++;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_delivery_complete_exact(&wrong, &held_delivery->installed),
		RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(delivery_broadcasts, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry_for(tag)->wait_refcount), 1);
	done = cluster_pcm_lock_resource_x_delivery_complete_exact(&held_delivery->delivery,
															   &held_delivery->installed);

	UT_ASSERT_EQ(done, RESOURCE_X_APPLY_APPLIED);
	if (done != RESOURCE_X_APPLY_APPLIED)
		ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("G5 delivery failed")));
	if (replace_holder) {
		/* The outer waiter keeps the binding pinned. Two real transitions
		 * leave the same tag, node and mode with a different grant. */
		cluster_pcm_lock_release_saved_tag_for_eviction(tag, PCM_LOCK_MODE_X);
		cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_X);
		replacement_generation = pg_atomic_read_u64(&entry_for(tag)->transition_count_local);
	}
}

static void
holder_transition_during_delivery(G5RefCall call, bool replace)
{
	DeliveryObserverFixture f = { 0 };
	PcmAuthoritySnapshot before, after;
	int result;

	if (!self_master_delivery(&f))
		return;
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(f.assertion.resource, &before));
	UT_ASSERT_EQ(before.state, PCM_STATE_X);
	UT_ASSERT_EQ(before.x_holder_node, 0);
	held_delivery = &f;
	replace_holder = replace;
	replacement_generation = 0;
	delivery_wait_cv = &entry_for(f.assertion.resource)->wait_cv;
	delivery_broadcasts = 0;
	holder_wait_active = true;
	holder_sleep_hook = complete_delivery_while_holder_waits;
	result = call_directory(call, f.assertion.resource);
	holder_wait_active = false;
	UT_ASSERT(holder_sleep_hook == NULL);
	holder_sleep_hook = NULL;
	held_delivery = NULL;
	UT_ASSERT_EQ(result, replace ? ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE : 0);
	UT_ASSERT(delivery_broadcasts > 0);
	UT_ASSERT_EQ(fake_pcm_clock_us, 110);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry_for(f.assertion.resource)->wait_refcount), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry_for(f.assertion.resource)->pin_count), 0);
	UT_ASSERT_EQ(fake_cv_sleep_count, 1);
	printf("# holder call=%d waits=%d decision=%d owner_sequence=%llu expected=%llu refusal=%d\n",
		   (int)call, fake_cv_sleep_count, (int)observed_wait.decision,
		   (unsigned long long)observed_wait.owner_generation,
		   (unsigned long long)f.delivery.executor_sequence, (int)observed_refusal.result);
	if (observed_wait.decision) {
		UT_ASSERT_EQ(observed_wait.owner_generation, f.delivery.executor_sequence);
		UT_ASSERT(observed_wait.event && strcmp(observed_wait.event, "delivery_complete") == 0);
	}
	UT_ASSERT_EQ(fake_cv_prepare_count, fake_cv_cancel_count);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(f.assertion.resource, &after));
	if (replace) {
		if (observed_refusal.decision) {
			UT_ASSERT_EQ(observed_refusal.result, RESOURCE_X_APPLY_STALE);
			UT_ASSERT_EQ(observed_refusal.expected, before.transition_count);
			UT_ASSERT_EQ(observed_refusal.actual, replacement_generation);
		}
		UT_ASSERT(replacement_generation > before.transition_count);
		UT_ASSERT_EQ(after.transition_count, replacement_generation);
		UT_ASSERT_EQ(after.x_holder_node, 0);
		UT_ASSERT_EQ(after.state, PCM_STATE_X);
	} else {
		UT_ASSERT_EQ(after.state, call == G5_RELEASE ? PCM_STATE_N : PCM_STATE_S);
		UT_ASSERT_EQ(after.x_holder_node, -1);
		UT_ASSERT_EQ(after.s_holders_bitmap, call == G5_RELEASE ? 0 : 1);
	}
}

UT_TEST(p9883_wait_for_self_master_delivery)
{
	holder_transition_during_delivery(G5_RELEASE, false);
}
UT_TEST(p9883_preserve_new_x_after_aba)
{
	holder_transition_during_delivery(G5_RELEASE, true);
}
UT_TEST(p10327_wait_for_self_master_delivery)
{
	holder_transition_during_delivery(G5_DOWNGRADE, false);
}
UT_TEST(p10327_preserve_new_x_after_aba)
{
	holder_transition_during_delivery(G5_DOWNGRADE, true);
}

UT_TEST(p9883_freeze_wakes_delivery_wait_and_preserves_executor)
{
	DeliveryObserverFixture f = { 0 };
	PROC_HDR *saved_header = ProcGlobal;
	PGPROC *saved_proc = MyProc;
	uint32 *saved_wait = my_wait_event_info;
	struct StopPcmEntryLayout *entry;
	int result;

	holder_gate_cut = true;
	if (!self_master_delivery(&f)) {
		holder_gate_cut = false;
		return;
	}
	entry = entry_for(f.assertion.resource);
	delivery_wait_cv = &entry->wait_cv;
	delivery_broadcasts = 0;
	memset(capacity_procs, 0, sizeof(capacity_procs));
	capacity_proc_header.allProcs = capacity_procs;
	capacity_proc_header.allProcCount = lengthof(capacity_procs);
	ProcGlobal = &capacity_proc_header;
	MyProc = &capacity_procs[0];
	my_wait_event_info = &MyProc->wait_event_info;
	source_drain_latch_wakes = 0;
	source_drain_woken_latch = NULL;
	holder_wait_active = true;
	result = call_directory(G5_RELEASE, f.assertion.resource);
	holder_wait_active = holder_gate_cut = false;
	UT_ASSERT_EQ(result, ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE);
	UT_ASSERT_EQ(MyProc->wait_event_info, 0);
	MyProc = saved_proc;
	ProcGlobal = saved_header;
	my_wait_event_info = saved_wait;
	UT_ASSERT_EQ(fake_cv_sleep_count, 1);
	UT_ASSERT_EQ(fake_pcm_clock_us, 110);
	UT_ASSERT_EQ(entry->x_holder_node, 0);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.delivery_executor_purpose, f.delivery.purpose);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.delivery_executor_sequence,
				 f.delivery.executor_sequence);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->wait_refcount), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pin_count), 0);
	UT_ASSERT_EQ(fake_cv_prepare_count, fake_cv_cancel_count);
}

static void
malformed_delivery_preserves_holder(G5RefCall call)
{
	BufferTag tag = make_tag(9783);
	struct StopPcmEntryLayout *entry;
	PcmAuthoritySnapshot before, after;

	setup_directory();
	cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_X);
	entry = entry_for(tag);
	UT_ASSERT_NOT_NULL(entry);
	if (!entry)
		return;
	entry->resource_x_bootstrap_round.delivery_target.reservation_token = 7;
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(tag, &before));
	UT_ASSERT_EQ(call_directory(call, tag), ERRCODE_DATA_CORRUPTED);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(tag, &after));
	UT_ASSERT_EQ(memcmp(&before, &after, sizeof(before)), 0);
	UT_ASSERT_EQ(observed_refusal.result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.delivery_target.reservation_token, 7);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pin_count), 0);
	UT_ASSERT_EQ(fake_cv_sleep_count, 0);
}

UT_TEST(p9883_reject_malformed_target)
{
	malformed_delivery_preserves_holder(G5_RELEASE);
}
UT_TEST(p10327_reject_malformed_target)
{
	malformed_delivery_preserves_holder(G5_DOWNGRADE);
}

int
main(void)
{
	UT_PLAN(34);
	UT_RUN(p7630_full_directory_grants_original_x);
	UT_RUN(p7630_broken_x_registry_rejects_grant);
	UT_RUN(p9260_holder_releases_capacity_for_local_reader);
	UT_RUN(p9260_broken_s_registry_rejects_acquire);
	UT_RUN(p9260_read_after_completed_retire_gets_new_binding);
	UT_RUN(p9820_current_x_releases_after_refused_retire);
	UT_RUN(p9820_retired_x_cannot_release_successor);
	UT_RUN(p10167_current_s_upgrades_after_refused_retire);
	UT_RUN(p10167_retired_s_cannot_upgrade_successor);
	UT_RUN(p10268_current_x_downgrades_after_refused_retire);
	UT_RUN(p10268_retired_x_cannot_downgrade_successor);
	UT_RUN(p9883_wait_for_self_master_delivery);
	UT_RUN(p9883_preserve_new_x_after_aba);
	UT_RUN(p10327_wait_for_self_master_delivery);
	UT_RUN(p10327_preserve_new_x_after_aba);
	UT_RUN(p9883_reject_malformed_target);
	UT_RUN(p10327_reject_malformed_target);
	UT_RUN(p9260_retire_before_final_recheck);
	UT_RUN(p9260_expired_buffer_request_returns_retry_without_grant);
	UT_RUN(p9260_tag_reader_accepts_late_retirement_without_cancel);
	UT_RUN(p9260_native_cancel_cleans_enrollment_without_grant);
	UT_RUN(p9260_buffer_with_interrupt_holdoff_returns_pregrant_retry);
	UT_RUN(p7630_missing_buffer_still_has_original_directory_x);
	UT_RUN(p7630_old_copy_cannot_create_or_grant_rebound_x);
	UT_RUN(p7630_data_copy_grants_after_original_last_s_revoke);
	UT_RUN(p7630_data_copy_cannot_clear_successor_with_same_pending_value);
	UT_RUN(p9260_unrelated_witness_cannot_hide_released_slot);
	UT_RUN(p9260_downgrade_to_n_retires_at_commit);
	UT_RUN(p9260_last_pin_wakes_current_capacity_waiter);
	UT_RUN(p9260_last_transport_wakes_current_capacity_waiter);
	UT_RUN(p9260_freeze_wakes_without_a_retirement);
	UT_RUN(p9260_block_wakes_without_a_retirement);
	UT_RUN(p9883_freeze_wakes_delivery_wait_and_preserves_executor);
	UT_RUN(p9260_epoch_change_wakes_even_if_gate_stays_open);
	UT_DONE();
	return ut_failed_count != 0;
}

/*-------------------------------------------------------------------------
 *
 * test_cluster_pcm_grd_capacity.c
 *    GRD exhaustion through the real PCM allocator, waiter and GCS consumer.
 *
 * The registry and process environment are controlled inputs. Retirement,
 * reason classification, waiting, deadline accounting and PI retention use
 * the actual product implementations. A returning CV boundary schedules one
 * explicit producer action; it never supplies acquisition authority.
 *
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_pcm_grd_capacity.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#define FAKE_PCM_MAX_ENTRIES 2048
#define FAKE_PCM_HEADER_BYTES (128 * 1024 * 1024)
int pcm_capacity_fixture_main(void);
#define main pcm_capacity_fixture_main
#define ConditionVariableSleep capacity_fixture_sleep
#define ProcessInterrupts capacity_fixture_interrupts
#include "test_cluster_pcm_lock.c"
#undef main
#undef ConditionVariableSleep
#undef ProcessInterrupts

static void (*capacity_sleep_action)(void);
static BufferTag capacity_cold_tag;
static BufferTag capacity_target;
static uint64 capacity_elapsed_us;
static unsigned capacity_sleep_calls;
static unsigned pending_session_samples;
static void (*session_pause_action)(void);

void ConditionVariableSleep(ConditionVariable *cv, uint32 wait_event_info);
void ProcessInterrupts(void);

void
ConditionVariableSleep(ConditionVariable *cv, uint32 wait_event_info)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	capacity_sleep_calls++;
	capacity_fixture_sleep(cv, wait_event_info);
	fake_pcm_clock_us += capacity_elapsed_us;
	if (capacity_sleep_action != NULL)
		capacity_sleep_action();
}

void
ProcessInterrupts(void)
{
	if (InterruptPending)
		ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("capacity caller cancelled")));
}

/* Keep the bound gate and master visible even while their session sample
 * is unavailable, just as the production snapshot does. */
static PcmXSessionAuthResult
capacity_session_sample(const BufferTag *tag, ResourceXGateSnapshot *gate,
						int32 *master, uint64 *session)
{
	PcmXSessionAuthResult result =
		gcs_block_resource_x_gate_session_snapshot_result(tag, gate, master, session);

	if (result == PCM_X_SESSION_AUTH_OK && pending_session_samples > 0) {
		pending_session_samples--;
		*session = 0;
		return PCM_X_SESSION_AUTH_SLOT_TORN;
	}
	return result;
}

#define gcs_block_resource_x_gate_session_snapshot_result capacity_session_sample
#define gcs_block_resource_x_gate_session_recheck_result capacity_session_recheck
#include "test_cluster_pcm_capacity_helpers.inc"
#undef gcs_block_resource_x_gate_session_recheck_result
#undef gcs_block_resource_x_gate_session_snapshot_result

static void
gcs_block_resource_x_observation_pause(void)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	CHECK_FOR_INTERRUPTS();
	fake_pcm_clock_us += 10000;
	if (session_pause_action != NULL)
		session_pause_action();
}

/* Only the descriptive error detail is external to the reporter. */
const char *
cluster_gcs_resource_x_take_acquire_failure_reason(int buffer_id, ResourceXApplyResult result,
												   uint64 *attempt_out)
{
	*attempt_out = 0;
	return "ACQUIRE_FAILURE_CAUSE_UNPROVEN";
}
#include "test_cluster_pcm_capacity_reporter.inc"

static ResourceXBootstrapRoundAction
capacity_step(BufferTag tag, uint64 deadline)
{
	ResourceXAssertion assertion;
	ResourceXDecodedFrame dispatch;
	ResourceXAcquisitionRef terminal;

	UT_ASSERT(resource_x_assertion_init(&tag, 0, &assertion));
	return cluster_pcm_lock_resource_x_bootstrap_round_step_exact(
		&assertion, 0, 17, 31, 77, 51, 61, deadline, 900,
		fake_pcm_clock_us, 50, false, 0, &dispatch, &terminal);
}

/* Choose a registry position, not a block-number surrogate for that position. */
static void
capacity_fill(bool all_active, bool one_cold)
{
	bool selected = false;

	reset_fake_pcm_runtime(FAKE_PCM_MAX_ENTRIES);
	cluster_node_id = fake_gcs_master_node = 0;
	ut_master_session = 31;
	master_durable_admission = true;
	capacity_sleep_action = NULL;
	capacity_elapsed_us = 0;
	capacity_sleep_calls = 0;
	pending_session_samples = 0;
	session_pause_action = NULL;
	fake_pcm_clock_us = 100;
	capacity_target = make_tag(20000);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(17),
				 RESOURCE_X_APPLY_APPLIED);
	for (uint32 index = 0; index < FAKE_PCM_MAX_ENTRIES; index++) {
		BufferTag tag = make_tag(10000 + index);
		PcmEntryRef ref;
		PcmEntryAcquireResult acquired;
		bool cold;

		UT_ASSERT(pcm_entry_ref_acquire(&tag, true, &ref, &acquired));
		cold = one_cold && !selected && ref.registry_slot == PCM_GRD_SYNC_RECLAIM_BUDGET;
		if (cold) {
			capacity_cold_tag = tag;
			selected = true;
		}
		pcm_entry_ref_release(&ref);
		if (all_active && !cold)
			UT_ASSERT_EQ(cluster_pcm_lock_apply_gcs_transition_result(tag, PCM_TRANS_N_TO_X, 0),
						 PCM_GCS_TRANSITION_APPLIED);
	}
	UT_ASSERT(!one_cold || selected);
}

/* One pass through the verbatim GCS consumer. A continue means the caller
 * must repeat its original buffer/KO/round checks; this wrapper grants none. */
static ResourceXApplyResult
capacity_consume(ResourceXBootstrapRoundAction action, ResourceXCallerWitness *caller_witness,
				 uint64 *absolute_deadline_us_io)
{
	BufferTag resource = capacity_target;
	ResourceXGateSnapshot gate;
	ClusterSemanticAdmissionToken admission = { 0 };
	uint64 absolute_deadline_us = *absolute_deadline_us_io;
	uint64 capacity_membership_generation = fake_membership_cut_generation;
	uint64 master_session = ut_master_session;
	int32 master_node = fake_gcs_master_node;
	ResourceXApplyResult wait_result;
	ResourceXApplyResult result = RESOURCE_X_APPLY_APPLIED;
	const char *diagnostic_stage = NULL;
	struct { uint64 threshold_us; } wait_diagnostic = { 0 };

	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	admission.entered = true;
	for (unsigned pass = 0; pass < 1; pass++) {
#define gcs_block_resource_x_gate_session_recheck_result capacity_session_recheck
#include "test_cluster_pcm_capacity_consumer.inc"
#undef gcs_block_resource_x_gate_session_recheck_result
	}
	(void)diagnostic_stage;
	(void)wait_diagnostic;
	return result;
}

static void capacity_tick(void) { cluster_pcm_lock_lmon_reclaim_tick(); }
static void capacity_change_member(void) {
	fake_membership_cut_generation += 2;
	cluster_pcm_lock_lmon_reclaim_tick();
}
static void capacity_change_gate(void) {
	ResourceXGateSnapshot gate;
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate), RESOURCE_X_APPLY_APPLIED);
}
static void capacity_cancel(void) { InterruptPending = true; }
static void capacity_change_session(void) { ut_master_session++; }
static void capacity_close_admission(void) { master_durable_admission = false; }
static void capacity_close_ko(void) { object_admission_allowed = false; }
static void capacity_release_holder(void) {
	cluster_pcm_lock_release(make_tag(10000));
	cluster_pcm_lock_lmon_reclaim_tick();
}

UT_TEST(cold_entries_reclaim_within_original_sync_budget)
{
	PcmGrdLifecycleStats stats;
	capacity_fill(false, false);
	UT_ASSERT_EQ(capacity_step(capacity_target, 1000), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	cluster_pcm_grd_lifecycle_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.reclaim_success_count, PCM_GRD_SYNC_RECLAIM_BUDGET);
	UT_ASSERT_EQ(stats.capacity_wait_count, 0);
}

UT_TEST(full_directory_preserves_settled_history_until_release_is_proven)
{
	BufferTag settled = make_tag(6917), pinned = make_tag(10002), target = make_tag(20000);
	PcmEntryRef pin, ref;
	PcmEntryAcquireResult acquired;
	PcmGrdLifecycleStats stats;
	uint64 settled_generation;

	setup_local_settled_terminal_without_physical(settled);
	UT_ASSERT(pcm_entry_ref_acquire(&settled, false, &ref, &acquired));
	settled_generation = ref.binding_generation;
	pcm_entry_ref_release(&ref);
	for (int i = 0; i < 2; i++)
		UT_ASSERT_EQ(cluster_pcm_lock_apply_disk_read_grant(make_tag(10000 + i), 0),
					 PCM_GCS_TRANSITION_APPLIED);
	UT_ASSERT(pcm_entry_ref_acquire(&pinned, true, &pin, &acquired));
	UT_ASSERT(!pcm_entry_ref_acquire(&target, true, &ref, &acquired));
	UT_ASSERT_EQ(acquired, PCM_ENTRY_ACQUIRE_NO_CAPACITY);
	pcm_entry_ref_release(&pin);
	UT_ASSERT(pcm_entry_ref_acquire(&target, true, &ref, &acquired));
	pcm_entry_ref_release(&ref);
	UT_ASSERT(pcm_entry_ref_acquire(&settled, false, &ref, &acquired));
	UT_ASSERT_EQ(ref.binding_generation, settled_generation);
	pcm_entry_ref_release(&ref);
	cluster_pcm_grd_lifecycle_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.live_entries, 4);
	UT_ASSERT_EQ(stats.reclaim_success_count, 1);
	UT_ASSERT_EQ(stats.capacity_wait_count, 0);
}

static PcmEntryRef capacity_last_pin;

/* Model a second backend needing the same tag while the first is parked.
 * Only the real retirement owner can provide the capacity wake here. */
static void
capacity_unpin_and_allocate(void)
{
	PcmEntryRef ref;
	PcmEntryAcquireResult acquired;
	PcmRetireRefusal refusal;
	BufferTag old = capacity_last_pin.tag;
	uint64 generation = capacity_last_pin.binding_generation;
	int broadcasts;

	UT_ASSERT(fake_cv_prepared);
	pcm_entry_ref_release(&capacity_last_pin);
	UT_ASSERT(pcm_entry_retire_classify_exact(&old, generation, &refusal));
	broadcasts = fake_cv_broadcast_count;
	if (pcm_entry_ref_acquire(&capacity_target, true, &ref, &acquired))
		pcm_entry_ref_release(&ref);
	UT_ASSERT_EQ(acquired, PCM_ENTRY_ACQUIRE_OK);
	UT_ASSERT_EQ(fake_cv_broadcast_count, broadcasts + 1);
	UT_ASSERT(fake_cv_signaled);
}

/* One released writer among 2047 live readers. The writer is outside all
 * baseline foreground scan windows used here. No LMON tick. */
UT_TEST(full_directory_reuses_released_writer_after_final_ack_and_unpin)
{
	BufferTag old = make_tag(12900), target = make_tag(20000);
	ResourceXCallerWitness caller = { 0 };
	ResourceXBootstrapRoundAction action;
	uint64 deadline = 1000;
	PcmEntryRef ref;
	PcmEntryAcquireResult acquired;
	PcmRetireRefusal refusal;
	PcmGrdLifecycleStats stats;
	uint64 generation;
	uint32 slot, holders;
	bool found;

	setup_pi_write_master_in_pool(old, 0, FAKE_PCM_MAX_ENTRIES);
	fake_pcm_clock_us = 100;
	fake_gcs_master_node = 0;
	UT_ASSERT(pcm_entry_ref_acquire(&old, false, &capacity_last_pin, &acquired));
	generation = capacity_last_pin.binding_generation;
	slot = capacity_last_pin.registry_slot;
	UT_ASSERT(slot >= 3 * PCM_GRD_SYNC_RECLAIM_BUDGET);
	for (int i = 0; i < FAKE_PCM_MAX_ENTRIES - 1; i++)
		UT_ASSERT_EQ(cluster_pcm_lock_apply_disk_read_grant(make_tag(10000 + i), 0),
					 PCM_GCS_TRANSITION_APPLIED);

	release_pi_write_master_internal(old, false, false);
	pcm_entry_ref_release(&capacity_last_pin);
	UT_ASSERT_EQ(capacity_step(target, 1000), RESOURCE_X_BOOTSTRAP_ROUND_NO_CAPACITY);
	UT_ASSERT(!pcm_entry_retire_classify_exact(&old, generation, &refusal));
	UT_ASSERT(pcm_entry_ref_acquire(&old, false, &capacity_last_pin, &acquired));
	UT_ASSERT(cluster_pcm_lock_pi_storage_snapshot_v1(old, &pi_storage_receipt_cut));
	pi_storage_ack_cut = pi_storage_receipt_cut;
	pi_storage_receipt_valid = true;
	pi_ack_available = (1u << 2);
	UT_ASSERT(cluster_pcm_lock_pi_storage_complete_v1((void *)&pi_receipt_fixture, NULL, NULL,
													  0, &pi_acks[2], 1, &holders));
	UT_ASSERT_EQ(holders, 1u << 2);
	action = capacity_step(target, deadline);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_NO_CAPACITY);
	capacity_target = target;
	capacity_sleep_action = capacity_unpin_and_allocate;
	capacity_elapsed_us = 100000;
	capacity_sleep_calls = 0;
	UT_ASSERT_EQ(capacity_consume(action, &caller, &deadline), RESOURCE_X_APPLY_APPLIED);
	capacity_sleep_action = NULL;
	UT_ASSERT_EQ(capacity_sleep_calls, 1);
	UT_ASSERT_EQ(deadline - fake_pcm_clock_us, 900);

	UT_ASSERT_EQ(capacity_step(target, deadline), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	found = pcm_entry_ref_acquire(&old, false, &ref, &acquired);
	UT_ASSERT(!found);
	if (found)
		pcm_entry_ref_release(&ref);
	found = pcm_entry_ref_acquire(&target, false, &ref, &acquired);
	UT_ASSERT(found);
	if (found) {
		UT_ASSERT_EQ(ref.registry_slot, slot);
		UT_ASSERT(ref.binding_generation > generation);
		pcm_entry_ref_release(&ref);
	}
	UT_ASSERT(!pcm_entry_try_retire_exact(&target, generation, PCM_RETIRE_REASON_BOUNDED_RECLAIM));
	UT_ASSERT(!pcm_entry_try_retire_exact(&old, generation, PCM_RETIRE_REASON_BOUNDED_RECLAIM));
	cluster_pcm_grd_lifecycle_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.live_entries, FAKE_PCM_MAX_ENTRIES);
	UT_ASSERT_EQ(stats.capacity_wait_count, 1);
	UT_ASSERT_EQ(stats.reclaim_success_count, 1);
	UT_ASSERT_EQ(ut_ereport_fired_count, 0);
}

/* Two dense shards and a partial final shard. Positive hints with retained
 * PI must neither consume the clean binding nor starve its shard. */
UT_TEST(released_shards_make_progress_past_indebted_hints)
{
	const uint32 capacity = 2 * PCM_GRD_SYNC_RECLAIM_BUDGET + 1;
	BufferTag target = make_tag(20000);
	PcmEntryRef ref;
	PcmEntryAcquireResult acquired;
	PcmGrdLifecycleStats stats;
	bool allocated = false;

	reset_fake_pcm_runtime(capacity);
	cluster_node_id = fake_gcs_master_node = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(17), RESOURCE_X_APPLY_APPLIED);
	for (uint32 i = 0; i < capacity; i++) {
		BufferTag tag = make_tag(10000 + i);
		uint32 slot;

		UT_ASSERT_EQ(cluster_pcm_lock_apply_gcs_transition_result(tag, PCM_TRANS_N_TO_X, 0),
					 PCM_GCS_TRANSITION_APPLIED);
		UT_ASSERT(pcm_entry_ref_acquire(&tag, false, &ref, &acquired));
		slot = ref.registry_slot;
		pcm_entry_ref_release(&ref);
		UT_ASSERT_EQ(cluster_pcm_lock_apply_gcs_transition_result(tag, PCM_TRANS_X_TO_N_RELEASE, 0),
					 PCM_GCS_TRANSITION_APPLIED);
		if (slot + 1 < capacity)
			cluster_pcm_lock_pi_holder_note(tag, 0);
	}
	for (int attempt = 0; attempt < 3 && !allocated; attempt++) {
		allocated = pcm_entry_ref_acquire(&target, true, &ref, &acquired);
		if (!allocated)
			UT_ASSERT_EQ(acquired, PCM_ENTRY_ACQUIRE_NO_CAPACITY);
	}
	UT_ASSERT(allocated);
	if (allocated) {
		UT_ASSERT_EQ(ref.registry_slot, capacity - 1);
		pcm_entry_ref_release(&ref);
	}
	cluster_pcm_grd_lifecycle_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.reclaim_success_count, 1);
	UT_ASSERT_EQ(stats.live_entries, capacity);
}

UT_TEST(cold_entry_at_registry_64_waits_for_original_lmon)
{
	ResourceXCallerWitness caller = { 0 };
	uint64 deadline = 1000;
	PcmGrdLifecycleStats stats;
	ResourceXBootstrapRoundAction action;
	PcmRetireRefusal refusal;
	PcmEntryRef ref;
	PcmEntryAcquireResult acquired;
	uint64 generation;

	capacity_fill(true, true);
	UT_ASSERT(pcm_entry_ref_acquire(&capacity_cold_tag, false, &ref, &acquired));
	generation = ref.binding_generation;
	UT_ASSERT_EQ(ref.registry_slot, PCM_GRD_SYNC_RECLAIM_BUDGET);
	pcm_entry_ref_release(&ref);
	UT_ASSERT(pcm_entry_retire_classify_exact(&capacity_cold_tag, generation, &refusal));
	action = capacity_step(capacity_target, deadline);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_NO_CAPACITY);
	capacity_sleep_action = capacity_tick;
	capacity_elapsed_us = 100000; /* Deliberately exceeds the original caller budget. */
	UT_ASSERT_EQ(capacity_consume(action, &caller, &deadline), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(deadline, 101000);
	UT_ASSERT_EQ(deadline - fake_pcm_clock_us, 900);
	cluster_pcm_grd_lifecycle_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.capacity_wait_count, 1);
	UT_ASSERT_EQ(stats.reclaim_success_count, 1);
	UT_ASSERT_EQ(fake_cv_sleep_wait_event, WAIT_EVENT_PCM_GRD_CAPACITY_WAIT);
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT_EQ(capacity_step(capacity_target, deadline), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT_EQ(ut_ereport_fired_count, 0);
}

UT_TEST(retirement_after_registration_is_not_lost)
{
	PcmGrdLifecycleStats stats;
	capacity_fill(true, true);
	UT_ASSERT_EQ(capacity_step(capacity_target, 1000), RESOURCE_X_BOOTSTRAP_ROUND_NO_CAPACITY);
	fake_cv_prepare_hook = capacity_tick;
	UT_ASSERT_EQ(cluster_pcm_lock_wait_for_capacity_exact(&capacity_target, 17, 2), RESOURCE_X_APPLY_APPLIED);
	cluster_pcm_grd_lifecycle_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.reclaim_success_count, 1);
	UT_ASSERT_EQ(stats.capacity_wait_count, 0);
	UT_ASSERT_EQ(capacity_sleep_calls, 0);
	UT_ASSERT(!fake_cv_prepared);
}

UT_TEST(spurious_wakes_do_not_reclaim_active_x_or_expire_capacity_wait)
{
	ResourceXCallerWitness caller = { 0 };
	uint64 deadline = 1000;
	PcmGrdLifecycleStats stats;
	capacity_fill(true, false);
	capacity_elapsed_us = 100000;
	capacity_sleep_action = capacity_tick;
	for (unsigned pass = 0; pass < 3; pass++) {
		ResourceXBootstrapRoundAction action = capacity_step(capacity_target, deadline);
		UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_NO_CAPACITY);
		UT_ASSERT_EQ(capacity_consume(action, &caller, &deadline), RESOURCE_X_APPLY_APPLIED);
	}
	cluster_pcm_grd_lifecycle_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.live_entries, FAKE_PCM_MAX_ENTRIES);
	UT_ASSERT_EQ(stats.reclaim_success_count, 0);
	UT_ASSERT_EQ(stats.capacity_wait_count, 3);
	UT_ASSERT_EQ(deadline, 301000);
	capacity_sleep_action = capacity_release_holder;
	UT_ASSERT_EQ(capacity_consume(RESOURCE_X_BOOTSTRAP_ROUND_NO_CAPACITY, &caller, &deadline), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(capacity_step(capacity_target, deadline), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT_EQ(ut_ereport_fired_count, 0);
}

UT_TEST(ko_refusal_stays_distinct_even_when_the_registry_is_full)
{
	ResourceXCallerWitness caller = { 0 };
	uint64 deadline = 1000;
	ResourceXBootstrapRoundAction action;
	capacity_fill(true, false);
	cluster_shared_config = true;
	UT_ASSERT_EQ(capacity_step(capacity_target, deadline), RESOURCE_X_BOOTSTRAP_ROUND_NO_CAPACITY);
	object_admission_allowed = false;
	action = capacity_step(capacity_target, deadline);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_BACKPRESSURE);
	UT_ASSERT_EQ(capacity_consume(action, &caller, &deadline), RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_EQ(deadline, 1000);
	UT_ASSERT_EQ(capacity_sleep_calls, 0);
}

UT_TEST(wakeup_does_not_admit_a_newly_closed_object)
{
	ResourceXCallerWitness caller = { 0 };
	uint64 deadline = 1000;
	capacity_fill(true, true);
	cluster_shared_config = true;
	capacity_sleep_action = capacity_close_ko;
	UT_ASSERT_EQ(capacity_consume(capacity_step(capacity_target, deadline), &caller, &deadline), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(capacity_step(capacity_target, deadline), RESOURCE_X_BOOTSTRAP_ROUND_BACKPRESSURE);
}

UT_TEST(member_and_gate_changes_wake_and_invalidate)
{
	for (int change = 0; change < 2; change++) {
		int broadcasts;
		capacity_fill(true, false);
		broadcasts = fake_cv_broadcast_count;
		capacity_sleep_action = change == 0 ? capacity_change_member : capacity_change_gate;
		UT_ASSERT_EQ(cluster_pcm_lock_wait_for_capacity_exact(&capacity_target, 17, 2), RESOURCE_X_APPLY_STALE);
		UT_ASSERT(fake_cv_broadcast_count > broadcasts);
		UT_ASSERT(!fake_cv_prepared);
	}
}

UT_TEST(session_and_semantic_changes_reject_after_wakeup)
{
	for (int change = 0; change < 2; change++) {
		ResourceXCallerWitness caller = { 0 };
		uint64 deadline = 1000;
		capacity_fill(true, false);
		capacity_sleep_action = change == 0 ? capacity_change_session : capacity_close_admission;
		UT_ASSERT_EQ(capacity_consume(capacity_step(capacity_target, deadline), &caller, &deadline), RESOURCE_X_APPLY_STALE);
		UT_ASSERT(!fake_cv_prepared);
	}
}

UT_TEST(held_lwlock_refuses_capacity_sleep)
{
	LWLock lock;
	capacity_fill(true, false);
	LWLockInitialize(&lock, 0);
	LWLockAcquire(&lock, LW_EXCLUSIVE);
	UT_ASSERT_EQ(cluster_pcm_lock_wait_for_capacity_exact(&capacity_target, 17, 2), RESOURCE_X_APPLY_INVALID);
	LWLockRelease(&lock);
	UT_ASSERT_EQ(capacity_sleep_calls, 0);
}

UT_TEST(reclaimed_slot_with_pending_session_sample_rechecks_before_dispatch)
{
	ResourceXCallerWitness caller = { 0 };
	ResourceXBootstrapRoundAction action;
	ResourceXApplyResult result;
	uint64 deadline = 1000;

	capacity_fill(true, true);
	action = capacity_step(capacity_target, deadline);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_NO_CAPACITY);
	capacity_sleep_action = capacity_tick;
	capacity_elapsed_us = 100000;
	pending_session_samples = 2;
	result = capacity_consume(action, &caller, &deadline);
	if (result != RESOURCE_X_APPLY_APPLIED) {
		UT_EXPECT_EREPORT(cluster_bufmgr_resource_x_writer_report_failure(
			result, NULL, "Resource-X target acquire"));
		if (fake_last_sqlerrcode == ERRCODE_OBJECT_IN_USE)
			printf("# capacity wake returned SQLSTATE 55006\n");
	}
	UT_ASSERT_EQ(ut_ereport_fired_count, 0);
	UT_ASSERT_EQ(pending_session_samples, 0);
	UT_ASSERT_EQ(deadline - fake_pcm_clock_us, 900);
	UT_ASSERT_EQ(caller.joined_request.assertion_sequence, 0);
	UT_ASSERT_EQ(capacity_step(capacity_target, deadline), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
}

UT_TEST(membership_change_during_capacity_session_recheck_rejects_old_caller)
{
	ResourceXCallerWitness caller = { 0 };
	uint64 deadline = 1000;

	capacity_fill(true, true);
	capacity_sleep_action = capacity_tick;
	pending_session_samples = 1;
	session_pause_action = capacity_change_member;
	UT_ASSERT_EQ(capacity_consume(capacity_step(capacity_target, deadline), &caller, &deadline),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(caller.joined_request.assertion_sequence, 0);
	UT_ASSERT(!fake_cv_prepared);
}

UT_TEST(cancellation_unwinds_registration)
{
	volatile bool caught = false;
	capacity_fill(true, false);
	fake_cv_prepare_hook = capacity_cancel;
	fake_error_use_pg_exception_stack = true;
	PG_TRY(); {
		(void)cluster_pcm_lock_wait_for_capacity_exact(&capacity_target, 17, 2);
	} PG_CATCH(); { caught = true; } PG_END_TRY();
	fake_error_use_pg_exception_stack = false;
	InterruptPending = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_QUERY_CANCELED);
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT_EQ(fake_cv_cancel_count, 1);
	UT_ASSERT_EQ(capacity_sleep_calls, 0);
}

UT_TEST(existing_target_is_a_recheck_hint_without_sleep_or_authority)
{
	BufferTag tag = make_tag(10000);
	PcmGrdLifecycleStats stats;
	capacity_fill(true, false);
	UT_ASSERT_EQ(cluster_pcm_lock_wait_for_capacity_exact(&tag, 17, 2), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(capacity_sleep_calls, 0);
	cluster_pcm_grd_lifecycle_stats_snapshot(&stats);
	UT_ASSERT_EQ(stats.live_entries, FAKE_PCM_MAX_ENTRIES);
	UT_ASSERT_EQ(cluster_pcm_lock_query(tag), PCM_STATE_X);
}

UT_TEST(joined_caller_cannot_reset_its_first_deadline)
{
	ResourceXCallerWitness caller = { 0 };
	uint64 deadline = 1000;
	capacity_fill(true, false);
	caller.joined_request.assertion_sequence = 1;
	UT_ASSERT_EQ(capacity_consume(RESOURCE_X_BOOTSTRAP_ROUND_NO_CAPACITY, &caller, &deadline), RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(deadline, 1000);
	UT_ASSERT_EQ(capacity_sleep_calls, 0);
}

UT_TEST(real_cached_x_eviction_preserves_unretired_pi)
{
	ClusterPcmLocalPiSnapshotV1 pi;
	PcmGrdLifecycleStats before, after;
	cached_x_eviction_case(true);
	cluster_shared_config = local_pi_writer_ready = true;
	cluster_pcm_grd_lifecycle_stats_snapshot(&before);
	for (unsigned tick = 0; tick < 9; tick++)
		cluster_pcm_lock_lmon_reclaim_tick();
	cluster_pcm_grd_lifecycle_stats_snapshot(&after);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(make_tag(161), &pi));
	UT_ASSERT_EQ(after.live_entries, before.live_entries);
	UT_ASSERT_EQ(after.reclaim_success_count, before.reclaim_success_count);
	UT_ASSERT(pi.first.flags != 0 && pi.last.flags != 0);
}

int
main(void)
{
	UT_PLAN(18);
	UT_RUN(cold_entries_reclaim_within_original_sync_budget);
	UT_RUN(full_directory_preserves_settled_history_until_release_is_proven);
	UT_RUN(full_directory_reuses_released_writer_after_final_ack_and_unpin);
	UT_RUN(released_shards_make_progress_past_indebted_hints);
	UT_RUN(cold_entry_at_registry_64_waits_for_original_lmon);
	UT_RUN(retirement_after_registration_is_not_lost);
	UT_RUN(spurious_wakes_do_not_reclaim_active_x_or_expire_capacity_wait);
	UT_RUN(ko_refusal_stays_distinct_even_when_the_registry_is_full);
	UT_RUN(wakeup_does_not_admit_a_newly_closed_object);
	UT_RUN(member_and_gate_changes_wake_and_invalidate);
	UT_RUN(session_and_semantic_changes_reject_after_wakeup);
	UT_RUN(reclaimed_slot_with_pending_session_sample_rechecks_before_dispatch);
	UT_RUN(membership_change_during_capacity_session_recheck_rejects_old_caller);
	UT_RUN(held_lwlock_refuses_capacity_sleep);
	UT_RUN(cancellation_unwinds_registration);
	UT_RUN(existing_target_is_a_recheck_hint_without_sleep_or_authority);
	UT_RUN(joined_caller_cannot_reset_its_first_deadline);
	UT_RUN(real_cached_x_eviction_preserves_unretired_pi);
	UT_DONE();
	return ut_failed_count != 0;
}

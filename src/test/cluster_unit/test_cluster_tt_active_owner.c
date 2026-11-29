/* Author: SqlRush <sqlrush@gmail.com> */
/* Real allocator + backend-local ACTIVE consumer + linked durable producer.
 * Only admission, locks, retention and physical IO/WAL dependencies are doubles.
 * Hooks choose exact interleavings; this is not a live scheduling replay.
 * Copyright (c) 2026, pgrac contributors.
 */
int durable_fixture_main(int argc, char **argv);
#define TT_DURABLE_REAL_ALLOCATOR_FIXTURE
#define main durable_fixture_main
#include "test_cluster_tt_durable.c"
#undef main
#include "../../backend/cluster/cluster_tt_slot.c"
#include "../../backend/cluster/cluster_tt_local.c"

static ClusterTTSlotShmem allocator_storage;
static int lock_depth;
static int modifier_enters;
static int modifier_leaves;
static bool modifier_refused;
static int rollovers_on_enter;
static bool first_recheck_pending;
static bool cold_fixture;
static bool v2_fixture;
static bool cold_capacity_refused;
static uint32 cold_successor;
static int cold_selection_calls;
static TTSlot cold_old_slot;
static bool fail_next_memory_allocation;
bool cluster_enabled = true;
bool cluster_undo_retention_horizon_enabled = false;
int cluster_undo_segments_max_per_instance = 256;
ClusterConf *ClusterConfShmem = NULL;
MemoryContext CurrentMemoryContext = (MemoryContext)1;
MemoryContext TopTransactionContext = (MemoryContext)1;

static void
check_memory_allocation(void)
{
	if (fail_next_memory_allocation) {
		fail_next_memory_allocation = false;
		ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("injected allocation failure")));
	}
}

void *
MemoryContextAllocZero(MemoryContext context pg_attribute_unused(), Size size)
{
	check_memory_allocation();
	return calloc(1, size);
}

void *(palloc0)(Size size)
{
	return MemoryContextAllocZero(CurrentMemoryContext, size);
}

void *
MemoryContextAllocZeroAligned(MemoryContext context, Size size)
{
	return MemoryContextAllocZero(context, size);
}

void *
repalloc(void *pointer, Size size)
{
	check_memory_allocation();
	return realloc(pointer, size);
}

bool
LWLockAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	lock_depth++;
	return false;
}

void
LWLockRelease(LWLock *lock pg_attribute_unused())
{
	UT_ASSERT(lock_depth > 0);
	lock_depth--;
}

int
s_lock(volatile slock_t *lock pg_attribute_unused(), const char *file pg_attribute_unused(),
	   int line pg_attribute_unused(), const char *func pg_attribute_unused())
{
	UT_ASSERT(false);
	return 0;
}

SCN
cluster_undo_retention_horizon(void)
{
	return InvalidScn;
}

bool
cluster_tt_slot_recyclable(uint8 status pg_attribute_unused(), SCN commit_scn pg_attribute_unused(),
						   SCN horizon pg_attribute_unused())
{
	return false; /* This fixture allocates only fresh FREE slots. */
}

ClusterJoinGateVerdict
cluster_reconfig_self_join_gate_verdict(void)
{
	return CLUSTER_JOIN_GATE_ALLOW;
}

static void
select_physical_fixture(uint32 segment)
{
	UndoSegmentHeaderData *disk = (UndoSegmentHeaderData *)g_canned_block;

	g_current_segment = g_canned_block_segment = segment;
	if (v2_fixture) {
		UndoSegmentHeaderDataV2 *v2 = (UndoSegmentHeaderDataV2 *)g_canned_block;

		if (!cluster_undo_segment_make_header_v2_bytes(segment, 1, g_canned_block))
			abort();
		v2->wrap_count = 4;
		v2->pd_checksum = pg_checksum_page(g_canned_block, 0);
		memcpy(g_current_resident, g_canned_block, BLCKSZ);
		return;
	}
	memset(g_canned_block, 0, BLCKSZ);
	disk->segment_id = segment;
	disk->owner_instance = 1;
	disk->tt_slots_count = TT_SLOTS_PER_SEGMENT;
	disk->wrap_count = 4;
	if (cold_fixture && segment == 1)
		disk->tt_slots[0] = cold_old_slot;
	memcpy(g_current_resident, g_canned_block, BLCKSZ);
}

static void
roll_current_once(void)
{
	uint32 old = cluster_tt_slot_current_segment(0);
	bool had_active = false;

	g_epoch_hook = NULL;
	g_before_current_acquire_hook = NULL;
	g_after_bind_emit_hook = NULL;
	g_ctrc_overlap_hook = NULL;
	UT_ASSERT_EQ(lock_depth, 0);
	cluster_tt_slot_rollover(0, old + 1, &had_active);
	UT_ASSERT(had_active);
}

ClusterSemanticAdmissionResult
cluster_semantic_activation_modifier_enter(bool writable, ClusterSemanticAdmissionToken *token)
{
	UT_ASSERT(writable);
	modifier_enters++;
	if (modifier_refused) {
		memset(token, 0, sizeof(*token));
		return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
	}
	first_recheck_pending = true;
	*token = target_modifier_token();
	return CLUSTER_SEMANTIC_ADMISSION_OK;
}

/* The allocator now runs under admission. Keep the interleaving at the
 * first post-allocation check, before the actual durable publisher executes. */
static void
active_owner_first_recheck(void)
{
	if (!first_recheck_pending)
		return;
	first_recheck_pending = false;
	if (rollovers_on_enter > 0) {
		rollovers_on_enter--;
		roll_current_once();
	}
	select_physical_fixture(cluster_tt_slot_current_segment(0));
}

void
cluster_semantic_activation_leave(ClusterSemanticAdmissionToken *token)
{
	UT_ASSERT(token->entered);
	modifier_leaves++;
	token->entered = false;
}

uint32
cluster_undo_active_segment_for_node_or_create(int node pg_attribute_unused())
{
	UT_ASSERT(cold_fixture);
	return 1; /* Existing base file is not necessarily an empty TT. */
}

uint32
cluster_undo_tt_rollover_locked(int node, uint32 old, bool *hard_cap)
{
	UT_ASSERT(cold_fixture);
	UT_ASSERT_EQ(node, 0);
	UT_ASSERT_EQ(old, 0);
	UT_ASSERT_EQ(lock_depth, 0);
	cold_selection_calls++;
	*hard_cap = cold_capacity_refused;
	if (cold_capacity_refused)
		return 0;
	/* Only physical selection/current publication is doubled. The actual
	 * allocator, local consumer and durable ACTIVE producer run below. */
	cluster_tt_slot_rollover(node, cold_successor, NULL);
	return cold_successor;
}

bool
cluster_undo_cleaner_wait_for_capacity(uint32 segment pg_attribute_unused(),
									   ClusterCtrcTxnKeyV1 *key pg_attribute_unused())
{
	UT_ASSERT(cold_fixture && cold_capacity_refused);
	return false;
}

TimestampTz
cluster_undo_cleaner_last_liveness_tick_at(void)
{
	return 0;
}
int64
cluster_undo_cleaner_main_loop_iters(void)
{
	return 0;
}
UndoCleanerStatus
cluster_undo_cleaner_status(void)
{
	return 0;
}
const char *
cluster_undo_cleaner_status_to_string(UndoCleanerStatus state pg_attribute_unused())
{
	return "unused";
}
SCN
cluster_scn_current(void)
{
	return 1;
}
uint64
cluster_undo_segment_reuse_count(void)
{
	return 0;
}
uint64
cluster_undo_segment_switch_count(void)
{
	return 0;
}
uint64
cluster_undo_tt_rollover_fail_hard_cap_count(void)
{
	return 0;
}
uint64
cluster_undo_tt_rollover_fail_extend_count(void)
{
	return 0;
}
uint64
cluster_undo_segment_hard_cap_fail_count(void)
{
	return 0;
}

static void
reset_active_owner(void)
{
	void *old_bindings = cluster_tt_local_bindings;

	cluster_tt_local_reset_binding();
	free(old_bindings);
	memset(&allocator_storage, 0, sizeof(allocator_storage));
	ClusterTTSlotShm = &allocator_storage;
	lock_depth = modifier_enters = modifier_leaves = rollovers_on_enter = 0;
	modifier_refused = false;
	first_recheck_pending = false;
	cold_fixture = cold_capacity_refused = v2_fixture = false;
	cold_selection_calls = 0;
	fail_next_memory_allocation = false;
	cold_successor = 2;
	memset(&cold_old_slot, 0, sizeof(cold_old_slot));
	cluster_tt_slot_rollover(0, 1, NULL);
	reset_current_write_mock();
	g_modifier_recheck_hook = active_owner_first_recheck;
	select_physical_fixture(1);
}

static void
require_published_on(uint32 segment)
{
	ClusterCanonicalTxnBinding result;
	volatile bool caught = false;
	volatile bool published = false;

	memset(&result, 0, sizeof(result));
	PG_TRY();
	{
		published = cluster_tt_local_prepare_canonical_active(100, &result);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(!caught);
	UT_ASSERT(published);
	if (caught || !published)
		return;
	UT_ASSERT_EQ(result.segment_id, segment);
	UT_ASSERT_EQ(result.xid, 100);
	UT_ASSERT_EQ(result.segment_generation, 4);
	UT_ASSERT_EQ(result.publish_state, CLUSTER_CANONICAL_TXN_PUBLISHED);
	UT_ASSERT_EQ(g_bind_emit_calls, 1);
	UT_ASSERT_EQ(g_last_bind.segment_id, segment);
	UT_ASSERT_EQ(g_last_bind.xid, 100);
	UT_ASSERT_EQ(g_ctrc_open_calls, 1);
	UT_ASSERT_EQ(cluster_tt_local_binding_count, 1);
	UT_ASSERT_EQ(modifier_enters, modifier_leaves);
	UT_ASSERT_EQ(g_current_pin_calls, g_current_unpin_calls);
	UT_ASSERT_EQ(g_current_acquire_calls, g_current_cancel_calls);
	UT_ASSERT_EQ(lock_depth, 0);
	UT_ASSERT(cluster_tt_local_get_published_binding(100, &result));
}

UT_TEST(test_real_allocator_normal_local_publication)
{
	reset_active_owner();
	require_published_on(1);
}

UT_TEST(test_binding_memory_error_precedes_allocator_and_cold_selection)
{
	for (int cold = 0; cold < 2; cold++) {
		ClusterCanonicalTxnBinding result;
		ClusterTTSlotShmem before;
		volatile bool caught = false;

		reset_active_owner();
		if (cold) {
			memset(&allocator_storage, 0, sizeof(allocator_storage));
			cold_fixture = true;
		}
		before = allocator_storage;
		fail_next_memory_allocation = true;
		PG_TRY();
		{
			(void)cluster_tt_local_prepare_canonical_active(100, &result);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(last_ereport_errcode, ERRCODE_OUT_OF_MEMORY);
		UT_ASSERT(!fail_next_memory_allocation);
		UT_ASSERT_EQ(memcmp(&allocator_storage, &before, sizeof(before)), 0);
		UT_ASSERT_NULL(cluster_tt_local_bindings);
		UT_ASSERT_EQ(cluster_tt_local_binding_count, 0);
		UT_ASSERT_EQ(cluster_tt_local_binding_capacity, 0);
		UT_ASSERT(!cluster_tt_local_has_binding(100));
		UT_ASSERT(!cluster_tt_local_preabort_durable_finish(100));
		UT_ASSERT_EQ(cold_selection_calls, 0);
		UT_ASSERT_EQ(g_bind_emit_calls, 0);
		UT_ASSERT_EQ(g_ctrc_reserve_calls, 0);
		UT_ASSERT_EQ(g_current_acquire_calls, 0);
		UT_ASSERT_EQ(modifier_enters, 1);
		UT_ASSERT_EQ(modifier_leaves, 1);
		UT_ASSERT_EQ(lock_depth, 0);
	}
}

UT_TEST(test_binding_growth_error_preserves_existing_reservations)
{
	ClusterCanonicalTxnBinding result;
	ClusterTTLocalBinding saved[8];
	ClusterTTLocalBinding *before_bindings;
	ClusterTTSlotShmem before;
	volatile bool caught = false;

	reset_active_owner();
	/* Seed the existing table through the original private reservation path;
	 * no durable publication or new transaction authority is simulated. */
	for (int i = 0; i < 8; i++) {
		uint32 segment;
		uint16 slot;
		uint32 slot_id;

		UT_ASSERT(cluster_tt_local_reserve_binding(101 + i, InvalidFullTransactionId, &segment, &slot, &slot_id));
	}
	UT_ASSERT_EQ(cluster_tt_local_binding_count, 8);
	UT_ASSERT_EQ(cluster_tt_local_binding_capacity, 8);
	before_bindings = cluster_tt_local_bindings;
	memcpy(saved, before_bindings, sizeof(saved));
	before = allocator_storage;
	fail_next_memory_allocation = true;
	PG_TRY();
	{
		(void)cluster_tt_local_prepare_canonical_active(100, &result);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(last_ereport_errcode, ERRCODE_OUT_OF_MEMORY);
	UT_ASSERT(!fail_next_memory_allocation);
	UT_ASSERT_EQ(memcmp(&allocator_storage, &before, sizeof(before)), 0);
	UT_ASSERT(cluster_tt_local_bindings == before_bindings);
	UT_ASSERT_EQ(memcmp(cluster_tt_local_bindings, saved, sizeof(saved)), 0);
	UT_ASSERT_EQ(cluster_tt_local_binding_count, 8);
	UT_ASSERT_EQ(cluster_tt_local_binding_capacity, 8);
	UT_ASSERT(!cluster_tt_local_has_binding(100));
	UT_ASSERT(!cluster_tt_local_preabort_durable_finish(100));
	UT_ASSERT_EQ(g_bind_emit_calls, 0);
	UT_ASSERT_EQ(g_ctrc_reserve_calls, 0);
	UT_ASSERT_EQ(g_current_acquire_calls, 0);
	UT_ASSERT_EQ(modifier_enters, 1);
	UT_ASSERT_EQ(modifier_leaves, 1);
	UT_ASSERT_EQ(lock_depth, 0);
}

UT_TEST(test_cold_allocator_preserves_occupied_durable_base)
{
	reset_active_owner();
	memset(&allocator_storage, 0, sizeof(allocator_storage));
	cold_fixture = true;
	cold_old_slot.xid = 4195185;
	cold_old_slot.status = TT_SLOT_COMMITTED;
	cold_old_slot.flags = 1;
	cold_old_slot.commit_scn = ((uint64)1 << 56) | 14274853;
	require_published_on(2);
	UT_ASSERT_EQ(cold_selection_calls, 1);
	UT_ASSERT_EQ(cluster_tt_slot_current_segment(0), 2);
}

UT_TEST(test_cold_fresh_database_uses_same_publication_path)
{
	reset_active_owner();
	memset(&allocator_storage, 0, sizeof(allocator_storage));
	cold_fixture = true;
	cold_successor = 1;
	require_published_on(1);
	UT_ASSERT_EQ(cold_selection_calls, 1);
}

UT_TEST(test_cold_full_pool_refuses_before_binding_or_bind_wal)
{
	ClusterCanonicalTxnBinding result;
	volatile bool caught = false;

	reset_active_owner();
	memset(&allocator_storage, 0, sizeof(allocator_storage));
	cold_fixture = cold_capacity_refused = true;
	PG_TRY();
	{
		(void)cluster_tt_local_prepare_canonical_active(100, &result);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(cold_selection_calls, 1);
	UT_ASSERT_EQ(cluster_tt_slot_current_segment(0), 0);
	UT_ASSERT_EQ(cluster_tt_local_binding_count, 0);
	UT_ASSERT_EQ(g_bind_emit_calls, 0);
}

UT_TEST(test_modifier_refusal_precedes_allocation_and_leaves_abort_without_effects)
{
	for (int cold = 0; cold < 2; cold++) {
		ClusterCanonicalTxnBinding result;
		ClusterTTSlotShmem before;
		volatile bool caught = false;
		volatile bool abort_failed = false;

		reset_active_owner();
		if (cold) {
			memset(&allocator_storage, 0, sizeof(allocator_storage));
			cold_fixture = true;
		}
		before = allocator_storage;
		modifier_refused = true;
		PG_TRY();
		{
			(void)cluster_tt_local_prepare_canonical_active(100, &result);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(last_ereport_errcode, ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS);
		UT_ASSERT_EQ(cluster_tt_local_binding_count, 0);
		UT_ASSERT_EQ(memcmp(&allocator_storage, &before, sizeof(before)), 0);
		UT_ASSERT_EQ(cold_selection_calls, 0);
		UT_ASSERT_EQ(g_bind_emit_calls, 0);
		UT_ASSERT_EQ(g_ctrc_reserve_calls, 0);
		UT_ASSERT_EQ(g_current_acquire_calls, 0);
		UT_ASSERT_EQ(modifier_enters, 1);
		UT_ASSERT_EQ(modifier_leaves, 0);
		PG_TRY();
		{
			UT_ASSERT(!cluster_tt_local_preabort_durable_finish(100));
		}
		PG_CATCH();
		{
			abort_failed = true;
		}
		PG_END_TRY();
		UT_ASSERT(!abort_failed);
	}
}

UT_TEST(test_real_allocator_rolls_after_reserve_before_observation)
{
	reset_active_owner();
	g_epoch_hook = roll_current_once;
	require_published_on(2);
}

UT_TEST(test_real_allocator_rolls_during_modifier_admission)
{
	reset_active_owner();
	rollovers_on_enter = 1;
	require_published_on(2);
}

UT_TEST(test_real_allocator_rolls_while_current_is_acquired)
{
	reset_active_owner();
	g_before_current_acquire_hook = roll_current_once;
	require_published_on(2);
}

UT_TEST(test_real_allocator_rolls_after_bind_keeps_original_identity)
{
	reset_active_owner();
	g_after_bind_emit_hook = roll_current_once;
	require_published_on(1);
	UT_ASSERT_EQ(cluster_tt_slot_current_segment(0), 2);
}

UT_TEST(test_real_allocator_rolls_during_released_ctrc_wait)
{
	reset_active_owner();
	g_ctrc_reserve_retry_countdown = 1;
	g_ctrc_overlap_hook = roll_current_once;
	require_published_on(2);
	UT_ASSERT_EQ(g_current_acquire_calls, 3);
	UT_ASSERT_EQ(g_current_cancel_calls, 3);
	UT_ASSERT_EQ(g_ctrc_reserve_calls, 2);
}

static void
corrupt_same_current_owner(void)
{
	g_before_current_acquire_hook = NULL;
	allocator_storage.per_node[0].slots[0].xid = 999;
}

UT_TEST(test_real_same_segment_identity_conflict_does_not_reallocate)
{
	ClusterCanonicalTxnBinding result;
	volatile bool caught = false;

	reset_active_owner();
	g_before_current_acquire_hook = corrupt_same_current_owner;
	PG_TRY();
	{
		(void)cluster_tt_local_prepare_canonical_active(100, &result);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(g_bind_emit_calls, 0);
	UT_ASSERT_EQ(g_ctrc_reserve_calls, 0);
	UT_ASSERT_EQ(g_current_pin_calls, g_current_unpin_calls);
	UT_ASSERT_EQ(g_current_acquire_calls, g_current_cancel_calls);
	UT_ASSERT_EQ(cluster_tt_local_bindings[0].publish_state, CLUSTER_CANONICAL_TXN_FAILED);
	UT_ASSERT_EQ(cluster_tt_slot_current_segment(0), 1);
}

UT_TEST(test_reselection_preserves_other_local_published_binding)
{
	ClusterCanonicalTxnBinding other;
	ClusterCanonicalTxnBinding result;
	ClusterTTLocalBinding saved;
	volatile bool caught = false;

	reset_active_owner();
	UT_ASSERT(cluster_tt_local_prepare_canonical_active(101, &other));
	saved = cluster_tt_local_bindings[0];
	rollovers_on_enter = 3;
	PG_TRY();
	{
		UT_ASSERT(cluster_tt_local_prepare_canonical_active(100, &result));
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(!caught);
	if (caught)
		return;
	UT_ASSERT_EQ(cluster_tt_local_binding_count, 2);
	UT_ASSERT_EQ(memcmp(&saved, &cluster_tt_local_bindings[0], sizeof(saved)), 0);
	UT_ASSERT_EQ(result.segment_id, 4);
	UT_ASSERT_EQ(result.xid, 100);
	UT_ASSERT_EQ(g_bind_emit_calls, 2);
	UT_ASSERT_EQ(modifier_enters, modifier_leaves);
	UT_ASSERT(cluster_tt_local_get_published_binding(101, &result));
	UT_ASSERT_EQ(memcmp(&other, &result, sizeof(other)), 0);
}

static void
roll_and_request_cancel(void)
{
	roll_current_once();
	InterruptPending = true;
	g_process_interrupt_error = true;
}

UT_TEST(test_cancel_after_unpublished_rollover_leaves_no_failed_binding)
{
	ClusterCanonicalTxnBinding result;
	volatile bool caught = false;

	reset_active_owner();
	g_before_current_acquire_hook = roll_and_request_cancel;
	PG_TRY();
	{
		(void)cluster_tt_local_prepare_canonical_active(100, &result);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(last_ereport_errcode, ERRCODE_QUERY_CANCELED);
	UT_ASSERT_EQ(g_bind_emit_calls, 0);
	UT_ASSERT_EQ(g_ctrc_reserve_calls, 0);
	UT_ASSERT_EQ(cluster_tt_local_binding_count, 0);
	UT_ASSERT_EQ(modifier_enters, modifier_leaves);
	UT_ASSERT_EQ(g_current_pin_calls, g_current_unpin_calls);
	UT_ASSERT_EQ(g_current_acquire_calls, g_current_cancel_calls);
}

UT_TEST(test_real_allocator_repeated_prebind_rollover_does_not_grow_bindings)
{
	reset_active_owner();
	rollovers_on_enter = 4;
	require_published_on(5);
}

UT_TEST(test_real_local_postbind_error_stays_failed_without_reallocation)
{
	ClusterCanonicalTxnBinding result;
	volatile bool caught = false;

	reset_active_owner();
	g_write_hdr_ok = false;
	PG_TRY();
	{
		(void)cluster_tt_local_prepare_canonical_active(100, &result);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(g_bind_emit_calls, 1);
	UT_ASSERT_EQ(g_ctrc_block_post_bind_calls, 1);
	UT_ASSERT_EQ(cluster_tt_local_binding_count, 1);
	UT_ASSERT_EQ(cluster_tt_local_bindings[0].publish_state, CLUSTER_CANONICAL_TXN_FAILED);
	UT_ASSERT_EQ(cluster_tt_local_bindings[0].segment_id, 1);
	UT_ASSERT_EQ(modifier_enters, 1);
	UT_ASSERT_EQ(modifier_leaves, 1);
}

UT_TEST(test_bind_flush_error_leaves_original_local_binding_failed)
{
	ClusterCanonicalTxnBinding result;

	reset_active_owner();
	g_fail_wal_flush = true;
	for (int attempt = 0; attempt < 2; attempt++) {
		volatile bool caught = false;

		PG_TRY();
		{
			(void)cluster_tt_local_prepare_canonical_active(100, &result);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		if (attempt == 0)
			UT_ASSERT_EQ(last_ereport_errcode, ERRCODE_IO_ERROR);
		UT_ASSERT_EQ(g_bind_emit_calls, 1);
		UT_ASSERT_EQ(g_write_hdr_calls, 0);
		UT_ASSERT_EQ(g_ctrc_cancel_pre_bind_calls, 0);
		UT_ASSERT_EQ(g_ctrc_block_post_bind_calls, 1);
		UT_ASSERT_EQ(cluster_tt_local_binding_count, 1);
		UT_ASSERT_EQ(cluster_tt_local_bindings[0].publish_state, CLUSTER_CANONICAL_TXN_FAILED);
		UT_ASSERT(!cluster_tt_local_get_published_binding(100, &result));
		UT_ASSERT_EQ(modifier_enters, modifier_leaves);
		UT_ASSERT_EQ(g_current_pin_calls, g_current_unpin_calls);
		UT_ASSERT(!g_current_active);
	}
}

/* Exercise the real finish consumer with an already-published binding. The
 * terminal receipt is supplied by this fixture; durable commit/abort admission
 * is covered separately. Never refresh the binding's identity from the slot. */
static void
check_terminal_binding_wrap(bool committed)
{
	for (unsigned drift = 0; drift < 6; drift++) {
		ClusterTTLocalBinding *binding;
		ClusterTTSlotAllocEntry *entry;
		int wakeups;

		reset_active_owner();
		require_published_on(1);
		binding = cluster_tt_local_bindings;
		entry = &allocator_storage.per_node[0].slots[binding->slot_offset];
		binding->terminal_state = committed ? CLUSTER_TT_LOCAL_TERMINAL_COMMIT_STAGED
											: CLUSTER_TT_LOCAL_TERMINAL_ABORT_DURABLE;
		if (drift == 1)
			entry->wrap++;
		else if (drift == 2)
			binding->wrap = TT_WRAP_INVALID;
		else if (drift == 3)
			entry->xid++;
		else if (drift == 4)
			allocator_storage.per_node[0].segment_id = 2;
		else if (drift == 5) {
			binding->wrap = TT_WRAP_INVALID;
			entry->wrap = TT_WRAP_INVALID;
		}
		wakeups = g_undo_cleaner_wakeup_calls;
		cluster_tt_local_finish_bindings(committed, committed ? (SCN)91 : InvalidScn);
		UT_ASSERT_EQ(entry->status,
					 drift == 0 ? (committed ? CTS_COMMITTED : CTS_ABORTED) : CTS_ACTIVE);
		UT_ASSERT_EQ(entry->commit_scn, committed && drift == 0 ? (SCN)91 : InvalidScn);
		UT_ASSERT_EQ(g_undo_cleaner_wakeup_calls, wakeups + (drift == 0));
		UT_ASSERT_EQ(entry->xid, drift == 3 ? 101 : 100);
		UT_ASSERT_EQ(entry->wrap, drift == 5 ? TT_WRAP_INVALID : (drift == 1 ? 1 : 0));
		UT_ASSERT_EQ(cluster_tt_local_binding_count, 0);
		UT_ASSERT(cluster_tt_local_bindings == NULL);
		UT_ASSERT_EQ(lock_depth, 0);
		free(binding);
	}
}

UT_TEST(test_real_local_commit_keeps_bound_wrap)
{
	check_terminal_binding_wrap(true);
}

UT_TEST(test_real_local_abort_keeps_bound_wrap)
{
	check_terminal_binding_wrap(false);
}

UT_TEST(test_original_identity_survives_origin_retirement_and_terminal)
{
	for (int committed = 0; committed < 2; committed++) {
		ClusterCtrcTxnKeyV1 key;
		FullTransactionId full = InvalidFullTransactionId;

		reset_active_owner();
		require_published_on(1);
		key = g_ctrc_original_reservation.key;
		UT_ASSERT(cluster_tt_slot_origin_identity_read(&key, &full));
		UT_ASSERT(FullTransactionIdEquals(full, g_ctrc_reserved_original_full));
		/* Original source retirement must not erase the slot-owned handoff. */
		g_ctrc_original_available = false;
		if (committed)
			cluster_tt_slot_mark_committed(key.segment_id, key.slot_offset, key.xid,
									   key.slot_wrap, (SCN)91);
		else
			cluster_tt_slot_mark_aborted(key.segment_id, key.slot_offset, key.xid, key.slot_wrap);
		UT_ASSERT(cluster_tt_slot_origin_identity_read(&key, &full));
		UT_ASSERT(FullTransactionIdEquals(full, g_ctrc_reserved_original_full));
		UT_ASSERT_EQ(lock_depth, 0);
	}
}

UT_TEST(test_original_identity_exact_key_and_slot_lifetime)
{
	ClusterCtrcTxnKeyV1 key;
	ClusterCtrcTxnKeyV1 changed;
	FullTransactionId full;

	reset_active_owner();
	require_published_on(1);
	key = g_ctrc_original_reservation.key;
	UT_ASSERT(cluster_tt_slot_origin_identity_read(&key, &full));
	UT_ASSERT(cluster_tt_slot_origin_identity_retain(&g_ctrc_original_reservation));
	changed = key;
	changed.root_generation++;
	full = g_ctrc_reserved_original_full;
	UT_ASSERT(!cluster_tt_slot_origin_identity_read(&changed, &full));
	UT_ASSERT(!FullTransactionIdIsValid(full));
	changed = key;
	changed.slot_wrap++;
	UT_ASSERT(!cluster_tt_slot_origin_identity_read(&changed, &full));
	cluster_tt_slot_free(key.segment_id, key.slot_offset);
	UT_ASSERT(!cluster_tt_slot_origin_identity_read(&key, &full));
	UT_ASSERT_EQ(cluster_tt_slot_alloc(key.segment_id, key.xid), key.slot_offset);
	/* Same raw identity after FREE is not the former published reservation. */
	UT_ASSERT(!cluster_tt_slot_origin_identity_read(&key, &full));
	cluster_tt_slot_rollover(0, 2, NULL);
	cluster_tt_slot_rollover(0, 1, NULL);
	UT_ASSERT(!cluster_tt_slot_origin_identity_read(&key, &full));
	UT_ASSERT_EQ(lock_depth, 0);
}

UT_TEST(test_missing_origin_identity_never_changes_active_success)
{
	FullTransactionId full;

	reset_active_owner();
	g_ctrc_original_available = false;
	require_published_on(1);
	full = g_ctrc_reserved_original_full;
	UT_ASSERT(!cluster_tt_slot_origin_identity_read(&g_ctrc_original_reservation.key, &full));
	UT_ASSERT(!FullTransactionIdIsValid(full));
	g_ctrc_original_available = true;
	g_ctrc_original_reservation.kind = CTRC_ORIGIN_RESERVATION_EXISTING_OPEN;
	UT_ASSERT(!cluster_tt_slot_origin_identity_retain(&g_ctrc_original_reservation));
	UT_ASSERT(!cluster_tt_slot_origin_identity_read(&g_ctrc_original_reservation.key, &full));
	UT_ASSERT_EQ(lock_depth, 0);
}


UT_TEST(test_original_local_v2_active_to_commit_or_abort_uses_persistent_fullxid)
{
	for (int committed = 0; committed < 2; committed++) {
		ClusterCanonicalTxnBinding binding;
		xl_xact_tt_commit_v2 fold;
		UndoSegmentHeaderDataV2 *disk = (UndoSegmentHeaderDataV2 *)g_canned_block;
		uint64 original;
		reset_active_owner();
		v2_fixture = true;
		select_physical_fixture(1);
		UT_ASSERT(cluster_tt_local_prepare_canonical_active(100, &binding));
		UT_ASSERT_EQ(g_bind_v2_emit_calls, 1);
		/* The ACTIVE fixture reselects physical storage only during allocation.
		 * Terminal admission must retain the already-published canonical page. */
		g_modifier_recheck_hook = NULL;
		original = g_last_bind_v2.original_full_xid;
		UT_ASSERT_EQ(disk->tt_slots[binding.slot_offset].original_full_xid, original);
		/* The terminal producer must consume the captured canonical identity,
		 * even after the optional origin/sidecar source is no longer available. */
		g_ctrc_original_available = false;
		if (committed) {
			UT_ASSERT(cluster_tt_local_precommit_durable_finish(100, 42, &fold));
			UT_ASSERT_EQ(fold.delta.format_version, 2);
			UT_ASSERT_EQ(fold.original_full_xid, original);
			UT_ASSERT_EQ(fold.delta.segment_generation, binding.segment_generation);
			UT_ASSERT_EQ(fold.delta.slot_offset, binding.slot_offset);
			UT_ASSERT_EQ(g_write_hdr_calls, 1); /* Only ACTIVE so far. */
			UT_ASSERT_EQ(modifier_enters, modifier_leaves + 1);
			g_flush_ptr = 0x5000;
			cluster_tt_local_commit_durable_apply(0x5000);
			UT_ASSERT_EQ(disk->tt_slots[binding.slot_offset].status, TT_SLOT_COMMITTED);
			UT_ASSERT_EQ(disk->tt_slots[binding.slot_offset].commit_scn, 42);
		} else {
			UT_ASSERT(cluster_tt_local_preabort_durable_finish(100));
			UT_ASSERT_EQ(g_abort_v2_emit_calls, 1);
			UT_ASSERT_EQ(g_last_abort_v2.original_full_xid, original);
			UT_ASSERT_EQ(disk->tt_slots[binding.slot_offset].status, TT_SLOT_ABORTED);
		}
		UT_ASSERT_EQ(disk->tt_slots[binding.slot_offset].original_full_xid, original);
		UT_ASSERT_EQ(disk->pd_checksum, pg_checksum_page(g_canned_block, 0));
		UT_ASSERT_EQ(memcmp(g_canned_block, g_current_resident, BLCKSZ), 0);
		UT_ASSERT_EQ(modifier_enters, modifier_leaves);
		UT_ASSERT_EQ(g_current_pin_calls, g_current_unpin_calls);
		UT_ASSERT_EQ(lock_depth, 0);
	}
}

/* Drive the local owner with independent transaction-state and PGPROC values.
 * The linked publisher still validates the real allocator and block-zero page. */
static void
set_backend_top(uint32 epoch, TransactionId xid)
{
	g_xact_top_full = FullTransactionIdFromEpochAndXid(epoch, xid);
	MyProc->xid = xid;
	pg_atomic_write_u64(&MyProc->cluster_top_full_xid_atomic,
						U64FromFullTransactionId(g_xact_top_full));
}

static void
setup_top_owner(void)
{
	reset_active_owner();
	v2_fixture = true;
	set_backend_top(9, 100);
	g_ctrc_reserve_result = CLUSTER_CTRC_ORIGIN_RESERVE_REFUSED;
	g_ctrc_original_available = false;
}

static bool
try_top(TransactionId xid, ClusterCanonicalTxnBinding *out)
{
	volatile bool ok = false;
	PG_TRY();
	{
		ok = cluster_tt_local_prepare_top_active(xid, out);
	}
	PG_CATCH();
	{
		ok = false;
	}
	PG_END_TRY();
	return ok;
}

static void
replace_top_epoch(void)
{
	set_backend_top(10, 100);
}

UT_TEST(test_top_bind_uses_original_pgproc_without_ctrc)
{
	ClusterCanonicalTxnBinding out, retry;
	UndoSegmentHeaderDataV2 *page = (UndoSegmentHeaderDataV2 *)g_canned_block;

	setup_top_owner();
	UT_ASSERT(try_top(100, &out));
	if (out.publish_state != CLUSTER_CANONICAL_TXN_PUBLISHED)
		return;
	UT_ASSERT_EQ(out.segment_generation, 4);
	UT_ASSERT_EQ(g_bind_v2_emit_calls, 1);
	UT_ASSERT_EQ(g_last_bind_v2.original_full_xid, UINT64_C(0x900000064));
	UT_ASSERT_EQ(page->tt_slots[out.slot_offset].original_full_xid, g_last_bind_v2.original_full_xid);
	UT_ASSERT_EQ(g_flushed_lsn_at_write, out.active_lsn);
	UT_ASSERT_EQ(memcmp(page, g_current_resident, BLCKSZ), 0);
	UT_ASSERT(try_top(100, &retry));
	UT_ASSERT_EQ(memcmp(&out, &retry, sizeof(out)), 0);
	replace_top_epoch();
	UT_ASSERT(!try_top(100, &retry));
	UT_ASSERT_EQ(g_ctrc_reserve_calls, 0);
	UT_ASSERT_EQ(g_ctrc_open_calls, 0);
	UT_ASSERT_EQ(g_reserved_identity_reads, 0);
	UT_ASSERT_EQ(g_bind_v2_emit_calls, 1);
	UT_ASSERT_EQ(modifier_enters, modifier_leaves);
}

UT_TEST(test_top_bind_requires_exact_live_top_before_allocation)
{
	ClusterCanonicalTxnBinding out;
	for (int cut = 0; cut < 4; cut++) {
		TransactionId requested = 100;

		setup_top_owner();
		if (cut == 0)
			requested = 101; /* A child's raw XID cannot stand in for its top. */
		else if (cut == 1)
			pg_atomic_write_u64(&MyProc->cluster_top_full_xid_atomic, UINT64_C(0xa00000064));
		else if (cut == 2)
			g_xact_top_full = InvalidFullTransactionId;
		else
			MyProc->xid = InvalidTransactionId;
		UT_ASSERT(!try_top(requested, &out));
		UT_ASSERT_EQ(cluster_tt_local_binding_count, 0);
		UT_ASSERT_EQ(modifier_enters, 0);
		UT_ASSERT_EQ(g_ctrc_reserve_calls, 0);
		UT_ASSERT_EQ(g_bind_emit_calls, 0);
	}
}

static void
install_prior_top(bool terminal)
{
	UndoSegmentHeaderDataV2 *page = (UndoSegmentHeaderDataV2 *) g_canned_block;
	TTSlotV2 *slot = &page->tt_slots[0];

	slot->xid = 100;
	slot->original_full_xid = UINT64_C(0x800000064);
	slot->status = terminal ? TT_SLOT_COMMITTED : TT_SLOT_ACTIVE;
	slot->commit_scn = terminal ? 41 : InvalidScn;
	page->pd_checksum = pg_checksum_page(g_canned_block, 0);
	memcpy(g_current_resident, page, BLCKSZ);
}

static void
install_prior_committed(void)
{
	install_prior_top(true);
}

static void
install_same_raw_active(void)
{
	install_prior_top(false);
}

static void
change_allocation_epoch(void)
{
	g_cluster_epoch++;
}

UT_TEST(test_top_bind_pre_wal_refusal_keeps_abortable_reservation)
{
	ClusterCanonicalTxnBinding out;
	for (int cut = 0; cut < 6; cut++) {
		setup_top_owner();
		if (cut == 0)
			v2_fixture = false;
		else if (cut == 1)
			g_current_generation.value++; /* Disk still has generation 4. */
		else if (cut == 2)
			g_before_current_acquire_hook = replace_top_epoch;
		else if (cut == 3)
			g_before_current_acquire_hook = install_prior_committed;
		else if (cut == 4)
			g_before_current_acquire_hook = install_same_raw_active;
		else
			g_before_current_acquire_hook = change_allocation_epoch;
		UT_ASSERT(!try_top(100, &out));
		UT_ASSERT_EQ(g_bind_emit_calls, 0);
		UT_ASSERT_EQ(g_write_hdr_calls, 0);
		UT_ASSERT_EQ(g_ctrc_reserve_calls, 0);
		UT_ASSERT_EQ(cluster_tt_local_binding_count, 1);
		UT_ASSERT_EQ(cluster_tt_local_bindings[0].publish_state, CLUSTER_CANONICAL_TXN_RESERVED);
		UT_ASSERT_EQ(modifier_enters, modifier_leaves);
		UT_ASSERT_EQ(g_current_pin_calls, g_current_unpin_calls);
		if (cut == 3 || cut == 4) {
			UndoSegmentHeaderDataV2 *page = (UndoSegmentHeaderDataV2 *)g_canned_block;

			UT_ASSERT_EQ(page->tt_slots[0].original_full_xid, UINT64_C(0x800000064));
			UT_ASSERT_EQ(page->tt_slots[0].status, cut == 3 ? TT_SLOT_COMMITTED : TT_SLOT_ACTIVE);
			UT_ASSERT_EQ(memcmp(page, g_current_resident, BLCKSZ), 0);
		}
		UT_ASSERT(!cluster_tt_local_preabort_durable_finish(100));
		cluster_tt_local_finish_bindings(false, InvalidScn);
		UT_ASSERT_EQ(allocator_storage.per_node[0].slots[0].status, CTS_ABORTED);
		UT_ASSERT_EQ(cluster_tt_local_binding_count, 0);
	}
}

static void
change_bound_root(void)
{
	g_current_root_drift = true;
}

UT_TEST(test_top_bind_post_wal_failure_retains_exact_recovery_identity)
{
	ClusterCanonicalTxnBinding out;
	for (int cut = 0; cut < 6; cut++) {
		xl_xact_tt_commit_v2 fold;
		volatile bool commit_refused = false;

		setup_top_owner();
		if (cut == 0)
			g_after_bind_emit_hook = replace_top_epoch;
		else if (cut == 1)
			g_fail_wal_flush = true;
		else if (cut == 2)
			g_after_bind_emit_hook = change_bound_root;
		else if (cut == 3)
			g_bind_emit_error = true;
		else if (cut == 4)
			g_after_header_write = replace_top_epoch;
		else
			g_after_bind_emit_hook = corrupt_same_current_owner;
		UT_ASSERT(!try_top(100, &out));
		UT_ASSERT_EQ(g_bind_v2_emit_calls, 1);
		if (cut != 3)
			UT_ASSERT_EQ(g_last_bind_v2.original_full_xid, UINT64_C(0x900000064));
		UT_ASSERT_EQ(cluster_tt_local_binding_count, 1);
		UT_ASSERT_EQ(cluster_tt_local_bindings[0].publish_state, CLUSTER_CANONICAL_TXN_FAILED);
		UT_ASSERT_EQ(cluster_tt_local_bindings[0].segment_generation, 4);
		UT_ASSERT_EQ(U64FromFullTransactionId(cluster_tt_local_bindings[0].original_top),
					 UINT64_C(0x900000064));
		UT_ASSERT_EQ(cluster_tt_local_bindings[0].active_lsn,
					 cut == 3 ? InvalidXLogRecPtr : g_bind_emit_lsn);
		UT_ASSERT_EQ(g_write_hdr_calls, cut == 4 ? 1 : 0);
		if (cut == 4) {
			const UndoSegmentHeaderDataV2 *page = (const UndoSegmentHeaderDataV2 *)g_canned_block;

			UT_ASSERT_EQ(page->tt_slots[0].original_full_xid, g_last_bind_v2.original_full_xid);
			UT_ASSERT_EQ(page->tt_slots[0].status, TT_SLOT_ACTIVE);
			UT_ASSERT_EQ(memcmp(page, g_current_resident, BLCKSZ), 0);
		}
		PG_TRY();
		{
			(void)cluster_tt_local_precommit_durable_finish(100, 42, &fold);
		}
		PG_CATCH();
		{
			commit_refused = true;
		}
		PG_END_TRY();
		UT_ASSERT(commit_refused);
		UT_ASSERT(!try_top(100, &out));
		UT_ASSERT_EQ(g_bind_v2_emit_calls, 1);
		UT_ASSERT_EQ(g_ctrc_reserve_calls, 0);
		UT_ASSERT_EQ(modifier_enters, modifier_leaves);
		UT_ASSERT_EQ(g_current_pin_calls, g_current_unpin_calls);
	}
}

UT_TEST(test_top_bind_uses_existing_terminal_writers)
{
	for (int commit = 0; commit < 2; commit++) {
		ClusterCanonicalTxnBinding binding;
		xl_xact_tt_commit_v2 fold;
		UndoSegmentHeaderDataV2 *page = (UndoSegmentHeaderDataV2 *)g_canned_block;

		setup_top_owner();
		UT_ASSERT(try_top(100, &binding));
		if (binding.publish_state != CLUSTER_CANONICAL_TXN_PUBLISHED)
			return;
		g_modifier_recheck_hook = NULL;
		if (commit) {
			UT_ASSERT(cluster_tt_local_precommit_durable_finish(100, 42, &fold));
			UT_ASSERT_EQ(fold.original_full_xid, g_last_bind_v2.original_full_xid);
			g_flush_ptr = 0x5000;
			cluster_tt_local_commit_durable_apply(g_flush_ptr);
		} else {
			UT_ASSERT(cluster_tt_local_preabort_durable_finish(100));
			UT_ASSERT_EQ(g_abort_v2_emit_calls, 1);
		}
		UT_ASSERT_EQ(page->tt_slots[binding.slot_offset].original_full_xid,
					 g_last_bind_v2.original_full_xid);
		UT_ASSERT_EQ(page->tt_slots[binding.slot_offset].status,
					 commit ? TT_SLOT_COMMITTED : TT_SLOT_ABORTED);
		UT_ASSERT_EQ(g_ctrc_reserve_calls, 0);
		UT_ASSERT_EQ(g_reserved_identity_reads, 0);
		UT_ASSERT_EQ(modifier_enters, modifier_leaves);
	}
}

static void
check_top_terminal_rejects_replacement(bool commit, bool legacy_page)
{
	ClusterCanonicalTxnBinding binding;
	UndoSegmentHeaderDataV2 *v2 = (UndoSegmentHeaderDataV2 *)g_canned_block;
	PGAlignedBlock before;
	static xl_xact_tt_commit_v2 fold;
	const xl_xact_tt_commit_v2 untouched = {0};
	volatile bool refused = false;
	int reads_after_bind;

	setup_top_owner();
	UT_ASSERT(try_top(100, &binding));
	if (binding.publish_state != CLUSTER_CANONICAL_TXN_PUBLISHED)
		return;
	g_modifier_recheck_hook = NULL;
	fold = untouched;
	UT_ASSERT_EQ(g_write_hdr_calls, 1);
	UT_ASSERT_EQ(v2->tt_slots[binding.slot_offset].original_full_xid, UINT64_C(0x900000064));

	/* Replace both images and seal the replacement. Keep the original
	 * segment generation, ACTIVE slot, xid and wrap in either layout. */
	if (legacy_page) {
		UndoSegmentHeaderData *v1 = (UndoSegmentHeaderData *)g_canned_block;
		TTSlot active;

		memcpy(&active, &v2->tt_slots[binding.slot_offset], sizeof(active));
		cluster_undo_segment_make_header_bytes(binding.segment_id, binding.origin_instance,
											   g_canned_block);
		v1->wrap_count = binding.segment_generation;
		v1->tt_slots[binding.slot_offset] = active;
	} else
		v2->tt_slots[binding.slot_offset].original_full_xid = UINT64_C(0xa00000064);
	UT_ASSERT(cluster_undo_segment_header_seal(g_canned_block));
	memcpy(g_current_resident, g_canned_block, BLCKSZ);
	memcpy(before.data, g_canned_block, BLCKSZ);
	reads_after_bind = g_read_block_calls;

	PG_TRY();
	{
		if (commit)
			(void)cluster_tt_local_precommit_durable_finish(100, 42, &fold);
		else
			(void)cluster_tt_local_preabort_durable_finish(100);
	}
	PG_CATCH();
	{
		refused = true;
	}
	PG_END_TRY();
	UT_ASSERT(refused);
	UT_ASSERT_EQ(last_ereport_errcode, ERRCODE_DATA_CORRUPTED);
	UT_ASSERT_EQ(g_read_block_calls, reads_after_bind + 1);
	UT_ASSERT_EQ(memcmp(&fold, &untouched, sizeof(fold)), 0);
	UT_ASSERT_EQ(g_commit_0x30_emits + g_abort_exact_emit_calls + g_abort_v2_emit_calls, 0);
	UT_ASSERT_EQ(g_flushed_lsn, binding.active_lsn);
	UT_ASSERT_EQ(g_write_hdr_calls, 1); /* BIND only */
	UT_ASSERT_EQ(memcmp(before.data, g_canned_block, BLCKSZ), 0);
	UT_ASSERT_EQ(memcmp(before.data, g_current_resident, BLCKSZ), 0);
	UT_ASSERT_EQ(cluster_tt_local_bindings[0].terminal_state, CLUSTER_TT_LOCAL_TERMINAL_NONE);
	UT_ASSERT_EQ(U64FromFullTransactionId(cluster_tt_local_bindings[0].original_top),
				 g_last_bind_v2.original_full_xid);
	UT_ASSERT_EQ(g_current_pin_calls, g_current_unpin_calls);
	UT_ASSERT_EQ(g_current_acquire_calls, g_current_cancel_calls);
	UT_ASSERT_EQ(modifier_enters, modifier_leaves);
	UT_ASSERT_EQ(g_writer_fd_open + g_pin_reserved + MyProc->delayChkptFlags, 0);
}

UT_TEST(test_top_commit_refuses_same_raw_different_epoch)
{
	check_top_terminal_rejects_replacement(true, false);
}

UT_TEST(test_top_abort_refuses_same_raw_different_epoch)
{
	check_top_terminal_rejects_replacement(false, false);
}

UT_TEST(test_top_commit_refuses_tt32_replacement)
{
	check_top_terminal_rejects_replacement(true, true);
}

UT_TEST(test_top_abort_refuses_tt32_replacement)
{
	check_top_terminal_rejects_replacement(false, true);
}

int
main(void)
{
	UT_PLAN(33);
	UT_RUN(test_binding_memory_error_precedes_allocator_and_cold_selection);
	UT_RUN(test_binding_growth_error_preserves_existing_reservations);
	UT_RUN(test_modifier_refusal_precedes_allocation_and_leaves_abort_without_effects);
	UT_RUN(test_cold_allocator_preserves_occupied_durable_base);
	UT_RUN(test_cold_fresh_database_uses_same_publication_path);
	UT_RUN(test_cold_full_pool_refuses_before_binding_or_bind_wal);
	UT_RUN(test_real_allocator_normal_local_publication);
	UT_RUN(test_real_allocator_rolls_after_reserve_before_observation);
	UT_RUN(test_real_allocator_rolls_during_modifier_admission);
	UT_RUN(test_real_allocator_rolls_while_current_is_acquired);
	UT_RUN(test_real_allocator_rolls_after_bind_keeps_original_identity);
	UT_RUN(test_real_allocator_rolls_during_released_ctrc_wait);
	UT_RUN(test_real_same_segment_identity_conflict_does_not_reallocate);
	UT_RUN(test_reselection_preserves_other_local_published_binding);
	UT_RUN(test_cancel_after_unpublished_rollover_leaves_no_failed_binding);
	UT_RUN(test_real_allocator_repeated_prebind_rollover_does_not_grow_bindings);
	UT_RUN(test_real_local_postbind_error_stays_failed_without_reallocation);
	UT_RUN(test_bind_flush_error_leaves_original_local_binding_failed);
	UT_RUN(test_real_local_commit_keeps_bound_wrap);
	UT_RUN(test_real_local_abort_keeps_bound_wrap);
	UT_RUN(test_original_identity_survives_origin_retirement_and_terminal);
	UT_RUN(test_original_identity_exact_key_and_slot_lifetime);
	UT_RUN(test_missing_origin_identity_never_changes_active_success);
	UT_RUN(test_original_local_v2_active_to_commit_or_abort_uses_persistent_fullxid);
	UT_RUN(test_top_bind_uses_original_pgproc_without_ctrc);
	UT_RUN(test_top_bind_requires_exact_live_top_before_allocation);
	UT_RUN(test_top_bind_pre_wal_refusal_keeps_abortable_reservation);
	UT_RUN(test_top_bind_post_wal_failure_retains_exact_recovery_identity);
	UT_RUN(test_top_bind_uses_existing_terminal_writers);
	UT_RUN(test_top_commit_refuses_same_raw_different_epoch);
	UT_RUN(test_top_abort_refuses_same_raw_different_epoch);
	UT_RUN(test_top_commit_refuses_tt32_replacement);
	UT_RUN(test_top_abort_refuses_tt32_replacement);
	UT_DONE();
	return ut_failed_count != 0;
}

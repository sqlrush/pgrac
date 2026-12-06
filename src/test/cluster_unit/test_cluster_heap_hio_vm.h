/*-------------------------------------------------------------------------
 *
 * test_cluster_heap_hio_vm.h
 *    Real heap-allocation VM pin-lifetime test fixture.
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_heap_hio_vm.h
 *
 * Author: SqlRush <sqlrush@gmail.com>
 * Portions Copyright (c) 2026, pgrac contributors
 *
 *-------------------------------------------------------------------------
 */

/* Real HIO pin/relock bodies. The controlled buffer boundary detects a
 * blocking acquire with passive VM pins, instead of hanging this test. */
static PGAlignedBlock hio_pages[4];
static int hio_refs[4];
static bool hio_locks[4];
static int hio_wait_pin_conflicts, hio_waits, hio_reads, hio_repin_failures;
static int hio_pair_misses, hio_pair_probes, hio_ordered_acquires;
static Buffer hio_heap_buffers[2];
static bool hio_remap_on_refresh;
static int hio_data_reads, hio_refresh_error_at, hio_backoffs;
static BlockNumber hio_read_order[4];
static Buffer hio_read(Relation relation, BlockNumber block);

static BlockNumber
hio_block(Buffer buffer)
{
	UT_ASSERT(buffer == hio_heap_buffers[0] || buffer == hio_heap_buffers[1]);
	return buffer == hio_heap_buffers[0] ? 0 : 1;
}

static void
hio_backoff(long usec)
{
	UT_ASSERT_EQ(usec, 1000);
	UT_ASSERT_EQ(hio_refs[0] + hio_refs[1], 0);
	UT_ASSERT(!hio_locks[0] && !hio_locks[1]);
	hio_backoffs++;
}
static bool hio_stale_pin;
static int hio_stale_attempts;
static int hio_trace_begins, hio_trace_cycles, hio_trace_phases[4], hio_trace_ends;
static void
hio_trace_begin(Buffer first, Buffer second)
{
	UT_ASSERT(first != second);
	hio_trace_begins++;
}
static void
hio_trace_cycle(void)
{
	hio_trace_cycles++;
}
static void
hio_trace_phase(int phase)
{
	UT_ASSERT(phase >= 0 && phase < 4);
	hio_trace_phases[phase]++;
}
static void
hio_trace_end(void)
{
	hio_trace_ends++;
}
/* The owned publisher is tested separately; this fixture observes the actual
 * pair helper's calls without depending on shared-memory setup. */
#define cluster_content_trace_pair(target, missed) ((void)(target), (void)(missed))
#define cluster_content_trace_wait_clear(kind) ((void)(kind))
#define cluster_content_trace_pair_begin hio_trace_begin
#define cluster_content_trace_pair_cycle hio_trace_cycle
#define cluster_content_trace_pair_phase hio_trace_phase
#define cluster_content_trace_pair_end hio_trace_end
#define CLPAIR_FIRST 0
#define CLPAIR_CONDITIONAL_SECOND 1
#define CLPAIR_RESOLVE_SECOND 2
#define CLPAIR_DONE 3
static int hio_recent_calls, hio_fail_recent_at;
static bool hio_make_second_visible, hio_cancel;
static bool hio_same_vm, hio_enforce_wait_order;
static bool hio_extension_fill_first;
static sigjmp_buf hio_jump;

static Buffer
hio_map(BlockNumber heap_block)
{
	return heap_block == 0 || hio_same_vm ? 3 : 4;
}

static void
hio_lock(Buffer buffer, int mode)
{
	UT_ASSERT(buffer == 1 || buffer == 2);
	if (mode == BUFFER_LOCK_UNLOCK) {
		UT_ASSERT(hio_locks[buffer - 1]);
		hio_locks[buffer - 1] = false;
		return;
	}
	UT_ASSERT((!hio_locks[0] && !hio_locks[1])
			  || (RelationUsesLocalBuffers(&relation_data) && buffer == 2 && hio_locks[0]
				  && !hio_locks[1]));
	hio_waits++;
	if (hio_enforce_wait_order && hio_refs[2] + hio_refs[3] != 0) {
		hio_wait_pin_conflicts++;
		siglongjmp(hio_jump, 1);
	}
	/* A blocking current acquire is the fixture's stand-in for refreshing
	 * the rejected KO/current sample.  The caller keeps both pins and uses
	 * the normal LockBuffer path instead of rereading either block. */
	if (hio_stale_attempts > 0 && hio_stale_pin && hio_refs[2] + hio_refs[3] == 0)
		hio_stale_pin = false;
	hio_locks[buffer - 1] = true;
	if (hio_make_second_visible)
		PageSetAllVisible(hio_pages[hio_heap_buffers[1] - 1].data);
}

static bool
hio_conditional(Buffer buffer)
{
	hio_pair_probes++;
	if (hio_stale_pin) {
		/* A blocking content-lock acquire cannot refresh a KO pin sample. */
		if (++hio_stale_attempts == 8)
			siglongjmp(hio_jump, 3);
		return false;
	}
	if (hio_pair_misses > 0) {
		hio_pair_misses--;
		return false;
	}
	UT_ASSERT(!hio_locks[buffer - 1]);
	hio_locks[buffer - 1] = true;
	return true;
}

/* The real bufmgr scope/held-lock gate is exercised separately. Here the
 * boundary admits only the normalized pair and detects a generic second
 * blocking acquire, a second fast probe, or a retained VM pin. */
static bool
hio_lock_heap_pair(Relation relation, Buffer first, Buffer second)
{
	UT_ASSERT(relation == &relation_data);
	if (RelationUsesLocalBuffers(relation))
		return false;
	UT_ASSERT_EQ(hio_block(first), 0);
	UT_ASSERT_EQ(hio_block(second), 1);
	UT_ASSERT(hio_locks[first - 1]);
	UT_ASSERT(!hio_locks[second - 1]);
	UT_ASSERT_EQ(hio_refs[2] + hio_refs[3], 0);
	UT_ASSERT_EQ(hio_pair_probes, 1);
	hio_ordered_acquires++;
	hio_waits++;
	hio_locks[second - 1] = true;
	return true;
}

static bool
hio_conditional_checked(Buffer buffer, bool *pin_invalid)
{
	*pin_invalid = hio_stale_pin;
	return hio_conditional(buffer);
}

static void
hio_release(Buffer buffer)
{
	UT_ASSERT(buffer >= 1 && buffer <= 4);
	UT_ASSERT(hio_refs[buffer - 1] > 0);
	hio_refs[buffer - 1]--;
}

static bool
hio_pin_ok(BlockNumber heap_block, Buffer vm)
{
	return vm == hio_map(heap_block) && hio_refs[vm - 1] > 0;
}

static void
hio_pin(Relation relation, BlockNumber heap_block, Buffer *vm)
{
	UT_ASSERT(!hio_locks[0] && !hio_locks[1]);
	if (hio_enforce_wait_order)
		UT_ASSERT_EQ(hio_refs[2] + hio_refs[3], 0);
	hio_reads++;
	if (hio_pin_ok(heap_block, *vm))
		return;
	if (BufferIsValid(*vm))
		hio_release(*vm);
	*vm = hio_map(heap_block);
	hio_refs[*vm - 1]++;
}

static bool
hio_recent(Relation relation, BlockNumber heap_block, Buffer recent, Buffer *vm)
{
	UT_ASSERT(hio_locks[hio_heap_buffers[heap_block] - 1]);
	UT_ASSERT(!BufferIsValid(*vm));
	hio_recent_calls++;
	if (hio_recent_calls == hio_fail_recent_at)
		return false;
	if (hio_repin_failures > 0) {
		hio_repin_failures--;
		return false;
	}
	if (recent != hio_map(heap_block))
		return false;
	*vm = recent;
	hio_refs[*vm - 1]++;
	return true;
}

#undef LockBuffer
#undef ReleaseBuffer
#undef BufferGetPage
#undef visibilitymap_pin
#undef visibilitymap_pin_recent
#define LockBuffer hio_lock
#define ClusterLockBufferHeapPair hio_lock_heap_pair
#define ReleaseBuffer hio_release
#define BufferGetPage(buffer) (hio_pages[(buffer) - 1].data)
#define ConditionalLockBuffer hio_conditional
#define ConditionalLockBufferWithPinCheck hio_conditional_checked
#undef BufferGetBlockNumber
#define BufferGetBlockNumber hio_block
#define BufferIsPinnedByMe(buffer) (BufferIsValid(buffer) && hio_refs[(buffer) - 1] > 0)
#undef ReadBuffer
#define ReadBuffer hio_read
#undef pg_usleep
#define pg_usleep hio_backoff
#undef elog
#define elog(level, ...) fixture_error()
#define visibilitymap_pin hio_pin
#define visibilitymap_pin_recent hio_recent
#define visibilitymap_pin_ok hio_pin_ok
#define cluster_storage_mode_enabled() hio_enforce_wait_order
#undef CHECK_FOR_INTERRUPTS
#define CHECK_FOR_INTERRUPTS()                                                                     \
	do {                                                                                           \
		if (hio_cancel)                                                                            \
			siglongjmp(hio_jump, 2);                                                               \
	} while (0)
#include "test_cluster_heap_hio_vm.inc"

static void
hio_reset(bool same_vm)
{
	int i;

	memset(hio_pages, 0, sizeof(hio_pages));
	memset(hio_refs, 0, sizeof(hio_refs));
	memset(hio_locks, 0, sizeof(hio_locks));
	hio_wait_pin_conflicts = hio_waits = hio_reads = hio_repin_failures = 0;
	hio_pair_misses = hio_pair_probes = hio_ordered_acquires = 0;
	hio_heap_buffers[0] = 1;
	hio_heap_buffers[1] = 2;
	hio_remap_on_refresh = false;
	hio_data_reads = hio_refresh_error_at = hio_backoffs = 0;
	memset(hio_read_order, 0, sizeof(hio_read_order));
	hio_stale_pin = false;
	hio_stale_attempts = 0;
	hio_trace_begins = hio_trace_cycles = hio_trace_ends = 0;
	memset(hio_trace_phases, 0, sizeof(hio_trace_phases));
	hio_recent_calls = hio_fail_recent_at = 0;
	hio_make_second_visible = hio_cancel = false;
	hio_same_vm = same_vm;
	hio_extension_fill_first = false;
	hio_enforce_wait_order = true;
	NBuffers = 4;
	relation_data.rd_rel = &relation_class;
	relation_class.relpersistence = RELPERSISTENCE_PERMANENT;
	for (i = 0; i < 2; i++) {
		PageHeader page = (PageHeader)hio_pages[i].data;

		page->pd_lower = SizeOfPageHeaderData;
		page->pd_upper = page->pd_special = BLCKSZ;
	}
	PageSetAllVisible(hio_pages[0].data);
	PageSetAllVisible(hio_pages[1].data);
}

/* Both caller orders must use one fast probe, then one ordered blocking
 * fallback. A boundary fixture is not a native two-backend progress proof. */
UT_TEST(actual_hio_pair_one_probe_then_ordered_fallback_in_both_orders)
{
	int first;

	for (first = 1; first <= 2; first++) {
		hio_reset(false);
		hio_pair_misses = 3;
		{
			Buffer first_buffer = first, second_buffer = 3 - first;

			cluster_hio_lock_buffer_pair(&relation_data, &first_buffer, &second_buffer);
		}
		UT_ASSERT_EQ(hio_pair_misses, 2);
		UT_ASSERT_EQ(hio_pair_probes, 1);
		UT_ASSERT_EQ(hio_ordered_acquires, 1);
		UT_ASSERT_EQ(hio_waits, 3);
		UT_ASSERT_EQ(hio_wait_pin_conflicts, 0);
		UT_ASSERT(hio_locks[0] && hio_locks[1]);
	}
}

UT_TEST(actual_hio_local_pair_uses_native_ordered_fallback)
{
	Buffer first = 2, second = 1;

	hio_reset(false);
	relation_class.relpersistence = RELPERSISTENCE_TEMP;
	hio_pair_misses = 3;
	if (sigsetjmp(failure_jump, 0) == 0)
		cluster_hio_lock_buffer_pair(&relation_data, &first, &second);
	else
		UT_ASSERT(false);
	UT_ASSERT_EQ(first, 2);
	UT_ASSERT_EQ(second, 1);
	UT_ASSERT_EQ(hio_pair_probes, 1);
	UT_ASSERT_EQ(hio_ordered_acquires, 0);
	UT_ASSERT_EQ(hio_waits, 3);
	UT_ASSERT(hio_locks[0] && hio_locks[1]);
}

UT_TEST(actual_hio_pair_observes_each_cycle_and_resolution_leg)
{
	int first;

	for (first = 1; first <= 2; first++) {
		hio_reset(false);
		hio_pair_misses = 3;
		{
			Buffer first_buffer = first, second_buffer = 3 - first;

			cluster_hio_lock_buffer_pair(&relation_data, &first_buffer, &second_buffer);
		}
		UT_ASSERT_EQ(hio_trace_begins, 1);
		UT_ASSERT_EQ(hio_trace_cycles, 1);
		UT_ASSERT_EQ(hio_trace_phases[CLPAIR_FIRST], 1);
		UT_ASSERT_EQ(hio_trace_phases[CLPAIR_CONDITIONAL_SECOND], 1);
		UT_ASSERT_EQ(hio_trace_phases[CLPAIR_RESOLVE_SECOND], 1);
		UT_ASSERT_EQ(hio_trace_phases[CLPAIR_DONE], 1);
		UT_ASSERT_EQ(hio_trace_ends, 1);
		UT_ASSERT_EQ(hio_waits, 3);
		UT_ASSERT(hio_locks[0] && hio_locks[1]);
	}
}

UT_TEST(actual_hio_pair_stale_pin_reacquires_current_without_disk_reread)
{
	int order;

	for (order = 0; order < 2; order++) {
		Buffer first = order == 0 ? 1 : 2, second = 3 - first;
		bool completed = false;

		hio_reset(false);
		hio_refs[0] = hio_refs[1] = 1;
		hio_stale_pin = hio_remap_on_refresh = true;
		if (sigsetjmp(hio_jump, 0) == 0) {
			cluster_hio_lock_buffer_pair(&relation_data, &first, &second);
			completed = true;
		}
		UT_ASSERT(completed);
		UT_ASSERT(!hio_stale_pin);
		UT_ASSERT_EQ(hio_stale_attempts, 1);
		UT_ASSERT_EQ(hio_backoffs, 0);
		UT_ASSERT_EQ(hio_data_reads, 0);
		UT_ASSERT_EQ(hio_waits, 5);
		UT_ASSERT_EQ(hio_pair_probes, 1);
		UT_ASSERT_EQ(hio_ordered_acquires, 1);
		UT_ASSERT_EQ(first, order == 0 ? 1 : 2);
		UT_ASSERT_EQ(second, order == 0 ? 2 : 1);
		UT_ASSERT_EQ(hio_refs[0], 1);
		UT_ASSERT_EQ(hio_refs[1], 1);
		UT_ASSERT(hio_locks[0] && hio_locks[1]);
	}
}

UT_TEST(actual_hio_single_relock_carries_no_vm_pin)
{
	Buffer vm = InvalidBuffer;
	bool completed = false;

	hio_reset(false);
	hio_locks[0] = true;
	if (sigsetjmp(hio_jump, 0) == 0) {
		(void)GetVisibilityMapPins(&relation_data, &(Buffer){ 1 }, &(Buffer){ InvalidBuffer }, 0,
								   InvalidBlockNumber, &vm, NULL, InvalidBlockNumber);
		completed = true;
	}
	UT_ASSERT(completed);
	UT_ASSERT_EQ(hio_wait_pin_conflicts, 0);
	UT_ASSERT(hio_locks[0] && hio_pin_ok(0, vm));
}

UT_TEST(actual_hio_pair_relock_carries_neither_vm_alias)
{
	int same;

	for (same = 0; same < 2; same++) {
		Buffer first_vm = InvalidBuffer, second_vm = InvalidBuffer;
		bool completed = false;

		hio_reset(same != 0);
		hio_locks[0] = hio_locks[1] = true;
		hio_pair_misses = 1;
		if (sigsetjmp(hio_jump, 0) == 0) {
			(void)GetVisibilityMapPins(&relation_data, &(Buffer){ 2 }, &(Buffer){ 1 }, 1, 0,
									   &second_vm, &first_vm, InvalidBuffer);
			completed = true;
		}
		UT_ASSERT(completed);
		UT_ASSERT_EQ(hio_wait_pin_conflicts, 0);
		UT_ASSERT(hio_locks[0] && hio_locks[1]);
		UT_ASSERT(hio_pin_ok(0, first_vm) && hio_pin_ok(1, second_vm));
		UT_ASSERT_EQ(hio_refs[2] + hio_refs[3], 2);
	}
}

UT_TEST(actual_hio_repin_failure_releases_partial_result)
{
	int failed;

	for (failed = 1; failed <= 2; failed++) {
		Buffer first_vm = InvalidBuffer, second_vm = InvalidBuffer;

		hio_reset(false);
		hio_locks[0] = hio_locks[1] = true;
		hio_fail_recent_at = failed;
		UT_ASSERT(GetVisibilityMapPins(&relation_data, &(Buffer){ 1 }, &(Buffer){ 2 }, 0, 1,
									   &first_vm, &second_vm, InvalidBlockNumber));
		UT_ASSERT(hio_locks[0] && hio_locks[1]);
		UT_ASSERT_EQ(hio_refs[2] + hio_refs[3], 2);
		UT_ASSERT(hio_reads >= 4 && hio_waits >= 2);
		UT_ASSERT_EQ(hio_wait_pin_conflicts, 0);
	}
}

UT_TEST(actual_hio_newly_visible_and_frozen_require_exact_maps)
{
	Buffer first_vm = InvalidBuffer, second_vm = InvalidBuffer;

	hio_reset(false);
	PageClearAllVisible(hio_pages[1].data);
	hio_locks[0] = hio_locks[1] = true;
	hio_make_second_visible = true;
	UT_ASSERT(GetVisibilityMapPins(&relation_data, &(Buffer){ 1 }, &(Buffer){ 2 }, 0, 1, &first_vm,
								   &second_vm, InvalidBlockNumber));
	UT_ASSERT(hio_pin_ok(0, first_vm) && hio_pin_ok(1, second_vm));
	UT_ASSERT(hio_waits >= 2);

	hio_reset(false);
	PageClearAllVisible(hio_pages[0].data);
	first_vm = InvalidBuffer;
	hio_locks[0] = true;
	UT_ASSERT(GetVisibilityMapPins(&relation_data, &(Buffer){ InvalidBuffer }, &(Buffer){ 1 },
								   InvalidBlockNumber, 0, NULL, &first_vm, 0));
	UT_ASSERT(hio_pin_ok(0, first_vm));
	UT_ASSERT_EQ(hio_refs[2], 1);
}

UT_TEST(actual_hio_declared_pin_release_and_alias_counts)
{
	Buffer first_vm = 3, second_vm = 3;

	hio_reset(true);
	hio_refs[2] = 2;
	cluster_hio_release_vm_pins(&first_vm, &second_vm);
	UT_ASSERT_EQ(hio_refs[2], 0);
	UT_ASSERT(!BufferIsValid(first_vm) && !BufferIsValid(second_vm));
	first_vm = 3;
	hio_refs[2] = 1;
	cluster_hio_release_vm_pins(&first_vm, &first_vm);
	UT_ASSERT_EQ(hio_refs[2], 0);
	UT_ASSERT_EQ(first_vm, InvalidBuffer);
	hio_locks[0] = hio_locks[1] = true;
	UT_ASSERT(GetVisibilityMapPins(&relation_data, &(Buffer){ 1 }, &(Buffer){ 2 }, 0, 1, &first_vm,
								   &first_vm, InvalidBlockNumber));
	UT_ASSERT_EQ(hio_refs[2], 1);
}

UT_TEST(actual_hio_disabled_local_and_cancellation_boundaries)
{
	Buffer vm = InvalidBuffer;
	int canceled;

	hio_reset(false);
	hio_enforce_wait_order = false;
	hio_locks[0] = true;
	UT_ASSERT(GetVisibilityMapPins(&relation_data, &(Buffer){ 1 }, &(Buffer){ InvalidBuffer }, 0,
								   InvalidBlockNumber, &vm, NULL, InvalidBlockNumber));
	UT_ASSERT_EQ(hio_recent_calls, 0);
	UT_ASSERT(hio_pin_ok(0, vm));
	hio_reset(false);
	relation_class.relpersistence = RELPERSISTENCE_TEMP;
	UT_ASSERT(!cluster_hio_vm_repin_enabled(&relation_data));

	hio_reset(false);
	vm = 4; /* A previous candidate's map; this page now needs map3. */
	hio_refs[3] = 1;
	hio_locks[0] = true;
	hio_cancel = true;
	canceled = sigsetjmp(hio_jump, 0);
	if (canceled == 0)
		(void)GetVisibilityMapPins(&relation_data, &(Buffer){ 1 }, &(Buffer){ InvalidBuffer }, 0,
								   InvalidBlockNumber, &vm, NULL, InvalidBlockNumber);
	UT_ASSERT_EQ(canceled, 2);
	UT_ASSERT(!hio_locks[0] && !hio_locks[1]);
	UT_ASSERT_EQ(hio_refs[2] + hio_refs[3], 0);
	UT_ASSERT_EQ(vm, InvalidBuffer);
}

/* Execute the entire real allocation consumer as well as its helpers. Only
 * physical reads, the FSM and extension are controlled runtime boundaries. */
static BlockNumber hio_target;
static int hio_extensions, hio_fsm_calls, hio_dirties;
static bool hio_extension_unlock;
static unsigned hio_identity_reads, hio_versioned_inits;
static bool hio_identity_missing;

static void
hio_assert_no_vm_wait(void)
{
	UT_ASSERT(!hio_locks[0] && !hio_locks[1]);
	if (hio_enforce_wait_order)
		UT_ASSERT_EQ(hio_refs[2] + hio_refs[3], 0);
}

static Buffer
hio_read(Relation relation, BlockNumber block)
{
	hio_assert_no_vm_wait();
	UT_ASSERT(block < 2);
	if (hio_stale_pin && hio_refs[0] + hio_refs[1] == 0) {
		hio_stale_pin = false;
		if (hio_remap_on_refresh) {
			PGAlignedBlock saved = hio_pages[0];

			hio_heap_buffers[0] = 2;
			hio_heap_buffers[1] = 1;
			hio_pages[0] = hio_pages[1];
			hio_pages[1] = saved;
		}
	}
	hio_data_reads++;
	if (hio_data_reads <= lengthof(hio_read_order))
		hio_read_order[hio_data_reads - 1] = block;
	if (hio_data_reads == hio_refresh_error_at)
		fixture_error();
	hio_refs[hio_heap_buffers[block] - 1]++;
	return hio_heap_buffers[block];
}

static Buffer
hio_read_bi(Relation relation, BlockNumber block, ReadBufferMode mode, BulkInsertState state)
{
	UT_ASSERT_EQ(mode, RBM_NORMAL);
	return hio_read(relation, block);
}

static BlockNumber
hio_fsm(void)
{
	hio_assert_no_vm_wait();
	hio_fsm_calls++;
	return InvalidBlockNumber;
}

static Buffer
hio_extend(Relation relation, BulkInsertState state, int num_pages, bool use_fsm, bool *unlocked,
		   const struct ClusterSpaceIdentity *identity)
{
	PageHeader page = (PageHeader)hio_pages[1].data;

	hio_assert_no_vm_wait();
	UT_ASSERT((identity != NULL) == cluster_shared_config);
	hio_extensions++;
	hio_refs[1]++;
	page->pd_upper = page->pd_special = BLCKSZ;
	if (hio_extension_fill_first && hio_extensions == 1)
		page->pd_upper = page->pd_lower;
	PageClearAllVisible((Page)page);
	*unlocked = hio_extension_unlock;
	hio_locks[1] = !*unlocked;
	return 2;
}

static void
hio_init(Page page, Size size, Size special)
{
	PageHeader header = (PageHeader)page;

	header->pd_lower = SizeOfPageHeaderData;
	header->pd_upper = header->pd_special = size - special;
}

static bool
hio_identity_read(Relation relation, ClusterSpaceIdentity *out)
{
	hio_assert_no_vm_wait();
	UT_ASSERT(relation == &relation_data);
	hio_identity_reads++;
	if (hio_identity_missing)
		return false;
	memset(out, 0, sizeof(*out));
	out->key.locator = relation->rd_locator;
	return true;
}

static bool
hio_versioned_init(const ClusterSpaceIdentity *identity, Buffer buffer)
{
	UT_ASSERT(hio_locks[buffer - 1] && hio_refs[buffer - 1] > 0);
	UT_ASSERT(RelFileLocatorEquals(identity->key.locator, relation_data.rd_locator));
	hio_versioned_inits++;
	hio_init(hio_pages[buffer - 1].data, BLCKSZ, 0);
	((PageHeader)hio_pages[buffer - 1].data)->pd_block_scn = 91;
	hio_dirties++;
	return true;
}

static void
hio_unlock_release(Buffer buffer)
{
	hio_lock(buffer, BUFFER_LOCK_UNLOCK);
	hio_release(buffer);
}

#undef RecordPageWithFreeSpace
#undef MarkBufferDirty
#undef RelationGetTargetBlock
#undef RelationSetTargetBlock
#undef BufferGetBlockNumber
#undef RelationGetNumberOfBlocks
#undef UnlockReleaseBuffer
#undef ReadBuffer
#define BufferGetBlockNumber hio_block
#define ReadBuffer hio_read
#define ReadBufferBI hio_read_bi
#define RelationGetTargetBlock(relation) hio_target
#define RelationSetTargetBlock(relation, block) (hio_target = (block))
#define GetPageWithFreeSpace(relation, size) hio_fsm()
#define RecordAndGetPageWithFreeSpace(relation, block, size, target) hio_fsm()
#define RecordPageWithFreeSpace(relation, block, size) ((void)hio_fsm())
#define RelationGetNumberOfBlocks(relation) 2
#define RelationAddBlocks hio_extend
#define cluster_smgr_which_for(locator, backend) 1
#define cluster_space_relation_get_identity hio_identity_read
#define cluster_space_init_heap_buffer_wal hio_versioned_init
#undef RelationNeedsWAL
#define RelationNeedsWAL(relation) true
#define cluster_hw_lease_active() false
#define cluster_hio_lease_target_block(relation) InvalidBlockNumber
#define BufferGetPageSize(buffer) BLCKSZ
#define PageInitHeapPage hio_init
#define PageInit hio_init
#define MarkBufferDirty(buffer) (hio_dirties++)
#define UnlockReleaseBuffer hio_unlock_release
#undef elog
#define elog(level, ...) fixture_error()
#define RelationGetBufferForTuple hio_allocate
Buffer hio_allocate(Relation relation, Size len, Buffer *other, int options, BulkInsertState state,
					Buffer *vm, Buffer *other_vm, int num_pages);
#include "test_cluster_heap_hio_allocate.inc"

UT_TEST(actual_shared_hio_reads_identity_before_locks_and_versions_existing_zero)
{
	Buffer vm = 3, other_vm = 3, result;

	hio_reset(false);
	cluster_shared_config = true;
	hio_identity_reads = hio_versioned_inits = 0;
	hio_identity_missing = false;
	hio_target = 1;
	hio_data_reads = hio_extensions = hio_fsm_calls = hio_dirties = 0;
	hio_refs[0] = 1;
	hio_refs[2] = 2;
	memset(hio_pages[1].data, 0, BLCKSZ);
	result = hio_allocate(&relation_data, 80, &(Buffer){ 1 }, 0, NULL, &vm, &other_vm, 1);
	UT_ASSERT_EQ(result, 2);
	UT_ASSERT_EQ(hio_identity_reads, 1);
	UT_ASSERT_EQ(hio_versioned_inits, 1);
	UT_ASSERT_EQ(hio_extensions, 0);
	UT_ASSERT_EQ(hio_dirties, 1);
	UT_ASSERT_EQ(((PageHeader)hio_pages[1].data)->pd_block_scn, 91);
	UT_ASSERT(hio_locks[0] && hio_locks[1]);
	UT_ASSERT_EQ(hio_wait_pin_conflicts, 0);
	cluster_shared_config = false;
}

UT_TEST(actual_shared_hio_missing_identity_stops_before_page_access)
{
	Buffer vm = 3, other_vm = 3;
	PGAlignedBlock saved;

	hio_reset(false);
	cluster_shared_config = true;
	hio_identity_reads = hio_versioned_inits = 0;
	hio_identity_missing = true;
	hio_target = 1;
	hio_data_reads = hio_extensions = hio_fsm_calls = hio_dirties = 0;
	hio_refs[0] = 1;
	hio_refs[2] = 2;
	saved = hio_pages[1];
	if (sigsetjmp(failure_jump, 0) == 0) {
		(void)hio_allocate(&relation_data, 80, &(Buffer){ 1 }, 0, NULL, &vm, &other_vm, 1);
		UT_ASSERT(false);
	}
	UT_ASSERT_EQ(hio_identity_reads, 1);
	UT_ASSERT_EQ(hio_versioned_inits + hio_data_reads + hio_extensions + hio_dirties, 0);
	UT_ASSERT(!hio_locks[0] && !hio_locks[1]);
	UT_ASSERT_EQ(hio_refs[2], 0);
	UT_ASSERT_EQ(vm, InvalidBuffer);
	UT_ASSERT_EQ(other_vm, InvalidBuffer);
	UT_ASSERT(memcmp(saved.data, hio_pages[1].data, BLCKSZ) == 0);
	hio_identity_missing = false;
	cluster_shared_config = false;
}

UT_TEST(actual_hio_allocation_reads_and_locks_without_incoming_vm_pins)
{
	int leg;

	for (leg = 0; leg < 3; leg++) {
		Buffer vm = 3, other_vm = 3, result;
		Buffer other = leg == 0 ? InvalidBuffer : 1;

		hio_reset(false);
		hio_target = leg == 2 ? 0 : 1;
		hio_data_reads = hio_fsm_calls = hio_extensions = hio_dirties = 0;
		hio_refs[2] = 2;
		hio_refs[0] = BufferIsValid(other) ? 1 : 0;
		hio_pair_misses = leg == 1 ? 1 : 0;
		result = hio_allocate(&relation_data, 80, &other, 0, NULL, &vm, &other_vm, 0);
		UT_ASSERT_EQ(result, (Buffer)(hio_target + 1));
		UT_ASSERT(hio_locks[result - 1]);
		if (BufferIsValid(other))
			UT_ASSERT(hio_locks[other - 1] && hio_pin_ok(0, other_vm));
		else
			UT_ASSERT_EQ(other_vm, InvalidBuffer);
		UT_ASSERT(hio_pin_ok(hio_target, vm));
		UT_ASSERT_EQ(hio_extensions, 0);
		UT_ASSERT_EQ(hio_wait_pin_conflicts, 0);
	}
}

UT_TEST(actual_hio_allocation_reacquires_current_without_disk_reread)
{
	Buffer vm = 3, other_vm = 3, other = 1, result;

	hio_reset(false);
	hio_target = 1;
	hio_refs[0] = 1;
	hio_refs[2] = 2;
	hio_stale_pin = hio_remap_on_refresh = true;
	result = hio_allocate(&relation_data, 80, &other, 0, NULL, &vm, &other_vm, 0);
	UT_ASSERT_EQ(result, 2);
	UT_ASSERT_EQ(other, 1);
	UT_ASSERT_EQ(hio_data_reads, 1);
	UT_ASSERT_EQ(hio_backoffs, 0);
	UT_ASSERT_EQ(hio_stale_attempts, 1);
	UT_ASSERT(hio_locks[0] && hio_locks[1]);
	UT_ASSERT_EQ(hio_refs[0], 1);
	UT_ASSERT_EQ(hio_refs[1], 1);
	UT_ASSERT(hio_pin_ok(0, other_vm));
	UT_ASSERT(hio_pin_ok(1, vm));
	UT_ASSERT_EQ(hio_wait_pin_conflicts, 0);
}

UT_TEST(actual_hio_rejected_candidate_and_frozen_extension_recheck_maps)
{
	int unlocked;

	for (unlocked = 0; unlocked < 2; unlocked++) {
		Buffer vm = 3, other_vm = 3, result;
		PageHeader full;

		hio_reset(false);
		hio_target = 1;
		hio_data_reads = hio_fsm_calls = hio_extensions = hio_dirties = 0;
		hio_refs[0] = 1;
		hio_refs[2] = 2;
		full = (PageHeader)hio_pages[1].data;
		full->pd_upper = full->pd_lower;
		hio_extension_unlock = unlocked != 0;
		hio_pair_misses = 1;
		result = hio_allocate(&relation_data, 80, &(Buffer){ 1 }, HEAP_INSERT_FROZEN, NULL, &vm,
							  &other_vm, 1);
		UT_ASSERT_EQ(result, 2);
		UT_ASSERT_EQ(hio_extensions, 1);
		UT_ASSERT_EQ(hio_fsm_calls, 1);
		UT_ASSERT(hio_locks[0] && hio_locks[1]);
		UT_ASSERT(hio_pin_ok(0, other_vm) && hio_pin_ok(1, vm));
		UT_ASSERT(!PageIsAllVisible(hio_pages[1].data));
		UT_ASSERT_EQ(hio_wait_pin_conflicts, 0);
	}
}

UT_TEST(actual_hio_nonempty_extension_retries_with_ordered_requalification)
{
	Buffer vm = 3, other_vm = 3, result;
	PageHeader full;

	hio_reset(false);
	hio_target = 1;
	hio_data_reads = hio_fsm_calls = hio_extensions = hio_dirties = 0;
	hio_refs[0] = 1;
	hio_refs[2] = 2;
	full = (PageHeader)hio_pages[1].data;
	full->pd_upper = full->pd_lower;
	hio_extension_unlock = true;
	hio_extension_fill_first = true;
	hio_pair_misses = 1;
	result = hio_allocate(&relation_data, 80, &(Buffer){ 1 }, HEAP_INSERT_FROZEN, NULL, &vm,
						  &other_vm, 1);
	UT_ASSERT_EQ(result, 2);
	UT_ASSERT_EQ(hio_extensions, 2);
	UT_ASSERT_EQ(hio_dirties, 0);
	UT_ASSERT_EQ(hio_wait_pin_conflicts, 0);
	UT_ASSERT(hio_locks[0] && hio_locks[1]);
	UT_ASSERT(hio_refs[0] == 1 && hio_refs[1] == 1);
	UT_ASSERT(hio_pin_ok(0, other_vm) && hio_pin_ok(1, vm));
}

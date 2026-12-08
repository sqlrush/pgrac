/*-------------------------------------------------------------------------
 * test_cluster_r4_itl_capacity.c
 *
 * Author: SqlRush <sqlrush@gmail.com>
 * Real heap capacity consumer + real transaction resolver + real admission.
 * Only the origin response, buffer owner and actual transaction wait are
 * fixture boundaries. The terminal-only publication filter is not mocked.
 *-------------------------------------------------------------------------
 */
#define main itl_unused_lock_order_main
int itl_unused_lock_order_main(void);
#define cluster_tx_locator_from_itl itl_fixture_locator
#define cluster_tx_locator_from_itl_terminal_census itl_fixture_census_locator
#define cluster_tx_resolve_exact itl_fixture_resolve
#define cluster_tx_resolve_exact_admitted itl_fixture_resolve_admitted
#define cluster_tx_resolve_terminal_census_retained_admitted itl_fixture_retained
#define cluster_tx_resolve_terminal_census_batch_preflight itl_fixture_preflight
#define cluster_tx_resolve_reason_name itl_fixture_reason_name
#include "test_cluster_r4_lock_order.c"
#undef cluster_tx_resolve_reason_name
#undef cluster_tx_resolve_terminal_census_batch_preflight
#undef cluster_tx_resolve_terminal_census_retained_admitted
#undef cluster_tx_resolve_exact_admitted
#undef cluster_tx_resolve_exact
#undef cluster_tx_locator_from_itl_terminal_census
#undef cluster_tx_locator_from_itl
#undef main

#include "cluster/cluster_runtime_visibility.h"
#include "cluster/cluster_r4_observe.h"

static unsigned origin_calls;
static unsigned active_publications;
static int origin_fault;

/* Nonshared hint publication in this fixture retains its native semantics. */
ClusterSpaceHintResult
cluster_space_hint_begin(Buffer buffer pg_attribute_unused(),
						 RfPageProducerBatchV1 *batch pg_attribute_unused())
{
	UT_ASSERT(!cluster_shared_config);
	return CLUSTER_SPACE_HINT_NATIVE;
}
bool
rf_page_producer_register_wal_v1(const RfPageProducerBatchV1 *batch pg_attribute_unused())
{
	UT_ASSERT(false);
	return false;
}

void
cluster_runtime_visibility_ensure_exit_hooks(void)
{}

void
cluster_r4_observe(ClusterR4Event event, ClusterTxResolveReason reason,
				   ClusterCrBuildReason build_reason)
{
	if (event == CLUSTER_R4_EVENT_TX_IN_PROGRESS && reason == CLUSTER_TX_RESOLVE_NONE)
		active_publications++;
}

static ClusterTxOutcome
itl_origin(const ClusterTxLocator *locator, uint64 epoch, ClusterTxResolution *out,
		   ClusterTxResolveReason *reason)
{
	origin_calls++;
	UT_ASSERT(!ut_hot_content_lock_held);
	if (ut_itl_pair_active) {
		UT_ASSERT(!ut_itl_pair_content_lock_held[0]);
		UT_ASSERT(!ut_itl_pair_content_lock_held[1]);
	}
	memset(out, 0, sizeof(*out));
	out->locator_echo = *locator;
	out->locator_echo.tt_wrap = 42;
	out->top_xid = locator->xid;
	out->outcome = CLUSTER_TX_IN_PROGRESS;
	out->proof_kind = CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG;
	out->authority.origin_epoch = epoch;
	out->authority.tt_generation = 77;
	out->authority.authority_scn = 9002;
	*reason = CLUSTER_TX_RESOLVE_NONE;
	if (origin_fault == 1) {
		out->outcome = CLUSTER_TX_UNKNOWN;
		*reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
	} else if (origin_fault == 2)
		out->locator_echo.xid++;
	else if (origin_fault == 3) {
		out->outcome = CLUSTER_TX_PREPARED;
		out->proof_kind = CLUSTER_TX_PROOF_ORIGIN_TWOPHASE;
	} else if (origin_fault == 4)
		pg_atomic_write_u64(&ut_itl_census_semantic.record_generation, 74);
	else if (origin_fault == 6)
		out->outcome = CLUSTER_TX_ABORTED;
	else if (origin_fault >= 7 && origin_fault <= 9) {
		if (locator->xid == 1206) {
			out->outcome = CLUSTER_TX_UNKNOWN;
			*reason = CLUSTER_TX_RESOLVE_AUTHORITY_UNAVAILABLE;
		} else if (origin_fault >= 8 && locator->xid == 1203) {
			out->outcome = CLUSTER_TX_COMMITTED;
			out->commit_scn = 9001;
		}
		if (origin_fault == 9 && locator->xid == 1207)
			pg_atomic_write_u64(&ut_itl_census_semantic.record_generation, 74);
	} else if (origin_fault == 10) {
		if (locator->xid == 1203) {
			out->outcome = CLUSTER_TX_COMMITTED;
			out->commit_scn = 9001;
		} else if (locator->xid == 1204) {
			out->outcome = CLUSTER_TX_ABORTED;
			out->commit_scn = InvalidScn;
		}
	}
	return out->outcome;
}

ClusterTxOutcome
cluster_runtime_visibility_resolve_exact_origin_admitted(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterTxResolution *out,
	ClusterTxResolveReason *reason)
{
	UT_ASSERT(mode == CLUSTER_TX_RESOLVE_VISIBILITY || mode == CLUSTER_TX_RESOLVE_TERMINAL_CENSUS);
	UT_ASSERT(admission->entered);
	return itl_origin(locator, admission->formation_epoch, out, reason);
}

ClusterTxOutcome
cluster_runtime_visibility_resolve_exact_origin(const ClusterTxLocator *locator,
												ClusterTxResolveMode mode, uint64 epoch,
												ClusterTxResolution *out,
												ClusterTxResolveReason *reason)
{
	return itl_origin(locator, epoch, out, reason);
}

ClusterTxOutcome
cluster_runtime_visibility_resolve_terminal_census_retained_exact(
	const ClusterTxLocator *locator, SCN retained_scn,
	const ClusterSemanticAdmissionToken *admission, ClusterTxResolution *out,
	ClusterTxResolveReason *reason)
{
	abort(); /* No precommit/retained terminal is supplied by this probe. */
}

UT_TEST(test_exact_active_owner_reaches_capacity_wait_through_real_resolver)
{
	for (int scenario = 0; scenario < 12; scenario++) {
		int pair = scenario % 2;
		int kind = (scenario / 2) % 3;
		UtR4HotProductFixture fixture;
		HeapHotSearchResult hot;
		uint64 deadline = 0;
		const char *reason = NULL;
		ClusterTxwResult actual;
		PGAlignedBlock before;

		ut_itl_census_begin(&fixture, &hot, kind == 1);
		origin_fault = 0;
		if (kind == 2)
			for (int i = 0; i < CLUSTER_ITL_INITRANS_DEFAULT; i++) {
				ClusterItlSlotData *slot = &ClusterPageGetItlSlots((Page)fixture.live_page)[i];
				slot->flags = ITL_FLAG_NEEDS_CLEANOUT;
				slot->commit_scn = 9001;
			}
		if (scenario >= 6) {
			ut_cluster_conf.node_count = 4;
			cluster_r4_activation_test_current_epoch = 0;
			pg_atomic_write_u64(&ut_itl_census_semantic.formation_epoch, 0);
		}
		memcpy(before.data, fixture.live_page, BLCKSZ);
		/* Capacity must use ordinary admission before consuming a live
		 * blocker; a scoped terminal-only admission cannot grant that right. */
		pg_atomic_write_u64(&ut_itl_census_semantic.active_bits,
							CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1);
		origin_calls = active_publications = 0;
		if (pair) {
			ut_itl_pair_active = true;
			ut_itl_pair_content_lock_held[0] = true;
			ut_itl_pair_content_lock_held[1] = true;
			ut_hot_content_lock_held = false;
		}
		actual = cluster_heap_test_itl_wait_capacity(1, pair ? 2 : 1, 1, 9900, &deadline, &reason);
		printf("# pair=%d result=%d origin=%u active=%u wait=%d reason=%s\n", pair, actual,
			   origin_calls, active_publications, ut_itl_wait_calls, reason);
		UT_ASSERT_EQ(origin_calls, 8);
		UT_ASSERT_EQ(actual, CLUSTER_TXW_RESOLVED);
		UT_ASSERT_EQ(active_publications, 8);
		UT_ASSERT_EQ(ut_itl_wait_calls, 1);
		UT_ASSERT_EQ(ut_itl_wait_locator.xid, 1200);
		UT_ASSERT_EQ(ut_itl_wait_locator.tt_wrap, 42);
		UT_ASSERT_EQ(ut_itl_census_wal_images, 0);
		UT_ASSERT_EQ(memcmp(before.data, fixture.live_page, BLCKSZ), 0);
		if (!pair && !ut_hot_content_lock_held)
			LockBuffer(1, BUFFER_LOCK_EXCLUSIVE); /* fixture teardown only */
		ut_itl_census_end();
	}
}

UT_TEST(test_capacity_keeps_unknown_identity_prepared_and_admission_refusals)
{
	for (int fault = 1; fault <= 5; fault++) {
		UtR4HotProductFixture fixture;
		HeapHotSearchResult hot;
		PGAlignedBlock before;
		uint64 deadline = 0;
		const char *reason = NULL;

		ut_itl_census_begin(&fixture, &hot, false);
		origin_fault = fault;
		origin_calls = active_publications = 0;
		if (fault != 5)
			pg_atomic_write_u64(&ut_itl_census_semantic.active_bits,
								CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1);
		memcpy(before.data, fixture.live_page, BLCKSZ);
		UT_ASSERT_EQ(cluster_heap_test_itl_wait_capacity(1, 1, 1, 9900, &deadline, &reason),
					 CLUSTER_TXW_UNPROVABLE);
		UT_ASSERT_EQ(ut_itl_wait_calls, 0);
		UT_ASSERT_EQ(deadline, 0);
		UT_ASSERT_EQ(ut_itl_census_wal_images, 0);
		UT_ASSERT_EQ(memcmp(before.data, fixture.live_page, BLCKSZ), 0);
		if (!ut_hot_content_lock_held)
			LockBuffer(1, BUFFER_LOCK_EXCLUSIVE);
		ut_itl_census_end();
	}
}

UT_TEST(test_mixed_census_consumes_terminal_but_waits_only_for_all_active)
{
	for (int fault = 7; fault <= 9; fault++) {
		UtR4HotProductFixture fixture;
		HeapHotSearchResult hot;
		PGAlignedBlock before;
		uint64 deadline = 0;
		const char *reason = NULL;

		ut_itl_census_begin(&fixture, &hot, false);
		origin_fault = fault;
		origin_calls = active_publications = 0;
		pg_atomic_write_u64(&ut_itl_census_semantic.active_bits,
							CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1);
		memcpy(before.data, fixture.live_page, BLCKSZ);
		UT_ASSERT_EQ(cluster_heap_test_itl_wait_capacity(1, 1, 1, 9900, &deadline, &reason),
					 fault == 8 ? CLUSTER_TXW_RETRY : CLUSTER_TXW_UNPROVABLE);
		UT_ASSERT_EQ(ut_itl_wait_calls, 0);
		UT_ASSERT_EQ(deadline, 0);
		UT_ASSERT_EQ(ut_itl_census_wal_images, 0);
		UT_ASSERT_EQ(memcmp(before.data, fixture.live_page, BLCKSZ), 0);
		UT_ASSERT(!ut_hot_content_lock_held);
		LockBuffer(1, BUFFER_LOCK_EXCLUSIVE);
		ut_itl_census_end();
	}
}

UT_TEST(test_partial_terminal_apply_leaves_unknown_and_active_slots_unchanged)
{
	UtR4HotProductFixture fixture;
	HeapHotSearchResult hot;
	ClusterItlSlotData before[CLUSTER_ITL_INITRANS_DEFAULT];
	ClusterItlSlotData *slots;

	ut_itl_census_begin(&fixture, &hot, true);
	origin_fault = 8;
	memcpy(before, ClusterPageGetItlSlots((Page)fixture.live_page), sizeof(before));
	(void)cluster_heap_test_itl_capacity_outcome(UT_HOT_BUFFER, 9900, true);
	slots = ClusterPageGetItlSlots((Page)fixture.live_page);
	for (int i = 0; i < CLUSTER_ITL_INITRANS_DEFAULT; i++) {
		if (i == 3) {
			UT_ASSERT_EQ(slots[i].flags, ITL_FLAG_LOCK_ONLY_COMMITTED);
			UT_ASSERT_EQ(slots[i].commit_scn, 9001);
		} else
			UT_ASSERT_EQ(memcmp(&before[i], &slots[i], sizeof(before[i])), 0);
	}
	UT_ASSERT_EQ(ut_itl_census_wal_images, 1);
	ut_itl_census_end();
}

/* The origin producer's TT-reuse proof is tested in r4_tx_outcome. Here its
 * exact terminal response traverses the real resolver and real heap census;
 * all eight old lock-only slots must be terminalized, not left active. */
UT_TEST(test_origin_abort_releases_eight_lock_only_slots_through_real_census)
{
	UtR4HotProductFixture fixture;
	HeapHotSearchResult hot;
	ClusterItlSlotData *slots;

	ut_itl_census_begin(&fixture, &hot, true);
	origin_fault = 6;
	origin_calls = active_publications = 0;
	UT_ASSERT_EQ(cluster_heap_test_itl_capacity_outcome(UT_HOT_BUFFER, 9900, true),
				 CLUSTER_HEAP_ITL_CAPACITY_READY);
	slots = ClusterPageGetItlSlots((Page)fixture.live_page);
	for (int i = 0; i < CLUSTER_ITL_INITRANS_DEFAULT; i++) {
		UT_ASSERT_EQ(slots[i].flags, ITL_FLAG_LOCK_ONLY_ABORTED);
		UT_ASSERT_EQ(slots[i].commit_scn, InvalidScn);
	}
	UT_ASSERT_EQ(origin_calls, 8);
	UT_ASSERT_EQ(active_publications, 0);
	UT_ASSERT_EQ(ut_itl_wait_calls, 0);
	UT_ASSERT_EQ(ut_itl_census_wal_images, 1);
	ut_itl_census_end();
}

UT_TEST(test_lock_capacity_does_not_mistake_self_data_slot_for_lock_capacity)
{
	for (int self_lock_slot = 0; self_lock_slot < 2; self_lock_slot++) {
		UtR4HotProductFixture fixture;
		HeapHotSearchResult hot;
		PGAlignedBlock before;
		uint64 deadline = 0;
		const char *reason = NULL;

		ut_itl_census_begin(&fixture, &hot, true);
		origin_fault = 0;
		origin_calls = active_publications = 0;
		ClusterPageGetItlSlots((Page)fixture.live_page)[0].flags
			= self_lock_slot ? ITL_FLAG_LOCK_ONLY_ACTIVE : ITL_FLAG_ACTIVE;
		pg_atomic_write_u64(&ut_itl_census_semantic.active_bits,
							CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1);
		memcpy(before.data, fixture.live_page, BLCKSZ);
		UT_ASSERT_EQ(cluster_heap_test_itl_wait_lock_capacity(1, 1200, &deadline, &reason),
					 self_lock_slot ? CLUSTER_TXW_RETRY : CLUSTER_TXW_RESOLVED);
		UT_ASSERT_EQ(ut_itl_wait_calls, self_lock_slot ? 0 : 1);
		if (!self_lock_slot)
			UT_ASSERT_EQ(ut_itl_wait_locator.xid, 1201);
		UT_ASSERT_EQ(ut_itl_census_wal_images, 0);
		UT_ASSERT_EQ(memcmp(before.data, fixture.live_page, BLCKSZ), 0);
		UT_ASSERT(!ut_hot_content_lock_held);
		LockBuffer(1, BUFFER_LOCK_EXCLUSIVE); /* fixture teardown only */
		ut_itl_census_end();
	}
}

UT_TEST(test_deadlock_retains_its_typed_cause_without_relabeling_as_authority)
{
	UtR4HotProductFixture fixture;
	HeapHotSearchResult hot;
	PGAlignedBlock before;
	uint64 deadline = 0;
	const char *reason = NULL;

	ut_itl_census_begin(&fixture, &hot, true);
	origin_fault = 0;
	ut_itl_wait_result = CLUSTER_TXW_DEADLOCK;
	pg_atomic_write_u64(&ut_itl_census_semantic.active_bits,
						CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1);
	memcpy(before.data, fixture.live_page, BLCKSZ);
	ut_itl_capacity_log[0] = '\0';
	ut_capture_miss_log = true;
	UT_ASSERT_EQ(cluster_heap_test_itl_wait_capacity(1, 1, 1, 9900, &deadline, &reason),
				 CLUSTER_TXW_DEADLOCK);
	ut_capture_miss_log = false;
	UT_ASSERT_STR_EQ(reason, "ITL_WAIT_DEADLOCK");
	UT_ASSERT(strstr(ut_itl_capacity_log, "waiter_xid=9900 blocker_xid=1200") != NULL);
	UT_ASSERT(strstr(ut_itl_capacity_log, "stage=WAIT_TERMINAL") != NULL);
	UT_ASSERT(strstr(ut_itl_capacity_log, "slot=7 xid=1207") != NULL);
	UT_ASSERT_EQ(ut_itl_wait_calls, 1);
	UT_ASSERT_EQ(ut_itl_census_wal_images, 0);
	UT_ASSERT_EQ(memcmp(before.data, fixture.live_page, BLCKSZ), 0);
	UT_ASSERT(!ut_hot_content_lock_held);
	LockBuffer(1, BUFFER_LOCK_EXCLUSIVE);
	ut_itl_census_end();
}

UT_TEST(test_confirmed_deadlock_wins_over_simultaneous_capacity_deadline)
{
	UtR4HotProductFixture fixture;
	HeapHotSearchResult hot;
	uint64 deadline = 0;
	const char *reason = NULL;
	int saved_budget = cluster_ges_request_timeout_ms;

	ut_itl_census_begin(&fixture, &hot, true);
	origin_fault = 0;
	ut_itl_wait_result = CLUSTER_TXW_DEADLOCK;
	ut_itl_wait_past_budget = true;
	cluster_ges_request_timeout_ms = 1;
	pg_atomic_write_u64(&ut_itl_census_semantic.active_bits,
						CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1);
	UT_ASSERT_EQ(cluster_heap_test_itl_wait_capacity(1, 1, 1, 9900, &deadline, &reason),
				 CLUSTER_TXW_DEADLOCK);
	UT_ASSERT_STR_EQ(reason, "ITL_WAIT_DEADLOCK");
	UT_ASSERT_EQ(ut_itl_wait_calls, 1);
	cluster_ges_request_timeout_ms = saved_budget;
	LockBuffer(1, BUFFER_LOCK_EXCLUSIVE);
	ut_itl_census_end();
}

UT_TEST(test_data_terminal_census_cleans_committed_tuples_and_sets_upper_scn)
{
	UtR4HotProductFixture fixture;
	HeapHotSearchResult hot;
	Page page;
	PageHeader hdr;
	HeapTupleHeader t1, t2, t3, t4;
	ClusterItlSlotData *slots;
	uint16 off;

	ut_itl_census_begin(&fixture, &hot, false);
	page = (Page)fixture.live_page;
	hdr = (PageHeader)page;
	UT_ASSERT_EQ((int)PageGetSpecialSize(page), CLUSTER_ITL_SPECIAL_SIZE);
	/* Populate 4 tuples on the 400B page:
	 * off 1: xmin=1203 (committed DATA slot 3) -> must set HEAP_CLUSTER_XMIN_CLEANED
	 * off 2: xmin=1200 (active), xmax=1203 (committed non-lock update) -> XMAX_CLEANED only
	 * off 3: xmin=1204 (aborted DATA slot 4) -> must NOT set cleaned bits
	 * off 4: xmin=1299 (rolled-back subxid sharing slot 3) -> must NOT set cleaned bits */
	hdr->pd_lower = (LocationIndex)(SizeOfPageHeaderData + 4 * sizeof(ItemIdData));
	off = hdr->pd_special;
	off -= UT_HOT_TUPLE_LEN;
	ItemIdSetNormal(PageGetItemId(page, 1), off, UT_HOT_TUPLE_LEN);
	t1 = ut_r4_hot_tuple_at(page, 1);
	ut_r4_hot_set_tuple(t1, 1203, 3, 0x11);
	t1->t_infomask = HEAP_XMAX_INVALID;
	HeapTupleHeaderSetXmax(t1, InvalidTransactionId);

	off -= UT_HOT_TUPLE_LEN;
	ItemIdSetNormal(PageGetItemId(page, 2), off, UT_HOT_TUPLE_LEN);
	t2 = ut_r4_hot_tuple_at(page, 2);
	ut_r4_hot_set_tuple(t2, 1200, 3, 0x22);
	t2->t_infomask = 0;
	HeapTupleHeaderSetXmax(t2, 1203);

	off -= UT_HOT_TUPLE_LEN;
	ItemIdSetNormal(PageGetItemId(page, 3), off, UT_HOT_TUPLE_LEN);
	t3 = ut_r4_hot_tuple_at(page, 3);
	ut_r4_hot_set_tuple(t3, 1204, 4, 0x33);
	t3->t_infomask = HEAP_XMAX_INVALID;
	HeapTupleHeaderSetXmax(t3, InvalidTransactionId);

	off -= UT_HOT_TUPLE_LEN;
	ItemIdSetNormal(PageGetItemId(page, 4), off, UT_HOT_TUPLE_LEN);
	t4 = ut_r4_hot_tuple_at(page, 4);
	ut_r4_hot_set_tuple(t4, 1299, 3, 0x44);
	t4->t_infomask = HEAP_XMAX_INVALID;
	HeapTupleHeaderSetXmax(t4, InvalidTransactionId);
	hdr->pd_upper = off;

	origin_fault = 10;
	UT_ASSERT_EQ(cluster_heap_test_itl_capacity_outcome(UT_HOT_BUFFER, 9900, false),
				 CLUSTER_HEAP_ITL_CAPACITY_READY);
	slots = ClusterPageGetItlSlots(page);
	UT_ASSERT_EQ(slots[3].flags, ITL_FLAG_COMMITTED);
	UT_ASSERT_EQ(slots[3].commit_scn, (SCN)9001);
	UT_ASSERT((slots[3].lock_count & ITL_SLOT_META_TUPLES_CLEANED) != 0);
	UT_ASSERT_EQ(slots[4].flags, ITL_FLAG_ABORTED);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), (SCN)9001);
	UT_ASSERT((t1->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT((t1->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0);
	UT_ASSERT((t2->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) == 0);
	UT_ASSERT((t2->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) != 0);
	UT_ASSERT((t3->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
	UT_ASSERT((t4->t_infomask2 & HEAP2_CLUSTER_CLEANED_MASK) == 0);
	UT_ASSERT_EQ(ut_itl_census_wal_images, 1);
	ut_itl_census_end();
}

static void
ut_dml_guard_run_terminal_census_hook(Buffer buffer, HeapTuple tuple pg_attribute_unused(),
									  void *arg)
{
	ClusterHeapItlCapacityResult *outcome = (ClusterHeapItlCapacityResult *)arg;

	*outcome = cluster_heap_test_itl_capacity_outcome(buffer, 9900, false);
}

static void
ut_dml_guard_cleanout_slot_hook(Buffer buffer, HeapTuple tuple pg_attribute_unused(), void *arg)
{
	uint8 slot_idx = *(uint8 *)arg;
	Page page = BufferGetPage(buffer);
	ClusterItlSlotData *slot = &ClusterPageGetItlSlots(page)[slot_idx];

	(void)cluster_itl_cleanout_committed_slot_tuples(page, slot_idx, slot, false);
}

typedef enum UtDmlGuardHeaderMutation {
	UT_DML_MUT_XMAX = 0,
	UT_DML_MUT_CTID,
	UT_DML_MUT_LOCK_BIT,
	UT_DML_MUT_ITL_SLOT_IDX,
	UT_DML_MUT_NON_CLEANED_INFOMASK2,
	UT_DML_MUT_CLEAR_XMIN_CLEANED,
	UT_DML_MUT_CLEAR_XMAX_CLEANED,
	UT_DML_MUT_MISSING_UPPER_SCN,
	UT_DML_MUT_LEGACY_392B_PAGE,
	UT_DML_MUT_XMIN_INVALID,
	UT_DML_MUT_XMIN_FROZEN,
	UT_DML_MUT_XMIN_BOOTSTRAP,
	UT_DML_MUT_XMAX_INVALID_XID,
	UT_DML_MUT_XMAX_MULTI,
	UT_DML_MUT_XMAX_LOCK_ONLY,
	UT_DML_MUT_ADD_XMAX_CLEANED,
	UT_DML_MUT_ADD_BOTH_CLEANED,
	UT_DML_MUT_LINE_POINTER_OFF,
	UT_DML_MUT_LINE_POINTER_LEN
} UtDmlGuardHeaderMutation;

static void
ut_dml_guard_mutate_header_hook(Buffer buffer, HeapTuple tuple, void *arg)
{
	UtDmlGuardHeaderMutation kind = *(UtDmlGuardHeaderMutation *)arg;
	Page page = BufferGetPage(buffer);
	ItemId lp = PageGetItemId(page, ItemPointerGetOffsetNumber(&tuple->t_self));
	HeapTupleHeader htup = (HeapTupleHeader)PageGetItem(page, lp);

	switch (kind) {
	case UT_DML_MUT_XMAX:
		cluster_itl_cleanout_upper_scn_advance(page, (SCN)9001);
		htup->t_infomask2 |= HEAP_CLUSTER_XMIN_CLEANED;
		HeapTupleHeaderSetXmax(htup, 8888);
		break;
	case UT_DML_MUT_CTID:
		cluster_itl_cleanout_upper_scn_advance(page, (SCN)9001);
		htup->t_infomask2 |= HEAP_CLUSTER_XMIN_CLEANED;
		ItemPointerSet(&htup->t_ctid, UT_HOT_BLOCK, 9);
		break;
	case UT_DML_MUT_LOCK_BIT:
		cluster_itl_cleanout_upper_scn_advance(page, (SCN)9001);
		htup->t_infomask |= HEAP_XMAX_LOCK_ONLY | HEAP_XMAX_KEYSHR_LOCK;
		break;
	case UT_DML_MUT_ITL_SLOT_IDX:
		cluster_itl_cleanout_upper_scn_advance(page, (SCN)9001);
		htup->t_infomask2 |= HEAP_CLUSTER_XMIN_CLEANED;
		htup->t_itl_slot_idx = 5;
		break;
	case UT_DML_MUT_NON_CLEANED_INFOMASK2:
		cluster_itl_cleanout_upper_scn_advance(page, (SCN)9001);
		htup->t_infomask2 |= HEAP_CLUSTER_XMIN_CLEANED | HEAP_KEYS_UPDATED;
		break;
	case UT_DML_MUT_CLEAR_XMIN_CLEANED:
		cluster_itl_cleanout_upper_scn_advance(page, (SCN)9001);
		htup->t_infomask2 &= (uint16)~HEAP_CLUSTER_XMIN_CLEANED;
		break;
	case UT_DML_MUT_CLEAR_XMAX_CLEANED:
		cluster_itl_cleanout_upper_scn_advance(page, (SCN)9001);
		htup->t_infomask2 &= (uint16)~HEAP_CLUSTER_XMAX_CLEANED;
		break;
	case UT_DML_MUT_MISSING_UPPER_SCN:
		htup->t_infomask2 |= HEAP_CLUSTER_XMIN_CLEANED;
		break;
	case UT_DML_MUT_LEGACY_392B_PAGE:
		htup->t_infomask2 |= HEAP_CLUSTER_XMIN_CLEANED;
		break;
	case UT_DML_MUT_XMIN_INVALID:
	case UT_DML_MUT_XMIN_FROZEN:
	case UT_DML_MUT_XMIN_BOOTSTRAP:
		cluster_itl_cleanout_upper_scn_advance(page, (SCN)9001);
		htup->t_infomask2 |= HEAP_CLUSTER_XMIN_CLEANED;
		break;
	case UT_DML_MUT_XMAX_INVALID_XID:
	case UT_DML_MUT_XMAX_MULTI:
	case UT_DML_MUT_XMAX_LOCK_ONLY:
	case UT_DML_MUT_ADD_XMAX_CLEANED:
		cluster_itl_cleanout_upper_scn_advance(page, (SCN)9001);
		htup->t_infomask2 |= HEAP_CLUSTER_XMAX_CLEANED;
		break;
	case UT_DML_MUT_ADD_BOTH_CLEANED:
		cluster_itl_cleanout_upper_scn_advance(page, (SCN)9001);
		htup->t_infomask2 |= HEAP_CLUSTER_XMIN_CLEANED | HEAP_CLUSTER_XMAX_CLEANED;
		break;
	case UT_DML_MUT_LINE_POINTER_OFF:
		lp->lp_off += 8;
		break;
	case UT_DML_MUT_LINE_POINTER_LEN:
		lp->lp_len -= 1;
		break;
	}
}

/* Reproduces the update ITL capacity check path where terminal census marks
 * the target tuple's committed xmin/xmax with monotonic CLEANED bits while
 * the DML authority guard is live. */
UT_TEST(test_dml_guard_tolerates_monotonic_cleanout_during_capacity_census)
{
	UtR4HotProductFixture fixture;
	HeapHotSearchResult hot;
	Page page;
	PageHeader hdr;
	HeapTupleHeader t1, t2;
	HeapTupleData tup1, tup2;
	ClusterHeapItlCapacityResult outcome = CLUSTER_HEAP_ITL_CAPACITY_EXHAUSTED_OR_REFUSED;
	uint16 off;
	uint8 slot_idx;

	ut_itl_census_begin(&fixture, &hot, false);
	page = (Page)fixture.live_page;
	hdr = (PageHeader)page;
	hdr->pd_lower = (LocationIndex)(SizeOfPageHeaderData + 2 * sizeof(ItemIdData));
	off = hdr->pd_special;
	off -= UT_HOT_TUPLE_LEN;
	ItemIdSetNormal(PageGetItemId(page, 1), off, UT_HOT_TUPLE_LEN);
	t1 = ut_r4_hot_tuple_at(page, 1);
	ut_r4_hot_set_tuple(t1, 1203, 3, 0x11);
	t1->t_infomask = HEAP_XMAX_INVALID;
	HeapTupleHeaderSetXmax(t1, InvalidTransactionId);

	off -= UT_HOT_TUPLE_LEN;
	ItemIdSetNormal(PageGetItemId(page, 2), off, UT_HOT_TUPLE_LEN);
	t2 = ut_r4_hot_tuple_at(page, 2);
	ut_r4_hot_set_tuple(t2, 1200, 3, 0x22);
	t2->t_infomask = 0;
	HeapTupleHeaderSetXmax(t2, 1203);
	hdr->pd_upper = off;

	memset(&tup1, 0, sizeof(tup1));
	tup1.t_data = t1;
	tup1.t_len = UT_HOT_TUPLE_LEN;
	ItemPointerSet(&tup1.t_self, UT_HOT_BLOCK, 1);

	/* Real A1 terminal census sets HEAP_CLUSTER_XMIN_CLEANED on tup1 and
	 * advances itl_cleanout_upper_scn; authority did not change. */
	origin_fault = 10;
	UT_ASSERT_EQ(cluster_heap_test_dml_authority_guard_mismatch_with_hook(
					 UT_HOT_BUFFER, &tup1, ut_dml_guard_run_terminal_census_hook, &outcome),
				 0U);
	UT_ASSERT_EQ(outcome, CLUSTER_HEAP_ITL_CAPACITY_READY);
	UT_ASSERT((t1->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);
	UT_ASSERT_EQ(ClusterPageGetItlCleanoutUpperScn(page), (SCN)9001);

	/* Slot-reuse cleanout helper setting HEAP_CLUSTER_XMIN_CLEANED on tup1
	 * also preserves authority. */
	t1->t_infomask2 &= (uint16)~HEAP2_CLUSTER_CLEANED_MASK;
	ClusterPageGetItlSlots(page)[3].lock_count &= (uint16)~ITL_SLOT_META_TUPLES_CLEANED;
	slot_idx = 3;
	UT_ASSERT_EQ(cluster_heap_test_dml_authority_guard_mismatch_with_hook(
					 UT_HOT_BUFFER, &tup1, ut_dml_guard_cleanout_slot_hook, &slot_idx),
				 0U);
	UT_ASSERT((t1->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) != 0);

	/* Writer guard MUST reject monotonic HEAP_CLUSTER_XMAX_CLEANED even when
	 * raw xmax bytes are unchanged: a committed non-lock xmax is a real
	 * write conflict, never harmless hint churn. */
	t2->t_infomask2 &= (uint16)~HEAP2_CLUSTER_CLEANED_MASK;
	ClusterPageGetItlSlots(page)[3].lock_count &= (uint16)~ITL_SLOT_META_TUPLES_CLEANED;
	memset(&tup2, 0, sizeof(tup2));
	tup2.t_data = t2;
	tup2.t_len = UT_HOT_TUPLE_LEN;
	ItemPointerSet(&tup2.t_self, UT_HOT_BLOCK, 2);
	slot_idx = 3;
	UT_ASSERT_EQ(cluster_heap_test_dml_authority_guard_mismatch_with_hook(
					 UT_HOT_BUFFER, &tup2, ut_dml_guard_cleanout_slot_hook, &slot_idx),
				 UINT32_C(1) << 20);
	UT_ASSERT((t2->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) != 0);
	ut_itl_census_end();
}

UT_TEST(test_dml_guard_rejects_non_cleanout_or_invalid_header_transitions)
{
	static const UtDmlGuardHeaderMutation mutations[] = { UT_DML_MUT_XMAX,
														  UT_DML_MUT_CTID,
														  UT_DML_MUT_LOCK_BIT,
														  UT_DML_MUT_ITL_SLOT_IDX,
														  UT_DML_MUT_NON_CLEANED_INFOMASK2,
														  UT_DML_MUT_CLEAR_XMIN_CLEANED,
														  UT_DML_MUT_CLEAR_XMAX_CLEANED,
														  UT_DML_MUT_MISSING_UPPER_SCN,
														  UT_DML_MUT_LEGACY_392B_PAGE,
														  UT_DML_MUT_XMIN_INVALID,
														  UT_DML_MUT_XMIN_FROZEN,
														  UT_DML_MUT_XMIN_BOOTSTRAP,
														  UT_DML_MUT_XMAX_INVALID_XID,
														  UT_DML_MUT_XMAX_MULTI,
														  UT_DML_MUT_XMAX_LOCK_ONLY,
														  UT_DML_MUT_ADD_XMAX_CLEANED,
														  UT_DML_MUT_ADD_BOTH_CLEANED,
														  UT_DML_MUT_LINE_POINTER_OFF,
														  UT_DML_MUT_LINE_POINTER_LEN };

	for (size_t i = 0; i < lengthof(mutations); i++) {
		UtR4HotProductFixture fixture;
		HeapHotSearchResult hot;
		Page page;
		PageHeader hdr;
		HeapTupleHeader t1;
		HeapTupleData tup;
		UtDmlGuardHeaderMutation kind = mutations[i];
		uint32 mismatch;
		uint32 expected_mismatch;
		uint16 off;

		ut_itl_census_begin(&fixture, &hot, false);
		page = (Page)fixture.live_page;
		hdr = (PageHeader)page;
		if (kind == UT_DML_MUT_LEGACY_392B_PAGE)
			hdr->pd_special = BLCKSZ - CLUSTER_ITL_SPECIAL_SIZE_V1;
		hdr->pd_lower = (LocationIndex)(SizeOfPageHeaderData + sizeof(ItemIdData));
		off = hdr->pd_special - UT_HOT_TUPLE_LEN;
		ItemIdSetNormal(PageGetItemId(page, 1), off, UT_HOT_TUPLE_LEN);
		t1 = ut_r4_hot_tuple_at(page, 1);
		ut_r4_hot_set_tuple(t1, 1203, 3, 0x11);
		t1->t_infomask = HEAP_XMAX_INVALID;
		HeapTupleHeaderSetXmax(t1, InvalidTransactionId);
		hdr->pd_upper = off;

		if (kind == UT_DML_MUT_CLEAR_XMIN_CLEANED) {
			cluster_itl_cleanout_upper_scn_advance(page, (SCN)9001);
			t1->t_infomask2 |= HEAP_CLUSTER_XMIN_CLEANED;
		} else if (kind == UT_DML_MUT_CLEAR_XMAX_CLEANED) {
			cluster_itl_cleanout_upper_scn_advance(page, (SCN)9001);
			t1->t_infomask = 0;
			HeapTupleHeaderSetXmax(t1, 1205);
			t1->t_infomask2 |= HEAP_CLUSTER_XMAX_CLEANED;
		} else if (kind == UT_DML_MUT_XMIN_INVALID) {
			t1->t_infomask |= HEAP_XMIN_INVALID;
		} else if (kind == UT_DML_MUT_XMIN_FROZEN) {
			HeapTupleHeaderSetXminFrozen(t1);
		} else if (kind == UT_DML_MUT_XMIN_BOOTSTRAP) {
			HeapTupleHeaderSetXmin(t1, BootstrapTransactionId);
		} else if (kind == UT_DML_MUT_XMAX_INVALID_XID) {
			t1->t_infomask = 0;
			HeapTupleHeaderSetXmax(t1, InvalidTransactionId);
		} else if (kind == UT_DML_MUT_XMAX_MULTI) {
			t1->t_infomask = HEAP_XMAX_IS_MULTI;
			HeapTupleHeaderSetXmax(t1, 1205);
		} else if (kind == UT_DML_MUT_XMAX_LOCK_ONLY) {
			t1->t_infomask = HEAP_XMAX_LOCK_ONLY | HEAP_XMAX_KEYSHR_LOCK;
			HeapTupleHeaderSetXmax(t1, 1205);
		} else if (kind == UT_DML_MUT_ADD_XMAX_CLEANED || kind == UT_DML_MUT_ADD_BOTH_CLEANED) {
			t1->t_infomask = 0;
			HeapTupleHeaderSetXmax(t1, 1205);
		}

		memset(&tup, 0, sizeof(tup));
		tup.t_data = t1;
		tup.t_len = UT_HOT_TUPLE_LEN;
		ItemPointerSet(&tup.t_self, UT_HOT_BLOCK, 1);

		mismatch = cluster_heap_test_dml_authority_guard_mismatch_with_hook(
			UT_HOT_BUFFER, &tup, ut_dml_guard_mutate_header_hook, &kind);
		if (kind == UT_DML_MUT_LINE_POINTER_OFF)
			expected_mismatch = (UINT32_C(1) << 18) | (UINT32_C(1) << 20);
		else if (kind == UT_DML_MUT_LINE_POINTER_LEN)
			expected_mismatch = (UINT32_C(1) << 18) | (UINT32_C(1) << 19);
		else
			expected_mismatch = UINT32_C(1) << 20;
		UT_ASSERT_EQ(mismatch, expected_mismatch);
		ut_itl_census_end();
	}

	/* Bound ITL slot drift remains strictly rejected (bit 15). */
	{
		UtR4HotProductFixture fixture;
		HeapHotSearchResult hot;
		Page page;
		HeapTupleData tup;
		uint8 slot_idx = 3;

		ut_itl_census_begin(&fixture, &hot, false);
		page = (Page)fixture.live_page;
		memset(&tup, 0, sizeof(tup));
		tup.t_data = ut_r4_hot_tuple_at(page, UT_HOT_ROOT_OFF);
		tup.t_len = ItemIdGetLength(PageGetItemId(page, UT_HOT_ROOT_OFF));
		ItemPointerSet(&tup.t_self, UT_HOT_BLOCK, UT_HOT_ROOT_OFF);
		UT_ASSERT(!cluster_heap_test_dml_authority_guard_slot_recheck_with_hook(
			UT_HOT_BUFFER, &tup, slot_idx, ut_dml_guard_occupy_selected_slot, &slot_idx));
		ut_itl_census_end();
	}
}

int
main(void)
{
	UT_PLAN(11);
	UT_RUN(test_partial_terminal_apply_leaves_unknown_and_active_slots_unchanged);
	UT_RUN(test_mixed_census_consumes_terminal_but_waits_only_for_all_active);
	UT_RUN(test_confirmed_deadlock_wins_over_simultaneous_capacity_deadline);
	UT_RUN(test_deadlock_retains_its_typed_cause_without_relabeling_as_authority);
	UT_RUN(test_exact_active_owner_reaches_capacity_wait_through_real_resolver);
	UT_RUN(test_capacity_keeps_unknown_identity_prepared_and_admission_refusals);
	UT_RUN(test_origin_abort_releases_eight_lock_only_slots_through_real_census);
	UT_RUN(test_lock_capacity_does_not_mistake_self_data_slot_for_lock_capacity);
	UT_RUN(test_data_terminal_census_cleans_committed_tuples_and_sets_upper_scn);
	UT_RUN(test_dml_guard_tolerates_monotonic_cleanout_during_capacity_census);
	UT_RUN(test_dml_guard_rejects_non_cleanout_or_invalid_header_transitions);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

/*-------------------------------------------------------------------------
 *
 * test_cluster_space_token_clock.c
 *	  Test clocks and tokens during space allocation.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_space_token_clock.c
 *
 * NOTES
 *	  Link the real SPACE owner, WAL codec, page allocator and Lamport
 *	  clock. Use the existing SPACE fixture for HW, buffer IO, and WAL
 *	  flush capture.
 *
 *-------------------------------------------------------------------------
 */
int space_fixture_main(void);
#define main space_fixture_main
#define TEST_SPACE_REAL_PAGE_CLOCK
#define cluster_scn_durable_pending_fill_lsn space_fixture_unused_fill
#define cluster_scn_pending_commit_clear space_fixture_unused_clear
#define cluster_scn_durable_pending_discharge_scn space_fixture_unused_discharge
#include "test_cluster_space_storage.c"
#undef main
#undef page
#undef cluster_scn_durable_pending_fill_lsn
#undef cluster_scn_pending_commit_clear
#undef cluster_scn_durable_pending_discharge_scn
#include "storage/shmem.h"

void *
ShmemInitStruct(const char *name, Size size, bool *found)
{
	static void *state;
	if (strcmp(name, "pgrac cluster scn"))
		abort();
	free(state);
	state = calloc(1, size);
	*found = false;
	return state;
}

void
LWLockInitialize(LWLock *lock, int tranche)
{}
TimestampTz
GetCurrentTimestamp(void)
{
	return 42;
}

bool
TimestampDifferenceExceeds(TimestampTz start_time, TimestampTz stop_time, int msec)
{
	TimestampTz diff = stop_time - start_time;

	return (diff >= msec * INT64CONST(1000));
}

static void
reservation_owner_at_17(ClusterSpaceIdentity *identity, HwLock *lock)
{
	cluster_scn_shmem_init();
	while (scn_local(cluster_scn_current()) < 16)
		(void)cluster_scn_advance();
	reservation_owner(identity, lock);
	UT_ASSERT_EQ(scn_local(cluster_scn_current()), 17);
}

static void
threshold_case(bool space, unsigned distance)
{
	ClusterSpaceIdentity identity;
	ClusterSpaceReservation state = { 0 };
	RfPageProducerComponentV1 component = { 0 };
	RfPageProducerBatchV1 batch, original_batch;
	HwLock lock;
	PGAlignedBlock original_page;
	SCN before = scn_encode(1, SCN_WRAP_PANIC_THRESHOLD - distance);
	uint32 granted = 0;
	unsigned wal_before;
	unsigned flush_before, dirty_before;
	uint64 observed_before;
	volatile bool accepted = false;

	reservation_owner_at_17(&identity, &lock);
	state.identity = identity;
	UT_ASSERT(cluster_space_reservation_page_encode(&state, before, pages[1].data, BLCKSZ));
	component.page_class = RF_PAGE_CLASS_ORDINARY;
	component.before_kind = RF_PAGE_STATE_PRESENT;
	component.page = pages[1].data;
	component.segment_incarnation[0] = 1;
	memset(&original_batch, 0xa5, sizeof(original_batch));
	memcpy(&batch, &original_batch, sizeof(batch));
	original_page = pages[1];
	wal_before = wal_calls;
	flush_before = flush_calls;
	dirty_before = dirty_calls;
	observed_before = cluster_scn_observe_bump_count();
	expecting_error = true;
	PG_TRY();
	{
		if (space)
			accepted = cluster_space_reserve(&identity, &lock, 1, &granted) == 0;
		else
			accepted = rf_page_producer_prepare_v1(&component, 1, &batch);
	}
	PG_CATCH();
	{
		accepted = false;
	}
	PG_END_TRY();
	expecting_error = false;
	UT_ASSERT(reported_level < ERROR);
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT_EQ(cluster_scn_observe_bump_count(), observed_before + (distance == 3));
	UT_ASSERT_EQ(accepted, distance == 3);
	UT_ASSERT_EQ(scn_local(cluster_scn_current()),
				 distance == 3 ? SCN_WRAP_PANIC_THRESHOLD - 1 : 17);
	if (!accepted || !space) {
		UT_ASSERT_EQ(wal_calls, wal_before);
		UT_ASSERT_EQ(flush_calls, flush_before);
		UT_ASSERT_EQ(dirty_calls, dirty_before);
		UT_ASSERT(memcmp(&original_page, &pages[1], BLCKSZ) == 0);
	}
	if (!accepted)
		UT_ASSERT(memcmp(&original_batch, &batch, sizeof(batch)) == 0);
	else if (!space)
		UT_ASSERT_EQ(scn_local(batch.result_token), SCN_WRAP_PANIC_THRESHOLD - 1);
	else {
		UT_ASSERT_EQ(granted, 1);
		UT_ASSERT_EQ(wal_calls, wal_before + 1);
		UT_ASSERT_EQ(flush_calls, flush_before + 1);
		UT_ASSERT_EQ(scn_local(((PageHeader)pages[1].data)->pd_block_scn),
					 SCN_WRAP_PANIC_THRESHOLD - 1);
	}
}

UT_TEST(test_initial_rejects_formatted_reservation)
{
	ClusterSpaceIdentity identity;
	ClusterSpaceReservation state = { 0 };
	HwLock lock;
	PGAlignedBlock saved;
	SCN clock;
	Page page = pages[1].data;
	unsigned wal_before;

	reservation_owner_at_17(&identity, &lock);
	state.identity = identity;
	UT_ASSERT(cluster_space_reservation_page_encode(&state, scn_encode(1, 100), page, BLCKSZ));
	saved = pages[1];
	clock = cluster_scn_current();
	wal_before = wal_calls;
	for (int kind = RF_PAGE_TOKEN_NEW_PAGE; kind <= RF_PAGE_TOKEN_INITDB; ++kind)
		UT_ASSERT_EQ(rf_page_mutation_token_initial(kind, &page, 1), 0);
	{
		PGAlignedBlock fresh = { 0 };
		Page pair[] = { fresh.data, page };
		UT_ASSERT_EQ(rf_page_mutation_token_initial(RF_PAGE_TOKEN_INITDB, pair, 2), 0);
		UT_ASSERT_EQ(rf_page_mutation_token_initial(RF_PAGE_TOKEN_INITDB, NULL, 0), 0);
	}
	UT_ASSERT_EQ(cluster_scn_current(), clock);
	UT_ASSERT(memcmp(&saved, page, BLCKSZ) == 0);
	UT_ASSERT_EQ(wal_calls, wal_before);
}

UT_TEST(test_encode_refuses_backward_reservation)
{
	ClusterSpaceIdentity identity;
	ClusterSpaceReservationChange c = { 0 };
	PGAlignedBlock saved;
	uint8 output[CLUSTER_SPACE_RESERVATION_WAL_BYTES], pristine[sizeof(output)];
	HwLock lock;
	unsigned wal_before;

	reservation_owner_at_17(&identity, &lock);
	c.action = CLUSTER_SPACE_RESERVATION_ADVANCE;
	c.before.identity = identity;
	c.result = c.before;
	c.result.next_block = c.granted = 1;
	c.before_token = scn_encode(1, 100);
	UT_ASSERT(
		cluster_space_reservation_page_encode(&c.before, c.before_token, pages[1].data, BLCKSZ));
	saved = pages[1];
	wal_before = wal_calls;
	memset(pristine, 0xaa, sizeof(pristine));
	memcpy(output, pristine, sizeof(output));
	c.result_token = 18;
	UT_ASSERT(!cluster_space_reservation_wal_encode(&c, output, sizeof(output)));
	c.result_token = scn_encode(2, 100);
	UT_ASSERT(!cluster_space_reservation_wal_encode(&c, output, sizeof(output)));
	UT_ASSERT(memcmp(pristine, output, sizeof(output)) == 0);
	UT_ASSERT(memcmp(&saved, &pages[1], BLCKSZ) == 0);
	UT_ASSERT_EQ(wal_calls, wal_before);
	c.result_token = 101;
	UT_ASSERT(cluster_space_reservation_wal_encode(&c, output, sizeof(output)));
}

UT_TEST(test_covered_predecessor_only_needs_one_tick)
{
	uint64 floor = scn_encode(1, SCN_WRAP_PANIC_THRESHOLD - 2);

	cluster_scn_shmem_init();
	cluster_scn_observe(scn_encode(1, SCN_WRAP_PANIC_THRESHOLD - 3));
	UT_ASSERT_EQ(scn_local(cluster_scn_current()), scn_local(floor));
	UT_ASSERT_EQ(rf_page_mutation_token_after(&floor, 1), SCN_WRAP_PANIC_THRESHOLD - 1);
	UT_ASSERT_EQ(rf_page_mutation_token_after(&floor, 1), 0);
	UT_ASSERT_EQ(scn_local(cluster_scn_current()), SCN_WRAP_PANIC_THRESHOLD - 1);
}

UT_TEST(test_ordinary_threshold_minus_1)
{
	threshold_case(false, 1);
}

UT_TEST(test_ordinary_threshold_minus_2)
{
	threshold_case(false, 2);
}

UT_TEST(test_ordinary_threshold_minus_3)
{
	threshold_case(false, 3);
}

UT_TEST(test_space_threshold_minus_1)
{
	threshold_case(true, 1);
}

UT_TEST(test_space_threshold_minus_2)
{
	threshold_case(true, 2);
}

UT_TEST(test_space_threshold_minus_3)
{
	threshold_case(true, 3);
}

int
main(void)
{
	UT_PLAN(9);
	UT_RUN(test_ordinary_threshold_minus_1);
	UT_RUN(test_ordinary_threshold_minus_2);
	UT_RUN(test_ordinary_threshold_minus_3);
	UT_RUN(test_space_threshold_minus_1);
	UT_RUN(test_space_threshold_minus_2);
	UT_RUN(test_space_threshold_minus_3);
	UT_RUN(test_initial_rejects_formatted_reservation);
	UT_RUN(test_encode_refuses_backward_reservation);
	UT_RUN(test_covered_predecessor_only_needs_one_tick);
	UT_DONE();
	return ut_failed_count != 0;
}

/*-------------------------------------------------------------------------
 *
 * test_cluster_ko_drop_retire.c
 *    KO drop-retirement identity lookup, space_tombstoned cache, and
 *    fail-closed cleaner fence contract.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_ko_drop_retire.c
 *
 * NOTES
 *    Compiles the real cluster_ko_lock.c shared state machine through the
 *    existing KO unit harness.
 *-------------------------------------------------------------------------
 */
int ko_stop_fixture_main(void);
#define main ko_stop_fixture_main
#include "test_cluster_ko_stop.c"
#undef main

static const uint8 KO_TEST_INC_A[16] = { 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88,
										 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x10 };
static const uint8 KO_TEST_INC_B[16] = { 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10,
										 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef };
static const uint8 KO_TEST_INC_C[16] = { 0x0a, 0x1b, 0x2c, 0x3d, 0x4e, 0x5f, 0x60, 0x71,
										 0x82, 0x93, 0xa4, 0xb5, 0xc6, 0xd7, 0xe8, 0xf9 };
static const uint8 KO_TEST_INC_ZERO[16] = { 0 };

static uint32
seed_drop_identity_slot(uint32 slot_one_based, KoDropIdentityState state, uint8 op,
						bool committed_discard, bool space_tombstoned, RelFileLocator locator,
						const uint8 incarnation[16], uint64 serial)
{
	KoDropIdentity *id = &ko_state->drop_identities[slot_one_based - 1];
	uint32 bucket = ko_drop_bucket(locator);

	MemSet(id, 0, sizeof(*id));
	id->state = state;
	id->committed_discard = committed_discard;
	id->space_tombstoned = space_tombstoned;
	id->fence_serial = serial;
	id->request.operation = op;
	id->request.base.key.locator = locator;
	id->request.base.key.system_identifier = writer.claim.identity.system_identifier;
	id->request.base.key.database_incarnation = writer.claim.database_incarnation;
	memcpy(id->request.base.key.storage_uuid, writer.claim.identity.storage_uuid, 16);
	memcpy(id->request.base.incarnation, incarnation, 16);
	id->next = ko_state->drop_buckets[bucket];
	ko_state->drop_buckets[bucket] = slot_one_based;
	return slot_one_based;
}

static void
setup_ko_shared_namespace(void)
{
	reset_test();
	cluster_enabled = true;
	cluster_shared_config = true;
	cluster_interconnect_tier = CLUSTER_IC_TIER_1;
	fixture_recovering = false;
	writer.claim.identity.system_identifier = UINT64_C(0x1122334455667788);
	writer.claim.database_incarnation = UINT64_C(0x99aabbccddeeff01);
	memset(writer.claim.identity.storage_uuid, 0x42, 16);
}

/*
 * Exact lookup and tombstone marking bind full namespace + incarnation and
 * refuse every mismatched or non-RETIRED candidate.
 */
UT_TEST(test_ko_drop_retired_identity_exact_namespace_and_incarnation)
{
	RelFileLocator loc = { 1663, 5, 9001 };
	RelFileLocator other_loc = { 1663, 5, 9002 };
	bool tomb = true;

	setup_ko_shared_namespace();
	seed_drop_identity_slot(1, KO_DROP_IDENTITY_RETIRED, CLUSTER_KO_SHARED_V3_OPERATION_DROP, false,
							false, loc, KO_TEST_INC_A, 101);
	/* Non-RETIRED CLOSING entry on same locator must never match. */
	seed_drop_identity_slot(2, KO_DROP_IDENTITY_CLOSING, CLUSTER_KO_SHARED_V3_OPERATION_DROP, false,
							false, loc, KO_TEST_INC_C, 102);

	UT_ASSERT(cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_A, &tomb));
	UT_ASSERT(!tomb);

	/* Negative cases: non-retired C, wrong incarnation B, zero incarnation, wrong locator. */
	UT_ASSERT(!cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_C, &tomb));
	UT_ASSERT(!cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_B, &tomb));
	UT_ASSERT(!cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_ZERO, &tomb));
	UT_ASSERT(!cluster_ko_directory_drop_retired_identity_v4(other_loc, KO_TEST_INC_A, &tomb));

	/* Namespace mismatches must fail closed. */
	writer.claim.identity.system_identifier ^= 1;
	UT_ASSERT(!cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_A, &tomb));
	writer.claim.identity.system_identifier ^= 1;

	writer.claim.database_incarnation ^= 1;
	UT_ASSERT(!cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_A, &tomb));
	writer.claim.database_incarnation ^= 1;

	writer.claim.identity.storage_uuid[15] ^= 1;
	UT_ASSERT(!cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_A, &tomb));
	writer.claim.identity.storage_uuid[15] ^= 1;

	/* Recovery or non-shared config refuses lookup. */
	fixture_recovering = true;
	UT_ASSERT(!cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_A, &tomb));
	fixture_recovering = false;

	cluster_shared_config = false;
	UT_ASSERT(!cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_A, &tomb));
	cluster_shared_config = true;

	/* Marking tombstone requires exact (locator, incarnation, namespace) and RETIRED. */
	UT_ASSERT(!cluster_ko_directory_drop_mark_space_tombstoned_v4(loc, KO_TEST_INC_B));
	UT_ASSERT(!cluster_ko_directory_drop_mark_space_tombstoned_v4(loc, KO_TEST_INC_C));
	UT_ASSERT(!cluster_ko_directory_drop_mark_space_tombstoned_v4(loc, KO_TEST_INC_ZERO));
	UT_ASSERT(!cluster_ko_directory_drop_mark_space_tombstoned_v4(other_loc, KO_TEST_INC_A));
	UT_ASSERT(cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_A, &tomb));
	UT_ASSERT(!tomb);

	UT_ASSERT(cluster_ko_directory_drop_mark_space_tombstoned_v4(loc, KO_TEST_INC_A));
	UT_ASSERT(cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_A, &tomb));
	UT_ASSERT(tomb);
}

/*
 * Verify ko_origin_drop_io_closed preserves existing space_tombstoned=true,
 * leaves CLOSING->RETIRED as space_tombstoned=false, and TRUNCATE/REWRITE_OLD
 * with committed_discard=true matches exact retired identity.
 */
UT_TEST(test_ko_drop_identity_tombstone_preservation_and_truncate_discard)
{
	RelFileLocator loc = { 1663, 5, 9010 };
	RelFileLocator trunc_loc = { 1663, 5, 9011 };
	ClusterKoSharedContext ctx;
	bool tomb = false;

	setup_ko_shared_namespace();
	seed_drop_identity_slot(1, KO_DROP_IDENTITY_CLOSING, CLUSTER_KO_SHARED_V3_OPERATION_DROP, false,
							false, loc, KO_TEST_INC_A, 201);

	MemSet(&ctx, 0, sizeof(ctx));
	ctx.v3 = true;
	ctx.committed_discard = false;
	ctx.drop_identity = 1;
	ctx.drop_identity_serial = 201;
	ctx.request.key = ko_state->drop_identities[0].request.base.key;
	ctx.request_v3 = ko_state->drop_identities[0].request;

	/* CLOSING -> RETIRED via ko_origin_drop_io_closed keeps space_tombstoned=false. */
	UT_ASSERT(ko_origin_drop_io_closed(&ctx));
	UT_ASSERT(cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_A, &tomb));
	UT_ASSERT(!tomb);

	/* Once marked space_tombstoned=true, repeated ko_origin_drop_io_closed never clears it. */
	UT_ASSERT(cluster_ko_directory_drop_mark_space_tombstoned_v4(loc, KO_TEST_INC_A));
	UT_ASSERT(ko_origin_drop_io_closed(&ctx));
	UT_ASSERT(cluster_ko_directory_drop_retired_identity_v4(loc, KO_TEST_INC_A, &tomb));
	UT_ASSERT(tomb);

	/* TRUNCATE (REWRITE_OLD + committed_discard=true) matches when RETIRED. */
	seed_drop_identity_slot(2, KO_DROP_IDENTITY_RETIRED, CLUSTER_KO_SHARED_V3_OPERATION_REWRITE_OLD,
							true, true, trunc_loc, KO_TEST_INC_B, 202);
	tomb = false;
	UT_ASSERT(cluster_ko_directory_drop_retired_identity_v4(trunc_loc, KO_TEST_INC_B, &tomb));
	UT_ASSERT(tomb);
}

/*
 * Verify ko_cleaner_fences_allow_locked continues to block by bare locator
 * whenever a retired drop identity exists for that locator (fail-closed fence).
 */
UT_TEST(test_ko_cleaner_fence_remains_bare_locator_fail_closed)
{
	RelFileLocator loc = { 1663, 5, 9020 };
	ClusterCtrcCleanerReadScopeV3 scope;
	bool fenced = false;
	bool allowed;

	setup_ko_shared_namespace();
	seed_drop_identity_slot(1, KO_DROP_IDENTITY_RETIRED, CLUSTER_KO_SHARED_V3_OPERATION_DROP, false,
							true, loc, KO_TEST_INC_A, 301);

	MemSet(&scope, 0, sizeof(scope));
	scope.serial = 7;
	scope.pid = MyProcPid;
	scope.worker = 0;
	scope.system_identifier = writer.claim.identity.system_identifier;
	scope.formation_epoch = 1;
	scope.boot_incarnation = 1101;

	SpinLockAcquire(&ko_state->shared_lock);
	allowed = ko_cleaner_fences_allow_locked(loc, &scope, &fenced);
	SpinLockRelease(&ko_state->shared_lock);
	UT_ASSERT(!allowed);
}

int
main(void)
{
	UT_PLAN(3);
	UT_RUN(test_ko_drop_retired_identity_exact_namespace_and_incarnation);
	UT_RUN(test_ko_drop_identity_tombstone_preservation_and_truncate_discard);
	UT_RUN(test_ko_cleaner_fence_remains_bare_locator_fail_closed);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

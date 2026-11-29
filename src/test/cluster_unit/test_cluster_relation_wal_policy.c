/*-------------------------------------------------------------------------
 *
 * test_cluster_relation_wal_policy.c
 *    Native permanent-relation WAL and pending-sync policy in shared mode.
 *
 * Portions Copyright (c) 1996-2023, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_relation_wal_policy.c
 *
 * NOTES
 *    Uses the production RelationNeedsWAL macro and extracted storage owners.
 *    Supplies hash storage, transaction inputs and the backend error boundary.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <setjmp.h>

#include "access/xact.h"
#include "catalog/storage.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_ic.h"
#include "cluster/cluster_mode.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/storage/cluster_smgr.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "unit_test.h"

UT_DEFINE_GLOBALS();
bool cluster_shared_config;
bool cluster_enabled, cluster_shared_catalog;
int cluster_node_id = 0, cluster_interconnect_tier = CLUSTER_IC_TIER_1;
int wal_level;
MemoryContext TopTransactionContext;

/* Actual private storage.c type is included with the owner bodies. */
#include "test_cluster_relation_wal_types.inc"
static HTAB *pendingSyncHash;
static PendingRelSync stored;
static unsigned create_count, insert_count, find_count;
static bool occupied;
static bool child, expecting_error;
static int sqlstate;
static jmp_buf refusal;

bool
IsSubTransaction(void)
{
	return child;
}

bool
errstart(int level, const char *domain)
{
	if (!expecting_error || level != ERROR)
		abort();
	return true;
}

bool
errstart_cold(int level, const char *domain)
{
	return errstart(level, domain);
}

int
errcode(int code)
{
	sqlstate = code;
	return 0;
}

int
errmsg(const char *fmt, ...)
{
	return 0;
}

int
errdetail(const char *fmt, ...)
{
	return 0;
}

int
errhint(const char *fmt, ...)
{
	return 0;
}

void
errfinish(const char *file, int line, const char *function)
{
	UT_ASSERT(strcmp(function, "RelationCheckStorageTransaction") == 0);
	longjmp(refusal, 1);
}

/* Tests use tier 1 and an already open relation handle. */
int
cluster_smgr_which_for(RelFileLocator locator, BackendId backend)
{
	abort();
}

SMgrRelation
smgropen(RelFileLocator locator, BackendId backend)
{
	abort();
}

void
smgrsetowner(SMgrRelation *owner, SMgrRelation reln)
{
	abort();
}

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	printf("# unexpected assertion %s %s:%d\n", condition, file, line);
	abort();
}

HTAB *
hash_create(const char *name, long nelem, const HASHCTL *info, int flags)
{
	if (strcmp(name, "pending sync hash") != 0 || nelem != 16
		|| info->keysize != sizeof(RelFileLocator) || info->entrysize != sizeof(PendingRelSync)
		|| flags != (HASH_ELEM | HASH_BLOBS | HASH_CONTEXT))
		abort();
	create_count++;
	return (HTAB *)&stored;
}

void *
hash_search(HTAB *hash, const void *key, HASHACTION action, bool *found)
{
	bool present = occupied && memcmp(key, &stored.rlocator, sizeof(RelFileLocator)) == 0;
	if (hash != (HTAB *)&stored || (action != HASH_ENTER && action != HASH_FIND))
		abort();
	if (found != NULL)
		*found = present;
	if (action == HASH_ENTER) {
		if (occupied)
			abort();
		memcpy(&stored.rlocator, key, sizeof(RelFileLocator));
		occupied = true;
		insert_count++;
		return &stored;
	}
	find_count++;
	return present ? &stored : NULL;
}

#include "test_cluster_relation_wal_native.inc"

static void
reset(bool shared)
{
	cluster_shared_config = shared;
	cluster_enabled = true;
	cluster_shared_catalog = child = expecting_error = false;
	pendingSyncHash = NULL;
	create_count = insert_count = find_count = 0;
	occupied = false;
	memset(&stored, 0, sizeof(stored));
}

UT_TEST(test_native_predicate_matrix)
{
	RelationData rel;
	Relation relation = &rel;
	FormData_pg_class form;
	const char persistences[]
		= { RELPERSISTENCE_PERMANENT, RELPERSISTENCE_TEMP, RELPERSISTENCE_UNLOGGED };
	memset(&rel, 0, sizeof(rel));
	memset(&form, 0, sizeof(form));
	rel.rd_rel = &form;
	for (int shared = 0; shared < 2; shared++) {
		reset(shared);
		for (wal_level = WAL_LEVEL_MINIMAL; wal_level <= WAL_LEVEL_LOGICAL; wal_level++) {
			for (unsigned p = 0; p < lengthof(persistences); p++) {
				form.relpersistence = persistences[p];
				for (unsigned subids = 0; subids < 4; subids++) {
					bool expected
						= p == 0 && (shared || wal_level >= WAL_LEVEL_REPLICA || subids == 0);
					rel.rd_createSubid = (subids & 1) ? 1 : InvalidSubTransactionId;
					rel.rd_firstRelfilelocatorSubid = (subids & 2) ? 2 : InvalidSubTransactionId;
					UT_ASSERT_EQ(RelationNeedsWAL(relation), expected);
				}
			}
		}
	}
}

UT_TEST(test_shared_storage_never_enrolls_pending_sync)
{
	RelFileLocator locator = { 1663, 5, 900 };
	reset(true);
	AddPendingSync(&locator);
	UT_ASSERT_EQ(create_count + insert_count, 0);
	UT_ASSERT(!RelFileLocatorSkippingWAL(locator));
}

UT_TEST(test_shared_worker_restore_does_not_elide_wal)
{
	RelFileLocator entries[] = { { 1663, 5, 900 }, { 0, 0, 0 } };
	reset(true);
	RestorePendingSyncs((char *)entries);
	UT_ASSERT_EQ(create_count + insert_count, 0);
	UT_ASSERT(!RelFileLocatorSkippingWAL(entries[0]));
}

UT_TEST(test_nonshared_pending_sync_remains_native)
{
	RelFileLocator entries[] = { { 1663, 5, 900 }, { 0, 0, 0 } };
	RelFileLocator other = { 1663, 5, 901 };
	for (int worker = 0; worker < 2; worker++) {
		reset(false);
		if (worker)
			RestorePendingSyncs((char *)entries);
		else
			AddPendingSync(entries);
		UT_ASSERT_EQ(create_count, 1);
		UT_ASSERT_EQ(insert_count, 1);
		UT_ASSERT(!stored.is_truncated);
		UT_ASSERT(RelFileLocatorSkippingWAL(entries[0]));
		UT_ASSERT(!RelFileLocatorSkippingWAL(other));
	}
}

static void
pretruncate(RelFileNumber number)
{
	SMgrRelationData smgr = {0};
	FormData_pg_class form = {0};
	RelationData rel = {0};

	form.relpersistence = RELPERSISTENCE_PERMANENT;
	rel.rd_locator = (RelFileLocator){1663, 5, number};
	smgr.smgr_rlocator.locator = rel.rd_locator;
	rel.rd_smgr = &smgr;
	rel.rd_rel = &form;
	RelationPreTruncate(&rel);
}

static void
expect_child_refusal(RelFileNumber number)
{
	volatile bool caught = false;

	child = expecting_error = true;
	sqlstate = 0;
	if (setjmp(refusal) == 0)
		pretruncate(number);
	else
		caught = true;
	expecting_error = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(sqlstate, ERRCODE_FEATURE_NOT_SUPPORTED);
	UT_ASSERT_EQ(find_count, 0);
}

UT_TEST(test_shared_child_pretruncate_refuses_even_without_pending_syncs)
{
	RelFileLocator locator = {1663, 5, FirstNormalObjectId};
	reset(true);
	AddPendingSync(&locator);
	UT_ASSERT(pendingSyncHash == NULL);
	expect_child_refusal(locator.relNumber);
	UT_ASSERT_EQ(create_count + insert_count, 0);
}

UT_TEST(test_child_pretruncate_preserves_parent_sync_until_top_level)
{
	RelFileLocator locator = {1663, 5, FirstNormalObjectId};
	reset(false);
	AddPendingSync(&locator);
	UT_ASSERT(occupied && !stored.is_truncated);
	expect_child_refusal(locator.relNumber);
	UT_ASSERT(!stored.is_truncated);
	UT_ASSERT(RelFileLocatorSkippingWAL(locator));

	child = false;
	pretruncate(locator.relNumber);
	UT_ASSERT(stored.is_truncated);
	UT_ASSERT_EQ(create_count, 1);
	UT_ASSERT_EQ(insert_count, 1);
}

UT_TEST(test_private_catalog_child_pretruncate_marks_only_matching_storage)
{
	RelFileLocator locator = {1663, 5, RelationRelationId};
	reset(false);
	AddPendingSync(&locator);
	child = true;
	pretruncate(AttributeRelationId);
	UT_ASSERT(!stored.is_truncated);
	pretruncate(locator.relNumber);
	UT_ASSERT(stored.is_truncated);
	UT_ASSERT_EQ(find_count, 2);
}

int
main(void)
{
	UT_PLAN(7);
	UT_RUN(test_native_predicate_matrix);
	UT_RUN(test_shared_storage_never_enrolls_pending_sync);
	UT_RUN(test_shared_worker_restore_does_not_elide_wal);
	UT_RUN(test_nonshared_pending_sync_remains_native);
	UT_RUN(test_shared_child_pretruncate_refuses_even_without_pending_syncs);
	UT_RUN(test_child_pretruncate_preserves_parent_sync_until_top_level);
	UT_RUN(test_private_catalog_child_pretruncate_marks_only_matching_storage);
	UT_DONE();
	return ut_failed_count != 0;
}

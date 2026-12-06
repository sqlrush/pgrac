/*-------------------------------------------------------------------------
 *
 * test_cluster_btree_handoff_wal.c
 *	  Test WAL registration during a B-tree leaf handoff.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_btree_handoff_wal.c
 *
 * NOTES
 *	  A non-initializing B-tree leaf vacuum registers an ordinary STANDARD
 *	  block.
 *
 *-------------------------------------------------------------------------
 */
int btree_registration_tests_main(void);
#define TEST_ASSEMBLED_WAL
#define main btree_registration_tests_main
#include "test_cluster_btree_leaf_version.c"
#undef main
#include "test_handoff_wal.h"

UT_TEST(test_btree_leaf_handoff_emits_apply)
{
	OffsetNumber remove = 2;
	reset(XLOG_BTREE_VACUUM, true);
	handoff_wal_reset(0x4000, true);
	cluster_node_id = 1;
	PageSetLSN(current_page.data, 0x8000);
	cluster_node_id = 0;
	before_page = current_page;
	run_vacuum(&relation_data, 1, &remove, 1, NULL, 0, &space_identity);
	UT_ASSERT_EQ(handoff_record->header.xl_rmid, RM_BTREE_ID);
	UT_ASSERT(handoff_record->blocks[0].apply_image);
	UT_ASSERT(handoff_record->page_version_edge.entries[0].edge_flags
			  & RF_PAGE_EDGE_FULL_IMAGE_APPLY);
}

UT_TEST(test_dedup_retains_foreign_left_until_insert)
{
	IndexTuple item;
	int origin;

	reset(XLOG_BTREE_DEDUP, true);
	handoff_wal_reset(0x4000, false);
	handoff_enable_fpw_on_insert = true;
	cluster_node_id = 1;
	PageSetLSN(current_page.data, 0x8000);
	cluster_node_id = 0;
	before_page = current_page;
	item = (IndexTuple)PageGetItem(current_page.data, PageGetItemId(current_page.data, 1));
	run_dedup(&relation_data, 1, item, 16, true, &space_identity);
	UT_ASSERT_EQ(handoff_attempts, 2);
	UT_ASSERT(handoff_record->blocks[0].apply_image);
	UT_ASSERT(handoff_record->page_version_edge.entries[0].edge_flags
			  & RF_PAGE_EDGE_FULL_IMAGE_APPLY);
	UT_ASSERT_EQ(handoff_fpw_lsn, InvalidXLogRecPtr);
	for (int i = 0; i < 2; i++) {
		UT_ASSERT_EQ(handoff_left_lsn[i], 0x8000);
		UT_ASSERT_EQ(handoff_left_origin[i], 1);
	}
	UT_ASSERT(PageGetLSNOrigin(current_page.data, &origin) && origin == 0);
}

int
main(void)
{
	UT_PLAN(2);
	UT_RUN(test_dedup_retains_foreign_left_until_insert);
	UT_RUN(test_btree_leaf_handoff_emits_apply);
	UT_DONE();
	return ut_failed_count != 0;
}

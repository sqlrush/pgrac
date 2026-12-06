/*-------------------------------------------------------------------------
 *
 * test_cluster_btree_split_handoff_wal.c
 *	  Test B-tree split WAL assembly across handoff.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_btree_split_handoff_wal.c
 *
 * NOTES
 *	  Exercise the native split and both WAL assembly attempts.
 *
 *-------------------------------------------------------------------------
 */
int btree_structure_tests_main(void);
#define TEST_ASSEMBLED_WAL
#define main btree_structure_tests_main
#include "test_cluster_btree_structure_version.c"
#undef main
#include "test_handoff_wal.h"

UT_TEST(test_split_retains_foreign_left_until_insert)
{
	IndexTuple item;
	BTScanInsertData key;
	int origin;

	reset();
	handoff_wal_reset(0x4000, false);
	handoff_enable_fpw_on_insert = true;
	cluster_node_id = 1;
	PageSetLSN(pages[0].data, 0x8000);
	cluster_node_id = 0;
	locked[0] = true;
	memset(&key, 0, sizeof(key));
	key.heapkeyspace = true;
	for (int i = 1; i <= 3; i++) {
		item = new_tuple(i);
		UT_ASSERT_EQ(PageAddItem(pages[0].data, (Item)item, 16, i, false, false), i);
		pfree(item);
	}
	item = new_tuple(4);
	save_before();
	expected_info = XLOG_BTREE_SPLIT_R;
	UT_ASSERT_EQ(run_split(&relation_data, &relation_data, &key, 1, InvalidBuffer, 4, 16, item,
						   NULL, NULL, 0, &space_identity, NULL),
				 2);
	UT_ASSERT_EQ(handoff_attempts, 2);
	UT_ASSERT(handoff_record->blocks[0].apply_image);
	UT_ASSERT(handoff_record->page_version_edge.entries[0].edge_flags
			  & RF_PAGE_EDGE_FULL_IMAGE_APPLY);
	UT_ASSERT_EQ(handoff_fpw_lsn, InvalidXLogRecPtr);
	for (int i = 0; i < 2; i++) {
		UT_ASSERT_EQ(handoff_left_lsn[i], 0x8000);
		UT_ASSERT_EQ(handoff_left_origin[i], 1);
	}
	UT_ASSERT(PageGetLSNOrigin(pages[0].data, &origin) && origin == 0);
	UT_ASSERT(handoff_record->blocks[1].flags & BKPBLOCK_WILL_INIT);
	pfree(item);
}

int
main(void)
{
	UT_PLAN(1);
	UT_RUN(test_split_retains_foreign_left_until_insert);
	UT_DONE();
	return ut_failed_count != 0;
}

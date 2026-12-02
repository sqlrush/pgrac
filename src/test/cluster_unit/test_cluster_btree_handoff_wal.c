/* A non-initializing B-tree leaf vacuum registers an ordinary STANDARD block. */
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

int
main(void)
{
	UT_PLAN(1);
	UT_RUN(test_btree_leaf_handoff_emits_apply);
	UT_DONE();
	return ut_failed_count != 0;
}

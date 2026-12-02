/* Drive ordinary heap changes through the native WAL assembler and decoder. */
int heap_registration_tests_main(void);
#define TEST_ASSEMBLED_WAL
#define main heap_registration_tests_main
#include "test_cluster_heap_insert_version.c"
#undef main
#include "test_handoff_wal.h"

static void
append_tuple(void)
{
	Buffer buf = 1;
	uint8 id = 0;
	UT_ASSERT(cluster_space_prepare_buffer_versions(&identity, &buf, &id, 1, &prepared));
	run_insert(true, false, 0);
}

static void
expect_image(int block, bool want)
{
	uint16 flags = handoff_record->page_version_edge.entries[block].edge_flags;
	UT_ASSERT(handoff_record->has_page_version_edge);
	UT_ASSERT_EQ(handoff_record->page_version_edge.entries[block].block_id, block);
	UT_ASSERT_EQ((flags & RF_PAGE_EDGE_FULL_IMAGE_APPLY) != 0, want);
	UT_ASSERT_EQ(handoff_record->blocks[block].apply_image, want);
}

UT_TEST(test_ordinary_heap_round_trip_and_next_local_write)
{
	int origin;
	uint32 sizes[2];
	bool images_applied[2];

	cluster_node_id = 0;
	reset(true, false, false);
	handoff_wal_reset(0x4000, true);
	run_insert(true, false, 0); /* first tuple is WILL_INIT */
	for (int i = 0; i < 2; i++) {
		cluster_node_id = 1 - i;
		UT_ASSERT(PageGetLSNOrigin(pages[0].data, &origin) && origin == i);
		UT_ASSERT(PageGetLSN(pages[0].data) > 0x4000);
		append_tuple();
		sizes[i] = handoff_record->header.xl_tot_len;
		images_applied[i] = handoff_record->blocks[0].apply_image;
		UT_ASSERT_EQ((handoff_record->blocks[0].flags & BKPBLOCK_WILL_INIT) != 0, false);
		UT_ASSERT_EQ(images_applied[i], (handoff_record->page_version_edge.entries[0].edge_flags
										 & RF_PAGE_EDGE_FULL_IMAGE_APPLY)
											!= 0);
		UT_ASSERT(PageGetLSNOrigin(pages[0].data, &origin) && origin == cluster_node_id);
	}
	printf("# heap WAL xl_tot_len node0->1=%u node1->0=%u; APPLY=%d,%d\n", sizes[0], sizes[1],
		   images_applied[0], images_applied[1]);
	UT_ASSERT(images_applied[0] && images_applied[1]);
	UT_ASSERT_EQ(handoff_fpw_lsn, InvalidXLogRecPtr);
	append_tuple();
	expect_image(0, false);
	UT_ASSERT(handoff_fpw_lsn > 0x4000);
}

UT_TEST(test_foreign_below_redo_and_local_above_redo)
{
	cluster_node_id = 0;
	reset(true, false, false);
	handoff_wal_reset(0x4000, true);
	run_insert(true, false, 0);
	append_tuple();
	expect_image(0, false);
	PageSetLSN(pages[0].data, 0x4000);
	cluster_node_id = 1;
	append_tuple();
	expect_image(0, true);
}

UT_TEST(test_heap_vm_clear_keeps_forced_apply_with_fpw_off)
{
	Buffer buffers[] = { 1, 2 };
	uint8 ids[] = { 0, 1 };
	cluster_node_id = 0;
	reset(true, false, false);
	handoff_wal_reset(0x4000, false);
	run_insert(true, false, 0);
	PageSetLSN(pages[1].data, 0x8000);
	cluster_node_id = 1;
	want_vm = true;
	PageSetAllVisible(pages[0].data);
	pages[1].data[SizeOfPageHeaderData] = 3;
	UT_ASSERT(cluster_space_prepare_buffer_versions(&identity, buffers, ids, 2, &prepared));
	run_delete(true, true, false);
	expect_image(0, false);
	expect_image(1, true);
	UT_ASSERT_EQ(handoff_record->blocks[1].bimg_len, BLCKSZ);
}

UT_TEST(test_local_redo_advance_reassembles)
{
	cluster_node_id = 0;
	reset(true, false, false);
	handoff_wal_reset(0x4000, true);
	run_insert(true, false, 0);
	handoff_retry_redo = PageGetLSN(pages[0].data);
	append_tuple();
	UT_ASSERT_EQ(handoff_attempts, 3);
	expect_image(0, true);
}

UT_TEST(test_foreign_no_image_and_force_precedence)
{
	cluster_node_id = 1;
	reset(true, false, false);
	handoff_wal_reset(0x4000, true);
	PageSetLSN(pages[0].data, 0x8000);
	cluster_node_id = 0;
	XLogBeginInsert();
	XLogRegisterBuffer(0, 1, REGBUF_NO_IMAGE);
	XLogInsert(RM_GENERIC_ID, 0);
	UT_ASSERT(!handoff_record->blocks[0].apply_image);
	handoff_wal_reset(0x4000, false);
	XLogBeginInsert();
	XLogRegisterBuffer(0, 1, REGBUF_FORCE_IMAGE | REGBUF_WILL_INIT);
	XLogInsert(RM_GENERIC_ID, 0);
	UT_ASSERT(handoff_record->blocks[0].apply_image);
}

UT_TEST(test_unstamped_and_nonshared_use_numeric_checkpoint_rule)
{
	cluster_node_id = 0;
	reset(true, false, false);
	handoff_wal_reset(0x4000, true);
	PageSetLSN(pages[0].data, 0x8000);
	PageClearLSNOrigin(pages[0].data);
	UT_ASSERT(!XLogCheckBufferNeedsBackup(1));
	XLogBeginInsert();
	XLogRegisterBuffer(0, 1, REGBUF_STANDARD);
	XLogInsert(RM_GENERIC_ID, 0);
	UT_ASSERT(!handoff_record->blocks[0].apply_image);
	PageSetLSN(pages[0].data, 0x4000);
	PageClearLSNOrigin(pages[0].data);
	UT_ASSERT(XLogCheckBufferNeedsBackup(1));
	PageSetLSN(pages[0].data, 0x8000);
	cluster_node_id = 1;
	cluster_shared_config = false;
	UT_ASSERT(!XLogCheckBufferNeedsBackup(1));
	XLogBeginInsert();
	XLogRegisterBuffer(0, 1, REGBUF_STANDARD);
	XLogInsert(RM_GENERIC_ID, 0);
	UT_ASSERT(!handoff_record->blocks[0].apply_image);
}

UT_TEST(test_foreign_never_enters_minimum_local_retry_lsn)
{
	cluster_node_id = 1;
	reset(true, false, false);
	handoff_wal_reset(0x4000, true);
	PageSetLSN(pages[0].data, 0x5000);
	cluster_node_id = 0;
	PageSetLSN(pages[1].data, 0x9000);
	UT_ASSERT(XLogCheckBufferNeedsBackup(1));
	for (int attempt = 0; attempt < 2; attempt++) {
		if (attempt == 1)
			handoff_retry_redo = 0x9000;
		XLogBeginInsert();
		XLogRegisterBuffer(0, 1, REGBUF_STANDARD);
		XLogRegisterBuffer(1, 2, 0);
		XLogInsert(RM_GENERIC_ID, 0);
		UT_ASSERT(handoff_record->blocks[0].apply_image);
		UT_ASSERT_EQ(handoff_record->blocks[1].apply_image, attempt == 1);
		UT_ASSERT_EQ(handoff_fpw_lsn, attempt == 1 ? InvalidXLogRecPtr : 0x9000);
	}
	UT_ASSERT_EQ(handoff_attempts, 3);
}

int
main(void)
{
	UT_PLAN(7);
	UT_RUN(test_foreign_no_image_and_force_precedence);
	UT_RUN(test_unstamped_and_nonshared_use_numeric_checkpoint_rule);
	UT_RUN(test_foreign_never_enters_minimum_local_retry_lsn);
	UT_RUN(test_ordinary_heap_round_trip_and_next_local_write);
	UT_RUN(test_foreign_below_redo_and_local_above_redo);
	UT_RUN(test_heap_vm_clear_keeps_forced_apply_with_fpw_off);
	UT_RUN(test_local_redo_advance_reassembles);
	UT_DONE();
	return ut_failed_count != 0;
}

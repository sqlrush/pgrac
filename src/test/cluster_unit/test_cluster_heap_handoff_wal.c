/*-------------------------------------------------------------------------
 *
 * test_cluster_heap_handoff_wal.c
 *	  Test heap WAL assembly across handoff.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_heap_handoff_wal.c
 *
 * NOTES
 *	  Drive ordinary heap changes through the native WAL assembler and
 *	  decoder.
 *
 *-------------------------------------------------------------------------
 */
int heap_registration_tests_main(void);
#define TEST_ASSEMBLED_WAL
#define main heap_registration_tests_main
#include "test_cluster_heap_insert_version.c"
#undef main
#include "test_handoff_wal.h"
#include "catalog/pg_control.h"
#include "storage/proc.h"

static PGPROC hint_process;
PGPROC *MyProc = &hint_process;
bool wal_log_hints = true;
static unsigned hint_lock_calls;
static bool restamp_after_unlock;

bool
DataChecksumsEnabled(void)
{
	return false;
}

XLogRecPtr
GetRedoRecPtr(void)
{
	return 0x4000;
}

uint32
LockBufHdr(BufferDesc *desc)
{
	uint32 state = pg_atomic_fetch_or_u32(&desc->state, BM_LOCKED);

	UT_ASSERT((state & BM_LOCKED) == 0);
	hint_lock_calls++;
	return state | BM_LOCKED;
}

static void
hint_unlock(BufferDesc *desc, uint32 state)
{
	UnlockBufHdr(desc, state);
	if (restamp_after_unlock)
		PageSetLSN(pages[0].data, 0x9900);
}

#define BufferIsPinned(buffer) ((buffer) == 1)
#define UnlockBufHdr(desc, state) hint_unlock(desc, state)
#include "test_handoff_atomic_lsn.inc"
#undef UnlockBufHdr
#undef BufferIsPinned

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

UT_TEST(test_unstamped_shared_page_requires_first_image)
{
	int origin;

	cluster_node_id = 0;
	reset(true, false, false);
	handoff_wal_reset(0x4000, true);
	run_insert(true, false, 0); /* The next insert modifies an existing block. */
	PageSetLSN(pages[0].data, 0x8000);
	PageClearLSNOrigin(pages[0].data);
	UT_ASSERT(XLogCheckBufferNeedsBackup(1));
	append_tuple();
	expect_image(0, true);
	UT_ASSERT_EQ(handoff_fpw_lsn, InvalidXLogRecPtr);
	UT_ASSERT(PageGetLSNOrigin(pages[0].data, &origin) && origin == 0);
	append_tuple();
	expect_image(0, false);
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
	PageClearLSNOrigin(pages[0].data);
	UT_ASSERT(!XLogCheckBufferNeedsBackup(1));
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

static void
setup_fsm_hint(int origin)
{
	reset(true, false, false);
	handoff_wal_reset(0x4000, true);
	MyProc->delayChkptFlags = DELAY_CHKPT_START;
	forks[0] = FSM_FORKNUM;
	cluster_node_id = 0;
	PageSetLSN(pages[0].data, 0x8000);
	PageSetLSNOrigin(pages[0].data, origin);
	hint_lock_calls = 0;
	restamp_after_unlock = false;
}

UT_TEST(test_foreign_fsm_hint_records_snapshot_before_concurrent_restamp)
{
	PGAlignedBlock image;
	int origin;

	setup_fsm_hint(1);
	restamp_after_unlock = true;
	UT_ASSERT(XLogSaveBufferForHint(1, false) != InvalidXLogRecPtr);
	if (handoff_attempts == 0)
		return;
	UT_ASSERT_EQ(hint_lock_calls, 1);
	UT_ASSERT_EQ(handoff_record->header.xl_rmid, RM_XLOG_ID);
	UT_ASSERT_EQ(handoff_record->header.xl_info & ~XLR_INFO_MASK, XLOG_FPI_FOR_HINT);
	UT_ASSERT(handoff_record->blocks[0].apply_image);
	UT_ASSERT_EQ(handoff_record->blocks[0].bimg_len, BLCKSZ);
	UT_ASSERT_EQ(handoff_record->page_version_edge.entries[0].page_class,
				 RF_PAGE_CLASS_REBUILDABLE_FSM);
	memcpy(image.data, handoff_record->blocks[0].bkp_image, BLCKSZ);
	UT_ASSERT_EQ(PageGetLSN(image.data), 0x8000);
	UT_ASSERT(PageGetLSNOrigin(image.data, &origin) && origin == 1);
	UT_ASSERT_EQ(PageGetLSN(pages[0].data), 0x9900);
}

UT_TEST(test_local_fsm_hint_above_redo_omits_record)
{
	setup_fsm_hint(0);
	UT_ASSERT_EQ(XLogSaveBufferForHint(1, false), InvalidXLogRecPtr);
	UT_ASSERT_EQ(hint_lock_calls, 1);
	UT_ASSERT_EQ(handoff_attempts, 0);
}

UT_TEST(test_unstamped_fsm_hint_above_redo_records_image)
{
	setup_fsm_hint(-1);
	UT_ASSERT(XLogSaveBufferForHint(1, false) != InvalidXLogRecPtr);
	if (handoff_attempts == 0)
		return;
	UT_ASSERT(handoff_record->blocks[0].apply_image);
	UT_ASSERT_EQ(handoff_fpw_lsn, InvalidXLogRecPtr);
}

int
main(void)
{
	UT_PLAN(10);
	UT_RUN(test_foreign_fsm_hint_records_snapshot_before_concurrent_restamp);
	UT_RUN(test_local_fsm_hint_above_redo_omits_record);
	UT_RUN(test_unstamped_fsm_hint_above_redo_records_image);
	UT_RUN(test_foreign_no_image_and_force_precedence);
	UT_RUN(test_unstamped_shared_page_requires_first_image);
	UT_RUN(test_foreign_never_enters_minimum_local_retry_lsn);
	UT_RUN(test_ordinary_heap_round_trip_and_next_local_write);
	UT_RUN(test_foreign_below_redo_and_local_above_redo);
	UT_RUN(test_heap_vm_clear_keeps_forced_apply_with_fpw_off);
	UT_RUN(test_local_redo_advance_reassembles);
	UT_DONE();
	return ut_failed_count != 0;
}

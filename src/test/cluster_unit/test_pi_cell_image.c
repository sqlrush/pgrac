/*-------------------------------------------------------------------------
 *
 * test_pi_cell_image.c
 *	  Test identification of past images by their WAL coordinates.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_pi_cell_image.c
 *
 * NOTES
 *	  The two page-LSN origin fields label a WAL coordinate. They are
 *	  independent of the origin bits embedded in pd_block_scn itself.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "cluster/cluster_page_image_compare.h"
#include "unit_test.h"

#undef printf
UT_DEFINE_GLOBALS();

static void
init_page(PGAlignedBlock *block)
{
	PageHeader h = (PageHeader)block->data;
	memset(block, 0, sizeof(*block));
	h->pd_lower = SizeOfPageHeaderData;
	h->pd_upper = h->pd_special = BLCKSZ - MAXALIGN(16);
	h->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	h->pd_block_scn = UINT64_C(72057594038638764);
}

UT_TEST(equal_scn_only_lsn_origin)
{
	PGAlignedBlock old, live;
	init_page(&old);
	live = old;
	UT_ASSERT(PageSetLSNOrigin(live.data, 0));
	UT_ASSERT(cluster_page_resident_images_equal_v1(MAIN_FORKNUM, true, live.data, old.data));
	UT_ASSERT(PageSetLSNOrigin(old.data, 0));
	UT_ASSERT(PageSetLSNOrigin(live.data, 1));
	UT_ASSERT(cluster_page_resident_images_equal_v1(MAIN_FORKNUM, true, live.data, old.data));
}

UT_TEST(equal_scn_meaningful_bits_and_bytes)
{
	PGAlignedBlock old, live;
	init_page(&old);
	for (unsigned bit = 0; bit < 16; ++bit) {
		uint16 mask = (uint16)(1U << bit);
		if (mask & (PD_LSN_ORIGIN_VALID | PD_LSN_ORIGIN_MASK))
			continue;
		live = old;
		((PageHeader)live.data)->pd_flags ^= mask;
		UT_ASSERT(!cluster_page_resident_images_equal_v1(MAIN_FORKNUM, true, live.data, old.data));
	}
	live = old;
	((PageHeader)live.data)->pd_block_scn ^= UINT64_C(1) << 56;
	UT_ASSERT(!cluster_page_resident_images_equal_v1(MAIN_FORKNUM, true, live.data, old.data));
	live = old;
	live.data[BLCKSZ - 1] ^= 1;
	UT_ASSERT(!cluster_page_resident_images_equal_v1(MAIN_FORKNUM, true, live.data, old.data));
	live = old;
	live.data[SizeOfPageHeaderData] ^= 1;
	UT_ASSERT(cluster_page_resident_images_equal_v1(MAIN_FORKNUM, true, live.data, old.data));
	UT_ASSERT(
		!cluster_page_resident_images_equal_v1(VISIBILITYMAP_FORKNUM, false, live.data, old.data));
}

int
main(void)
{
	UT_PLAN(2);
	UT_RUN(equal_scn_only_lsn_origin);
	UT_RUN(equal_scn_meaningful_bits_and_bytes);
	UT_DONE();
	return ut_failed_count != 0;
}

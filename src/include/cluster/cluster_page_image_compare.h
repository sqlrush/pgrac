/*-------------------------------------------------------------------------
 *
 * cluster_page_image_compare.h
 *	  Resident page image comparison.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_page_image_compare.h
 *
 * NOTES
 *	  Compare two resident images for the same authenticated mutation.
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_PAGE_IMAGE_COMPARE_H
#define CLUSTER_PAGE_IMAGE_COMPARE_H

#include "cluster/cluster_page_wal.h"

typedef struct ClusterPageImageDifference {
	int offset; /* zero until a compared byte differs */
	uint16 held_flags;
	uint16 live_flags;
} ClusterPageImageDifference;

static inline bool
cluster_page_image_range_equal(const char *page, const char *retained, Size start, Size end,
							   ClusterPageImageDifference *diff)
{
	if (memcmp(page + start, retained + start, end - start) == 0)
		return true;
	if (diff != NULL) {
		for (Size i = start; i < end; i++) {
			if (page[i] != retained[i]) {
				diff->offset = (int)i;
				break;
			}
		}
	}
	return false;
}

static inline bool
cluster_page_resident_images_equal_detail_v1(ForkNumber fork, bool standard_main,
											 const char page[BLCKSZ], const char retained[BLCKSZ],
											 ClusterPageImageDifference *diff)
{
	const PageHeaderData *h = (const PageHeaderData *)retained;
	const Size flags_at = offsetof(PageHeaderData, pd_flags);
	uint16 live_flags, held_flags, changed;

	memcpy(&live_flags, page + flags_at, sizeof(live_flags));
	memcpy(&held_flags, retained + flags_at, sizeof(held_flags));
	if (diff != NULL) {
		diff->offset = 0;
		diff->held_flags = held_flags;
		diff->live_flags = live_flags;
	}
	/* Replay can requalify the page LSN without changing the page version. */
	changed = (live_flags ^ held_flags) & ~(PD_LSN_ORIGIN_VALID | PD_LSN_ORIGIN_MASK);
	if (changed != 0) {
		if (diff != NULL)
			diff->offset = (int)flags_at + (((const unsigned char *)&changed)[0] == 0);
		return false;
	}
	/* Compare all three bounds before using them for both pages. */
	if (!cluster_page_image_range_equal(page, retained, flags_at + sizeof(live_flags),
										SizeOfPageHeaderData, diff))
		return false;
	if (fork != MAIN_FORKNUM || !standard_main || !cluster_page_wal_image_layout_valid_v1(retained)
		|| h->pd_special != MAXALIGN(h->pd_special) || (h->pd_flags & ~PD_VALID_FLAG_BITS)
		|| (h->pd_flags & (PD_UNDO_SEG_HEADER | PD_SPACE_METADATA)))
		return cluster_page_image_range_equal(page, retained, SizeOfPageHeaderData, BLCKSZ, diff);
	return cluster_page_image_range_equal(page, retained, SizeOfPageHeaderData, h->pd_lower, diff)
		   && cluster_page_image_range_equal(page, retained, h->pd_upper, BLCKSZ, diff);
}

static inline bool
cluster_page_resident_images_equal_v1(ForkNumber fork, bool standard_main, const char page[BLCKSZ],
									  const char retained[BLCKSZ])
{
	return cluster_page_resident_images_equal_detail_v1(fork, standard_main, page, retained, NULL);
}

#endif

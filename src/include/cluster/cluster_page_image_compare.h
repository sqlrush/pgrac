/* Compare two resident images for the same authenticated mutation. */
#ifndef CLUSTER_PAGE_IMAGE_COMPARE_H
#define CLUSTER_PAGE_IMAGE_COMPARE_H

#include "cluster/cluster_page_wal.h"

static inline bool
cluster_page_resident_images_equal_v1(ForkNumber fork, bool standard_main,
									 const char page[BLCKSZ], const char retained[BLCKSZ])
{
	const Size start = offsetof(PageHeaderData, pd_flags);
	const PageHeaderData *h = (const PageHeaderData *) retained;

	/* This also compares all three bounds before using them for both pages. */
	if (memcmp(page + start, retained + start, SizeOfPageHeaderData - start) != 0)
		return false;
	if (fork != MAIN_FORKNUM || !standard_main || !cluster_page_wal_image_layout_valid_v1(retained)
		|| h->pd_special != MAXALIGN(h->pd_special) || (h->pd_flags & ~PD_VALID_FLAG_BITS)
		|| (h->pd_flags & (PD_UNDO_SEG_HEADER | PD_SPACE_METADATA)))
		return memcmp(page + SizeOfPageHeaderData, retained + SizeOfPageHeaderData,
					  BLCKSZ - SizeOfPageHeaderData) == 0;
	return memcmp(page + SizeOfPageHeaderData, retained + SizeOfPageHeaderData,
				  h->pd_lower - SizeOfPageHeaderData) == 0
		&& memcmp(page + h->pd_upper, retained + h->pd_upper, BLCKSZ - h->pd_upper) == 0;
}

#endif

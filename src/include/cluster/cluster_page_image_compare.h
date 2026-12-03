/* Compare authenticated resident or WAL images using their page layout. */
#ifndef CLUSTER_PAGE_IMAGE_COMPARE_H
#define CLUSTER_PAGE_IMAGE_COMPARE_H

#include "access/htup_details.h"
#include "access/nbtree.h"
#include "catalog/pg_control.h"
#include "cluster/cluster_page_wal.h"

/*
 * Header bounds alone do not identify a slot page. For example, VM payload
 * starts after the header, and a B-tree metapage has a private fixed body.
 * Inspect the sealed bytes, never layout hints supplied by the candidate.
 */
static inline bool
holder_has_slot_hole(const ClusterPageWalBindingV1 *image, const char *canonical, bool fpi_hole)
{
	const PageHeaderData *h = (const PageHeaderData *)canonical;
	bool heap;
	bool plain_heap_fpi = false;
	bool has_tuple = false;
	OffsetNumber slots;

	if (image->identity.forknum != MAIN_FORKNUM || (h->pd_flags & ~PD_VALID_FLAG_BITS) != 0 ||
		(h->pd_flags & (PD_UNDO_SEG_HEADER | PD_SPACE_METADATA)) != 0 ||
		(h->pd_lower - SizeOfPageHeaderData) % sizeof(ItemIdData) != 0 ||
		h->pd_upper != MAXALIGN(h->pd_upper) || h->pd_upper == h->pd_lower)
		return false;
	heap = (h->pd_flags & PD_HAS_ITL) != 0;
	if (heap) {
		if (h->pd_special != BLCKSZ - MAXALIGN(CLUSTER_ITL_SPECIAL_SIZE))
			return false;
	} else if (image->rmid == RM_HEAP_ID || image->rmid == RM_HEAP2_ID ||
			   (fpi_hole && h->pd_special == BLCKSZ)) {
		if (h->pd_special != BLCKSZ)
			return false;
		heap = true;
		plain_heap_fpi = fpi_hole;
	} else if ((image->rmid == RM_BTREE_ID || fpi_hole) && image->identity.blockno != BTREE_METAPAGE &&
			   h->pd_special == BLCKSZ - MAXALIGN(sizeof(BTPageOpaqueData))) {
		const BTPageOpaqueData *opaque = (const BTPageOpaqueData *)(canonical + h->pd_special);

		const uint16 data_flags = BTP_LEAF | BTP_ROOT | BTP_SPLIT_END |
			BTP_HAS_GARBAGE | BTP_INCOMPLETE_SPLIT;

		if (P_ISMETA(opaque) || P_IGNORE(opaque) || P_HAS_FULLXID(opaque))
			return false;
		if (fpi_hole && ((opaque->btpo_flags & ~data_flags) != 0 ||
						 P_ISLEAF(opaque) != (opaque->btpo_level == 0) ||
						 opaque->btpo_cycleid > MAX_BT_CYCLE_ID))
			return false;
	} else
		return false;

	slots = (h->pd_lower - SizeOfPageHeaderData) / sizeof(ItemIdData);
	for (OffsetNumber i = 0; i < slots; i++) {
		const ItemIdData *item = &h->pd_linp[i];

		if (ItemIdHasStorage(item)) {
			Size start = ItemIdGetOffset(item);
			Size len = ItemIdGetLength(item);

			if ((!ItemIdIsNormal(item) && !ItemIdIsDead(item)) || start != MAXALIGN(start) ||
				start < h->pd_upper || start + MAXALIGN(len) > h->pd_special)
				return false;
			if (plain_heap_fpi) {
				const HeapTupleHeaderData *tuple = (const HeapTupleHeaderData *)(canonical + start);

				if (len < MinHeapTupleSize || tuple->t_hoff < MinHeapTupleSize ||
					tuple->t_hoff > len || tuple->t_hoff != MAXALIGN(tuple->t_hoff))
					return false;
			} else if (fpi_hole && !heap) {
				const IndexTupleData *tuple = (const IndexTupleData *)(canonical + start);

				if (len < sizeof(*tuple) || IndexTupleSize(tuple) < sizeof(*tuple) ||
					IndexTupleSize(tuple) > len || MAXALIGN(IndexTupleSize(tuple)) != MAXALIGN(len))
					return false;
			}
			has_tuple = true;
		} else if (!heap || ItemIdIsNormal(item) ||
				   (ItemIdIsRedirected(item) ?
					(ItemIdGetRedirect(item) == 0 || ItemIdGetRedirect(item) > slots) :
					ItemIdGetOffset(item) != 0))
			return false;
	}
	/* With neither a heap rmgr nor the ITL marker, an empty flat page has
	 * no type witness to distinguish a plain heap from a raw page body. */
	return !plain_heap_fpi || has_tuple;
}

static inline const char *
holder_payload_difference(const ClusterPageWalBindingV1 *image, const char *page,
						  const char *canonical, bool fpi_hole)
{
	const PageHeaderData *h = (const PageHeaderData *)canonical;

	if (memcmp(page + SizeOfPageHeaderData, canonical + SizeOfPageHeaderData,
			   h->pd_lower - SizeOfPageHeaderData) != 0)
		return "line_pointer_or_header_data";
	if (memcmp(page + h->pd_upper, canonical + h->pd_upper, BLCKSZ - h->pd_upper) != 0)
		return "tuple_or_special";
	if (memcmp(page + h->pd_lower, canonical + h->pd_lower, h->pd_upper - h->pd_lower) != 0 &&
		!holder_has_slot_hole(image, canonical, fpi_hole))
		return "page_payload";
	return NULL;
}

static inline bool
cluster_page_resident_images_equal_v1(const ClusterPageWalBindingV1 *image,
									  const char page[BLCKSZ], const char retained[BLCKSZ])
{
	const Size start = offsetof(PageHeaderData, pd_flags);
	const PageHeaderData *h = (const PageHeaderData *)retained;
	uint8 op = image->info & ~XLR_INFO_MASK;
	/* A resident generic FPI has no decoded block header. Require actual
	 * slots; holder_has_slot_hole verifies their tuples and special space. */
	bool slot_fpi = image->rmid == RM_XLOG_ID && (op == XLOG_FPI || op == XLOG_FPI_FOR_HINT)
		&& h->pd_lower > SizeOfPageHeaderData;

	return cluster_page_wal_image_layout_valid_v1(retained)
		&& memcmp(page + start, retained + start, SizeOfPageHeaderData - start) == 0
		&& holder_payload_difference(image, page, retained, slot_fpi) == NULL;
}

#endif

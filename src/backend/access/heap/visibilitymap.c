/*-------------------------------------------------------------------------
 *
 * visibilitymap.c
 *	  bitmap for tracking visibility of heap tuples
 *
 * Portions Copyright (c) 1996-2023, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/backend/access/heap/visibilitymap.c
 *
 * INTERFACE ROUTINES
 *		visibilitymap_clear  - clear bits for one page in the visibility map
 *		visibilitymap_pin	 - pin a map page for setting a bit
 *		visibilitymap_pin_ok - check whether correct map page is already pinned
 *		visibilitymap_set	 - set a bit in a previously pinned page
 *		visibilitymap_get_status - get status of bits
 *		visibilitymap_count  - count number of bits set in visibility map
 *		visibilitymap_prepare_truncate -
 *			prepare for truncation of the visibility map
 *
 * PGRAC MODIFICATIONS by SqlRush <sqlrush@gmail.com>
 *
 *	visibilitymap_clear is split into a lock/unlock shell plus
 *	visibilitymap_clear_locked (the bit clear itself, caller holds the map
 *	page's content lock).  Heap mutators clear map bits from INSIDE their
 *	WAL critical section, and in cluster mode the LockBuffer hidden inside
 *	the old monolithic clear could need a cross-node PCM X transfer that
 *	can fail: an ereport(ERROR) with CritSectionCount > 0 escalates to
 *	PANIC and fail-stops the node (observed live: heap_update ->
 *	visibilitymap_clear -> X-transfer timeout -> PANIC).  The heapam
 *	callers therefore take the map page's content lock BEFORE
 *	START_CRIT_SECTION (where a cross-node acquire may safely ERROR) and
 *	call the _locked variant inside the critical section, releasing after
 *	END_CRIT_SECTION.  Holding the content lock across the section also
 *	makes the coverage IRREVOCABLE: a cluster BAST X->S downgrade is
 *	content-lock serialized, so no revoke can slip in between the pre-crit
 *	acquire and the in-crit clear (no residual PANIC window at all).
 *	Out-of-crit callers keep using visibilitymap_clear unchanged, and
 *	single-node builds see only the (behavior-identical) split.
 *
 *	Coherent bitmap observations acquire and revalidate shared authority on
 *	every read, including cached pins. Raw diagnostic reads remain separate.
 *	Write entries reject illegal masks and mismatched relation/fork/block
 *	tags at runtime; cached write pins must name the same exact target.
 *
 *	Spec: 2026-10-19-pre2-m1-vm-positive-paths.md
 *	Spec: spec-2.36-gcs-block-transfer.md
 *
 * NOTES
 *
 * The visibility map is a bitmap with two bits (all-visible and all-frozen)
 * per heap page. A set all-visible bit means that all tuples on the page are
 * known visible to all transactions, and therefore the page doesn't need to
 * be vacuumed. A set all-frozen bit means that all tuples on the page are
 * completely frozen, and therefore the page doesn't need to be vacuumed even
 * if whole table scanning vacuum is required (e.g. anti-wraparound vacuum).
 * The all-frozen bit must be set only when the page is already all-visible.
 *
 * The map is conservative in the sense that we make sure that whenever a bit
 * is set, we know the condition is true, but if a bit is not set, it might or
 * might not be true.
 *
 * Clearing visibility map bits is not separately WAL-logged.  The callers
 * must make sure that whenever a bit is cleared, the bit is cleared on WAL
 * replay of the updating operation as well.
 *
 * When we *set* a visibility map during VACUUM, we must write WAL.  This may
 * seem counterintuitive, since the bit is basically a hint: if it is clear,
 * it may still be the case that every tuple on the page is visible to all
 * transactions; we just don't know that for certain.  The difficulty is that
 * there are two bits which are typically set together: the PD_ALL_VISIBLE bit
 * on the page itself, and the visibility map bit.  If a crash occurs after the
 * visibility map page makes it to disk and before the updated heap page makes
 * it to disk, redo must set the bit on the heap page.  Otherwise, the next
 * insert, update, or delete on the heap page will fail to realize that the
 * visibility map bit must be cleared, possibly causing index-only scans to
 * return wrong answers.
 *
 * VACUUM will normally skip pages for which the visibility map bit is set;
 * such pages can't contain any dead tuples and therefore don't need vacuuming.
 *
 * LOCKING
 *
 * In heapam.c, whenever a page is modified so that not all tuples on the
 * page are visible to everyone anymore, the corresponding bit in the
 * visibility map is cleared. In order to be crash-safe, we need to do this
 * while still holding a lock on the heap page and in the same critical
 * section that logs the page modification. However, we don't want to hold
 * the buffer lock over any I/O that may be required to read in the visibility
 * map page.  To avoid this, we examine the heap page before locking it;
 * if the page-level PD_ALL_VISIBLE bit is set, we pin the visibility map
 * bit.  Then, we lock the buffer.  But this creates a race condition: there
 * is a possibility that in the time it takes to lock the buffer, the
 * PD_ALL_VISIBLE bit gets set.  If that happens, we have to unlock the
 * buffer, pin the visibility map page, and relock the buffer.  This shouldn't
 * happen often, because only VACUUM currently sets visibility map bits,
 * and the race will only occur if VACUUM processes a given page at almost
 * exactly the same time that someone tries to further modify it.
 *
 * To set a bit, you need to hold a lock on the heap page. That prevents
 * the race condition where VACUUM sees that all tuples on the page are
 * visible to everyone, but another backend modifies the page before VACUUM
 * sets the bit in the visibility map.
 *
 * When a bit is set, the LSN of the visibility map page is updated to make
 * sure that the visibility map update doesn't get written to disk before the
 * WAL record of the changes that made it possible to set the bit is flushed.
 * But when a bit is cleared, we don't have to do that because it's always
 * safe to clear a bit in the map from correctness point of view.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/heapam_xlog.h"
#include "access/htup_details.h"
#include "access/visibilitymap.h"
#include "access/xlog.h"
#include "access/xloginsert.h"
#include "access/xlogutils.h"
#include "miscadmin.h"
#include "port/pg_bitutils.h"
#include "storage/bufmgr.h"
#include "storage/lmgr.h"
#include "storage/lwlock.h"
#include "storage/smgr.h"
#include "utils/inval.h"

#ifdef USE_PGRAC_CLUSTER
#include "catalog/catversion.h"
#include "catalog/pg_control.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_pcm_lock.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_mode.h"
#include "cluster/cluster_pcm_lock.h"
#include "cluster/cluster_space_storage.h"
#include "cluster/cluster_page_cold_redo.h"
#include "cluster/cluster_undo_horizon.h"
#include "cluster/storage/cluster_smgr.h"
#include "utils/snapmgr.h"
#endif



/*
 * cluster_heap_maintenance_restricted -- Shared heaps need exact visibility.
 *
 * Inputs: the relation whose maintenance or scan is being considered.
 * Returns: whether positive visibility and freeze shortcuts are restricted.
 * Side effects: none; storage mode is independent of the number of peers.
 */
bool
cluster_heap_maintenance_restricted(Relation rel)
{
#ifdef USE_PGRAC_CLUSTER
	return cluster_storage_mode_enabled() && !RelationUsesLocalBuffers(rel);
#else
	return false;
#endif
}

/*#define TRACE_VISIBILITYMAP */

/*
 * Size of the bitmap on each visibility map page, in bytes. There's no
 * extra headers, so the whole page minus the standard page header is
 * used for the bitmap.
 */
#define MAPSIZE (BLCKSZ - MAXALIGN(SizeOfPageHeaderData))

/* Number of heap blocks we can represent in one byte */
#define HEAPBLOCKS_PER_BYTE (BITS_PER_BYTE / BITS_PER_HEAPBLOCK)

/* Number of heap blocks we can represent in one visibility map page. */
#define HEAPBLOCKS_PER_PAGE (MAPSIZE * HEAPBLOCKS_PER_BYTE)

/* Mapping from heap block number to the right bit in the visibility map */
#define HEAPBLK_TO_MAPBLOCK(x) VISIBILITYMAP_BLOCK_FOR_HEAP(x)
#define HEAPBLK_TO_MAPBYTE(x) (((x) % HEAPBLOCKS_PER_PAGE) / HEAPBLOCKS_PER_BYTE)
#define HEAPBLK_TO_OFFSET(x) (((x) % HEAPBLOCKS_PER_BYTE) * BITS_PER_HEAPBLOCK)

/* Masks for counting subsets of bits in the visibility map. */
#define VISIBLE_MASK64	UINT64CONST(0x5555555555555555) /* The lower bit of each
														 * bit pair */
#define FROZEN_MASK64	UINT64CONST(0xaaaaaaaaaaaaaaaa) /* The upper bit of each
														 * bit pair */

/* prototypes for internal routines */
static Buffer vm_readbuf(Relation rel, BlockNumber blkno, bool extend);
static Buffer vm_extend(Relation rel, BlockNumber vm_nblocks);
static void visibilitymap_set_locked(Relation rel, BlockNumber heapBlk, Buffer heapBuf,
									 XLogRecPtr recptr, Buffer vmBuf, TransactionId cutoff_xid,
									 uint8 flags
#ifdef USE_PGRAC_CLUSTER
									 , const ClusterSpaceIdentity *identity
#endif
									 );


/*
 * Check the exact pinned target used by a VM operation. This local tag check
 * neither acquires a pin nor substitutes for content/PCM or SPACE authority.
 */
static bool
vm_buffer_matches(Relation rel, Buffer buffer, ForkNumber forknum, BlockNumber block)
{
	RelFileLocator actual_locator;
	ForkNumber actual_fork;
	BlockNumber actual_block;

	if (rel == NULL || !BufferIsValid(buffer) || block == InvalidBlockNumber)
		return false;
	BufferGetTag(buffer, &actual_locator, &actual_fork, &actual_block);
	return RelFileLocatorEquals(actual_locator, rel->rd_locator) && actual_fork == forknum
		   && actual_block == block;
}

/*
 *	visibilitymap_clear - clear specified bits for one page in visibility map
 *
 * You must pass a buffer containing the correct map page to this function.
 * Call visibilitymap_pin first to pin the right one. This function doesn't do
 * any I/O.  Returns true if any bits have been cleared and false otherwise.
 */
bool
visibilitymap_clear(Relation rel, BlockNumber heapBlk, Buffer vmbuf, uint8 flags)
{
	bool		cleared = false;

	/* Reject masks that could clear a neighboring heap block or leave AF
	 * without AV. These checks must also run in non-cassert builds. */
	if ((flags != VISIBILITYMAP_ALL_FROZEN && flags != VISIBILITYMAP_VALID_BITS)
		|| heapBlk == InvalidBlockNumber
		|| !vm_buffer_matches(rel, vmbuf, VISIBILITYMAP_FORKNUM, HEAPBLK_TO_MAPBLOCK(heapBlk)))
		elog(ERROR, "invalid target or flags passed to visibilitymap_clear");

	/* Must never clear all_visible bit while leaving all_frozen bit set */
	Assert(flags & VISIBILITYMAP_VALID_BITS);
	Assert(flags != VISIBILITYMAP_ALL_VISIBLE);

#ifdef TRACE_VISIBILITYMAP
	elog(DEBUG1, "vm_clear %s %d", RelationGetRelationName(rel), heapBlk);
#endif

	LockBuffer(vmbuf, BUFFER_LOCK_EXCLUSIVE);
	cleared = visibilitymap_clear_locked(rel, heapBlk, vmbuf, flags);
	LockBuffer(vmbuf, BUFFER_LOCK_UNLOCK);

	return cleared;
}

#ifdef USE_PGRAC_CLUSTER
/* PGRAC: VM has no items, special area, or ITL. The bitmap fills the page. */
static bool
vm_redo_page_valid(Page page)
{
	PageHeader header = (PageHeader) page;

	return PageGetPageSize(page) == BLCKSZ &&
		PageGetPageLayoutVersion(page) == PG_PAGE_LAYOUT_VERSION &&
		header->pd_lower == MAXALIGN(SizeOfPageHeaderData) &&
		header->pd_upper == BLCKSZ && header->pd_special == BLCKSZ &&
		header->pd_prune_xid == InvalidTransactionId &&
		(header->pd_flags & ~(PD_CLUSTER_FORCE_FPI | PD_LSN_ORIGIN_VALID | PD_LSN_ORIGIN_MASK)) == 0 &&
		((header->pd_flags & PD_LSN_ORIGIN_VALID) != 0 ||
		 (header->pd_flags & PD_LSN_ORIGIN_MASK) == 0) &&
		header->pd_block_scn != 0;
}

/* Restore into private storage using the WAL decoder for compression and holes.
 * Only the bits requested for this heap block participate in the comparison. */
static bool
vm_restore_result_image(XLogReaderState *record, uint8 block_id, BlockNumber heapBlk,
						uint8 flags, bool setting, Page image)
{
	uint8		mask = flags << HEAPBLK_TO_OFFSET(heapBlk);

	return RestoreBlockImage(record, block_id, image) && vm_redo_page_valid(image) &&
		((PageHeader) image)->pd_block_scn == XLogRecGetPageVersionEdge(record)->result_token &&
		(PageGetContents(image)[HEAPBLK_TO_MAPBYTE(heapBlk)] & mask) == (setting ? mask : 0);
}

/* PGRAC: apply the already-selected VM edge, not a runtime mutation. Global
 * recovery isolation/dependency selection remain the executor's obligation.
 * No numeric token/foreign LSN comparison, new identity, token, or WAL. */
static void
vm_image_versioned_redo(XLogReaderState *record, RelFileLocator locator,
						BlockNumber heapBlk, uint8 flags, bool setting)
{
	BlockNumber mapBlock = HEAPBLK_TO_MAPBLOCK(heapBlk);
	ClusterSpaceIdentity identity;
	ClusterColdRedoBlockV1 decision;
	bool cold = false;
	const RfPageVersionEdgeV1 *edge;
	const RfPageVersionEdgeEntryV1 *entry = NULL;
	PGAlignedBlock image;
	Buffer buffer;
	Page page;
	int block_id = -1;
	int i;

	for (i = 0; i <= XLogRecMaxBlockId(record); i++)
	{
		DecodedBkpBlock *block;

		if (!XLogRecHasBlockRef(record, i))
			continue;
		block = XLogRecGetBlock(record, i);
		if (block->forknum != VISIBILITYMAP_FORKNUM || block->blkno != mapBlock ||
			!RelFileLocatorEquals(block->rlocator, locator))
			continue;
		if (block_id != -1)
			elog(ERROR, "shared VM redo has duplicate target images");
		block_id = i;
	}
	/* A heap record can carry only a heap edge. Conversely, a pinned VM can
	 * have a new recorded version even when its bits were already clear. */
	if (block_id < 0 && flags == 0)
		return;
	if (block_id >= 0) {
		if (!cluster_cold_redo_block_decision_v1(record, block_id, &decision)
			|| (decision.action != CLUSTER_COLD_REDO_NATIVE && !cluster_page_cold_redo_active_v1))
			elog(FATAL, "shared VM redo has no matching cold consumer");
		if (decision.action == CLUSTER_COLD_REDO_SKIP) {
			if (XLogReadBufferForRedoExtended(record, block_id, RBM_NORMAL, false, &buffer)
					!= BLK_NOTFOUND
				|| BufferIsValid(buffer))
				elog(FATAL, "shared VM cold skip returned a buffer");
			return;
		}
		cold = decision.action == CLUSTER_COLD_REDO_APPLY;
	}
	if (!RecoveryInProgress() || !XLogRecHasPageVersionEdge(record)
		|| XLogRecPtrIsInvalid(record->EndRecPtr)
		|| (!cold && !cluster_space_relation_read_redo_identity(locator, &identity)))
		elog(ERROR, "shared VM redo requires restart SPACE identity and version edge");
	edge = XLogRecGetPageVersionEdge(record);
	for (i = 0; i < edge->entry_count; i++)
	{
		if (edge->entries[i].block_id != block_id)
			continue;
		if (entry != NULL)
			elog(ERROR, "shared VM redo has duplicate version edges");
		entry = &edge->entries[i];
	}
	if (block_id < 0 || entry == NULL || entry->page_class != RF_PAGE_CLASS_ORDINARY
		|| entry->before_kind != RF_PAGE_STATE_PRESENT
		|| entry->result_kind != RF_PAGE_STATE_PRESENT
		|| entry->edge_flags != (RF_PAGE_EDGE_FULL_IMAGE_APPLY | RF_PAGE_EDGE_FULL_COVERAGE)
		|| entry->component_ordinal != XLogRecGetBlock(record, block_id)->component_ordinal
		|| entry->before.mutation_token == 0 || edge->result_token == 0
		|| entry->before.mutation_token == edge->result_token
		|| memcmp(entry->before.segment_incarnation,
				  cold ? decision.result.segment_incarnation : identity.incarnation, 16)
			   != 0
		|| memcmp(entry->result_incarnation,
				  cold ? decision.result.segment_incarnation : identity.incarnation, 16)
			   != 0
		|| (cold && edge->result_token != decision.result.mutation_token)
		|| !XLogRecHasBlockImage(record, block_id) || !XLogRecBlockImageApply(record, block_id)
		|| (XLogRecGetBlock(record, block_id)->flags & BKPBLOCK_WILL_INIT) != 0
		|| !vm_restore_result_image(record, block_id, heapBlk, flags, setting, image.data))
		elog(ERROR, "shared VM redo has no exact recorded result image");

	if (cold) {
		/* The first visit replaces the whole VM image. A second heap target
		 * may name the same image; its bits were validated above as well. */
		if (!cluster_page_cold_redo_vm_image_applied_v1(record, block_id)) {
			if (XLogReadBufferForRedoExtended(record, block_id, RBM_NORMAL, false, &buffer)
					!= BLK_RESTORED
				|| !BufferIsValid(buffer))
				elog(FATAL, "shared VM cold redo did not restore its selected image");
			UnlockReleaseBuffer(buffer);
		}
		return;
	}

	/* Unlike XLogReadBufferForRedo, this cannot restore the FPI before checking
	 * its predecessor. Missing/zero/torn bases require the separate recovery
	 * base/initialization owner; do not invent one from a fake Relation. */
	buffer = XLogReadBufferExtended(locator, VISIBILITYMAP_FORKNUM, mapBlock,
								   RBM_NORMAL, InvalidBuffer);
	if (!BufferIsValid(buffer))
		elog(ERROR, "shared VM redo is missing its versioned predecessor");
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	page = BufferGetPage(buffer);
	if (!vm_redo_page_valid(page) ||
		(((PageHeader) page)->pd_block_scn != entry->before.mutation_token &&
		 ((PageHeader) page)->pd_block_scn != edge->result_token))
	{
		UnlockReleaseBuffer(buffer);
		elog(ERROR, "shared VM redo predecessor version does not match");
	}
	if (((PageHeader) page)->pd_block_scn == edge->result_token)
	{
		/* LSN, origin and checksum can legitimately differ after replay/write;
		 * a matching token with different bitmap bytes is not an idempotent hit. */
		bool same = memcmp(PageGetContents(page), PageGetContents(image.data), MAPSIZE) == 0;

		UnlockReleaseBuffer(buffer);
		if (!same)
			elog(ERROR, "shared VM redo result token has different contents");
		return;
	}
	START_CRIT_SECTION();
	memcpy(page, image.data, BLCKSZ);
	PageSetLSN(page, record->EndRecPtr);
	/* The legacy merged-recovery LSN hook must not replace the result token. */
	((PageHeader) page)->pd_block_scn = edge->result_token;
	MarkBufferDirty(buffer);
	END_CRIT_SECTION();
	UnlockReleaseBuffer(buffer);
}

/* Validate the immutable record before standby conflict or either page update.
 * An unversioned local publication need not carry a VM full-page image. */
void
visibilitymap_validate_visible_record(XLogReaderState *record)
{
	const DecodedBkpBlock *heap;
	const DecodedBkpBlock *vm;
	xl_heap_visible rec;

	if (XLogRecGetRmid(record) != RM_HEAP2_ID ||
		(XLogRecGetInfo(record) & ~XLR_INFO_MASK) != XLOG_HEAP2_VISIBLE ||
		XLogRecMaxBlockId(record) != 1 ||
		!XLogRecHasBlockRef(record, 0) || !XLogRecHasBlockRef(record, 1) ||
		XLogRecGetData(record) == NULL || XLogRecGetDataLen(record) != SizeOfHeapVisible)
		elog(ERROR, "VM visible redo has invalid record shape");
	heap = XLogRecGetBlock(record, 1);
	vm = XLogRecGetBlock(record, 0);
	memcpy(&rec, XLogRecGetData(record), SizeOfHeapVisible);
	if ((rec.flags & ~VISIBILITYMAP_XLOG_VALID_BITS) != 0 ||
		(rec.flags & VISIBILITYMAP_ALL_VISIBLE) == 0 ||
		heap->forknum != MAIN_FORKNUM || heap->blkno == InvalidBlockNumber ||
		vm->forknum != VISIBILITYMAP_FORKNUM || vm->blkno != HEAPBLK_TO_MAPBLOCK(heap->blkno) ||
		!RelFileLocatorEquals(vm->rlocator, heap->rlocator) ||
		((heap->flags | vm->flags) & BKPBLOCK_WILL_INIT) != 0 ||
		heap->has_data || vm->has_data)
		elog(ERROR, "VM visible redo has invalid flags or block references");
	if (XLogRecHasPageVersionEdge(record))
	{
		PGAlignedBlock image;
		uint64		token = XLogRecGetPageVersionEdge(record)->result_token;

		if (!XLogRecHasBlockImage(record, 0) || !XLogRecBlockImageApply(record, 0) ||
			!vm_restore_result_image(record, 0, heap->blkno, rec.flags & VISIBILITYMAP_VALID_BITS,
									 true, image.data))
			elog(ERROR, "versioned VISIBLE has an invalid VM result image");

		/* BLK_RESTORED does not call PageSetAllVisible. Only images marked
		 * for application supply the heap result, not consistency images. */
		if (XLogRecBlockImageApply(record, 1) &&
			(!RestoreBlockImage(record, 1, image.data) || PageIsNew(image.data) ||
			 ((PageHeader) image.data)->pd_block_scn != token || !PageIsAllVisible(image.data)))
			elog(ERROR, "versioned VISIBLE has an invalid heap result image");
	}
	else if (cluster_shared_config && cluster_smgr_which_for(heap->rlocator, InvalidBackendId) == 1)
		elog(ERROR, "shared VM visible redo is missing its version edge");
}

bool
visibilitymap_set_versioned_redo(XLogReaderState *record, RelFileLocator locator,
								 BlockNumber heapBlk, uint8 flags)
{
	const DecodedBkpBlock *heap;
	xl_heap_visible rec;

	if (!cluster_shared_config || cluster_smgr_which_for(locator, InvalidBackendId) != 1)
		return false;
	visibilitymap_validate_visible_record(record);
	heap = XLogRecGetBlock(record, 1);
	memcpy(&rec, XLogRecGetData(record), SizeOfHeapVisible);
	if (!RelFileLocatorEquals(heap->rlocator, locator) || heap->blkno != heapBlk ||
		(rec.flags & VISIBILITYMAP_VALID_BITS) != flags)
		elog(ERROR, "shared VM visible redo target does not match the record");
	vm_image_versioned_redo(record, locator, heapBlk, flags, true);
	return true;
}
#endif

void
visibilitymap_clear_redo(XLogReaderState *record, RelFileLocator locator,
						 BlockNumber heapBlk, uint8 flags)
{
	Relation rel;
	Buffer buffer = InvalidBuffer;

	Assert(RecoveryInProgress());
	Assert(flags == 0 || flags == VISIBILITYMAP_VALID_BITS || flags == VISIBILITYMAP_ALL_FROZEN);
#ifdef USE_PGRAC_CLUSTER
	if (cluster_shared_config && cluster_smgr_which_for(locator, InvalidBackendId) == 1)
	{
		vm_image_versioned_redo(record, locator, heapBlk, flags, false);
		return;
	}
#endif
	if (flags == 0)
		return;
	/* Preserve the native unversioned profile's implicit, conservative clear. */
	rel = CreateFakeRelcacheEntry(locator);
	visibilitymap_pin(rel, heapBlk, &buffer);
	visibilitymap_clear(rel, heapBlk, buffer, flags);
	ReleaseBuffer(buffer);
	FreeFakeRelcacheEntry(rel);
}

bool
visibilitymap_clear_retry_aware(Relation rel, BlockNumber heapBlk, Buffer *vmbuf, uint8 flags,
								struct ResourceXAuxiliaryAcquireContext *context, bool *cleared)
{
	if (vmbuf == NULL || cleared == NULL || context == NULL)
		elog(ERROR, "invalid arguments passed to visibilitymap_clear_retry_aware");
	*cleared = false;
	if ((flags != VISIBILITYMAP_ALL_FROZEN && flags != VISIBILITYMAP_VALID_BITS)
		|| heapBlk == InvalidBlockNumber
		|| !vm_buffer_matches(rel, *vmbuf, VISIBILITYMAP_FORKNUM, HEAPBLK_TO_MAPBLOCK(heapBlk))
		|| !visibilitymap_pin_ok(heapBlk, *vmbuf))
		elog(ERROR, "wrong buffer passed to visibilitymap_clear_retry_aware");
	if (!ClusterLockBufferExclusiveAuxiliaryAware(vmbuf, context))
		return false;
	*cleared = visibilitymap_clear_locked(rel, heapBlk, *vmbuf, flags);
	LockBuffer(*vmbuf, BUFFER_LOCK_UNLOCK);
	return true;
}

/*
 *	visibilitymap_clear_locked - clear bits, map page content lock HELD
 *
 * PGRAC: the body of visibilitymap_clear without the lock/unlock shell, for
 * callers that must clear from inside a WAL critical section: they acquire
 * the map page's content lock BEFORE the section (where a cluster PCM
 * cross-node acquire may safely ereport) and release it after, so no
 * failure-capable work remains inside (see the file header).
 */
bool
visibilitymap_clear_locked(Relation rel, BlockNumber heapBlk, Buffer vmbuf, uint8 flags)
{
	int			mapByte = HEAPBLK_TO_MAPBYTE(heapBlk);
	int			mapOffset = HEAPBLK_TO_OFFSET(heapBlk);
	uint8		mask = flags << mapOffset;
	char	   *map;
	bool		cleared = false;

	/* Direct callers own their original lock/WAL scope. Validate before
	 * indexing the bitmap even when the wrapper was not used. */
	if ((flags != VISIBILITYMAP_ALL_FROZEN && flags != VISIBILITYMAP_VALID_BITS)
		|| heapBlk == InvalidBlockNumber
		|| !vm_buffer_matches(rel, vmbuf, VISIBILITYMAP_FORKNUM, HEAPBLK_TO_MAPBLOCK(heapBlk)))
		elog(ERROR, "invalid target or flags passed to visibilitymap_clear_locked");

#ifdef USE_PGRAC_CLUSTER
	/* Validate the stable image before even a no-op bitmap access. Original
	 * DML ownership/admission was qualified before APPLY; do not acquire or
	 * resample that authority inside its WAL critical section. Typed shared
	 * redo uses its separate recorded image/edge apply path. */
	if (cluster_shared_config && rel->rd_rel->relpersistence == RELPERSISTENCE_PERMANENT
		&& cluster_smgr_which_for(rel->rd_locator, InvalidBackendId) == 1
		&& !vm_redo_page_valid(BufferGetPage(vmbuf)))
		elog(ERROR, "shared VM clear has no valid versioned page");
#endif

	map = PageGetContents(BufferGetPage(vmbuf));

	if (map[mapByte] & mask)
	{
		map[mapByte] &= ~mask;

		MarkBufferDirty(vmbuf);
		cleared = true;
	}

	return cleared;
}

/*
 *	visibilitymap_pin - pin a map page for setting a bit
 *
 * Setting a bit in the visibility map is a two-phase operation. First, call
 * visibilitymap_pin, to pin the visibility map page containing the bit for
 * the heap page. Because that can require I/O to read the map page, you
 * shouldn't hold a lock on the heap page while doing that. Then, call
 * visibilitymap_set to actually set the bit.
 *
 * On entry, *vmbuf should be InvalidBuffer or a valid buffer returned by
 * an earlier call to visibilitymap_pin or visibilitymap_get_status on the same
 * relation. On return, *vmbuf is a valid buffer with the map page containing
 * the bit for heapBlk.
 *
 * If the page doesn't exist in the map file yet, it is extended.
 */
void
visibilitymap_pin(Relation rel, BlockNumber heapBlk, Buffer *vmbuf)
{
	BlockNumber mapBlock = HEAPBLK_TO_MAPBLOCK(heapBlk);

	/* Reuse the old pinned buffer if possible */
	if (BufferIsValid(*vmbuf))
	{
		if (vm_buffer_matches(rel, *vmbuf, VISIBILITYMAP_FORKNUM, mapBlock)
			&& visibilitymap_pin_ok(heapBlk, *vmbuf))
			return;

		ReleaseBuffer(*vmbuf);
	}
	*vmbuf = vm_readbuf(rel, mapBlock, true);
}

/* A pin fixes the mapping; only the content lock serializes page installs.
 * A local format probe never requests a grant beneath the heap lock. Once
 * initialized, a VM page stays formatted for the lifetime of this mapping.
 * Bitmap values themselves always require a current shared or exclusive grant. */
static LWLock *
vm_unheld_content_lock(Buffer buffer)
{
#ifdef USE_PGRAC_CLUSTER
	if (!BufferIsLocal(buffer) && cluster_pcm_is_active())
	{
		BufferDesc *buf = GetBufferDescriptor(buffer - 1);
		LWLock *lock = BufferDescriptorGetContentLock(buf);

		if (cluster_pcm_x_buffer_tag_tracked(&buf->tag, cluster_shared_catalog)
			&& !LWLockHeldByMe(lock))
			return lock;
	}
#endif
	return NULL;
}

static bool
vm_page_is_new(Buffer buffer)
{
	LWLock *lock = vm_unheld_content_lock(buffer);
	bool is_new;

	if (lock)
		LWLockAcquire(lock, LW_SHARED);
	is_new = PageIsNew(BufferGetPage(buffer));
	if (lock)
		LWLockRelease(lock);
	return is_new;
}

/*
 * Repin the exact visibility-map block in a recently observed descriptor.
 *
 * Unlike visibilitymap_pin(), this never performs a mapping lookup, storage
 * read, or relation extension.  A heap mutation can therefore release its VM
 * pin before a potentially blocking cluster PCM acquire, take heap content
 * authority, and use this helper without introducing I/O below that lock.  A
 * false result means the descriptor was invalidated or retagged; the caller
 * must release heap content authority and retry through visibilitymap_pin().
 */
bool
visibilitymap_pin_recent(Relation rel, BlockNumber heapBlk, Buffer recent_buffer,
						 Buffer *vmbuf)
{
	BlockNumber mapBlock = HEAPBLK_TO_MAPBLOCK(heapBlk);

	if (rel == NULL || vmbuf == NULL || BufferIsValid(*vmbuf)
		|| !BufferIsValid(recent_buffer))
		return false;
	if (!ReadRecentBuffer(RelationGetSmgr(rel)->smgr_rlocator.locator,
						  VISIBILITYMAP_FORKNUM, mapBlock, recent_buffer))
		return false;
#ifdef USE_PGRAC_CLUSTER
	/* A read-only zero page has no versioned write base yet. Do not do I/O
	 * below the caller's heap content lock; return to the original pin path. */
	if (cluster_shared_config && vm_page_is_new(recent_buffer))
	{
		ReleaseBuffer(recent_buffer);
		return false;
	}
#endif
	*vmbuf = recent_buffer;
	return true;
}

/*
 *	visibilitymap_pin_ok - do we already have the correct page pinned?
 *
 * On entry, vmbuf should be InvalidBuffer or a valid buffer returned by
 * an earlier call to visibilitymap_pin or visibilitymap_get_status on the same
 * relation.  The return value indicates whether the buffer covers the
 * given heapBlk.
 */
bool
visibilitymap_pin_ok(BlockNumber heapBlk, Buffer vmbuf)
{
	BlockNumber mapBlock = HEAPBLK_TO_MAPBLOCK(heapBlk);

	if (!BufferIsValid(vmbuf) || BufferGetBlockNumber(vmbuf) != mapBlock)
		return false;
#ifdef USE_PGRAC_CLUSTER
	if (cluster_shared_config && vm_page_is_new(vmbuf))
		return false;
#endif
	return true;
}

/*
 *	visibilitymap_set - set bit(s) on a previously pinned page
 *
 * recptr is the LSN of the XLOG record we're replaying, if we're in recovery,
 * or InvalidXLogRecPtr in normal running.  The VM page LSN is advanced to the
 * one provided; in normal running, we generate a new XLOG record and set the
 * page LSN to that value (though the heap page's LSN may *not* be updated;
 * see below).  cutoff_xid is the largest xmin on the page being marked
 * all-visible; it is needed for Hot Standby, and can be InvalidTransactionId
 * if the page contains no tuples.  It can also be set to InvalidTransactionId
 * when a page that is already all-visible is being marked all-frozen.
 *
 * Caller is expected to set the heap page's PD_ALL_VISIBLE bit before calling
 * this function, except that the PGRAC shared producer sets it together with
 * the VM bit after capturing both page versions. Except in recovery, caller
 * should also pass the heap buffer. When checksums are enabled and we're not
 * in recovery, we must add
 * the heap buffer to the WAL chain to protect it from being torn.
 *
 * You must pass a buffer containing the correct map page to this function.
 * Call visibilitymap_pin first to pin the right one. This function doesn't do
 * any I/O.
 */
void
visibilitymap_set(Relation rel, BlockNumber heapBlk, Buffer heapBuf,
				  XLogRecPtr recptr, Buffer vmBuf, TransactionId cutoff_xid,
				  uint8 flags
#ifdef USE_PGRAC_CLUSTER
				  , const ClusterSpaceIdentity *identity
#endif
				  )
{
	if ((flags != VISIBILITYMAP_ALL_VISIBLE && flags != VISIBILITYMAP_VALID_BITS)
		|| heapBlk == InvalidBlockNumber
		|| !vm_buffer_matches(rel, vmBuf, VISIBILITYMAP_FORKNUM, HEAPBLK_TO_MAPBLOCK(heapBlk))
		|| (BufferIsValid(heapBuf) && !vm_buffer_matches(rel, heapBuf, MAIN_FORKNUM, heapBlk)))
		elog(ERROR, "invalid target or flags passed to visibilitymap_set");

	/* PGRAC: only a real WAL redo call may reproduce an old positive bit. */
	if (cluster_heap_maintenance_restricted(rel) &&
		!(InRecovery && !XLogRecPtrIsInvalid(recptr)))
		return;
	if (!visibilitymap_pin_ok(heapBlk, vmBuf))
		elog(ERROR, "wrong VM buffer passed to visibilitymap_set");
	LockBuffer(vmBuf, BUFFER_LOCK_EXCLUSIVE);
	visibilitymap_set_locked(rel, heapBlk, heapBuf, recptr, vmBuf, cutoff_xid, flags
#ifdef USE_PGRAC_CLUSTER
							 , identity
#endif
							 );
	LockBuffer(vmBuf, BUFFER_LOCK_UNLOCK);
}

bool
visibilitymap_set_retry_aware(Relation rel, BlockNumber heapBlk, Buffer heapBuf, XLogRecPtr recptr,
							  Buffer *vmbuf, TransactionId cutoff_xid, uint8 flags,
							  struct ResourceXAuxiliaryAcquireContext *context
#ifdef USE_PGRAC_CLUSTER
							  , const ClusterSpaceIdentity *identity
#endif
							  )
{
	if (vmbuf == NULL || context == NULL
		|| (flags != VISIBILITYMAP_ALL_VISIBLE && flags != VISIBILITYMAP_VALID_BITS)
		|| heapBlk == InvalidBlockNumber
		|| !vm_buffer_matches(rel, *vmbuf, VISIBILITYMAP_FORKNUM, HEAPBLK_TO_MAPBLOCK(heapBlk))
		|| (BufferIsValid(heapBuf) && !vm_buffer_matches(rel, heapBuf, MAIN_FORKNUM, heapBlk)))
		elog(ERROR, "invalid target or flags passed to visibilitymap_set_retry_aware");

	/* PGRAC: only a real WAL redo call may reproduce an old positive bit. */
	if (cluster_heap_maintenance_restricted(rel) &&
		!(InRecovery && !XLogRecPtrIsInvalid(recptr)))
		return false;
	if (!visibilitymap_pin_ok(heapBlk, *vmbuf))
		elog(ERROR, "wrong VM buffer passed to visibilitymap_set_retry_aware");
	if (!ClusterLockBufferExclusiveAuxiliaryAware(vmbuf, context))
		return false;
	visibilitymap_set_locked(rel, heapBlk, heapBuf, recptr, *vmbuf, cutoff_xid, flags
#ifdef USE_PGRAC_CLUSTER
							 , identity
#endif
							 );
	LockBuffer(*vmbuf, BUFFER_LOCK_UNLOCK);
	return true;
}

#ifdef USE_PGRAC_CLUSTER
/* LP_UNUSED can remain after the last tuple is removed. Inspect the complete
 * bounded array without interpreting a tuple, ITL terminal state or HOT link.
 * A redirect/dead LP still has a consumer and cannot qualify as empty here. */
bool
visibilitymap_heap_page_is_empty(Page page)
{
	PageHeader header;
	OffsetNumber maxoff;

	if (page == NULL)
		return false;
	header = (PageHeader)page;
	if (PageIsNew(page) || PageGetPageSize(page) != BLCKSZ
		|| PageGetPageLayoutVersion(page) != PG_PAGE_LAYOUT_VERSION
		|| header->pd_lower < SizeOfPageHeaderData || header->pd_lower > header->pd_upper
		|| header->pd_upper > header->pd_special || header->pd_special > BLCKSZ
		|| (header->pd_lower - SizeOfPageHeaderData) % sizeof(ItemIdData) != 0
		|| header->pd_special != MAXALIGN(header->pd_special) || !PageHasItl(page)
		|| PageGetSpecialSize(page) < CLUSTER_ITL_ARRAY_SIZE || header->pd_block_scn == 0)
		return false;
	maxoff = PageGetMaxOffsetNumber(page);
	if (maxoff > MaxHeapTuplesPerPage)
		return false;
	for (OffsetNumber offnum = FirstOffsetNumber; offnum <= maxoff; offnum++) {
		ItemId item = PageGetItemId(page, offnum);

		if (ItemIdIsUsed(item) || ItemIdHasStorage(item))
			return false;
	}
	return true;
}

/* An initialized, coherently owned empty heap has no tuple/HOT/MX inputs to
 * classify, including when only LP_UNUSED remains. This entry grants no
 * permission for a nonempty page or an old VM
 * bit. Both writer-use brackets must already be active; never acquire current
 * or initialize a page here. The original visible WAL couples both versions. */
bool
visibilitymap_set_empty(Relation rel, BlockNumber heapBlk, Buffer heapBuf, Buffer vmBuf,
						const ClusterSpaceIdentityObservationV1 *observation)
{
	ResourceXWriterUseContext writer;
	uint64 object_revision;
	bool object_checked;
	Page page;
	RfPageProducerComponentV1 heap_component, vm_component;
	BufferTag vm_tag;
	bool publication_needed;
	const ClusterSpaceIdentity *identity = observation != NULL ? &observation->identity : NULL;

	if (rel == NULL || identity == NULL || InRecovery || !cluster_heap_maintenance_restricted(rel)
		|| !cluster_shared_config || rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT
		|| !RelationNeedsWAL(rel) || cluster_smgr_which_for(rel->rd_locator, InvalidBackendId) != 1
		|| heapBlk == InvalidBlockNumber || !vm_buffer_matches(rel, heapBuf, MAIN_FORKNUM, heapBlk)
		|| !vm_buffer_matches(rel, vmBuf, VISIBILITYMAP_FORKNUM, HEAPBLK_TO_MAPBLOCK(heapBlk))
		|| !ClusterBufferCaptureMutationContext(heapBuf, &writer, &object_revision, &object_checked)
		|| !ClusterBufferCaptureMutationContext(vmBuf, &writer, &object_revision, &object_checked)
		|| !cluster_space_relation_identity_current_v1(rel, observation))
		return false;

	page = BufferGetPage(heapBuf);
	if (!visibilitymap_heap_page_is_empty(page)
		|| !vm_redo_page_valid(BufferGetPage(vmBuf))
		|| !cluster_space_buffer_version_component(identity, heapBuf, 1, 1, &heap_component)
		|| !cluster_space_buffer_version_component(identity, vmBuf, 0, 0, &vm_component))
		return false;

	/* Both exact pages remain locked. Distinguish a real native publication
	 * from an already-qualified no-op; neither is a durability or transfer
	 * acknowledgement. Record only after the native WAL section returns. */
	publication_needed = !PageIsAllVisible(page)
		|| ((((uint8 *)PageGetContents(BufferGetPage(vmBuf)))[HEAPBLK_TO_MAPBYTE(heapBlk)]
			 >> HEAPBLK_TO_OFFSET(heapBlk)) & VISIBILITYMAP_VALID_BITS) != VISIBILITYMAP_VALID_BITS;
	visibilitymap_set_locked(rel, heapBlk, heapBuf, InvalidXLogRecPtr, vmBuf, InvalidTransactionId,
							 VISIBILITYMAP_VALID_BITS, identity);
	InitBufferTag(&vm_tag, &rel->rd_locator, VISIBILITYMAP_FORKNUM, HEAPBLK_TO_MAPBLOCK(heapBlk));
	cluster_pcm_vm_metric_note(&vm_tag, publication_needed ? PCM_VM_EMPTY_PUBLISH_WAL
															 : PCM_VM_EMPTY_PUBLISH_NOOP);
	return true;
}
#endif

static void
visibilitymap_set_locked(Relation rel, BlockNumber heapBlk, Buffer heapBuf, XLogRecPtr recptr,
						 Buffer vmBuf, TransactionId cutoff_xid, uint8 flags
#ifdef USE_PGRAC_CLUSTER
						 , const ClusterSpaceIdentity *identity
#endif
						 )
{
	BlockNumber mapBlock = HEAPBLK_TO_MAPBLOCK(heapBlk);
	uint32		mapByte = HEAPBLK_TO_MAPBYTE(heapBlk);
	uint8		mapOffset = HEAPBLK_TO_OFFSET(heapBlk);
	uint8		compare_mask = VISIBILITYMAP_VALID_BITS;
	Page		page;
	uint8	   *map;
#ifdef USE_PGRAC_CLUSTER
	bool versioned = rel != NULL && cluster_shared_config && !InRecovery
					 && rel->rd_rel->relpersistence == RELPERSISTENCE_PERMANENT
					 && cluster_smgr_which_for(rel->rd_locator, InvalidBackendId) == 1;
	RfPageProducerBatchV1 versions;
#endif

	if ((flags != VISIBILITYMAP_ALL_VISIBLE && flags != VISIBILITYMAP_VALID_BITS)
		|| heapBlk == InvalidBlockNumber
		|| !vm_buffer_matches(rel, vmBuf, VISIBILITYMAP_FORKNUM, mapBlock)
		|| (BufferIsValid(heapBuf) && !vm_buffer_matches(rel, heapBuf, MAIN_FORKNUM, heapBlk)))
		elog(ERROR, "invalid target or flags passed to visibilitymap_set_locked");

#ifdef TRACE_VISIBILITYMAP
	elog(DEBUG1, "vm_set %s %d", RelationGetRelationName(rel), heapBlk);
#endif

	Assert(InRecovery || XLogRecPtrIsInvalid(recptr));
	Assert(InRecovery
#ifdef USE_PGRAC_CLUSTER
		   || versioned
#endif
		   || PageIsAllVisible((Page) BufferGetPage(heapBuf)));
	Assert((flags & VISIBILITYMAP_VALID_BITS) == flags);

	/* Must never set all_frozen bit without also setting all_visible bit */
	Assert(flags != VISIBILITYMAP_ALL_FROZEN);

	page = BufferGetPage(vmBuf);
	map = (uint8 *)PageGetContents(page);

#ifdef USE_PGRAC_CLUSTER
	if (versioned)
	{
		if (!BufferIsValid(heapBuf))
			elog(ERROR, "shared VM publication requires a heap buffer");
		/* Setting AV preserves an existing AF bit. Only requested bits and
		 * the heap page flag determine whether this pair needs a WAL record. */
		compare_mask = flags;
	}
#endif
	if (flags != ((map[mapByte] >> mapOffset) & compare_mask)
#ifdef USE_PGRAC_CLUSTER
		|| (versioned && !PageIsAllVisible((Page) BufferGetPage(heapBuf)))
#endif
		)
	{
#ifdef USE_PGRAC_CLUSTER
		/* PGRAC: no SPACE I/O or visible-bit publication before both exact
		 * before versions are captured. The caller already holds the heap
		 * content lock; the wrapper acquired the VM lock outside critical. */
		if (versioned)
		{
			Buffer buffers[2] = {vmBuf, heapBuf};
			uint8 ids[2] = {0, 1};

			if (!RelationNeedsWAL(rel)
				|| !cluster_space_prepare_buffer_versions(identity, buffers, ids, 2,
														 &versions))
				elog(ERROR, "shared VM visible cannot capture exact page versions");
		}
#endif
		START_CRIT_SECTION();

#ifdef USE_PGRAC_CLUSTER
		if (versioned)
		{
			if (!rf_page_producer_stamp_v1(&versions))
				elog(PANIC, "shared VM visible page version changed before publication");
			PageSetAllVisible((Page) BufferGetPage(heapBuf));
			MarkBufferDirty(heapBuf);
		}
#endif
		map[mapByte] |= (flags << mapOffset);
		MarkBufferDirty(vmBuf);

		if (RelationNeedsWAL(rel))
		{
			if (XLogRecPtrIsInvalid(recptr))
			{
				Assert(!InRecovery);
				recptr = log_heap_visible(rel, heapBuf, vmBuf, cutoff_xid, flags
#ifdef USE_PGRAC_CLUSTER
										 , versioned ? &versions : NULL
#endif
										 );

				/*
				 * If data checksums are enabled (or wal_log_hints=on), we
				 * need to protect the heap page from being torn.
				 *
				 * If not, then we must *not* update the heap page's LSN. In
				 * this case, the FPI for the heap page was omitted from the
				 * WAL record inserted above, so it would be incorrect to
				 * update the heap page's LSN.
				 */
				/* PGRAC: versioned heap changes retain normal FPI eligibility
				 * in log_heap_visible even when hints need no WAL. */
				if (XLogHintBitIsNeeded()
#ifdef USE_PGRAC_CLUSTER
					|| versioned
#endif
					)
				{
					Page		heapPage = BufferGetPage(heapBuf);

					PageSetLSN(heapPage, recptr);
				}
			}
			PageSetLSN(page, recptr);
		}

		END_CRIT_SECTION();
	}
}

/*
 *	visibilitymap_get_status - get status of bits
 *
 * Are all tuples on heapBlk visible to all or are marked frozen, according
 * to the visibility map?
 *
 * On entry, *vmbuf should be InvalidBuffer or a valid buffer returned by an
 * earlier call to visibilitymap_pin or visibilitymap_get_status on the same
 * relation. On return, *vmbuf is a valid buffer with the map page containing
 * the bit for heapBlk, or InvalidBuffer. The caller is responsible for
 * releasing *vmbuf after it's done testing and setting bits.
 *
 * Callers without a heap lock must tolerate a change immediately after the
 * observation. Cluster-tracked maps also require readable PCM authority.
 */
uint8
visibilitymap_get_status(Relation rel, BlockNumber heapBlk, Buffer *vmbuf)
{
	BlockNumber mapBlock = HEAPBLK_TO_MAPBLOCK(heapBlk);
	uint32		mapByte = HEAPBLK_TO_MAPBYTE(heapBlk);
	uint8		mapOffset = HEAPBLK_TO_OFFSET(heapBlk);
	char	   *map;
	uint8		result;
	bool		lock_needed;

#ifdef TRACE_VISIBILITYMAP
	elog(DEBUG1, "vm_get_status %s %d", RelationGetRelationName(rel), heapBlk);
#endif

	/* Reuse the old pinned buffer if possible */
	if (BufferIsValid(*vmbuf))
	{
		if (BufferGetBlockNumber(*vmbuf) != mapBlock)
		{
			ReleaseBuffer(*vmbuf);
			*vmbuf = InvalidBuffer;
		}
	}

	if (!BufferIsValid(*vmbuf))
	{
		*vmbuf = vm_readbuf(rel, mapBlock, false);
		if (!BufferIsValid(*vmbuf))
			return false;
	}

	lock_needed = vm_unheld_content_lock(*vmbuf) != NULL;
	if (lock_needed)
		LockBuffer(*vmbuf, BUFFER_LOCK_SHARE);
	map = PageGetContents(BufferGetPage(*vmbuf));
	result = ((map[mapByte] >> mapOffset) & VISIBILITYMAP_VALID_BITS);
	if (lock_needed)
		LockBuffer(*vmbuf, BUFFER_LOCK_UNLOCK);
	return result;
}

/* Decode an exact already-pinned image, without fetching, repinning or taking
 * current authority. A consumer that relies on a zero bit must retain its
 * existing coherent content-lock bracket. This is not snapshot permission. */
bool
visibilitymap_get_status_pinned(Relation rel, BlockNumber heapBlk, Buffer vmbuf, uint8 *status)
{
	Page page;
	uint8 observed;
#ifdef USE_PGRAC_CLUSTER
	static const PGAlignedBlock zero;
#endif

	if (status != NULL)
		*status = 0;
	if (status == NULL || heapBlk == InvalidBlockNumber
		|| !vm_buffer_matches(rel, vmbuf, VISIBILITYMAP_FORKNUM, HEAPBLK_TO_MAPBLOCK(heapBlk)))
		return false;
	page = BufferGetPage(vmbuf);
#ifdef USE_PGRAC_CLUSTER
	if (cluster_heap_maintenance_restricted(rel)
		&& (PageIsNew(page) ? memcmp(page, zero.data, BLCKSZ) != 0 : !vm_redo_page_valid(page)))
		return false;
#endif
	observed = ((uint8 *)PageGetContents(page))[HEAPBLK_TO_MAPBYTE(heapBlk)];
	observed = (observed >> HEAPBLK_TO_OFFSET(heapBlk)) & VISIBILITYMAP_VALID_BITS;
	if (observed == VISIBILITYMAP_ALL_FROZEN)
		return false;
	*status = observed;
	return true;
}

/*
 * visibilitymap_read_begin -- observe bits and retain a shared VM read bracket.
 *
 * The relation owner retains its lifecycle lock. Call before taking any heap
 * content lock: a cold or revoked VM pin can require a remote acquisition.
 * The caller owns the pin and ends the scope before releasing/rebinding it or
 * doing I/O, waiting or acquiring another block. A retained read lock alone
 * does not prove snapshot admission, publication or visibility/freeze safety.
 * False clears status and leaves an already-active scope unchanged.
 */
bool
visibilitymap_read_begin(Relation rel, BlockNumber heapBlk, Buffer *vmbuf,
						 volatile VisibilityMapReadScope *scope, uint8 *status)
{
	BlockNumber mapBlock = HEAPBLK_TO_MAPBLOCK(heapBlk);
	RelFileLocator locator;
	ForkNumber forknum;
	BlockNumber block;

	if (status != NULL)
		*status = 0;
	if (rel == NULL || vmbuf == NULL || scope == NULL || status == NULL
		|| heapBlk == InvalidBlockNumber || BufferIsValid(scope->locked_buffer))
		return false;
	if (!cluster_heap_maintenance_restricted(rel)) {
		*status = visibilitymap_get_status(rel, heapBlk, vmbuf);
		return true;
	}
#ifdef USE_PGRAC_CLUSTER
	/* A local content lock cannot substitute for unavailable PCM authority. */
	if (!cluster_pcm_is_active())
		return false;
#endif
	if (BufferIsValid(*vmbuf)) {
		BufferGetTag(*vmbuf, &locator, &forknum, &block);
		if (!RelFileLocatorEquals(locator, rel->rd_locator) || forknum != VISIBILITYMAP_FORKNUM
			|| block != mapBlock) {
			ReleaseBuffer(*vmbuf);
			*vmbuf = InvalidBuffer;
		}
	}
	if (!BufferIsValid(*vmbuf)) {
		*vmbuf = vm_readbuf(rel, mapBlock, false);
		if (!BufferIsValid(*vmbuf))
			return true;
	}
	/* A pin is not a grant. This also revalidates an existing cached grant. */
	if (!ClusterLockBufferShareBarrierAware(*vmbuf))
		return false;
	if (!visibilitymap_get_status_pinned(rel, heapBlk, *vmbuf, status)) {
		LockBuffer(*vmbuf, BUFFER_LOCK_UNLOCK);
		return false;
	}
	scope->locked_buffer = *vmbuf;
	return true;
}

#ifdef USE_PGRAC_CLUSTER
/* Bind the caller's retained evaluator to a coherent VM observation. Admission
 * and SPACE identity are sampled before VM acquisition; local rechecks after
 * acquisition invoke no services and prove no publication or skip permission. */
bool
visibilitymap_read_snapshot_begin(Relation rel, BlockNumber heapBlk, Snapshot snapshot,
								  Buffer *vmbuf, volatile VisibilityMapReadScope *scope, uint8 *status)
{
	ClusterSnapshotReadScopeV1 evaluation;
	ClusterUndoReadAdmissionFence admission;
	ClusterSpaceIdentityObservationV1 identity;
	uint64 before = 0, after = 0;
	volatile bool observed = false;

	if (status != NULL)
		*status = 0;
	if (rel == NULL || vmbuf == NULL || scope == NULL || status == NULL
		|| heapBlk == InvalidBlockNumber || BufferIsValid(scope->locked_buffer))
		return false;
	if (!cluster_heap_maintenance_restricted(rel))
		return visibilitymap_read_begin(rel, heapBlk, vmbuf, scope, status);
	if (snapshot == NULL)
		return false;

	cluster_snapshot_read_enter_v1(&evaluation, snapshot);
	PG_TRY();
	{
		if (cluster_snapshot_cr_identity_v1(snapshot, &before))
		{
			CommandId original_cid = snapshot->curcid;

			if (cluster_undo_horizon_read_admission_capture(evaluation.read_scn, &admission)
				&& cluster_space_relation_identity_capture_v1(rel, &identity)
				&& visibilitymap_read_begin(rel, heapBlk, vmbuf, scope, status)
				&& cluster_snapshot_cr_identity_v1(snapshot, &after) && before == after
				&& snapshot->curcid == original_cid
				&& cluster_undo_horizon_read_admission_current(&admission)
				&& cluster_space_relation_identity_current_v1(rel, &identity))
				observed = true;
		}
	}
	PG_FINALLY();
	{
		cluster_snapshot_read_exit_v1(&evaluation);
		if (!observed) {
			*status = 0;
			visibilitymap_read_end(scope);
		}
	}
	PG_END_TRY();
	return observed;
}
#endif

/* Publication eligibility comes from guarded writers in the selected catalog;
 * freshness still requires the original current-image and snapshot bracket. */
bool
visibilitymap_read_qualified_begin(Relation rel, BlockNumber heapBlk,
								  struct SnapshotData *snapshot, Buffer *vmbuf,
								  volatile VisibilityMapReadScope *scope, uint8 *status)
{
	if (status != NULL)
		*status = 0;
	if (rel == NULL || vmbuf == NULL || scope == NULL || status == NULL
		|| heapBlk == InvalidBlockNumber || BufferIsValid(scope->locked_buffer))
		return false;
	if (!cluster_heap_maintenance_restricted(rel))
		return visibilitymap_read_begin(rel, heapBlk, vmbuf, scope, status);
#ifdef USE_PGRAC_CLUSTER
	{
		uint32 minimum_catalog = PGRAC_VM_QUALIFIED_CATALOG_VERSION;

		if (minimum_catalog == 0 || GetControlFileCatalogVersion() < minimum_catalog)
			return false;
	}
	return visibilitymap_read_snapshot_begin(rel, heapBlk, snapshot, vmbuf, scope, status);
#else
	return false;
#endif
}

/* Release only the scope's read lock; the caller still owns the pin. */
void
visibilitymap_read_end(volatile VisibilityMapReadScope *scope)
{
	Buffer buffer;

	if (scope == NULL || !BufferIsValid(scope->locked_buffer))
		return;
	buffer = scope->locked_buffer;
	/* Generic unlock can report a PCM release error after dropping local S.
	 * An enclosing FINALLY must not try to unlock that same scope again. */
	scope->locked_buffer = InvalidBuffer;
	LockBuffer(buffer, BUFFER_LOCK_UNLOCK);
}

/* Observation-only compatibility entry: no read lock survives the return. */
bool
visibilitymap_get_status_coherent(Relation rel, BlockNumber heapBlk, Buffer *vmbuf, uint8 *status)
{
	VisibilityMapReadScope scope = {0};
	bool valid;

	valid = visibilitymap_read_begin(rel, heapBlk, vmbuf, &scope, status);
	visibilitymap_read_end(&scope);
	return valid;
}

/*
 *	visibilitymap_count  - count number of bits set in visibility map
 *
 * Note: we ignore the possibility of race conditions when the table is being
 * extended concurrently with the call.  New pages added to the table aren't
 * going to be marked all-visible or all-frozen, so they won't affect the result.
 */
void
visibilitymap_count(Relation rel, BlockNumber *all_visible, BlockNumber *all_frozen)
{
	BlockNumber mapBlock;
	BlockNumber nvisible = 0;
	BlockNumber nfrozen = 0;

	/* all_visible must be specified */
	Assert(all_visible);

	for (mapBlock = 0;; mapBlock++)
	{
		Buffer		mapBuffer;
		uint64	   *map;
		int			i;

		/*
		 * Read till we fall off the end of the map.  We assume that any extra
		 * bytes in the last page are zeroed, so we don't bother excluding
		 * them from the count.
		 */
		mapBuffer = vm_readbuf(rel, mapBlock, false);
		if (!BufferIsValid(mapBuffer))
			break;

		LockBuffer(mapBuffer, BUFFER_LOCK_SHARE);
		map = (uint64 *) PageGetContents(BufferGetPage(mapBuffer));

		StaticAssertStmt(MAPSIZE % sizeof(uint64) == 0,
						 "unsupported MAPSIZE");
		if (all_frozen == NULL)
		{
			for (i = 0; i < MAPSIZE / sizeof(uint64); i++)
				nvisible += pg_popcount64(map[i] & VISIBLE_MASK64);
		}
		else
		{
			for (i = 0; i < MAPSIZE / sizeof(uint64); i++)
			{
				nvisible += pg_popcount64(map[i] & VISIBLE_MASK64);
				nfrozen += pg_popcount64(map[i] & FROZEN_MASK64);
			}
		}

		UnlockReleaseBuffer(mapBuffer);
	}

	*all_visible = nvisible;
	if (all_frozen)
		*all_frozen = nfrozen;
}

/*
 *	visibilitymap_prepare_truncate -
 *			prepare for truncation of the visibility map
 *
 * nheapblocks is the new size of the heap.
 *
 * Return the number of blocks of new visibility map.
 * If it's InvalidBlockNumber, there is nothing to truncate;
 * otherwise the caller is responsible for calling smgrtruncate()
 * to truncate the visibility map pages.
 */
BlockNumber
visibilitymap_prepare_truncate(Relation rel, BlockNumber nheapblocks)
{
	BlockNumber newnblocks;

	/* last remaining block, byte, and bit */
	BlockNumber truncBlock = HEAPBLK_TO_MAPBLOCK(nheapblocks);
	uint32		truncByte = HEAPBLK_TO_MAPBYTE(nheapblocks);
	uint8		truncOffset = HEAPBLK_TO_OFFSET(nheapblocks);

#ifdef TRACE_VISIBILITYMAP
	elog(DEBUG1, "vm_truncate %s %d", RelationGetRelationName(rel), nheapblocks);
#endif

	/*
	 * If no visibility map has been created yet for this relation, there's
	 * nothing to truncate.
	 */
	if (!smgrexists(RelationGetSmgr(rel), VISIBILITYMAP_FORKNUM))
		return InvalidBlockNumber;

	/*
	 * Unless the new size is exactly at a visibility map page boundary, the
	 * tail bits in the last remaining map page, representing truncated heap
	 * blocks, need to be cleared. This is not only tidy, but also necessary
	 * because we don't get a chance to clear the bits if the heap is extended
	 * again.
	 */
	if (truncByte != 0 || truncOffset != 0)
	{
		Buffer		mapBuffer;
		Page		page;
		char	   *map;
#ifdef USE_PGRAC_CLUSTER
		static const PGAlignedBlock zero;
		ClusterSpaceIdentityObservationV1 observation;
		RfPageProducerBatchV1 version_batch;
		bool		shared_vm = cluster_shared_config &&
			RelationIsPermanent(rel) &&
			cluster_smgr_which_for(rel->rd_locator, InvalidBackendId) == 1;
		bool		versioned = !InRecovery && shared_vm;
		ResourceXAuxiliaryAcquireContext context = {0};

		/* PGRAC: retain the original observation across VM acquisition. */
		if (versioned &&
			(!RelationNeedsWAL(rel) ||
			 !cluster_space_relation_identity_capture_v1(rel, &observation)))
			elog(ERROR, "shared VM truncation requires a live SPACE identity");
#endif

		newnblocks = truncBlock + 1;

		for (;;)
		{
			mapBuffer = vm_readbuf(rel, truncBlock, false);
			if (!BufferIsValid(mapBuffer))
			{
				/* nothing to do, the file was already smaller */
				return InvalidBlockNumber;
			}
#ifdef USE_PGRAC_CLUSTER
			if (versioned)
			{
				if (ClusterLockBufferExclusiveAuxiliaryAware(&mapBuffer, &context))
					break;
				/* The handoff may have consumed the old pin. Retain this
				 * operation's cursor while reobserving its exact relation. */
				if (BufferIsValid(mapBuffer))
					ReleaseBuffer(mapBuffer);
				mapBuffer = InvalidBuffer;
				CHECK_FOR_INTERRUPTS();
				continue;
			}
#endif
			LockBuffer(mapBuffer, BUFFER_LOCK_EXCLUSIVE);
			break;
		}

		/* A replacement-aware acquisition can change the numeric handle. */
		page = BufferGetPage(mapBuffer);
		map = PageGetContents(page);

#ifdef USE_PGRAC_CLUSTER
		/* Memory-only checks precede both the no-op and the native mutation;
		 * a fresh identity must not revive the original truncate operation. */
		if (versioned &&
			!cluster_space_relation_identity_current_v1(rel, &observation))
			elog(ERROR, "shared VM truncation lost its original SPACE identity");
		if (shared_vm &&
			(!vm_buffer_matches(rel, mapBuffer, VISIBILITYMAP_FORKNUM, truncBlock) ||
			 (PageIsNew(page) ? memcmp(page, zero.data, BLCKSZ) != 0 :
			  !vm_redo_page_valid(page))))
			elog(ERROR, "shared VM truncation requires an exact valid VM tail");

		/* A real zero VM tail already represents no visible blocks. Recheck
		 * under authority, but do not create an unversioned dirty header. */
		if (shared_vm && PageIsNew(page))
		{
			UnlockReleaseBuffer(mapBuffer);
			goto check_vm_size;
		}
		if (versioned)
		{
			uint8		block_id = 0;
			bool		changed = ((uint8) map[truncByte] &
								   ~((1 << truncOffset) - 1)) != 0;

			for (uint32 i = truncByte + 1; !changed && i < MAPSIZE; i++)
				changed = map[i] != 0;
			if (!changed)
			{
				UnlockReleaseBuffer(mapBuffer);
				goto check_vm_size;
			}
			if (!cluster_space_prepare_buffer_versions(&observation.identity, &mapBuffer,
													   &block_id, 1, &version_batch))
				elog(ERROR, "shared VM truncation requires an exact predecessor");
		}
#endif

		/* NO EREPORT(ERROR) from here till changes are logged */
		START_CRIT_SECTION();

#ifdef USE_PGRAC_CLUSTER
		if (versioned && !rf_page_producer_stamp_v1(&version_batch))
			elog(PANIC, "shared VM truncation predecessor changed");
#endif

		/* Clear out the unwanted bytes. */
		MemSet(&map[truncByte + 1], 0, MAPSIZE - (truncByte + 1));

		/*----
		 * Mask out the unwanted bits of the last remaining byte.
		 *
		 * ((1 << 0) - 1) = 00000000
		 * ((1 << 1) - 1) = 00000001
		 * ...
		 * ((1 << 6) - 1) = 00111111
		 * ((1 << 7) - 1) = 01111111
		 *----
		 */
		map[truncByte] &= (1 << truncOffset) - 1;

		/*
		 * Truncation of a relation is WAL-logged at a higher-level, and we
		 * will be called at WAL replay. But if checksums are enabled, we need
		 * to still write a WAL record to protect against a torn page, if the
		 * page is flushed to disk before the truncation WAL record. We cannot
		 * use MarkBufferDirtyHint here, because that will not dirty the page
		 * during recovery.
		 */
		MarkBufferDirty(mapBuffer);
#ifdef USE_PGRAC_CLUSTER
		/* PGRAC: preserve the complete bitmap and its before/result edge,
		 * including configurations that need no native hint FPI. */
		if (versioned)
		{
			XLogRecPtr recptr;

			XLogBeginInsert();
			XLogRegisterBuffer(0, mapBuffer, REGBUF_FORCE_IMAGE);
			if (!rf_page_producer_register_wal_v1(&version_batch))
				elog(PANIC, "shared VM truncation version registration failed");
			recptr = XLogInsert(RM_XLOG_ID, XLOG_FPI);
			PageSetLSN(page, recptr);
		}
		else
#endif
		if (!InRecovery && RelationNeedsWAL(rel) && XLogHintBitIsNeeded())
			log_newpage_buffer(mapBuffer, false);

		END_CRIT_SECTION();

		UnlockReleaseBuffer(mapBuffer);
	}
	else
		newnblocks = truncBlock;

#ifdef USE_PGRAC_CLUSTER
check_vm_size:
#endif
	if (smgrnblocks(RelationGetSmgr(rel), VISIBILITYMAP_FORKNUM) <= newnblocks)
	{
		/* nothing to do, the file was already smaller than requested size */
		return InvalidBlockNumber;
	}

	return newnblocks;
}

#ifdef USE_PGRAC_CLUSTER
bool
visibilitymap_prepare_cold_truncate(Relation rel, BlockNumber nheapblocks,
								   BlockNumber *newnblocks)
{
	static const PGAlignedBlock zero;
	BlockNumber truncBlock, current, result;
	uint32 truncByte;
	uint8 truncOffset;
	SMgrRelation smgr;

	if (rel == NULL || newnblocks == NULL || nheapblocks == InvalidBlockNumber
		|| !cluster_shared_config || !RecoveryInProgress() || !RelationIsPermanent(rel)
		|| cluster_smgr_which_for(rel->rd_locator, InvalidBackendId) != 1)
		return false;
	smgr = RelationGetSmgr(rel);
	if (!smgrexists(smgr, VISIBILITYMAP_FORKNUM)) {
		*newnblocks = InvalidBlockNumber;
		return true;
	}
	current = smgrnblocks(smgr, VISIBILITYMAP_FORKNUM);
	truncBlock = HEAPBLK_TO_MAPBLOCK(nheapblocks);
	truncByte = HEAPBLK_TO_MAPBYTE(nheapblocks);
	truncOffset = HEAPBLK_TO_OFFSET(nheapblocks);
	result = truncBlock;
	if (truncByte != 0 || truncOffset != 0) {
		result++;
		if (truncBlock < current) {
			Buffer buffer;
			Page page;
			bool clear;

			/* No runtime pin initializer and no ZERO_ON_ERROR: this check
			 * qualifies existing bytes for the structural owner only. */
			buffer = ReadBufferExtended(rel, VISIBILITYMAP_FORKNUM, truncBlock, RBM_NORMAL, NULL);
			LockBuffer(buffer, BUFFER_LOCK_SHARE);
			page = BufferGetPage(buffer);
			if (!vm_buffer_matches(rel, buffer, VISIBILITYMAP_FORKNUM, truncBlock))
				clear = false;
			else if (PageIsNew(page))
				clear = memcmp(page, zero.data, BLCKSZ) == 0;
			else if (!vm_redo_page_valid(page))
				clear = false;
			else {
				const unsigned char *map = (unsigned char *)PageGetContents(page);

				clear = (map[truncByte] & ~((1 << truncOffset) - 1)) == 0;
				for (uint32 i = truncByte + 1; clear && i < MAPSIZE; i++)
					clear = map[i] == 0;
			}
			UnlockReleaseBuffer(buffer);
			if (!clear)
				return false;
		}
	}
	*newnblocks = current <= result ? InvalidBlockNumber : result;
	return true;
}
#endif

/*
 * Read a visibility map page.
 *
 * If the page doesn't exist, InvalidBuffer is returned, or if 'extend' is
 * true, the visibility map file is extended.
 */
static Buffer
vm_readbuf(Relation rel, BlockNumber blkno, bool extend)
{
	Buffer		buf;
	SMgrRelation reln;
	bool		versioned = false;
#ifdef USE_PGRAC_CLUSTER
	ClusterSpaceIdentity identity;

	versioned = cluster_shared_config && RelationIsPermanent(rel)
		&& cluster_smgr_which_for(rel->rd_locator, InvalidBackendId) == 1;
	/* Cache miss can read SPACE; resolve before any VM pin/content lock. */
	if (versioned && extend
		&& (!RelationNeedsWAL(rel) || !cluster_space_relation_get_identity(rel, &identity)))
		elog(ERROR, "shared VM initialization requires a live SPACE identity");
#endif

	/*
	 * Caution: re-using this smgr pointer could fail if the relcache entry
	 * gets closed.  It's safe as long as we only do smgr-level operations
	 * between here and the last use of the pointer.
	 */
	/*
	 * The native profile uses ZERO_ON_ERROR and initializes when necessary.
	 * The versioned shared profile must preserve the actual predecessor:
	 * corrupt storage refuses, while genuine zero pages stay read-only until
	 * their write-pin owner records a versioned initialization.
	 *
	 * We use the same path below to initialize pages when extending the
	 * relation, as a concurrent extension can end up with vm_extend()
	 * returning an already-initialized page.
	 */
	for (;;)
	{
#ifdef USE_PGRAC_CLUSTER
		/* A replaced init pin leaves this retry unowned. Honor cancellation
		 * before obtaining another mapping or initializing its page. */
		if (versioned)
			CHECK_FOR_INTERRUPTS();
#endif
		/* The init wait can release the pin and invalidate SMgr; reacquire
		 * the original relation's mapping on every retry. */
		reln = RelationGetSmgr(rel);
		if (reln->smgr_cached_nblocks[VISIBILITYMAP_FORKNUM] == InvalidBlockNumber)
		{
			if (smgrexists(reln, VISIBILITYMAP_FORKNUM))
				smgrnblocks(reln, VISIBILITYMAP_FORKNUM);
			else
				reln->smgr_cached_nblocks[VISIBILITYMAP_FORKNUM] = 0;
		}
		if (blkno >= reln->smgr_cached_nblocks[VISIBILITYMAP_FORKNUM])
		{
			if (extend)
				buf = vm_extend(rel, blkno + 1);
			else
				return InvalidBuffer;
		}
		else
			buf = ReadBufferExtended(rel, VISIBILITYMAP_FORKNUM, blkno,
									 versioned ? RBM_NORMAL : RBM_ZERO_ON_ERROR, NULL);

		/* Reads of a genuine zero page already return an all-clear bitmap;
		 * they must not create an unlogged/unversioned initialization. */
		if (versioned && !extend)
			return buf;

		/* Concurrent initializers recheck the header under content X. */
		if (vm_page_is_new(buf))
		{
			buf = LockBufferForVisibilityMapPageInit(buf);
			if (!BufferIsValid(buf))
				continue;
			if (PageIsNew(BufferGetPage(buf)))
			{
#ifdef USE_PGRAC_CLUSTER
				if (versioned)
				{
					if (!cluster_space_init_vm_buffer_wal(&identity, buf))
						elog(ERROR, "shared VM initialization requires a zero version base");
				}
				else
#endif
					PageInit(BufferGetPage(buf), BLCKSZ, 0);
			}
			LockBuffer(buf, BUFFER_LOCK_UNLOCK);
		}
		return buf;
	}
}

/*
 * Ensure that the visibility map fork is at least vm_nblocks long, extending
 * it if necessary with zeroed pages.
 */
static Buffer
vm_extend(Relation rel, BlockNumber vm_nblocks)
{
	Buffer		buf;
	ReadBufferMode mode = RBM_ZERO_ON_ERROR;

#ifdef USE_PGRAC_CLUSTER
	/* PGRAC: a concurrent extension can return an existing target page.
	 * Corruption there must not be converted into a fresh zero predecessor. */
	if (cluster_shared_config && RelationIsPermanent(rel) &&
		cluster_smgr_which_for(rel->rd_locator, InvalidBackendId) == 1)
		mode = RBM_NORMAL;
#endif

	buf = ExtendBufferedRelTo(BMR_REL(rel), VISIBILITYMAP_FORKNUM, NULL,
							  EB_CREATE_FORK_IF_NEEDED |
							  EB_CLEAR_SIZE_CACHE,
							  vm_nblocks,
							  mode);

	/*
	 * Send a shared-inval message to force other backends to close any smgr
	 * references they may have for this rel, which we are about to change.
	 * This is a useful optimization because it means that backends don't have
	 * to keep checking for creation or extension of the file, which happens
	 * infrequently.
	 */
	CacheInvalidateSmgr(RelationGetSmgr(rel)->smgr_rlocator);

	return buf;
}

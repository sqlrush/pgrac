/*-------------------------------------------------------------------------
 *
 * cluster_itl_cleanout.c
 *	  pgrac delayed cleanout MVP helpers — lazy (reader-path
 *	  opportunistic) only (spec-3.4c D1 + D5).
 *
 *	  See cluster_itl_cleanout.h for the full contract.  Notable
 *	  spec-3.4c F1/F2/F3 hard rules:
 *
 *	    F1  HeapTupleSatisfiesMVCC has no Relation, so this helper
 *	        MUST NOT emit generic WAL. Shared permanent pages use an
 *	        exact native hint FPI only with preloaded SPACE identity and
 *	        content-X; other profiles retain MarkBufferDirtyHint. A reader
 *	        that cannot publish this optional hint uses the overlay.
 *
 *	    F2  expected_xid is required to defend against the L189 slot
 *	        recycle race.  can_stamp() verifies xid, flags, and that
 *	        commit_scn is still InvalidScn before mutating.
 *
 *	    F3  No eager helper here.  Commit-time eager cleanout =
 *	        spec-3.4a itl_finish_stamp_page() + spec-3.4c D14 per-
 *	        page aggregate.  This file is lazy-only.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * Spec: spec-3.4c-delayed-cleanout-d5b-commit-scn-yellow-perf-hardening.md
 *       (v0.3 FROZEN 2026-05-24)
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_itl_cleanout.c
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xlog.h"
#include "access/xloginsert.h"
#include "cluster/cluster_itl_cleanout.h"
#include "cluster/cluster_itl.h"
#include "cluster/cluster_itl_slot.h"
#include "cluster/cluster_scn.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_space_storage.h"
#include "miscadmin.h"
#include "storage/buf.h"
#include "storage/bufmgr.h"
#include "storage/bufpage.h"
#include "utils/elog.h"


#ifdef USE_PGRAC_CLUSTER

/*
 * cluster_itl_cleanout_can_stamp
 *
 *	See header.  Caller must already hold the buffer's content lock.
 */
bool
cluster_itl_cleanout_can_stamp(const ClusterItlSlotData *slot, TransactionId expected_xid,
							   SCN expected_commit_scn)
{
	if (slot == NULL)
		return false;
	if (slot->flags != ITL_FLAG_ACTIVE && slot->flags != ITL_FLAG_NEEDS_CLEANOUT)
		return false;
	if (slot->xid != expected_xid)
		return false;
	/*
	 * commit_scn must still be Invalid (no other backend has raced ahead and
	 * stamped this slot already).  expected_commit_scn must itself be valid;
	 * a caller passing InvalidScn is a logic bug.
	 */
	if (!SCN_VALID(expected_commit_scn))
		return false;
	if (slot->flags == ITL_FLAG_ACTIVE) {
		if (SCN_VALID(slot->commit_scn))
			return false;
	} else if (slot->commit_scn != expected_commit_scn)
		return false;
	return true;
}


/*
 * cluster_itl_cleanout_lazy
 *
 *	See header.  L177 no-wait, F1 hint-style, F2 xid-guarded.
 */
bool
cluster_itl_cleanout_lazy(Buffer buf, uint8 slot_idx, TransactionId expected_xid,
						  SCN expected_commit_scn)
{
	Page page;
	ClusterItlSlotData *slot;
	RfPageProducerBatchV1 hint_batch;
	ClusterSpaceHintResult hint_result = CLUSTER_SPACE_HINT_NATIVE;
	bool native_permanent_fpi;

	if (!BufferIsValid(buf))
		return false;
	if (slot_idx >= CLUSTER_ITL_INITRANS_DEFAULT)
		return false;
	if (!TransactionIdIsValid(expected_xid))
		return false;
	if (!SCN_VALID(expected_commit_scn))
		return false;
	if (RecoveryInProgress() || CritSectionCount != 0)
		return false;

	/*
	 * L177 no-wait fail-fast.  If the lock would block, return false
	 * immediately; the reader has already made its visibility decision via
	 * the overlay and does not need this stamp.
	 */
	if (!ConditionalLockBuffer(buf))
		return false;

	page = BufferGetPage(buf);
	if (!PageHasItl(page)) {
		LockBuffer(buf, BUFFER_LOCK_UNLOCK);
		return false;
	}

	slot = &ClusterPageGetItlSlots(page)[slot_idx];

	/*
	 * F2 + concurrent-stamp defense.  Re-verify under lock; another backend
	 * may have raced ahead or the slot may have been recycled by L189.
	 */
	if (!cluster_itl_cleanout_can_stamp(slot, expected_xid, expected_commit_scn)) {
		LockBuffer(buf, BUFFER_LOCK_UNLOCK);
		return false;
	}

	if (cluster_shared_config) {
		hint_result = cluster_space_hint_begin(buf, &hint_batch);
		if (hint_result == CLUSTER_SPACE_HINT_SKIPPED) {
			LockBuffer(buf, BUFFER_LOCK_UNLOCK);
			return false;
		}
	}
	/*
	 * Tuple CLEANED bits and page-tail itl_cleanout_upper_scn span separate
	 * 4 KB sectors.  On native permanent buffers, protect the coupled update
	 * with an unconditional full-page WAL image inside a critical section
	 * (matching terminal-census cleanout) so a torn write can never persist
	 * CLEANED without the matching upper-bound SCN.
	 */
	native_permanent_fpi = (hint_result == CLUSTER_SPACE_HINT_NATIVE && !BufferIsLocal(buf)
							&& BufferIsPermanent(buf));
	if (native_permanent_fpi)
		START_CRIT_SECTION();

	slot->commit_scn = expected_commit_scn;
	slot->flags = ITL_FLAG_COMMITTED;
	if (PageHasItlCleanoutHeader(page))
		(void)cluster_itl_cleanout_committed_slot_tuples(page, slot_idx, slot, false);

	if (hint_result == CLUSTER_SPACE_HINT_VERSIONED)
		cluster_space_hint_finish(buf, true, &hint_batch);
	else if (native_permanent_fpi) {
		MarkBufferDirty(buf);
		log_newpage_buffer(buf, true);
		END_CRIT_SECTION();
	} else
		MarkBufferDirtyHint(buf, true);

	LockBuffer(buf, BUFFER_LOCK_UNLOCK);
	return true;
}

static ClusterPageCleanoutBatch active_cleanout_batch;

void
cluster_itl_cleanout_batch_begin(Buffer buf, XLogRecPtr page_lsn, SCN block_scn,
								 SCN snapshot_read_scn)
{
	active_cleanout_batch.buffer = buf;
	active_cleanout_batch.expected_lsn = page_lsn;
	active_cleanout_batch.expected_block_scn = block_scn;
	active_cleanout_batch.snapshot_read_scn = snapshot_read_scn;
	active_cleanout_batch.count = 0;
	active_cleanout_batch.overflowed = false;
	active_cleanout_batch.active = BufferIsValid(buf) && SCN_VALID(snapshot_read_scn);
}

bool
cluster_itl_cleanout_batch_active_for(Buffer buf, SCN snapshot_read_scn)
{
	return active_cleanout_batch.active && active_cleanout_batch.buffer == buf
		   && active_cleanout_batch.snapshot_read_scn == snapshot_read_scn;
}

void
cluster_itl_cleanout_batch_note(Buffer buf, TransactionId xid, SCN proof_scn, uint8 slot_idx,
								bool cross_slot_ok, bool stamp_slot)
{
	uint16 i;

	if (!active_cleanout_batch.active || active_cleanout_batch.buffer != buf
		|| !TransactionIdIsNormal(xid) || !SCN_VALID(proof_scn))
		return;
	if (slot_idx != CLUSTER_ITL_SLOT_UNALLOCATED && slot_idx >= CLUSTER_ITL_INITRANS_DEFAULT)
		return;
	if (slot_idx == CLUSTER_ITL_SLOT_UNALLOCATED && !cross_slot_ok)
		return;

	for (i = 0; i < active_cleanout_batch.count; i++) {
		ClusterPageCleanoutItem *item = &active_cleanout_batch.items[i];

		if (!TransactionIdEquals(item->xid, xid))
			continue;
		if (cross_slot_ok)
			item->cross_slot_ok = true;
		if (stamp_slot && slot_idx < CLUSTER_ITL_INITRANS_DEFAULT && !item->stamp_slot) {
			item->slot_idx = slot_idx;
			item->proof_scn = proof_scn;
			item->stamp_slot = true;
		} else if (!item->stamp_slot) {
			if (slot_idx < CLUSTER_ITL_INITRANS_DEFAULT
				&& item->slot_idx == CLUSTER_ITL_SLOT_UNALLOCATED)
				item->slot_idx = slot_idx;
			if (scn_time_cmp(proof_scn, item->proof_scn) < 0)
				item->proof_scn = proof_scn;
		}
		return;
	}

	if (active_cleanout_batch.count >= CLUSTER_PAGE_CLEANOUT_BATCH_MAX) {
		active_cleanout_batch.overflowed = true;
		return;
	}

	{
		ClusterPageCleanoutItem *item = &active_cleanout_batch.items[active_cleanout_batch.count++];

		item->xid = xid;
		item->proof_scn = proof_scn;
		item->slot_idx = slot_idx;
		item->cross_slot_ok = cross_slot_ok;
		item->stamp_slot = (stamp_slot && slot_idx < CLUSTER_ITL_INITRANS_DEFAULT);
	}
}

bool
cluster_itl_cleanout_batch_end(ClusterPageCleanoutBatch *out)
{
	bool has_items = active_cleanout_batch.active && active_cleanout_batch.count > 0;

	if (has_items && out != NULL)
		*out = active_cleanout_batch;
	active_cleanout_batch.active = false;
	active_cleanout_batch.buffer = InvalidBuffer;
	active_cleanout_batch.count = 0;
	active_cleanout_batch.overflowed = false;
	return has_items;
}

void
cluster_itl_cleanout_batch_reset(void)
{
	active_cleanout_batch.active = false;
	active_cleanout_batch.buffer = InvalidBuffer;
	active_cleanout_batch.count = 0;
	active_cleanout_batch.overflowed = false;
}

static bool
cluster_itl_cleanout_item_has_work(Page page, const ClusterPageCleanoutItem *item)
{
	const ClusterItlSlotData *slots = ClusterPageGetItlSlots(page);
	uint8 effective_slot = CLUSTER_ITL_SLOT_UNALLOCATED;
	bool slot_matched = false;
	OffsetNumber maxoff;
	OffsetNumber off;

	if (!TransactionIdIsNormal(item->xid) || !SCN_VALID(item->proof_scn))
		return false;

	if (item->slot_idx < CLUSTER_ITL_INITRANS_DEFAULT) {
		const ClusterItlSlotData *slot = &slots[item->slot_idx];

		if (item->stamp_slot && cluster_itl_cleanout_can_stamp(slot, item->xid, item->proof_scn))
			return true;
		if (slot->flags == ITL_FLAG_COMMITTED && TransactionIdEquals(slot->xid, item->xid)
			&& SCN_VALID(slot->commit_scn)) {
			effective_slot = item->slot_idx;
			slot_matched = true;
		}
	}

	if (!slot_matched && !item->cross_slot_ok)
		return false;

	/* Mirror cluster_itl_cleanout_committed_tuples ambiguity guard. */
	{
		uint8 same_xid_slots = 0;
		uint8 i;

		for (i = 0; i < CLUSTER_ITL_INITRANS_DEFAULT; i++) {
			if (slot_matched && i == effective_slot)
				continue;
			if (slots[i].flags == ITL_FLAG_FREE
				|| slots[i].flags == ITL_FLAG_LOCK_ONLY_XMAX_IS_MULTI)
				continue;
			if (TransactionIdEquals(slots[i].xid, item->xid)) {
				if (slot_matched)
					return false;
				if (slots[i].flags == ITL_FLAG_ABORTED
					|| slots[i].flags == ITL_FLAG_LOCK_ONLY_ABORTED)
					return false;
				same_xid_slots++;
				if (same_xid_slots > 1)
					return false;
			}
		}
	}

	maxoff = PageGetMaxOffsetNumber(page);
	for (off = FirstOffsetNumber; off <= maxoff; off++) {
		ItemId lp = PageGetItemId(page, off);
		HeapTupleHeader tuple;
		uint16 infomask;

		if (!ItemIdIsNormal(lp))
			continue;
		tuple = (HeapTupleHeader)PageGetItem(page, lp);
		if (!(slot_matched && tuple->t_itl_slot_idx == effective_slot) && !item->cross_slot_ok)
			continue;
		infomask = tuple->t_infomask;
		if (!HeapTupleHeaderXminFrozen(tuple) && (infomask & HEAP_XMIN_INVALID) == 0
			&& (tuple->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) == 0
			&& TransactionIdEquals(HeapTupleHeaderGetRawXmin(tuple), item->xid))
			return true;
		if ((infomask & (HEAP_XMAX_INVALID | HEAP_XMAX_IS_MULTI)) == 0
			&& !HEAP_XMAX_IS_LOCKED_ONLY(infomask)
			&& (tuple->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0
			&& TransactionIdEquals(HeapTupleHeaderGetRawXmax(tuple), item->xid))
			return true;
	}
	return false;
}

bool
cluster_itl_cleanout_reader_batch_try(Buffer buf, const ClusterPageCleanoutBatch *batch)
{
	Page page;
	ClusterItlSlotData *slots;
	RfPageProducerBatchV1 hint_batch;
	ClusterSpaceHintResult hint_result = CLUSTER_SPACE_HINT_NATIVE;
	bool has_work = false;
	bool native_permanent_fpi;
	uint16 i;

	if (!BufferIsValid(buf) || batch == NULL || batch->count == 0
		|| batch->count > CLUSTER_PAGE_CLEANOUT_BATCH_MAX || batch->buffer != buf
		|| RecoveryInProgress() || CritSectionCount != 0)
		return false;

	/*
	 * Non-blocking conditional exclusive lock: succeeds only when this
	 * backend already holds PCM_STATE_X locally and no other content lock
	 * competes.  Never acquires PCM X or sends any PCM message on PCM_STATE_S.
	 */
	if (!ConditionalLockBuffer(buf))
		return false;

	page = BufferGetPage(buf);
	if (!PageHasItlCleanoutHeader(page) || PageGetLSN(page) != batch->expected_lsn
		|| ((PageHeader)page)->pd_block_scn != batch->expected_block_scn) {
		LockBuffer(buf, BUFFER_LOCK_UNLOCK);
		return false;
	}

	for (i = 0; i < batch->count; i++) {
		if (cluster_itl_cleanout_item_has_work(page, &batch->items[i])) {
			has_work = true;
			break;
		}
	}
	if (!has_work) {
		LockBuffer(buf, BUFFER_LOCK_UNLOCK);
		return false;
	}

	if (cluster_shared_config) {
		hint_result = cluster_space_hint_begin(buf, &hint_batch);
		if (hint_result == CLUSTER_SPACE_HINT_SKIPPED) {
			LockBuffer(buf, BUFFER_LOCK_UNLOCK);
			return false;
		}
	}

	native_permanent_fpi = (hint_result == CLUSTER_SPACE_HINT_NATIVE && !BufferIsLocal(buf)
							&& BufferIsPermanent(buf));
	if (native_permanent_fpi)
		START_CRIT_SECTION();

	slots = ClusterPageGetItlSlots(page);
	for (i = 0; i < batch->count; i++) {
		const ClusterPageCleanoutItem *item = &batch->items[i];
		uint8 effective_slot = CLUSTER_ITL_SLOT_UNALLOCATED;
		SCN effective_scn = item->proof_scn;

		if (item->slot_idx < CLUSTER_ITL_INITRANS_DEFAULT) {
			ClusterItlSlotData *slot = &slots[item->slot_idx];

			if (item->stamp_slot
				&& cluster_itl_cleanout_can_stamp(slot, item->xid, item->proof_scn)) {
				slot->commit_scn = item->proof_scn;
				slot->flags = ITL_FLAG_COMMITTED;
			}
			if (slot->flags == ITL_FLAG_COMMITTED && TransactionIdEquals(slot->xid, item->xid)
				&& SCN_VALID(slot->commit_scn)) {
				effective_slot = item->slot_idx;
				effective_scn = slot->commit_scn;
			}
		}

		if (effective_slot != CLUSTER_ITL_SLOT_UNALLOCATED)
			(void)cluster_itl_cleanout_committed_tuples(page, item->xid, effective_scn,
														effective_slot, item->cross_slot_ok);
		else if (item->cross_slot_ok)
			(void)cluster_itl_cleanout_committed_tuples(page, item->xid, effective_scn,
														CLUSTER_ITL_SLOT_UNALLOCATED, true);
	}

	if (hint_result == CLUSTER_SPACE_HINT_VERSIONED)
		cluster_space_hint_finish(buf, true, &hint_batch);
	else if (native_permanent_fpi) {
		MarkBufferDirty(buf);
		log_newpage_buffer(buf, true);
		END_CRIT_SECTION();
	} else
		MarkBufferDirtyHint(buf, true);

	LockBuffer(buf, BUFFER_LOCK_UNLOCK);
	return true;
}


#else /* !USE_PGRAC_CLUSTER */

bool
cluster_itl_cleanout_can_stamp(const ClusterItlSlotData *slot pg_attribute_unused(),
							   TransactionId expected_xid pg_attribute_unused(),
							   SCN expected_commit_scn pg_attribute_unused())
{
	return false;
}

bool
cluster_itl_cleanout_lazy(Buffer buf pg_attribute_unused(), uint8 slot_idx pg_attribute_unused(),
						  TransactionId expected_xid pg_attribute_unused(),
						  SCN expected_commit_scn pg_attribute_unused())
{
	return false;
}

void
cluster_itl_cleanout_batch_begin(Buffer buf pg_attribute_unused(),
								 XLogRecPtr page_lsn pg_attribute_unused(),
								 SCN block_scn pg_attribute_unused(),
								 SCN snapshot_read_scn pg_attribute_unused())
{}

bool
cluster_itl_cleanout_batch_active_for(Buffer buf pg_attribute_unused(),
									  SCN snapshot_read_scn pg_attribute_unused())
{
	return false;
}

void
cluster_itl_cleanout_batch_note(Buffer buf pg_attribute_unused(),
								TransactionId xid pg_attribute_unused(),
								SCN proof_scn pg_attribute_unused(),
								uint8 slot_idx pg_attribute_unused(),
								bool cross_slot_ok pg_attribute_unused(),
								bool stamp_slot pg_attribute_unused())
{}

bool
cluster_itl_cleanout_batch_end(ClusterPageCleanoutBatch *out pg_attribute_unused())
{
	return false;
}

void
cluster_itl_cleanout_batch_reset(void)
{}

bool
cluster_itl_cleanout_reader_batch_try(Buffer buf pg_attribute_unused(),
									  const ClusterPageCleanoutBatch *batch pg_attribute_unused())
{
	return false;
}

#endif /* USE_PGRAC_CLUSTER */

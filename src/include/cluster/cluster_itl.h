/*-------------------------------------------------------------------------
 *
 * cluster_itl.h
 *	  pgrac cluster ITL slot read-only helpers — extract TT slot ref
 *	  from a heap page's ITL array.
 *
 *	  spec-3.1 D4 (NEW).
 *
 *	  Backend-only header (depends on storage/bufpage.h Page type;
 *	  kept out of frontend-safe cluster_tt_slot.h per spec-3.1 §1.4).
 *
 *	  Read-only contract:
 *	    - cluster_itl_get_tt_ref MUST NOT mutate the page.
 *	    - PD_HAS_ITL=false or invalid slot index → returns false, ref
 *	      untouched.
 *	    - If ITL slot has cached commit_scn from a prior cleanout, the
 *	      ref carries it as `cached_commit_scn` (read-only;  D4 does NOT
 *	      write back).
 *
 *	  spec-3.1 v1.0 FROZEN scope (D4):
 *	    - read-only ITL reader;  NO commit_scn persistent write (推
 *	      spec-3.4 delayed cleanout);  NO TT slot allocation (推
 *	      spec-3.4);  NO HeapTupleSatisfiesMVCC cluster-path activation
 *	      (推 spec-3.2).
 *	    - origin_node / undo_segment_id / tt_slot_id are NOT yet stored
 *	      in the ITL slot on-disk format (spec-1.5 placeholder layout);
 *	      D4 fills them from the helper's caller-side knowledge and the
 *	      provisional in-memory mint (spec-3.1 v0.4 N6).  Real persistent
 *	      origin/segment/slot landing requires spec-3.4 ITL slot writable
 *	      activation.
 *
 * Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * Spec: spec-3.1-cluster-xid-status-foundation.md
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_itl.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_ITL_H
#define CLUSTER_ITL_H

#include "c.h"
#include "access/htup.h" /* HeapTupleHeader forward typedef */
#include "access/htup_details.h"
#include "access/transam.h"			 /* TransactionId */
#include "storage/buf.h"			 /* Buffer */
#include "storage/bufpage.h"		 /* Page typedef */
#include "cluster/cluster_scn.h"	 /* SCN */
#include "cluster/cluster_tt_slot.h" /* ClusterUndoTTSlotRef */

#ifdef USE_PGRAC_CLUSTER
/* Caller owns the exact page and a proven terminal plain locker (or its
 * authoritative replacement WAL). Never use missing status as that proof.
 * This page-local change travels with the caller's existing WAL/hint write. */
static inline uint16
cluster_itl_clear_terminal_lock_refs(Page page, const ClusterItlSlotData *proven_slot)
{
	OffsetNumber offset;
	OffsetNumber maxoff;
	uint16 changed = 0;
	const ClusterItlSlotData *slots;
	TransactionId xid = proven_slot->xid;
	uint8 i;

	Assert(page != NULL && PageHasItl(page));
	Assert(TransactionIdIsNormal(xid));
	slots = ClusterPageGetItlSlots(page);
	Assert(proven_slot >= slots && proven_slot < slots + CLUSTER_ITL_INITRANS_DEFAULT);
	/* Tuple xmax has no incarnation. An older or ambiguous slot must not
	 * release a newer locker sharing that raw xid. */
	for (i = 0; i < CLUSTER_ITL_INITRANS_DEFAULT; i++)
		if (&slots[i] != proven_slot && slots[i].xid == xid && ITL_FLAG_IS_LOCK_ONLY(slots[i].flags)
			&& slots[i].flags != ITL_FLAG_LOCK_ONLY_XMAX_IS_MULTI
			&& slots[i].wrap >= proven_slot->wrap)
			return 0;
	maxoff = PageGetMaxOffsetNumber(page);
	for (offset = FirstOffsetNumber; offset <= maxoff; offset++) {
		ItemId item = PageGetItemId(page, offset);
		HeapTupleHeader tuple;

		if (!ItemIdIsNormal(item))
			continue;
		Assert(ItemIdGetLength(item) >= SizeofHeapTupleHeader);
		tuple = (HeapTupleHeader)PageGetItem(page, item);
		if ((tuple->t_infomask & (HEAP_XMAX_INVALID | HEAP_XMAX_IS_MULTI)) != 0
			|| !HEAP_XMAX_IS_LOCKED_ONLY(tuple->t_infomask)
			|| !TransactionIdEquals(HeapTupleHeaderGetRawXmax(tuple), xid))
			continue;
		tuple->t_infomask |= HEAP_XMAX_INVALID;
		tuple->t_infomask2 &= ~HEAP_CLUSTER_XMAX_CLEANED;
		changed++;
	}
	return changed;
}

/*
 * Monotonically advance the page-level cleanout upper-bound SCN.
 * Caller holds EXCLUSIVE content lock (or owns a detached replay page).
 */
static inline void
cluster_itl_cleanout_upper_scn_advance(Page page, SCN contrib)
{
	ClusterItlPageHeader *h;

	if (!PageHasItlCleanoutHeader(page) || !SCN_VALID(contrib))
		return;
	h = ClusterPageGetItlHeader(page);
	if (!SCN_VALID(h->itl_cleanout_upper_scn)
		|| scn_time_cmp(contrib, h->itl_cleanout_upper_scn) > 0)
		h->itl_cleanout_upper_scn = contrib;
}

/*
 * Mark tuples matching a proven committed transaction as cleaned on a 400B
 * ITL heap page and advance itl_cleanout_upper_scn monotonically.
 *
 * When slot_idx < CLUSTER_ITL_INITRANS_DEFAULT, the proof is anchored on that
 * ITL slot (must carry ITL_FLAG_COMMITTED, xid == proven_xid, commit_scn ==
 * proof_scn).  Tuples pointing at slot_idx are always eligible; tuples pointing
 * at another slot are eligible only when cross_slot_allowed is true.  After a
 * non-ambiguous scan, sets ITL_SLOT_META_TUPLES_CLEANED in slot->lock_count.
 *
 * When slot_idx == CLUSTER_ITL_SLOT_UNALLOCATED, the transaction's slot was
 * recycled and cross_slot_allowed must be true (caller verified XID origin
 * derivation).  Legacy 392B pages are left untouched and return 0.
 *
 * Spec: spec-3.4c-delayed-cleanout-d5b-commit-scn-yellow-perf-hardening.md
 */
static inline uint16
cluster_itl_cleanout_committed_tuples(Page page, TransactionId proven_xid, SCN proof_scn,
									  uint8 slot_idx, bool cross_slot_allowed)
{
	ClusterItlSlotData *slots;
	ClusterItlSlotData *proven_slot = NULL;
	OffsetNumber maxoff;
	OffsetNumber off;
	uint16 changed = 0;

	if (page == NULL || !PageHasItlCleanoutHeader(page) || !TransactionIdIsNormal(proven_xid)
		|| !SCN_VALID(proof_scn))
		return 0;

	slots = ClusterPageGetItlSlots(page);
	if (slot_idx != CLUSTER_ITL_SLOT_UNALLOCATED) {
		if (slot_idx >= CLUSTER_ITL_INITRANS_DEFAULT)
			return 0;
		proven_slot = &slots[slot_idx];
		if (proven_slot->flags != ITL_FLAG_COMMITTED
			|| !TransactionIdEquals(proven_slot->xid, proven_xid)
			|| !SCN_VALID(proven_slot->commit_scn) || proven_slot->commit_scn != proof_scn)
			return 0;
	} else if (!cross_slot_allowed)
		return 0;

	/*
	 * Ambiguity guard:
	 * - Slot-bound mode (proven_slot != NULL): reject if any other non-FREE,
	 *   non-marker slot shares the same raw XID.
	 * - Slot-evicted / bound mode (proven_slot == NULL, cross_slot_allowed
	 *   verified via striped XID origin): tolerate 0 matching slots (evicted)
	 *   or at most 1 non-aborted matching slot (the same committed XID's own
	 *   still-uncleaned slot on this page, without stamping bound SCN into
	 *   the slot); reject aborted or duplicate-slot contradictions.
	 */
	{
		uint8 same_xid_slots = 0;
		uint8 i;

		for (i = 0; i < CLUSTER_ITL_INITRANS_DEFAULT; i++) {
			if (proven_slot != NULL && &slots[i] == proven_slot)
				continue;
			if (slots[i].flags == ITL_FLAG_FREE
				|| slots[i].flags == ITL_FLAG_LOCK_ONLY_XMAX_IS_MULTI)
				continue;
			if (TransactionIdEquals(slots[i].xid, proven_xid)) {
				if (proven_slot != NULL)
					return 0;
				if (slots[i].flags == ITL_FLAG_ABORTED
					|| slots[i].flags == ITL_FLAG_LOCK_ONLY_ABORTED)
					return 0;
				same_xid_slots++;
				if (same_xid_slots > 1)
					return 0;
			}
		}
	}

	maxoff = PageGetMaxOffsetNumber(page);
	for (off = FirstOffsetNumber; off <= maxoff; off++) {
		ItemId item = PageGetItemId(page, off);
		HeapTupleHeader tuple;
		uint16 infomask;
		bool slot_matches;
		bool tuple_changed = false;

		if (!ItemIdIsNormal(item))
			continue;
		Assert(ItemIdGetLength(item) >= SizeofHeapTupleHeader);
		tuple = (HeapTupleHeader)PageGetItem(page, item);
		slot_matches = (proven_slot != NULL && tuple->t_itl_slot_idx == slot_idx);
		if (!slot_matches && !cross_slot_allowed)
			continue;

		infomask = tuple->t_infomask;
		if (!HeapTupleHeaderXminFrozen(tuple) && (infomask & HEAP_XMIN_INVALID) == 0
			&& (tuple->t_infomask2 & HEAP_CLUSTER_XMIN_CLEANED) == 0
			&& TransactionIdEquals(HeapTupleHeaderGetRawXmin(tuple), proven_xid)) {
			tuple->t_infomask2 |= HEAP_CLUSTER_XMIN_CLEANED;
			tuple_changed = true;
		}
		if ((infomask & (HEAP_XMAX_INVALID | HEAP_XMAX_IS_MULTI)) == 0
			&& !HEAP_XMAX_IS_LOCKED_ONLY(infomask)
			&& (tuple->t_infomask2 & HEAP_CLUSTER_XMAX_CLEANED) == 0
			&& TransactionIdEquals(HeapTupleHeaderGetRawXmax(tuple), proven_xid)) {
			tuple->t_infomask2 |= HEAP_CLUSTER_XMAX_CLEANED;
			tuple_changed = true;
		}
		if (tuple_changed)
			changed++;
	}

	if (changed > 0)
		cluster_itl_cleanout_upper_scn_advance(page, proof_scn);
	if (proven_slot != NULL)
		proven_slot->lock_count |= ITL_SLOT_META_TUPLES_CLEANED;

	return changed;
}

static inline uint16
cluster_itl_cleanout_committed_slot_tuples(Page page, uint8 slot_idx,
										   const ClusterItlSlotData *slot, bool cross_slot_allowed)
{
	if (slot == NULL || slot->flags != ITL_FLAG_COMMITTED || !SCN_VALID(slot->commit_scn))
		return 0;
	return cluster_itl_cleanout_committed_tuples(page, slot->xid, slot->commit_scn, slot_idx,
												 cross_slot_allowed);
}
#endif

/*
 * cluster_itl_get_tt_ref -- read ITL slot at `itl_slot_idx` and fill a
 * ClusterUndoTTSlotRef descriptor.
 *
 * Returns:
 *	  true   ITL slot is valid and `*ref` is filled.
 *	  false  PD_HAS_ITL is not set / itl_slot_idx is out of range /
 *	         slot is empty (ITL_FLAG_FREE).  `*ref` untouched.
 *
 * The page is not modified.
 *
 * Caveat (spec-3.1 v1.0):  origin_node_id / undo_segment_id /
 * tt_slot_id fields in the on-disk ITL slot are spec-1.5 placeholders
 * (zero).  D4 reports what is physically present; visibility consumers
 * (spec-3.2) decide how to combine with caller-side origin knowledge
 * when constructing a ClusterTTStatusKey for cluster_tt_status_lookup_exact.
 */
extern bool cluster_itl_get_tt_ref(Page page, uint8 itl_slot_idx, ClusterUndoTTSlotRef *ref);

/*
 * cluster_itl_find_data_tt_ref_by_xid:
 *
 *	Derive a data-writer ITL ref by exact xid when t_itl_slot_idx points at
 *	a later updater.  Heap UPDATE deliberately makes the old version's
 *	t_itl_slot_idx name that last writer, so its original xmin authority
 *	must be recovered from the page's bounded ITL array.
 *
 *	Only data states (ACTIVE / COMMITTED / ABORTED / NEEDS_CLEANOUT) with a
 *	real UBA qualify.  The highest wrap wins; a duplicate at the highest
 *	wrap is ambiguous and returns false.
 */
extern bool cluster_itl_find_data_tt_ref_by_xid(Page page, TransactionId raw_xid,
												ClusterUndoTTSlotRef *ref);

/*
 * Return the exact slot index selected by the canonical data-writer raw-xid
 * scan.  This is the xmin counterpart of
 * cluster_itl_find_lock_slot_index_by_xmax(): an updated tuple's
 * t_itl_slot_idx can name a later xmax writer, so current-MX HOT proof must
 * carry the separately selected historical creator slot into
 * cluster_tx_locator_from_itl().  Every failure writes the unallocated
 * sentinel.
 */
extern bool cluster_itl_find_data_slot_index_by_xid(Page page, TransactionId raw_xid,
													uint8 *slot_index_out);

/*
 * cluster_itl_find_lock_tt_ref_by_xmax (spec-3.4d D1 / F2 / F6):
 *
 *	Scan the ITL slot array on `page` for a LOCK_ONLY slot whose xid
 *	matches `raw_xmax`, then fill `*ref` from that slot (UBA decode +
 *	origin / segment / slot extraction same as cluster_itl_get_tt_ref).
 *
 *	Used by spec-3.4d remote ACTIVE detection in heap_lock_tuple /
 *	HeapTupleSatisfiesUpdate, where the tuple carries HEAP_XMAX_LOCK_ONLY
 *	infomask + xmax = lock_xid but there is NO tuple-header field
 *	pointing at the lock-only ITL slot (v0.1 t_lock_itl_slot_idx scheme
 *	rejected per F2 — derive instead of store, avoiding MAXALIGN tax).
 *
 *	Selection rules:
 *	  1. slot.flags has ITL_FLAG_LOCK_ONLY set,
 *	  2. slot.xid == raw_xmax (exact match),
 *	  3. UBA valid (not InvalidUba),
 *	  4. if multiple candidates qualify, pick the slot with highest
 *	     wrap (generation counter) — recycled slot conservatism;
 *	     if still ambiguous, return false.  Callers that have already
 *	     identified a remote ref fail closed only after exact TT lookup;
 *	     false here means "no authoritative lock-only ref".
 *
 *	Returns:
 *	  true   matching LOCK_ONLY slot found, `*ref` filled.
 *	  false  no match / PD_HAS_ITL false / ambiguous duplicate.
 *
 *	The page is not modified.
 *
 *	Spec-3.4d F2 lesson L198:  this is the canonical derive-not-store
 *	pattern for lock-only ITL ref discovery.  Adding a t_lock_itl_slot_idx
 *	byte would push SizeofHeapTupleHeader 24->25, and
 *	MAXALIGN(SizeofHeapTupleHeader) makes the real cost +8B/tuple on 8B
 *	align platforms (MinHeapTupleSize jumps from 24 to 32).  Scan over
 *	8 ITL slots is O(8) ~ 50ns; storage cost is zero.
 */
extern bool cluster_itl_find_lock_tt_ref_by_xmax(Page page, TransactionId raw_xmax,
												 ClusterUndoTTSlotRef *ref);

/*
 * Return the exact slot index selected by the canonical lock-only raw-xmax
 * scan.  The caller holds the page content lock across this pure read.  On
 * every failure, including malformed input or an ambiguous highest-wrap
 * match, `*slot_index_out` is CLUSTER_ITL_SLOT_UNALLOCATED.
 *
 * This is the narrow owner surface used by R4 to pass the winning slot to
 * cluster_tx_locator_from_itl() without reconstructing a locator from the
 * reduced ClusterUndoTTSlotRef.
 */
extern bool cluster_itl_find_lock_slot_index_by_xmax(Page page, TransactionId raw_xmax,
													 uint8 *slot_index_out);

#ifdef USE_PGRAC_CLUSTER
/* Normalize an undo copy, not the live tuple. A missing or ambiguous locator
 * is deliberately not a terminal proof. */
static inline uint16
cluster_itl_terminal_lock_infomask(Page page, TransactionId xmax, uint16 infomask)
{
	uint8 slot_index;

	if (TransactionIdIsNormal(xmax) && (infomask & (HEAP_XMAX_INVALID | HEAP_XMAX_IS_MULTI)) == 0
		&& HEAP_XMAX_IS_LOCKED_ONLY(infomask)
		&& cluster_itl_find_lock_slot_index_by_xmax(page, xmax, &slot_index)
		&& ITL_FLAG_IS_LOCK_ONLY_COMPLETED(ClusterPageGetItlSlots(page)[slot_index].flags))
		return infomask | HEAP_XMAX_INVALID;
	return infomask;
}
#endif

/*
 * cluster_itl_find_multixact_origin_by_xmax (spec-3.6 v0.3 D7b NEW;OBS-2
 * buffer lock contract per L200 / spec-3.4d Hardening v1.0.1 F10 family).
 *
 *	Scans page ITL slots for a slot where:
 *	  slot->flags == ITL_FLAG_LOCK_ONLY_XMAX_IS_MULTI
 *	  slot->xid   == multixact_id
 *	On hit, populates *origin_node_id with the current reader node as a
 *	legacy local-own hint.  Returns true on hit, false on miss.  A miss is
 *	benign: this lossy marker is optional and MUST NOT route authoritative
 *	current-DML or raise an overlay-miss error.
 *
 *	**HC contract:  Caller MUST hold buffer content lock (LW_SHARED or
 *	stronger) covering `page` for the entire call (L200 family).  Pure /
 *	no syscall / no wait (L177 hot path).**
 *
 *	The authoritative origin is derived from the MXID value and resolved by
 *	on-demand describe/member proof.  This helper deliberately does not
 *	decode or persist a marker origin.
 */
extern bool cluster_itl_find_multixact_origin_by_xmax(Page page, MultiXactId multixact_id,
													  uint16 *origin_node_id);

/*
 * cluster_itl_page_has_active_slot (spec-5.2 §3.5 D11 — writer-transfer-revoke
 * "active-ITL hard boundary"):
 *
 *	Returns true if `page` carries ANY ITL slot in a NON-terminal active
 *	state: ITL_FLAG_ACTIVE (a data writer mid-transaction) or
 *	ITL_FLAG_LOCK_ONLY_ACTIVE (a row-lock holder mid-transaction).  Such a
 *	slot means the page's local X holder still has an uncommitted transaction
 *	whose commit/abort finish (itl_finish_stamp_page) MUST stamp this exact
 *	slot ACTIVE -> COMMITTED / LOCK_ONLY_ACTIVE -> LOCK_ONLY_COMMITTED on the
 *	holder's in-memory page.
 *
 *	The D11 writer-transfer-revoke path uses this as a hard guard: a holder
 *	MUST NOT destructively transfer / no-wire-drop a block while it still has
 *	an active ITL slot, because the drop discards the page state its own
 *	commit needs to stamp (Rule 8.A — a GCS ownership transfer must satisfy
 *	the holder's local commit dependency, not just the bufmgr API contract).
 *	Instead the holder ships a read-image (keeps its X), the requesting writer
 *	sees the row lock and falls back to the cross-node TX completion wait
 *	(spec-5.2 D4/D5), and the transfer is retried only after the holder is
 *	terminal.  Terminal states (FREE / COMMITTED / ABORTED / NEEDS_CLEANOUT /
 *	LOCK_ONLY_COMMITTED / LOCK_ONLY_ABORTED) carry no pending stamp, so they
 *	do not block the transfer.
 *
 *	Index pages (no ITL) and malformed pages return false.  Pure / acquires
 *	no lock (the caller passes a stable page image, e.g. the just-copied GCS
 *	ship buffer).
 */
extern bool cluster_itl_page_has_active_slot(Page page);

/*
 * cluster_itl_stamp_multixact_marker (spec-3.6 v0.3 D7b NEW):
 *	Stamp ITL_FLAG_LOCK_ONLY_XMAX_IS_MULTI marker slot for `multixact_id`
 *	on the page backing `buf`.  Recasts an existing stale marker first, then
 *	reuses only FREE or completed lock-only slots; as a lossy hint it never
 *	evicts a DATA anchor still addressable by tuple.t_itl_slot_idx.  Caller
 *	MUST hold buffer EXCLUSIVE content lock.
 *	Returns slot_idx on success,
 *	CLUSTER_ITL_SLOT_UNALLOCATED on OVERFLOW (caller decides whether to
 *	skip / continue without the page-side hint).
 *
 *	The value-derived MXID origin plus on-demand describe/member proof is
 *	authoritative, so marker overflow is safe to skip rather than corrupt a
 *	DATA anchor.  V4 is only an optional all-local fast path.
 */
extern uint8 cluster_itl_stamp_multixact_marker(Buffer buf, MultiXactId multixact_id);

/* ---------- spec-3.4a D2 — writer API ---------- */

/*
 * cluster_itl_alloc_or_reuse_slot -- find or reserve an ITL slot for
 * `top_xid` on the page backing `buf`.
 *
 *	Called from heap_insert / heap_update / heap_delete /
 *	heap_multi_insert BEFORE entering START_CRIT_SECTION. The caller
 *	must already hold the target buffer with EXCLUSIVE content lock
 *	(or its equivalent write-protection per the heap AM callsite
 *	contract).
 *
 *	Behaviour:
 *	  - one ITL slot per (page, top_xid):  if the page already has an
 *	    ACTIVE slot for `top_xid`, reuse it (returns existing slot_idx).
 *	  - otherwise, scan the ITL slot array for the first FREE slot and
 *	    return its index (caller will stamp ACTIVE inside the critical
 *	    section).
 *	  - if no FREE slot exists, recycle the first completed slot
 *	    (COMMITTED / ABORTED).  NEEDS_CLEANOUT retains pre-CLOG commit
 *	    evidence and first requires exact terminal promotion.  spec-3.4a
 *	    does not yet
 *	    let production visibility consume the on-page history because
 *	    UBA/TT allocation stays zero until spec-3.4b; recycling completed
 *	    placeholder slots is therefore the minimal hot-page safety valve.
 *	    spec-3.4d: LOCK_ONLY_ACTIVE is also an active owner and MUST NOT
 *	    be recycled by data DML; only LOCK_ONLY_COMMITTED/ABORTED are
 *	    completed and reusable.
 *	  - returns false on OVERFLOW only when INITRANS=8 has no FREE or
 *	    completed slot and no slot owned by top_xid, i.e. all slots are
 *	    ACTIVE for other transactions.  Caller raises ereport(ERROR,
 *	    ERRCODE_PROGRAM_LIMIT_EXCEEDED) BEFORE entering the critical
 *	    section (PG critical sections forbid ERROR).
 *
 *	NOTE: This function does NOT write the page.  Stamping happens via
 *	cluster_itl_stamp_active() inside the critical section.
 *
 *	Subxact: spec-3.5 owns per-subxact touch ranges, so callers may invoke
 *	this helper from savepoint scopes as long as they use
 *	cluster_itl_touch_register() for xact-end finalization.
 */
extern bool cluster_itl_alloc_or_reuse_slot(Buffer buf, TransactionId top_xid, uint8 *out_slot_idx);

/* UPDATE old-row only, under content-X. A selected own LOCK_ONLY carrier
 * requires full predecessor history and a fresh DATA receipt before the
 * atomic slot/tuple publication; other row locks never lose their carrier. */
extern bool cluster_itl_alloc_update_slot(Buffer buf, TransactionId top_xid,
										  OffsetNumber old_offset, uint8 *out_slot_idx);
extern bool cluster_itl_has_allocatable_slot(Buffer buf, TransactionId top_xid, bool lock_only);

/*
 * cluster_itl_alloc_or_reuse_lock_slot -- lock-only allocator for
 * heap_lock_tuple (spec-3.4d F9).
 *
 * This is intentionally separate from cluster_itl_alloc_or_reuse_slot().
 * A data ACTIVE slot and a LOCK_ONLY_ACTIVE slot carry different tuple
 * semantics and must not overwrite each other even if they belong to the
 * same top_xid.  Behaviour:
 *   - reuse existing LOCK_ONLY_ACTIVE slot for `top_xid` on the page;
 *   - otherwise take the first FREE slot;
 *   - otherwise recycle a completed slot (data committed/aborted/needs
 *     cleanout or lock-only committed/aborted);
 *   - return false when every slot is actively owned by another
 *     transaction or by an incompatible active data/lock category.
 *
 * The caller stamps ITL_FLAG_LOCK_ONLY_ACTIVE inside the heap AM critical
 * section.  This function does not modify page bytes.
 */
extern bool cluster_itl_alloc_or_reuse_lock_slot(Buffer buf, TransactionId top_xid,
												 uint8 *out_slot_idx);

/*
 * cluster_itl_stamp_active -- write ACTIVE state into ITL slot
 * `slot_idx` on the page backing `buf`.
 *
 *	Must be called inside START_CRIT_SECTION (the heap AM critical
 *	section that also writes the tuple).  Sets:
 *	  slot->xid          = xid
 *	  slot->wrap         <unchanged>
 *	  slot->flags        = ITL_FLAG_ACTIVE
 *	  slot->lock_count   <unchanged>
 *	  slot->undo_segment_head = undo_segment_head (spec-3.4b D5: real UBA
 *	                            from uba_encode(seg, 0, slot_off, 0),
 *	                            keyed to the xact-local TT binding;
 *	                            InvalidUba when binding is unavailable)
 *	  slot->commit_scn   = InvalidScn
 *	  slot->write_scn    = write_scn (cluster_scn_advance())
 *	  slot->first_change_lsn = InvalidXLogRecPtr (spec-3.4c populates)
 *
 *	Marks the buffer dirty (caller still emits the WAL record).
 *
 *	spec-3.4b D5: `undo_segment_head` MUST be the same UBA bytes for
 *	every stamp_active call within an xact (F11).  Heap callers pull
 *	the binding from cluster_tt_local_get_or_create_binding() outside
 *	the critical section and pass the encoded UBA in here.
 */
extern void cluster_itl_stamp_active(Buffer buf, uint8 slot_idx, TransactionId xid, SCN write_scn,
									 UBA undo_segment_head);
/* Only after the prepared record containing the exact predecessor is consumed. */
extern void cluster_itl_stamp_active_with_history(Buffer buf, uint8 slot_idx, TransactionId xid,
												  SCN write_scn, UBA undo_segment_head);
extern void cluster_itl_stamp_lock_active_with_history(Buffer buf, uint8 slot_idx,
													   TransactionId xid, SCN write_scn,
													   UBA undo_segment_head);

/*
 * spec-3.10 §v0.5 slot-reuse fail-closed helpers.
 *
 *	cluster_itl_recycle_watermark_contribution -- pure function: write_scn an
 *	evicted slot contributes to the per-page itl_recycle_watermark_scn, or
 *	InvalidScn when the recycle is not watermark-relevant (FREE / same-xid /
 *	lock-only / invalid write_scn).  Shared by stamp_active (primary) and the
 *	ITL delta redo so they cannot diverge.  Exposed for cluster_unit (E4-E6).
 *
 *	cluster_itl_block_watermark_advance -- monotonically max `contrib` into
 *	the page ITL header watermark (no-op on InvalidScn / not-newer).
 */
extern SCN cluster_itl_recycle_watermark_contribution(uint8 old_flags, TransactionId old_xid,
													  SCN old_write_scn, TransactionId new_xid);
extern void cluster_itl_block_watermark_advance(Page page, SCN contrib);

/*
 * cluster_itl_stamp_committed -- transition ACTIVE → COMMITTED with
 * the supplied `commit_scn` (must be valid; L181).
 *
 *	Called from the xact.c pre-commit hook (spec-3.4a D6) inside
 *	START_CRIT_SECTION.  Sets:
 *	  slot->flags     = ITL_FLAG_COMMITTED
 *	  slot->commit_scn = commit_scn
 *
 *	Caller emits the COMMITTED WAL delta (spec-3.4a D8) within the
 *	same critical section.
 */
extern void cluster_itl_stamp_committed(Buffer buf, uint8 slot_idx, SCN commit_scn);

/*
 * cluster_itl_stamp_aborted -- transition ACTIVE → ABORTED.
 *
 *	Called from the xact.c abort hook (spec-3.4a D6) inside
 *	START_CRIT_SECTION.  Sets:
 *	  slot->flags     = ITL_FLAG_ABORTED
 *	  slot->commit_scn = InvalidScn
 *
 *	Caller emits the ABORTED WAL delta within the same critical section.
 */
extern void cluster_itl_stamp_aborted(Buffer buf, uint8 slot_idx);

/*
 * cluster_itl_check_subxact_or_error -- legacy spec-3.4a N9 caller fence.
 *
 *	spec-3.5 adds SUBTRANS-aware touch range ownership, so the former hard
 *	savepoint fence is now an ABI-compatible no-op.  Keep the symbol to
 *	avoid breaking older static tests / direct helper callers.
 *
 *	Always no-op.
 */
extern void cluster_itl_check_subxact_or_error(void);


/*
 * cluster_itl_redo_apply_block_local_delta
 *
 *	spec-3.4b D6 / F9: redo helper that replays a single block-local ITL
 *	delta array onto `page`, dispatching by format_version:
 *
 *	  format_version == CLUSTER_ITL_DELTA_FORMAT_V1 (spec-3.4a, 24B deltas):
 *	      restore xid/flags/write_scn/commit_scn; leave the slot's
 *	      undo_segment_head unchanged (legacy stamps carry InvalidUba on
 *	      the page; reader 3-branch (D7) falls back to zero triple).
 *	  format_version == CLUSTER_ITL_DELTA_FORMAT_V2 (spec-3.4b, 40B deltas):
 *	      additionally restore undo_segment_head from delta.  When the
 *	      delta carries InvalidUba (e.g., COMMITTED/ABORTED finish stamps
 *	      that do not re-bind UBA), the slot's existing UBA is preserved.
 *	  Any other value -> PANIC.
 *
 *	`itl_block_start` MUST point to the start of an
 *	xl_heap_itl_delta_block (header + deltas) inside the WAL record's
 *	MAIN data area.  `htup` may be NULL when the caller has no tuple
 *	header to patch with the slot index; otherwise its t_itl_slot_idx
 *	is set to the last delta's slot_idx (spec-3.4a A9 L187).
 *
 *	Returns the total number of bytes consumed in the WAL record.
 */
extern Size cluster_itl_redo_apply_block_local_delta(Page page, HeapTupleHeader htup,
													 const char *itl_block_start);

/*
 * cluster_itl_wal_block_consumed_bytes
 *
 *	spec-3.4b D6: utility to compute the WAL size of an ITL delta block
 *	without applying it.  Dispatches by format_version (v1 24B / v2 40B).
 *	Used by heap_xlog_update cross-page redo to skip the NEW block's
 *	delta array before locating the OLD block's array.
 */
extern Size cluster_itl_wal_block_consumed_bytes(const char *itl_block_start);

/*
 * cluster_itl_wal_block_first_slot_idx
 *
 *	spec-3.4b D6: utility to read the first delta's slot_idx without
 *	full apply.  Both v1 and v2 layouts put slot_idx at offset 0 of the
 *	delta entry, so this is a format-agnostic uint16 read.  Used by
 *	heap_xlog_{insert,multi_insert,update} to patch the freshly-built
 *	tuple header's t_itl_slot_idx BEFORE PageAddItem (spec-3.4a A9 L187).
 */
extern uint16 cluster_itl_wal_block_first_slot_idx(const char *itl_block_start);


/* ---------- spec-3.4d D11 — 5 lock-path counters (per-backend) ---------- */

extern void cluster_itl_bump_overflow_lock_count(void);
extern void cluster_itl_bump_multixact_lock_reject_count(void);
extern void cluster_itl_bump_remote_row_lock_fail_closed_count(void);
extern void cluster_itl_bump_lock_only_itl_stamp_count(void);
extern void cluster_itl_bump_lock_only_tt_hint_emit_count(void);

extern uint64 cluster_itl_get_overflow_lock_count(void);
extern uint64 cluster_itl_get_multixact_lock_reject_count(void);
extern uint64 cluster_itl_get_remote_row_lock_fail_closed_count(void);
extern uint64 cluster_itl_get_lock_only_itl_stamp_count(void);
extern uint64 cluster_itl_get_lock_only_tt_hint_emit_count(void);

/* spec-3.4e D6 / F2 P0:  register shmem region for cross-backend
 * aggregated fail_closed counter.  Called from cluster_shmem_init at
 * postmaster startup. */
extern void cluster_lock_path_shmem_register(void);


#endif /* CLUSTER_ITL_H */

/*-------------------------------------------------------------------------
 *
 * cluster_tt_durable.c
 *	  pgrac durable Transaction Table (TT) slot commit_scn (spec-3.11 D2).
 *
 *	  Activates the durable write + lookup of the undo-segment-header TT slot
 *	  reserved by spec-3.4b (UndoSegmentHeaderData.tt_slots[], 32B each @ file
 *	  offset 112 + slot_offset*32).  See cluster_tt_durable.h for the per-API
 *	  contract and cluster_undo_xlog.c for the WAL/redo half
 *	  (XLOG_UNDO_TT_SLOT_COMMIT).
 *
 *	  Legacy concurrency: per-slot 32B targeted writes are lock-free -- each committing
 *	  xact owns a distinct slot (non-overlapping byte range; spec-3.11 §2.2 /
 *	  Q10) and lifecycle writes the header prefix (offset 32-111), also
 *	  disjoint.  Writes are WAL-protected (no data-file fsync; a torn write is
 *	  recovered by redo -- C10).
 *
 *	  Explicit TT40 ACTIVE publication uses the original block-zero current-X
 *	  owner and content pin. Its protected origin reservation supplies FullXid
 *	  to the V2 BIND and 40B slot; one sealed header image is written through
 *	  the checkpoint-tracked header writer and mirrored into the resident page.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * Spec: spec-3.11-durable-tt-slot.md (§2.2, D2)
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_tt_durable.c
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "cluster/cluster_undo_capacity.h"
#include "cluster/cluster_native_itl_trace.h"
#include "cluster/cluster_undo_recovery.h"

#include "access/transam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "miscadmin.h"
#include "storage/proc.h"
#include "storage/checksum.h"
#include "utils/elog.h"
#include "utils/timestamp.h"

#include "cluster/cluster_guc.h" /* cluster_node_id */
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_ges.h"
#include "cluster/cluster_qvotec.h"
#include "cluster/cluster_scn.h" /* SCN, SCN_VALID, InvalidScn */
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_terminal_ref_census.h"
#include "cluster/cluster_undo_cleaner.h" /* spec-3.13 D2-B scan-only pass */
#include "cluster/cluster_tt_durable.h"
#include "cluster/cluster_tt_slot.h" /* TTSlot, TT_SLOT_COMMITTED, TT_SLOTS_PER_SEGMENT */
#include "cluster/cluster_uba.h"
#include "cluster/cluster_tt_status.h"
#include "cluster/cluster_undo_segment.h"		/* UndoSegmentHeaderData */
#include "cluster/cluster_undo_segment_init.h"
#include "cluster/cluster_undo_smgr.h"			/* header-bytes + block I/O */
#include "cluster/storage/cluster_undo_alloc.h" /* CLUSTER_UNDO_SEGS_PER_INSTANCE */
#include "cluster/storage/cluster_undo_block0_current.h"
#include "cluster/storage/cluster_undo_xlog.h" /* cluster_undo_emit_tt_slot_commit */

static bool durable_scan_header_valid(const char block[BLCKSZ], uint32 segment_id,
									 uint8 owner, bool *is_v2);


/* Absolute byte offset of TTSlot[slot_offset] within segment header block 0. */
static inline uint32
tt_slot_file_offset(uint16 slot_offset)
{
	return (uint32)offsetof(UndoSegmentHeaderData, tt_slots)
		   + (uint32)slot_offset * (uint32)sizeof(TTSlot);
}

/* The storage owner persists a sealed whole page even for a slot write.
 * Mirror its checksum while the original content-X pin is still held, so
 * the next lifecycle writer sees the same physical predecessor. */
static void
tt_slot_install_resident(UndoSegmentHeaderData *resident, uint16 slot_offset,
						 const TTSlot *successor)
{
	cluster_undo_capacity_write_mark();
	memcpy(&resident->tt_slots[slot_offset], successor, sizeof(*successor));
	if (!cluster_undo_segment_header_seal(resident))
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cannot seal canonical TT resident header")));
}

/* A legacy WAL delta carries no FullXid. Check all original framing bytes
 * before any fixed-width slot interpretation, including stale/no-write paths. */
static bool
tt_legacy_layout_matches(const uint8 layout[7])
{
	const uint8 legacy[7] = { 0 };

	return memcmp(layout, legacy, sizeof(legacy)) == 0;
}

static bool
tt_redo_read_legacy_slot(ClusterUndoPathIntent intent, uint32 segment_id, uint8 instance,
						 uint16 slot_offset, TTSlot *slot)
{
	uint8 layout[7];

	return cluster_undo_smgr_read_header_bytes(intent, segment_id, instance,
			   offsetof(UndoSegmentHeaderData, _pad_57), (char *)layout, sizeof(layout))
		&& tt_legacy_layout_matches(layout)
		&& cluster_undo_smgr_read_header_bytes(intent, segment_id, instance,
			   tt_slot_file_offset(slot_offset), (char *)slot, sizeof(*slot));
}

/*
 * Own-instance owner derivation from segment_id (mirrors cluster_undo_alloc.c
 * encoding: segment_id = (owner_instance-1)*SEGS + slot + 1).
 */
static inline uint8
tt_owner_instance_for_segment(uint32 segment_id)
{
	return (uint8)(((segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) + 1);
}


/* ============================================================
 *	Pure decision predicates (no I/O; cluster_unit-tested)
 * ============================================================ */

ClusterTTRedoDecision
cluster_tt_durable_redo_decide(uint8 slot_status, TransactionId slot_xid, uint16 slot_wrap,
							   TransactionId rec_xid, uint16 rec_wrap)
{
	/*
	 * spec-3.11 §2.3 redo: XLOG_UNDO_TT_SLOT_COMMIT records are authoritative and
	 * replay in LSN order, so the last commit per (segment, slot) wins.  APPLY
	 * unless the on-disk slot already shows a strictly newer generation
	 * (slot_wrap > rec_wrap) -- a later commit already made durable -- in which
	 * case SKIP so an older record does not regress it.
	 *
	 * A zero-init (UNUSED) slot or a FREE-path slot reuse keeps wrap unchanged
	 * while the xid differs: BIND is not WAL'd, so the on-disk slot lags the
	 * record, and the allocator only bumps wrap on recycle (COMMITTED/ABORTED ->
	 * ACTIVE), NOT on FREE -> ACTIVE reuse (cluster_tt_slot.c).  Hence "same
	 * wrap, different xid" is the normal first-write / sequential-reuse case
	 * during redo, NOT corruption -- it must APPLY.  规则 8.A: a crash after a
	 * committed slot reuse must replay cleanly, never PANIC.  slot_xid therefore
	 * does not affect the decision; xid identity is enforced at lookup time (C5),
	 * and WAL CRC -- not this predicate -- guards record authenticity.
	 */
	(void)slot_xid;
	if (slot_status > (uint8)TT_SLOT_RECYCLABLE)
		return CLUSTER_TT_REDO_BADSTATUS; /* on-disk status byte out of [0,4] = garbage */
	if (rec_wrap >= slot_wrap)
		return CLUSTER_TT_REDO_APPLY; /* fresh / reuse / recycle / idempotent */
	return CLUSTER_TT_REDO_SKIP;	  /* rec_wrap < slot_wrap: stale; newer commit durable */
}

ClusterTTActiveTransitionDecision
cluster_tt_active_transition_decide(const TTSlot *predecessor, uint32 disk_generation,
									uint32 expected_generation, TransactionId xid, uint16 wrap,
									bool identity_authorized)
{
	TTSlot zero_slot;
	bool terminal_shape;

	if (predecessor == NULL || !TransactionIdIsNormal(xid) || wrap == TT_WRAP_INVALID)
		return CLUSTER_TT_ACTIVE_CORRUPT;
	if (disk_generation > expected_generation)
		return CLUSTER_TT_ACTIVE_STALE;
	if (disk_generation < expected_generation)
		return CLUSTER_TT_ACTIVE_CORRUPT;
	if (!identity_authorized)
		return CLUSTER_TT_ACTIVE_CONFLICT;

	memset(&zero_slot, 0, sizeof(zero_slot));
	if (predecessor->status == TT_SLOT_UNUSED)
		return memcmp(predecessor, &zero_slot, sizeof(zero_slot)) == 0 ? CLUSTER_TT_ACTIVE_APPLY
																	   : CLUSTER_TT_ACTIVE_CORRUPT;

	if (predecessor->status == TT_SLOT_ACTIVE) {
		if (predecessor->flags != TT_FLAGS_RESERVED || SCN_VALID(predecessor->commit_scn)
			|| !UBA_is_invalid(predecessor->first_undo_block))
			return CLUSTER_TT_ACTIVE_CORRUPT;
		if (predecessor->wrap > wrap)
			return CLUSTER_TT_ACTIVE_STALE;
		if (predecessor->wrap == wrap && predecessor->xid == xid)
			return CLUSTER_TT_ACTIVE_IDEMPOTENT;
		return CLUSTER_TT_ACTIVE_CONFLICT;
	}

	terminal_shape
		= (predecessor->flags & ~TT_SLOT_FLAGS_KNOWN) == 0
		  && UBA_is_invalid(predecessor->first_undo_block)
		  && ((predecessor->status == TT_SLOT_COMMITTED && SCN_VALID(predecessor->commit_scn))
			  || ((predecessor->status == TT_SLOT_ABORTED
				   || predecessor->status == TT_SLOT_RECYCLABLE)
				  && !SCN_VALID(predecessor->commit_scn)));
	if (!terminal_shape)
		return CLUSTER_TT_ACTIVE_CORRUPT;
	if (predecessor->wrap > wrap)
		return CLUSTER_TT_ACTIVE_STALE;
	/* The same entity already went terminal: the binding is older than the
	 * slot (redo started below a stamp that is already durable). */
	if (predecessor->wrap == wrap && predecessor->xid == xid)
		return CLUSTER_TT_ACTIVE_STALE;
	if (predecessor->wrap >= TT_WRAP_MAX || wrap != (uint16)(predecessor->wrap + 1))
		return CLUSTER_TT_ACTIVE_CONFLICT;
	return CLUSTER_TT_ACTIVE_APPLY;
}

ClusterTTTerminalTransitionDecision
cluster_tt_terminal_transition_decide(const TTSlot *predecessor, uint32 disk_generation,
									  uint32 expected_generation, TransactionId xid, uint16 wrap,
									  uint8 terminal_status, SCN commit_scn)
{
	bool terminal_shape;

	if (predecessor == NULL || expected_generation == UINT32_MAX
		|| disk_generation < expected_generation || !TransactionIdIsNormal(xid)
		|| wrap == TT_WRAP_INVALID
		|| (terminal_status != TT_SLOT_COMMITTED && terminal_status != TT_SLOT_ABORTED)
		|| (terminal_status == TT_SLOT_COMMITTED) != SCN_VALID(commit_scn))
		return CLUSTER_TT_TERMINAL_CORRUPT;
	if (disk_generation > expected_generation)
		return CLUSTER_TT_TERMINAL_STALE;

	if (predecessor->wrap > wrap)
		return CLUSTER_TT_TERMINAL_STALE;
	if (predecessor->wrap < wrap || predecessor->xid != xid)
		return CLUSTER_TT_TERMINAL_CONFLICT;

	if (predecessor->status == TT_SLOT_ACTIVE) {
		if (predecessor->flags != TT_FLAGS_RESERVED || SCN_VALID(predecessor->commit_scn)
			|| !UBA_is_invalid(predecessor->first_undo_block))
			return CLUSTER_TT_TERMINAL_CORRUPT;
		return CLUSTER_TT_TERMINAL_APPLY;
	}

	terminal_shape
		= (predecessor->flags & ~TT_SLOT_FLAGS_KNOWN) == 0
		  && UBA_is_invalid(predecessor->first_undo_block)
		  && ((predecessor->status == TT_SLOT_COMMITTED && SCN_VALID(predecessor->commit_scn))
			  || (predecessor->status == TT_SLOT_ABORTED && !SCN_VALID(predecessor->commit_scn)));
	if (!terminal_shape)
		return predecessor->status == TT_SLOT_UNUSED ? CLUSTER_TT_TERMINAL_CONFLICT
													 : CLUSTER_TT_TERMINAL_CORRUPT;
	if (predecessor->status != terminal_status)
		return CLUSTER_TT_TERMINAL_CONFLICT;
	if (terminal_status == TT_SLOT_COMMITTED && predecessor->commit_scn != commit_scn)
		return CLUSTER_TT_TERMINAL_CONFLICT;
	return (predecessor->flags & TT_SLOT_FLAG_CTRC_RELEASE_PROVEN) != 0
			   ? CLUSTER_TT_TERMINAL_APPLY
			   : CLUSTER_TT_TERMINAL_IDEMPOTENT;
}

static bool
tt_active_owner_matches(const ClusterTTSlotCurrentOwner *expected,
						const ClusterTTSlotCurrentOwner *observed)
{
	return expected != NULL && observed != NULL && expected->segment_id == observed->segment_id
		   && expected->xid == observed->xid && expected->commit_scn == observed->commit_scn
		   && expected->slot_offset == observed->slot_offset && expected->wrap == observed->wrap
		   && expected->status == observed->status
		   && memcmp(expected->reserved8, observed->reserved8, sizeof(expected->reserved8)) == 0;
}

/* Exact top termination retains the original chain for readers and recovery.
 * This comparison supplies no commit, control-completion or slot-reuse proof.
 * The generic nil-head table remains the authority for all other callers. */
ClusterTTTerminalTransitionDecision
cluster_tt_terminal_retained_transition_decide(const TTSlot *predecessor, uint32 disk_generation,
											   uint32 expected_generation, uint32 segment_id,
											   uint16 slot_offset, TransactionId xid, uint16 wrap,
											   uint8 terminal_status, SCN commit_scn)
{
	ClusterTTTerminalTransitionDecision decision;
	UndoRecordHeader owner = { 0 };
	TTSlot retained;

	if (segment_id == 0
		|| segment_id > ((uint32)SCN_MAX_VALID_NODE_ID + 1) * CLUSTER_UNDO_SEGS_PER_INSTANCE
		|| slot_offset >= TT_SLOTS_PER_SEGMENT)
		return CLUSTER_TT_TERMINAL_CORRUPT;
	decision = cluster_tt_terminal_transition_decide(
		predecessor, disk_generation, expected_generation, xid, wrap, terminal_status, commit_scn);
	if (decision != CLUSTER_TT_TERMINAL_CORRUPT || predecessor == NULL
		|| (predecessor->flags & ~TT_SLOT_FLAGS_KNOWN) != 0
		|| (predecessor->status != TT_SLOT_ACTIVE && predecessor->status != terminal_status))
		return decision;
	owner.origin_node_id = (segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE;
	owner.tt_slot_id = (uint32)slot_offset + 1;
	if (!cluster_undo_rollback_address_valid(&owner, predecessor->first_undo_block, false))
		return CLUSTER_TT_TERMINAL_CORRUPT;
	retained = *predecessor;
	retained.first_undo_block = (UBA)InvalidUba_init;
	return cluster_tt_terminal_transition_decide(&retained, disk_generation, expected_generation,
												 xid, wrap, terminal_status, commit_scn);
}

/*
 * The allocator owns only the node's current segment.  A retention rollover
 * deliberately drops the old segment from that bounded shmem index while its
 * canonical ACTIVE slots remain protected in the old physical block zero.
 * Therefore an exact current-segment owner is required whenever the requested
 * segment is still current, but a different nonzero current segment is a
 * legitimate rolled-away classification rather than an identity mismatch.
 *
 * The second current-segment sample closes the race where rollover happens
 * between the first sample and the owner scan.  This helper never creates
 * transaction authority: callers must still hold exact XCUR, generation, and
 * byte-identical canonical predecessor/successor evidence.
 */
typedef enum TTAllocatorOwnerObservation {
	TT_ALLOCATOR_OWNER_MATCH,
	TT_ALLOCATOR_OWNER_ROLLED_AWAY,
	TT_ALLOCATOR_OWNER_CONFLICT
} TTAllocatorOwnerObservation;

static TTAllocatorOwnerObservation
tt_allocator_classify_owner(const ClusterTTSlotCurrentOwner *expected)
{
	ClusterTTSlotCurrentOwner observed;
	uint32 current_segment;

	if (expected == NULL || expected->segment_id == 0)
		return TT_ALLOCATOR_OWNER_CONFLICT;
	current_segment = cluster_tt_slot_current_segment(cluster_node_id);
	if (current_segment == 0)
		return TT_ALLOCATOR_OWNER_CONFLICT;
	if (current_segment != expected->segment_id)
		return TT_ALLOCATOR_OWNER_ROLLED_AWAY;

	memset(&observed, 0, sizeof(observed));
	if (cluster_tt_slot_current_owner_by_xid(cluster_node_id, expected->xid, &observed)
		&& tt_active_owner_matches(expected, &observed))
		return TT_ALLOCATOR_OWNER_MATCH;

	current_segment = cluster_tt_slot_current_segment(cluster_node_id);
	return current_segment != 0 && current_segment != expected->segment_id
			   ? TT_ALLOCATOR_OWNER_ROLLED_AWAY
			   : TT_ALLOCATOR_OWNER_CONFLICT;
}

static bool
tt_allocator_corroborates_or_rolled_away(const ClusterTTSlotCurrentOwner *expected)
{
	return tt_allocator_classify_owner(expected) != TT_ALLOCATOR_OWNER_CONFLICT;
}

/* Preserve the original transition table while refusing raw-only V2
 * predecessors. Only the exact original identity can be idempotent. */
static ClusterTTActiveTransitionDecision
tt_active_v2_transition(const TTSlotV2 *predecessor, uint32 disk_generation,
						uint32 expected_generation, TransactionId xid, uint16 wrap,
						uint64 original_full_xid)
{
	TTSlot prefix;

	if (!TransactionIdIsNormal(xid) || original_full_xid == UINT64_MAX
		|| (TransactionId)original_full_xid != xid
		|| predecessor->status > TT_SLOT_RECYCLABLE || predecessor->wrap == TT_WRAP_INVALID
		|| (predecessor->flags & ~TT_SLOT_FLAGS_KNOWN) != 0
		|| predecessor->commit_scn == UINT64_MAX)
		return CLUSTER_TT_ACTIVE_CORRUPT;
	if (predecessor->status == TT_SLOT_UNUSED) {
		if (predecessor->original_full_xid != 0)
			return CLUSTER_TT_ACTIVE_CORRUPT;
	} else if (!TransactionIdIsNormal(predecessor->xid)
			   || predecessor->original_full_xid == UINT64_MAX
			   || (TransactionId)predecessor->original_full_xid != predecessor->xid)
		return CLUSTER_TT_ACTIVE_CORRUPT;
	else if (predecessor->wrap == wrap && predecessor->original_full_xid != original_full_xid)
		return CLUSTER_TT_ACTIVE_CONFLICT;
	memcpy(&prefix, predecessor, sizeof(prefix));
	return cluster_tt_active_transition_decide(&prefix, disk_generation, expected_generation,
											   xid, wrap, true);
}

XLogRecPtr
cluster_tt_slot_durable_publish_active(const ClusterTTSlotCurrentOwner *expected_owner,
									   const ClusterSemanticAdmissionToken *admission,
									   uint32 *segment_generation_out, TTSlot *successor_out)
{
	TTAllocatorOwnerObservation allocator_observation;
	ClusterUndoBlock0LogicalKey key;
	ClusterUndoBlock0ResolvedRoot root;
	ClusterUndoBlock0ResolvedRoot final_root;
	ClusterUndoBlock0Generation generation = { false, 0 };
	ClusterUndoBlock0CurrentGuard guard = { 0 };
	ClusterUndoBlock0Pin pin;
	ClusterCtrcTxnKeyV1 ctrc_key;
	ClusterCtrcOriginReservation ctrc_reservation;
	ClusterCtrcOriginReserveResult ctrc_reserve_result;
	ClusterUndoBlock0CurrentStep step;
	ClusterUndoBlock0Result current_failure = CLUSTER_UNDO_BLOCK0_AUTHORITY_DENIED;
	ClusterUndoBlock0Result result;
	const ClusterGesTimeoutDetail *ges_failure;
	PGAlignedBlock disk_block;
	UndoSegmentHeaderData *disk_header = (UndoSegmentHeaderData *)disk_block.data;
	UndoSegmentHeaderData *resident_header;
	TTSlot successor;
	TTSlotV2 successor_v2;
	UndoSegmentHeaderDataV2 *disk_v2 = (UndoSegmentHeaderDataV2 *)disk_block.data;
	UndoSegmentHeaderDataV2 *resident_v2;
	xl_undo_tt_identity_v2 bind_v2;
	FullTransactionId original_full_xid = InvalidFullTransactionId;
	FullTransactionId final_full_xid;
	ClusterTTActiveTransitionDecision transition;
	static const char legacy_reserved[7] = {0};
	bool tt_v2;
	const UBA invalid_uba = InvalidUba_init;
	volatile XLogRecPtr bind_lsn = InvalidXLogRecPtr;
	uint64 publication_epoch;
	uint64 publication_boot_incarnation;
	TimestampTz ctrc_reserve_deadline = 0;
	uint32 ctrc_grant_generation = 0;
	uint8 owner;
	bool target_side;
	bool root_available;
	bool ctrc_reserve_perpetual;
	volatile bool current_active = false;
	volatile bool pin_held = false;
	volatile bool ctrc_pre_bind_cancel_armed = false;
	volatile bool ctrc_post_bind_block_armed = false;

	memset(&root, 0, sizeof(root));
	memset(&final_root, 0, sizeof(final_root));
	memset(&pin, 0, sizeof(pin));
	pin.slot = -1;
	memset(&ctrc_key, 0, sizeof(ctrc_key));
	memset(&ctrc_reservation, 0, sizeof(ctrc_reservation));
	memset(&successor, 0, sizeof(successor));

	if (expected_owner == NULL || admission == NULL || segment_generation_out == NULL
		|| successor_out == NULL || cluster_node_id < 0 || !admission->entered
		|| (admission->side != CLUSTER_SEMANTIC_SOURCE_SIDE
			&& admission->side != CLUSTER_SEMANTIC_TARGET_SIDE)
		|| expected_owner->segment_id == 0 || expected_owner->segment_id > UINT16_MAX
		|| expected_owner->slot_offset >= TT_SLOTS_PER_SEGMENT
		|| !TransactionIdIsNormal(expected_owner->xid) || expected_owner->wrap == TT_WRAP_INVALID
		|| expected_owner->status != CTS_ACTIVE || expected_owner->commit_scn != InvalidScn
		|| expected_owner->reserved8[0] != 0 || expected_owner->reserved8[1] != 0
		|| expected_owner->reserved8[2] != 0)
		ereport(ERROR, (errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
						errmsg("cannot publish canonical ACTIVE without an exact local TT owner")));

	*segment_generation_out = UINT32_MAX;
	memset(successor_out, 0, sizeof(*successor_out));
	owner = tt_owner_instance_for_segment(expected_owner->segment_id);
	allocator_observation = owner == (uint8)(cluster_node_id + 1)
								? tt_allocator_classify_owner(expected_owner)
								: TT_ALLOCATOR_OWNER_CONFLICT;
	/* No authority or reservation has been acquired by this call yet.  Only
	 * an explicit allocator rollover permits the local owner to select again;
	 * a missing owner on the same current segment remains an identity error. */
	if (allocator_observation == TT_ALLOCATOR_OWNER_ROLLED_AWAY)
		return InvalidXLogRecPtr;
	if (allocator_observation != TT_ALLOCATOR_OWNER_MATCH)
		ereport(
			ERROR,
			(errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
			 errmsg("canonical ACTIVE allocator identity changed before publication"),
			 errdetail("PGRAC_FAMILY=TT_ACTIVE PGRAC_REASON=ALLOCATOR_IDENTITY_CONFLICT "
					   "stage=entry node=%d xid=%u segment=%u slot=%u wrap=%u current_segment=%u",
					   cluster_node_id, expected_owner->xid, expected_owner->segment_id,
					   expected_owner->slot_offset, expected_owner->wrap,
					   cluster_tt_slot_current_segment(cluster_node_id))));

	key.segment_id = expected_owner->segment_id;
	key.owner_instance = owner;
	target_side = admission->side == CLUSTER_SEMANTIC_TARGET_SIDE;
	ctrc_reserve_perpetual = cluster_ges_request_timeout_ms == -1;
	if (!ctrc_reserve_perpetual)
		ctrc_reserve_deadline
			= TimestampTzPlusMilliseconds(GetCurrentTimestamp(), cluster_ges_request_timeout_ms);

	PG_TRY();
	{
	retry_active_snapshot:
		MemSet(&root, 0, sizeof(root));
		MemSet(&generation, 0, sizeof(generation));
		root_available
			= target_side ? cluster_semantic_activation_resolve_shared_undo_root(
								admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner,
								expected_owner->segment_id, &root)
						  : cluster_semantic_activation_resolve_shared_undo_root_live_owner_source(
								admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner,
								expected_owner->segment_id, &root);

		step = target_side
				   ? cluster_undo_block0_current_acquire_begin_live_owner_target(
						 &key, cluster_ges_request_timeout_ms, admission, &guard, &current_failure)
				   : cluster_undo_block0_current_acquire_begin_live_owner_source(
						 &key, cluster_ges_request_timeout_ms, admission, &guard, &current_failure);
		if (step == CLUSTER_UNDO_BLOCK0_CURRENT_FAILED) {
			/* A failed begin retains no guard under the current API.  A known
			 * obsolete local candidate need not restore its old readiness before
			 * returning the still-unpublished reservation to its caller. */
			if (tt_allocator_classify_owner(expected_owner) == TT_ALLOCATOR_OWNER_ROLLED_AWAY)
				goto active_publication_done;
			ges_failure = cluster_ges_timeout_detail_get();
			ereport(ERROR,
					(errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
					 errmsg("canonical ACTIVE block-zero current authority is unavailable"),
					 errdetail("PGRAC_FAMILY=BLOCK0_CURRENT PGRAC_REASON=CALLER_CAUSE_UNPROVEN "
							   "PGRAC_NODE=%d PGRAC_ATTEMPT=0 "
							   "segment=%u result=%d source=%s master=%d attempts=%d",
							   cluster_node_id, expected_owner->segment_id, (int)current_failure,
							   cluster_ges_timeout_src_text(ges_failure->source),
							   ges_failure->master_node, ges_failure->attempts)));
		}
		current_active = true;

		while (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING) {
			CHECK_FOR_INTERRUPTS();
			step = cluster_undo_block0_current_acquire_poll(&guard, &current_failure);
			if (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING
				&& !cluster_undo_block0_current_wait_reply(
					&guard, CLUSTER_UNDO_BLOCK0_WAIT_TT_ACTIVE_ACQUIRE))
				pg_usleep(1000L);
		}
		/* Classify after the wait but before errors about the obsolete root.
		 * No CTRC reservation, BIND or physical write exists at this cut. */
		allocator_observation = tt_allocator_classify_owner(expected_owner);
		if (allocator_observation == TT_ALLOCATOR_OWNER_ROLLED_AWAY)
			goto active_publication_done;
		if (step != CLUSTER_UNDO_BLOCK0_CURRENT_HELD || !root_available) {
			ges_failure = cluster_ges_timeout_detail_get();
			ereport(ERROR,
					(errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
					 errmsg("canonical ACTIVE shared block-zero root is unavailable"),
					 errdetail("PGRAC_FAMILY=BLOCK0_CURRENT PGRAC_REASON=CALLER_CAUSE_UNPROVEN "
							   "PGRAC_NODE=%d PGRAC_ATTEMPT=0 "
							   "segment=%u side=%s root_available=%s step=%d result=%d "
							   "source=%s master=%d attempts=%d",
							   cluster_node_id, expected_owner->segment_id,
							   target_side ? "target" : "source", root_available ? "true" : "false",
							   (int)step, (int)current_failure,
							   cluster_ges_timeout_src_text(ges_failure->source),
							   ges_failure->master_node, ges_failure->attempts)));
		}
		/* With XCUR held, this exact allocator check is the linearization
		 * point: later rollover cannot reuse the physical segment until this
		 * guard is released.  Every released-CTRC retry passes here again. */
		if (allocator_observation != TT_ALLOCATOR_OWNER_MATCH)
			ereport(
				ERROR,
				(errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
				 errmsg("canonical ACTIVE allocator identity changed before publication"),
				 errdetail(
					 "PGRAC_FAMILY=TT_ACTIVE PGRAC_REASON=ALLOCATOR_IDENTITY_CONFLICT "
					 "stage=prebind node=%d xid=%u segment=%u slot=%u wrap=%u current_segment=%u",
					 cluster_node_id, expected_owner->xid, expected_owner->segment_id,
					 expected_owner->slot_offset, expected_owner->wrap,
					 cluster_tt_slot_current_segment(cluster_node_id))));

		result
			= cluster_undo_block0_current_sample_generation_exclusive(&guard, &root, &generation);
		if (result != CLUSTER_UNDO_BLOCK0_OK || !generation.known || generation.value == UINT32_MAX)
			ereport(ERROR,
					(errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
					 errmsg("canonical ACTIVE block-zero generation is unavailable"),
					 errdetail("PGRAC_FAMILY=BLOCK0_CURRENT PGRAC_REASON=CALLER_CAUSE_UNPROVEN "
							   "PGRAC_NODE=%d PGRAC_ATTEMPT=0 ",
							   cluster_node_id)));

		result = cluster_undo_block0_current_pin_exclusive(&guard, &root, &generation, &pin,
														   (char **)&resident_header);
		if (result != CLUSTER_UNDO_BLOCK0_OK || resident_header == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
					 errmsg("canonical ACTIVE block-zero content authority is unavailable"),
					 errdetail("PGRAC_FAMILY=BLOCK0_CURRENT PGRAC_REASON=CALLER_CAUSE_UNPROVEN "
							   "PGRAC_NODE=%d PGRAC_ATTEMPT=0 ",
							   cluster_node_id)));
		pin_held = true;

		cluster_tt_durable_io_wait_start();
		if (!cluster_undo_smgr_read_block(root.intent, expected_owner->segment_id, owner, 0,
										  disk_block.data)) {
			cluster_tt_durable_io_wait_end();
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("cannot read canonical TT block zero for ACTIVE publication")));
		}
		cluster_tt_durable_io_wait_end();

		/* Select framing before interpreting shifted V2 counters/generation.
		 * Legacy reserved bytes keep their original all-zero meaning. */
		tt_v2 = (uint8)disk_block.data[57] == CLUSTER_UNDO_TT_LAYOUT_V2;
		resident_v2 = (UndoSegmentHeaderDataV2 *)resident_header;
		if (tt_v2) {
			if (!UndoSegmentHeaderV2_identity_matches(disk_block.data, BLCKSZ,
					expected_owner->segment_id, owner)
				|| disk_v2->wrap_count != generation.value
				|| disk_v2->pd_checksum != pg_checksum_page(disk_block.data, 0)
				|| memcmp(disk_block.data, resident_header, BLCKSZ) != 0)
				ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("canonical ACTIVE V2 block-zero identity or image mismatch")));
		} else if (memcmp(disk_header->_pad_57, legacy_reserved, sizeof(legacy_reserved)) != 0
				   || memcmp(resident_header->_pad_57, legacy_reserved, sizeof(legacy_reserved)) != 0)
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("unknown canonical ACTIVE block-zero TT layout")));

		if (!tt_v2 && (disk_header->segment_id != expected_owner->segment_id
			|| disk_header->owner_instance != owner
			|| disk_header->tt_slots_count != TT_SLOTS_PER_SEGMENT
			|| disk_header->wrap_count != generation.value
			|| resident_header->segment_id != disk_header->segment_id
			|| resident_header->owner_instance != disk_header->owner_instance
			|| resident_header->tt_slots_count != disk_header->tt_slots_count
			|| resident_header->wrap_count != disk_header->wrap_count
			|| memcmp(&resident_header->tt_slots[expected_owner->slot_offset],
					  &disk_header->tt_slots[expected_owner->slot_offset], sizeof(TTSlot))
				   != 0))
			ereport(
				ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("canonical ACTIVE block-zero identity or generation mismatch"),
				 errdetail("PGRAC_FAMILY=BLOCK0_CURRENT PGRAC_REASON=CALLER_CAUSE_UNPROVEN "
						   "PGRAC_NODE=%d PGRAC_ATTEMPT=0 "
						   "segment=%u slot=%u expected_generation=%u "
						   "disk={segment=%u owner=%u slots=%u generation=%u "
						   "xid=%u wrap=%u status=%u} "
						   "resident={segment=%u owner=%u slots=%u generation=%u "
						   "xid=%u wrap=%u status=%u}",
						   cluster_node_id, expected_owner->segment_id, expected_owner->slot_offset,
						   generation.value, disk_header->segment_id, disk_header->owner_instance,
						   disk_header->tt_slots_count, disk_header->wrap_count,
						   disk_header->tt_slots[expected_owner->slot_offset].xid,
						   disk_header->tt_slots[expected_owner->slot_offset].wrap,
						   disk_header->tt_slots[expected_owner->slot_offset].status,
						   resident_header->segment_id, resident_header->owner_instance,
						   resident_header->tt_slots_count, resident_header->wrap_count,
						   resident_header->tt_slots[expected_owner->slot_offset].xid,
						   resident_header->tt_slots[expected_owner->slot_offset].wrap,
						   resident_header->tt_slots[expected_owner->slot_offset].status)));

		publication_epoch = cluster_epoch_get_current();
		publication_boot_incarnation = cluster_qvotec_get_self_incarnation();
		if (publication_epoch > UINT32_MAX || publication_boot_incarnation == 0
			|| admission->record_generation == 0 || root.root_id == 0 || root.root_generation == 0
			|| GetSystemIdentifier() == 0)
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
							errmsg("canonical ACTIVE CTRC identity is unavailable"),
							errdetail("epoch=%llu boot_incarnation=%llu "
									  "record_generation=%llu formation_epoch=%llu "
									  "root_id=%llu root_generation=%llu "
									  "system_identifier=%llu",
									  (unsigned long long)publication_epoch,
									  (unsigned long long)publication_boot_incarnation,
									  (unsigned long long)admission->record_generation,
									  (unsigned long long)admission->formation_epoch,
									  (unsigned long long)root.root_id,
									  (unsigned long long)root.root_generation,
									  (unsigned long long)GetSystemIdentifier())));
		MemSet(&ctrc_key, 0, sizeof(ctrc_key));
		ctrc_key.format_version = CLUSTER_CTRC_FORMAT_VERSION;
		ctrc_key.owner_instance = owner;
		ctrc_key.origin_node_id = (uint16)cluster_node_id;
		ctrc_key.segment_id = expected_owner->segment_id;
		ctrc_key.segment_generation = generation.value;
		ctrc_key.slot_offset = expected_owner->slot_offset;
		ctrc_key.slot_wrap = expected_owner->wrap;
		ctrc_key.xid = expected_owner->xid;
		ctrc_key.cluster_epoch = (uint32)publication_epoch;
		ctrc_key.system_identifier = GetSystemIdentifier();
		ctrc_key.origin_boot_incarnation = publication_boot_incarnation;
		ctrc_key.formation_epoch = admission->formation_epoch;
		ctrc_key.admission_record_generation = admission->record_generation;
		ctrc_key.root_descriptor_incarnation = root.root_generation;
		ctrc_key.root_id = root.root_id;
		ctrc_key.root_generation = root.root_generation;
		ctrc_reserve_result = cluster_ctrc_origin_reserve_active(&ctrc_key, &ctrc_reservation);
		if (ctrc_reserve_result == CLUSTER_CTRC_ORIGIN_RESERVE_RETRY_RELEASED) {
			/* The old row needs cleaner progress before it can be reclaimed.
			 * Never retain block-0 current or its content pin across that
			 * asynchronous wait: the cleaner can require the same authority
			 * before it reaches certificate notification.  The next attempt
			 * reacquires and rebuilds the complete canonical snapshot. */
			if (pin_held) {
				cluster_undo_block0_unpin(&pin);
				pin_held = false;
			}
			if (current_active) {
				cluster_undo_block0_current_cancel(&guard);
				current_active = false;
				MemSet(&guard, 0, sizeof(guard));
			}
			/* Terminal publication already woke the first cleaner pass.  Re-arm
			 * explicitly for an overlap observed between passes, then poll only
			 * the CTRC row.  Reacquiring block-0 XCUR while the released row is
			 * unchanged creates no new evidence and can starve the cleaner/GES
			 * path that must deliver the notification. */
			cluster_undo_cleaner_wakeup();
			while (cluster_ctrc_origin_release_overlap_pending(&ctrc_key)) {
				if (!ctrc_reserve_perpetual && GetCurrentTimestamp() >= ctrc_reserve_deadline)
					break;
				CHECK_FOR_INTERRUPTS();
				pg_usleep(1000L);
			}
			if (ctrc_reserve_perpetual || GetCurrentTimestamp() < ctrc_reserve_deadline) {
				CHECK_FOR_INTERRUPTS();
				goto retry_active_snapshot;
			}
		}
		if (ctrc_reserve_result == CLUSTER_CTRC_ORIGIN_RESERVE_REFUSED)
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
							errmsg("canonical ACTIVE CTRC origin reservation is unavailable"),
							errdetail("ready=%s owner=%u origin=%u segment=%u "
									  "generation=%u slot=%u wrap=%u xid=%u",
									  cluster_ctrc_shmem_ready() ? "true" : "false",
									  ctrc_key.owner_instance, ctrc_key.origin_node_id,
									  ctrc_key.segment_id, ctrc_key.segment_generation,
									  ctrc_key.slot_offset, ctrc_key.slot_wrap, ctrc_key.xid)));
		if (ctrc_reserve_result == CLUSTER_CTRC_ORIGIN_RESERVE_RETRY_RELEASED)
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
							errmsg("canonical ACTIVE CTRC origin release notification timed out"),
							errdetail("owner=%u origin=%u segment=%u generation=%u "
									  "slot=%u wrap=%u xid=%u timeout_ms=%d",
									  ctrc_key.owner_instance, ctrc_key.origin_node_id,
									  ctrc_key.segment_id, ctrc_key.segment_generation,
									  ctrc_key.slot_offset, ctrc_key.slot_wrap, ctrc_key.xid,
									  cluster_ges_request_timeout_ms)));
		ctrc_pre_bind_cancel_armed = ctrc_reserve_result == CLUSTER_CTRC_ORIGIN_RESERVED_PENDING;
		if (unlikely(cluster_trace_tx_identity))
			cluster_native_itl_trace_tt(CLNITL_TT_ADMITTED, &ctrc_key,
				&disk_header->tt_slots[expected_owner->slot_offset], InvalidXLogRecPtr);

		if (tt_v2) {
			if (!cluster_ctrc_origin_reserved_full_xid(&ctrc_reservation, &original_full_xid))
				ereport(ERROR, (errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
								errmsg("canonical ACTIVE V2 original reservation identity is unavailable")));
			transition = tt_active_v2_transition(&disk_v2->tt_slots[expected_owner->slot_offset],
				disk_v2->wrap_count, generation.value, expected_owner->xid,
				expected_owner->wrap, U64FromFullTransactionId(original_full_xid));
		} else
			transition = cluster_tt_active_transition_decide(
				&disk_header->tt_slots[expected_owner->slot_offset], disk_header->wrap_count,
				generation.value, expected_owner->xid, expected_owner->wrap, true);

		switch (transition) {
		case CLUSTER_TT_ACTIVE_APPLY:
			memset(&successor, 0, sizeof(successor));
			successor.xid = expected_owner->xid;
			successor.wrap = expected_owner->wrap;
			successor.status = TT_SLOT_ACTIVE;
			successor.commit_scn = InvalidScn;
			successor.first_undo_block = invalid_uba;
			break;
		case CLUSTER_TT_ACTIVE_IDEMPOTENT:
			if (tt_v2)
				memcpy(&successor, &disk_v2->tt_slots[expected_owner->slot_offset], sizeof(successor));
			else
				successor = disk_header->tt_slots[expected_owner->slot_offset];
			break;
		case CLUSTER_TT_ACTIVE_STALE:
		case CLUSTER_TT_ACTIVE_CONFLICT:
		case CLUSTER_TT_ACTIVE_CORRUPT:
		default:
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("canonical ACTIVE predecessor is not an exact legal transition")));
		}

		if (tt_v2) {
			memcpy(&successor_v2, &successor, sizeof(successor));
			successor_v2.original_full_xid = U64FromFullTransactionId(original_full_xid);
			MemSet(&bind_v2, 0, sizeof(bind_v2));
			bind_v2.segment_id = expected_owner->segment_id;
			bind_v2.segment_generation = generation.value;
			bind_v2.xid = expected_owner->xid;
			bind_v2.slot_offset = expected_owner->slot_offset;
			bind_v2.wrap = expected_owner->wrap;
			bind_v2.instance = owner;
			bind_v2.format_version = CLUSTER_UNDO_TT_IDENTITY_V2_VERSION;
			bind_v2.original_full_xid = successor_v2.original_full_xid;
			bind_lsn = cluster_undo_emit_tt_slot_bind_v2(&bind_v2);
		} else
			bind_lsn = cluster_undo_emit_tt_slot_bind(owner, expected_owner->segment_id,
				generation.value, expected_owner->slot_offset, expected_owner->wrap, expected_owner->xid);
		if (XLogRecPtrIsInvalid(bind_lsn))
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("canonical ACTIVE BIND WAL was not inserted")));
		if (ctrc_pre_bind_cancel_armed) {
			ctrc_pre_bind_cancel_armed = false;
			ctrc_post_bind_block_armed = true;
		}

		if (tt_v2) {
			if (memcmp(&disk_v2->tt_slots[expected_owner->slot_offset], &successor_v2,
					   sizeof(successor_v2)) != 0) {
				/* Under the original block-zero content-X/current pin, seal one
				 * private image and publish exactly those successful disk bytes. */
				disk_v2->tt_slots[expected_owner->slot_offset] = successor_v2;
				disk_v2->pd_checksum = pg_checksum_page(disk_block.data, 0);
				cluster_tt_durable_io_wait_start();
				if (!cluster_undo_smgr_write_header_bytes(root.intent, expected_owner->segment_id,
						owner, 0, disk_block.data, BLCKSZ)) {
					cluster_tt_durable_io_wait_end();
					ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
									errmsg("cannot write canonical ACTIVE V2 TT block zero")));
				}
				cluster_tt_durable_io_wait_end();
				memcpy(resident_header, disk_block.data, BLCKSZ);
			}
		} else if (memcmp(&disk_header->tt_slots[expected_owner->slot_offset], &successor,
				   sizeof(successor))
			!= 0) {
			cluster_tt_durable_io_wait_start();
			if (!cluster_undo_smgr_write_header_bytes(
					root.intent, expected_owner->segment_id, owner,
					tt_slot_file_offset(expected_owner->slot_offset), (const char *)&successor,
					sizeof(successor))) {
				cluster_tt_durable_io_wait_end();
				ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("cannot write canonical ACTIVE TT slot")));
			}
			cluster_tt_durable_io_wait_end();
			tt_slot_install_resident(resident_header, expected_owner->slot_offset, &successor);
		}

		if (!(target_side ? cluster_semantic_activation_resolve_shared_undo_root(
								admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner,
								expected_owner->segment_id, &final_root)
						  : cluster_semantic_activation_resolve_shared_undo_root_live_owner_source(
								admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner,
								expected_owner->segment_id, &final_root))
			|| !cluster_undo_block0_root_matches(&root, &final_root)
			|| !cluster_semantic_activation_modifier_recheck(admission, true)
			|| cluster_epoch_get_current() != publication_epoch
			|| cluster_qvotec_get_self_incarnation() != publication_boot_incarnation
			|| cluster_undo_block0_current_recheck_exclusive(&guard) != CLUSTER_UNDO_BLOCK0_OK
			|| (tt_v2
				? (resident_v2->wrap_count != generation.value
				   || memcmp(resident_header, disk_block.data, BLCKSZ) != 0
				   || !cluster_ctrc_origin_reserved_full_xid(&ctrc_reservation, &final_full_xid)
				   || !FullTransactionIdEquals(original_full_xid, final_full_xid))
				: (resident_header->wrap_count != generation.value
				   || memcmp(&resident_header->tt_slots[expected_owner->slot_offset], &successor,
							 sizeof(successor)) != 0))
			|| !tt_allocator_corroborates_or_rolled_away(expected_owner))
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
							errmsg("canonical ACTIVE authority drifted during publication")));
		if (!cluster_ctrc_origin_open_reserved(&ctrc_reservation, &ctrc_grant_generation)
			|| ctrc_grant_generation == 0)
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
							errmsg("canonical ACTIVE CTRC origin grant is unavailable")));
		/* Optional original identity follows the existing successful ACTIVE
		 * owner; absence must not turn normal publication into a new gate. */
		(void)cluster_tt_slot_origin_identity_retain(&ctrc_reservation);
		ctrc_post_bind_block_armed = false;

		*segment_generation_out = generation.value;
		*successor_out = successor;
		if (unlikely(cluster_trace_tx_identity))
			cluster_native_itl_trace_tt(CLNITL_TT_ACTIVE_PUBLISHED, &ctrc_key,
				&successor, (XLogRecPtr)bind_lsn);
	active_publication_done:;
	}
	PG_FINALLY();
	{
		if (ctrc_pre_bind_cancel_armed) {
			(void)cluster_ctrc_origin_cancel_pre_bind(&ctrc_reservation);
			ctrc_pre_bind_cancel_armed = false;
		} else if (ctrc_post_bind_block_armed) {
			(void)cluster_ctrc_origin_block_post_bind(&ctrc_reservation);
			ctrc_post_bind_block_armed = false;
		}
		if (pin_held) {
			cluster_undo_block0_unpin(&pin);
			pin_held = false;
		}
		if (current_active) {
			cluster_undo_block0_current_cancel(&guard);
			current_active = false;
		}
	}
	PG_END_TRY();

	return (XLogRecPtr)bind_lsn;
}

ClusterTTActiveTransitionDecision
cluster_tt_durable_bind_preflight_exact(uint8 instance, uint32 segment_id,
										uint32 segment_generation, uint16 slot_offset, uint16 wrap,
										TransactionId xid)
{
	PGAlignedBlock first;
	PGAlignedBlock second;
	const UndoSegmentHeaderData *first_header = (const UndoSegmentHeaderData *)first.data;
	const UndoSegmentHeaderData *second_header = (const UndoSegmentHeaderData *)second.data;
	uint8 expected_instance;

	if (instance == 0 || segment_id == 0 || slot_offset >= TT_SLOTS_PER_SEGMENT
		|| !TransactionIdIsNormal(xid) || wrap == TT_WRAP_INVALID)
		return CLUSTER_TT_ACTIVE_CORRUPT;
	expected_instance = tt_owner_instance_for_segment(segment_id);
	if (instance != expected_instance)
		return CLUSTER_TT_ACTIVE_CORRUPT;

	cluster_tt_durable_io_wait_start();
	if (!cluster_undo_smgr_read_block(cluster_undo_recovery_intent_for_owner(instance), segment_id,
									  instance, 0, first.data)
		|| !cluster_undo_smgr_read_block(cluster_undo_recovery_intent_for_owner(instance),
										 segment_id, instance, 0, second.data)) {
		cluster_tt_durable_io_wait_end();
		return CLUSTER_TT_ACTIVE_CONFLICT;
	}
	cluster_tt_durable_io_wait_end();

	if (!tt_legacy_layout_matches(first_header->_pad_57)
		|| !tt_legacy_layout_matches(second_header->_pad_57)
		|| first_header->segment_id != segment_id || first_header->owner_instance != instance
		|| first_header->tt_slots_count != TT_SLOTS_PER_SEGMENT
		|| second_header->segment_id != first_header->segment_id
		|| second_header->owner_instance != first_header->owner_instance
		|| second_header->tt_slots_count != first_header->tt_slots_count)
		return CLUSTER_TT_ACTIVE_CORRUPT;
	if (second_header->wrap_count != first_header->wrap_count
		|| memcmp(&second_header->tt_slots[slot_offset], &first_header->tt_slots[slot_offset],
				  sizeof(TTSlot))
			   != 0)
		return CLUSTER_TT_ACTIVE_CONFLICT;

	return cluster_tt_active_transition_decide(&first_header->tt_slots[slot_offset],
											   first_header->wrap_count, segment_generation, xid,
											   wrap, true);
}

ClusterTTTerminalTransitionDecision
cluster_tt_durable_abort_preflight_exact(uint8 instance, uint32 segment_id,
										 uint32 segment_generation, uint16 slot_offset, uint16 wrap,
										 TransactionId xid)
{
	PGAlignedBlock first;
	PGAlignedBlock second;
	const UndoSegmentHeaderData *first_header = (const UndoSegmentHeaderData *)first.data;
	const UndoSegmentHeaderData *second_header = (const UndoSegmentHeaderData *)second.data;

	if (instance == 0 || segment_id == 0 || segment_generation == UINT32_MAX
		|| slot_offset >= TT_SLOTS_PER_SEGMENT || !TransactionIdIsNormal(xid)
		|| wrap == TT_WRAP_INVALID || instance != tt_owner_instance_for_segment(segment_id))
		return CLUSTER_TT_TERMINAL_CORRUPT;
	cluster_tt_durable_io_wait_start();
	if (!cluster_undo_smgr_read_block(cluster_undo_recovery_intent_for_owner(instance), segment_id,
									  instance, 0, first.data)
		|| !cluster_undo_smgr_read_block(cluster_undo_recovery_intent_for_owner(instance),
										 segment_id, instance, 0, second.data)) {
		cluster_tt_durable_io_wait_end();
		return CLUSTER_TT_TERMINAL_CONFLICT;
	}
	cluster_tt_durable_io_wait_end();
	if (!tt_legacy_layout_matches(first_header->_pad_57)
		|| !tt_legacy_layout_matches(second_header->_pad_57)
		|| first_header->segment_id != segment_id || first_header->owner_instance != instance
		|| first_header->tt_slots_count != TT_SLOTS_PER_SEGMENT
		|| second_header->segment_id != first_header->segment_id
		|| second_header->owner_instance != first_header->owner_instance
		|| second_header->tt_slots_count != first_header->tt_slots_count)
		return CLUSTER_TT_TERMINAL_CORRUPT;
	if (second_header->wrap_count != first_header->wrap_count
		|| memcmp(&second_header->tt_slots[slot_offset], &first_header->tt_slots[slot_offset],
				  sizeof(TTSlot))
			   != 0)
		return CLUSTER_TT_TERMINAL_CONFLICT;
	return cluster_tt_terminal_retained_transition_decide(
		&first_header->tt_slots[slot_offset], first_header->wrap_count, segment_generation,
		segment_id, slot_offset, xid, wrap, TT_SLOT_ABORTED, InvalidScn);
}

ClusterUndoTtCtrcReleaseRedoDecision
cluster_tt_durable_ctrc_release_preflight_exact(const xl_undo_tt_slot_ctrc_release_v1 *record)
{
	PGAlignedBlock first;
	PGAlignedBlock second;
	const UndoSegmentHeaderData *first_header = (const UndoSegmentHeaderData *)first.data;
	const UndoSegmentHeaderData *second_header = (const UndoSegmentHeaderData *)second.data;
	ClusterUndoPathIntent intent;

	if (!cluster_undo_tt_ctrc_release_valid(record)
		|| record->owner_instance != tt_owner_instance_for_segment(record->segment_id))
		return CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_CONFLICT;
	intent = cluster_undo_recovery_intent_for_owner(record->owner_instance);
	cluster_tt_durable_io_wait_start();
	if (!cluster_undo_smgr_read_block(intent, record->segment_id, record->owner_instance, 0,
									  first.data)
		|| !cluster_undo_smgr_read_block(intent, record->segment_id, record->owner_instance, 0,
										 second.data)) {
		cluster_tt_durable_io_wait_end();
		return CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_CONFLICT;
	}
	cluster_tt_durable_io_wait_end();
	if (!tt_legacy_layout_matches(first_header->_pad_57)
		|| !tt_legacy_layout_matches(second_header->_pad_57)
		|| first_header->segment_id != record->segment_id
		|| first_header->owner_instance != record->owner_instance
		|| first_header->tt_slots_count != TT_SLOTS_PER_SEGMENT
		|| second_header->segment_id != first_header->segment_id
		|| second_header->owner_instance != first_header->owner_instance
		|| second_header->tt_slots_count != first_header->tt_slots_count
		|| second_header->wrap_count != first_header->wrap_count
		|| memcmp(&second_header->tt_slots[record->slot_offset],
				  &first_header->tt_slots[record->slot_offset], sizeof(TTSlot))
			   != 0)
		return CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_CONFLICT;
	return cluster_undo_tt_ctrc_release_redo_decide(
		first_header->wrap_count, &first_header->tt_slots[record->slot_offset], record);
}

void
cluster_tt_durable_redo_ctrc_release_slot_exact(const xl_undo_tt_slot_ctrc_release_v1 *record)
{
	ClusterUndoPathIntent intent;
	PGAlignedBlock block;
	UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)block.data;
	ClusterUndoTtCtrcReleaseRedoDecision decision;
	TTSlot *slot;

	if (!cluster_undo_tt_ctrc_release_valid(record)
		|| record->owner_instance != tt_owner_instance_for_segment(record->segment_id))
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("invalid exact TT CTRC release identity")));
	intent = cluster_undo_recovery_intent_for_owner(record->owner_instance);
	cluster_tt_durable_io_wait_start();
	if (!cluster_undo_smgr_read_block(intent, record->segment_id, record->owner_instance, 0,
									  block.data)) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("cannot read undo segment %u for CTRC release redo", record->segment_id)));
	}
	if (!tt_legacy_layout_matches(header->_pad_57)
		|| header->segment_id != record->segment_id || header->owner_instance != record->owner_instance
		|| header->tt_slots_count != TT_SLOTS_PER_SEGMENT) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("conflicting undo segment header for CTRC release redo")));
	}
	slot = &header->tt_slots[record->slot_offset];
	decision = cluster_undo_tt_ctrc_release_redo_decide(header->wrap_count, slot, record);
	if (decision == CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_SKIP_STALE) {
		cluster_tt_durable_io_wait_end();
		cluster_vis_bump_recovery_undo_redo_skips();
		return;
	}
	if (decision == CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_IDEMPOTENT) {
		cluster_tt_durable_io_wait_end();
		return;
	}
	if (decision != CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_APPLY) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("conflicting terminal predecessor for CTRC release redo"),
						errdetail("segment_generation=%u disk_generation=%u slot=%u wrap=%u xid=%u",
								  record->segment_generation, header->wrap_count,
								  record->slot_offset, record->slot_wrap, record->xid)));
	}
	slot->flags = TT_SLOT_FLAG_CTRC_RELEASE_PROVEN;
	if (!cluster_undo_smgr_write_header_bytes(intent, record->segment_id, record->owner_instance,
											  (uint32)offsetof(UndoSegmentHeaderData, tt_slots)
												  + (uint32)record->slot_offset
														* (uint32)sizeof(TTSlot),
											  (const char *)slot, sizeof(*slot))
		|| !cluster_undo_smgr_fsync_segment_file(record->segment_id, record->owner_instance)) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cannot durably write CTRC release bit for undo segment %u slot %u",
							   record->segment_id, record->slot_offset)));
	}
	cluster_tt_durable_io_wait_end();
	cluster_vis_bump_recovery_undo_redo_applies();
}

bool
cluster_tt_durable_slot_match(uint8 slot_status, TransactionId slot_xid, uint16 slot_wrap,
							  SCN slot_commit_scn, TransactionId want_xid, uint32 expected_wrap)
{
	/* spec-3.11 C5: COMMITTED + exact xid + valid commit_scn.  xid mismatch is
	 * the recycle detector (reuse stamps a new owner xid).
	 *
	 * spec-4.5a G4 (F3): when the caller carries the binding-time generation,
	 * a wrap mismatch is ALSO the recycle detector -- it catches the slot
	 * recycled to a new generation whose 32-bit xid wrapped to the same
	 * value, which xid alone cannot.  CLUSTER_TT_WRAP_ANY = no expectation. */
	if (expected_wrap != CLUSTER_TT_WRAP_ANY && slot_wrap != (uint16)expected_wrap)
		return false;
	return slot_status == (uint8)TT_SLOT_COMMITTED && slot_xid == want_xid
		   && SCN_VALID(slot_commit_scn);
}


/*
 * cluster_tt_durable_classify -- spec-3.22 pure classifier (no I/O).  See the
 * header for the contract; the precedence below is what makes the §2.4 split
 * sound: a 0-xid-match is only a RECYCLED proof after a COMPLETE scan, and an
 * owned-by-xid unstamped slot is a 1-match (retained), never a 0-match.
 */
ClusterTTDurableResolve
cluster_tt_durable_classify(int xid_matches, bool match_has_valid_scn, bool scan_complete)
{
	/* >1 is definitive ambiguity (raw-xid wrap residue): fail-closed even if the
	 * scan was incomplete -- we already have two candidates and cannot pick. */
	if (xid_matches > 1)
		return CLUSTER_TT_DURABLE_AMBIGUOUS_WRAP;

	/* An incomplete scan cannot be trusted to a 0- or 1-tally: a missed segment
	 * could hold the owner (turning 0 into 1) or a second match (turning 1 into
	 * ambiguous).  Never let it masquerade as RECYCLED_ZERO_MATCH (规则 8.A). */
	if (!scan_complete)
		return CLUSTER_TT_DURABLE_SCAN_UNAVAILABLE;

	if (xid_matches == 0)
		return CLUSTER_TT_DURABLE_RECYCLED_ZERO_MATCH;

	/* xid_matches == 1 */
	return match_has_valid_scn ? CLUSTER_TT_DURABLE_RESOLVED_SCN
							   : CLUSTER_TT_DURABLE_XID_MATCH_INVALID_SCN;
}


/* spec-4.8 D7-A (P1#1): canonical invalid chain head for commit/abort stamps. */
static const UBA InvalidUbaVal = InvalidUba_init;

/*
 * A normal commit's TT stamp between its precommit proof and its commit
 * record flush (F-D-29).  The proof runs under block-zero current authority
 * against the exact canonical ACTIVE predecessor; the stamp itself reaches
 * neither the undo file nor the resident copy until
 * cluster_tt_slot_durable_commit_apply(), so no writer of block zero can make
 * it durable ahead of the commit record.  The reservation keeps the resident
 * frame from being evicted; only this transaction may change its own slot.
 */
typedef struct TTCommitStage {
	bool armed;
	bool tt_v2;
	uint8 owner;
	uint16 slot_offset;
	uint32 segment_id;
	ClusterUndoBlock0Generation generation;
	ClusterUndoPathIntent intent;
	int fd;
	TTSlot predecessor;
	TTSlot successor;
	TTSlotV2 predecessor_v2;
	TTSlotV2 successor_v2;
	ClusterCanonicalTxnBinding trace_binding;
	ClusterUndoBlock0Pin pin;
} TTCommitStage;

static TTCommitStage tt_commit_stage = { .fd = -1, .pin = { .slot = -1 } };

static void
tt_commit_stage_clear(TTCommitStage *stage)
{
	cluster_undo_smgr_header_writer_close(stage->fd);
	memset(stage, 0, sizeof(*stage));
	stage->fd = -1;
	stage->pin.slot = -1;
}

static uint8 tt_slot_durable_terminal_exact(
	uint32 segment_id, uint32 segment_generation, uint16 slot_offset, TransactionId xid,
	uint16 wrap, uint8 terminal_status, SCN terminal_scn, bool apply_transition,
	const ClusterSemanticAdmissionToken *admission, TTCommitStage *stage,
	TTSlot *successor_out, const xl_undo_tt_identity_v2 *expected_identity,
	xl_undo_tt_identity_v2 *identity_out, const UBA *prepared_head);
static void tt_staged_terminal_apply(TTCommitStage *stage);

/*
 * Two-phase finish (F-D-31): a prepared transaction's TT bindings are proved
 * and staged before the COMMIT/ROLLBACK PREPARED record, their standalone WAL
 * (0x30, or 0x31 and 0x90) is inserted just before that record inside its
	 * critical section, and the versioned successors are written once the record is
 * flushed, before pg_xact.  So neither the WAL nor the data file can show a
 * terminal state ahead of the record that decides it, and a finish that fails
 * before its record leaves nothing behind.  The binding's slot is the prepared
 * transaction's own (pinned by the prepared-slot map), so no other writer
 * changes it in between.
 *
 * spec-4.8ab D3 durability: the write is NOT fsync'd for this node's own
 * runtime undo -- redo re-stamps it from the WAL until a checkpoint passes the
 * record, and that checkpoint fsyncs it (cluster_undo_buf_flush_all); a
 * recovery-scoped path is fsynced by the write itself.
 *
 * spec-4.8 D7-A (P1#1): a COMMITTED successor clears first_undo_block; an
 * ABORTED successor carries the head captured at PREPARE (also emitted as
 * 0x90) so D7 physical rollback can walk it, or none.
 */
void
cluster_tt_slot_durable_prepared_stage(uint32 segment_id, uint16 slot_offset, TransactionId xid,
									   uint16 wrap, bool commit, SCN commit_scn, UBA head,
									   const ClusterSemanticAdmissionToken *admission,
									   ClusterTTPreparedStage *stage)
{
	uint8 owner = tt_owner_instance_for_segment(segment_id);
	ClusterUndoPathIntent intent = cluster_undo_recovery_intent_for_owner(owner);
	TTSlot slot;
	uint8 framing[7];
	static const uint8 legacy_framing[7] = { 0 };
	bool read_ok;

	memset(stage, 0, sizeof(*stage));
	stage->fd = -1;
	if (slot_offset >= TT_SLOTS_PER_SEGMENT || !TransactionIdIsNormal(xid)
		|| wrap == TT_WRAP_INVALID || (commit ? !SCN_VALID(commit_scn) : SCN_VALID(commit_scn)))
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("invalid TT binding of prepared transaction %u", xid)));

	/* Read only the common framing before choosing a slot stride. This is a
	 * preflight, not identity authority: TT40 is re-read under original
	 * current-X, generation, ROOT and admission below. */
	cluster_tt_durable_io_wait_start();
	read_ok = cluster_undo_smgr_read_header_bytes(
		intent, segment_id, owner, offsetof(UndoSegmentHeaderData, _pad_57),
		(char *)framing, sizeof(framing));
	cluster_tt_durable_io_wait_end();
	if (!read_ok)
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cannot read prepared TT layout of undo segment %u", segment_id)));
	if (framing[0] == CLUSTER_UNDO_TT_LAYOUT_V2) {
		uint16 slot_bytes;
		uint32 reserved, generation;
		TTCommitStage *canonical;

		memcpy(&slot_bytes, framing + 1, sizeof(slot_bytes));
		memcpy(&reserved, framing + 3, sizeof(reserved));
		if (slot_bytes != sizeof(TTSlotV2) || reserved != 0)
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("invalid prepared TT V2 layout of undo segment %u", segment_id)));
		if (!commit && !UBA_is_invalid(head)) {
			uint32 head_segment, head_block;
			uint16 head_slot, head_row;

			if (!uba_decode_record(head, &head_segment, &head_block, &head_slot, &head_row)
				|| head_segment != segment_id || head_slot != slot_offset)
				ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("prepared TT V2 undo head does not name its binding")));
		}
		cluster_tt_durable_io_wait_start();
		read_ok = cluster_undo_smgr_read_header_bytes(
			intent, segment_id, owner, offsetof(UndoSegmentHeaderDataV2, wrap_count),
			(char *)&generation, sizeof(generation));
		cluster_tt_durable_io_wait_end();
		if (!read_ok)
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("cannot read prepared TT V2 generation of undo segment %u", segment_id)));
		canonical = palloc0(sizeof(*canonical));
		canonical->fd = -1;
		canonical->pin.slot = -1;
		stage->canonical_stage = canonical;
		PG_TRY();
		{
			(void)tt_slot_durable_terminal_exact(
				segment_id, generation, slot_offset, xid, wrap,
				commit ? TT_SLOT_COMMITTED : TT_SLOT_ABORTED, commit_scn, false,
				admission, canonical, &stage->successor, NULL, NULL, &head);
			/* A layout replacement cannot silently fall back to a raw-only stage. */
			if (!canonical->tt_v2)
				ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("prepared TT V2 layout changed before staging")));
			stage->segment_id = segment_id;
			stage->slot_offset = slot_offset;
			stage->owner = canonical->owner;
			stage->intent = (uint8)canonical->intent;
			stage->fd = canonical->fd;
			stage->emit_head = !commit && !UBA_is_invalid(head);
		}
		PG_CATCH();
		{
			cluster_tt_slot_durable_prepared_release(stage);
			PG_RE_THROW();
		}
		PG_END_TRY();
		return;
	}
	if (memcmp(framing, legacy_framing, sizeof(framing)) != 0)
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("unknown prepared TT layout of undo segment %u", segment_id)));

	cluster_tt_durable_io_wait_start();
	read_ok = cluster_undo_smgr_read_header_bytes(
		intent, segment_id, owner, tt_slot_file_offset(slot_offset), (char *)&slot, sizeof(slot));
	cluster_tt_durable_io_wait_end();
	if (!read_ok)
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cluster durable TT: cannot read slot %u of undo segment %u",
							   slot_offset, segment_id)));
	/* An earlier finish that failed before its record never wrote the slot,
	 * but older software did: a terminal state of the same entity is
	 * superseded by the decision now being recorded. */
	if (slot.xid != xid || slot.wrap != wrap
		|| (slot.status != TT_SLOT_ACTIVE && slot.status != TT_SLOT_COMMITTED
			&& slot.status != TT_SLOT_ABORTED))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("TT slot %u of undo segment %u no longer names prepared transaction %u",
						slot_offset, segment_id, xid),
				 errdetail("slot xid=%u wrap=%u status=%u, binding wrap=%u", slot.xid, slot.wrap,
						   slot.status, wrap),
				 errhint("The prepared transaction stays prepared; inspect the undo segment "
						 "before finishing it.")));

	stage->segment_id = segment_id;
	stage->slot_offset = slot_offset;
	stage->owner = owner;
	stage->intent = (uint8)intent;
	stage->successor.xid = xid;
	stage->successor.wrap = wrap;
	stage->successor.status = commit ? TT_SLOT_COMMITTED : TT_SLOT_ABORTED;
	stage->successor.flags = TT_FLAGS_RESERVED;
	stage->successor.commit_scn = commit_scn;
	stage->successor.first_undo_block = commit ? InvalidUbaVal : head;
	stage->emit_head = !commit && !UBA_is_invalid(head);
	stage->fd = cluster_undo_smgr_header_writer_open(intent, segment_id, owner);
	if (stage->fd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("cannot open TT block zero of undo segment %u for prepared transaction %u",
						segment_id, xid),
				 errhint("The prepared transaction stays prepared; retry is safe.")));
}

/* Critical-section safe: insert the staged binding's standalone TT WAL. */
void
cluster_tt_slot_durable_prepared_emit(const ClusterTTPreparedStage *stage)
{
	const TTSlot *successor = &stage->successor;

	if (stage->canonical_stage != NULL) {
		const TTCommitStage *canonical = stage->canonical_stage;
		xl_undo_tt_identity_v2 identity = { 0 };

		if (!canonical->armed || !canonical->tt_v2)
			ereport(PANIC, (errcode(ERRCODE_INTERNAL_ERROR),
							errmsg("no canonical TT V2 prepared stamp is staged")));
		identity.segment_id = canonical->segment_id;
		identity.segment_generation = canonical->generation.value;
		identity.xid = canonical->successor.xid;
		identity.slot_offset = canonical->slot_offset;
		identity.wrap = canonical->successor.wrap;
		identity.instance = canonical->owner;
		identity.format_version = CLUSTER_UNDO_TT_IDENTITY_V2_VERSION;
		identity.original_full_xid = canonical->successor_v2.original_full_xid;
		if (successor->status == TT_SLOT_COMMITTED)
			(void)cluster_undo_emit_tt_slot_commit_v2(&identity, successor->commit_scn);
		else {
			(void)cluster_undo_emit_tt_slot_abort_v2(&identity);
			if (stage->emit_head)
				(void)cluster_undo_emit_tt_slot_set_head_v2(&identity, successor->first_undo_block);
		}
		return;
	}

	if (successor->status == TT_SLOT_COMMITTED) {
		(void)cluster_undo_emit_tt_slot_commit(stage->owner, stage->segment_id, stage->slot_offset,
											   successor->wrap, successor->xid,
											   successor->commit_scn);
		return;
	}
	(void)cluster_undo_emit_tt_slot_abort(stage->owner, stage->segment_id, stage->slot_offset,
										  successor->wrap, successor->xid);
	if (stage->emit_head)
		(void)cluster_undo_emit_tt_slot_set_head(stage->owner, stage->segment_id,
												 stage->slot_offset, successor->wrap,
												 successor->xid, successor->first_undo_block);
}

/* Critical-section safe: write the staged successor; PANIC on failure (the
 * record is durable and redo restamps the slot). */
static void cluster_tt_slot_durable_prepared_apply_capacity_body(ClusterTTPreparedStage *stage);

void
cluster_tt_slot_durable_prepared_apply(ClusterTTPreparedStage *stage)
{
	bool entered = cluster_undo_capacity_write_scope_begin();

	PG_TRY();
	{
		cluster_tt_slot_durable_prepared_apply_capacity_body(stage);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
}

static void
cluster_tt_slot_durable_prepared_apply_capacity_body(ClusterTTPreparedStage *stage)
{
	cluster_undo_capacity_write_mark();
	if (stage->canonical_stage != NULL) {
		tt_staged_terminal_apply(stage->canonical_stage);
		stage->fd = -1;
		return;
	}
	if (!cluster_undo_smgr_header_writer_write(
			stage->fd, (ClusterUndoPathIntent)stage->intent, stage->segment_id, stage->owner,
			tt_slot_file_offset(stage->slot_offset), (const char *)&stage->successor,
			sizeof(stage->successor)))
		ereport(PANIC,
				(errcode_for_file_access(),
				 errmsg("could not write TT slot %u of undo segment %u for prepared transaction "
						"%u: %m",
						stage->slot_offset, stage->segment_id, stage->successor.xid)));
	if (stage->successor.status == TT_SLOT_COMMITTED)
		cluster_tt_durable_count_commit();
}

/* Never throws: drop the staged binding's descriptor. */
void
cluster_tt_slot_durable_prepared_release(ClusterTTPreparedStage *stage)
{
	if (stage->canonical_stage != NULL) {
		TTCommitStage *canonical = stage->canonical_stage;

		if (canonical->armed)
			cluster_undo_block0_release_reservation(&canonical->pin);
		tt_commit_stage_clear(canonical);
		pfree(canonical);
		stage->canonical_stage = NULL;
		stage->fd = -1;
		return;
	}
	cluster_undo_smgr_header_writer_close(stage->fd);
	stage->fd = -1;
}

/* One synchronous backend call owns this state. The original reserved pin
 * and preopened writer bridge flush exactly as normal TT commit staging does. */
typedef struct TTLiveHeadStage {
	bool busy;
	bool current_held;
	bool pin_locked;
	bool pin_reserved;
	int fd;
	LocalTransactionId lxid;
	PGPROC *proc;
	xl_undo_tt_slot_set_head_operation record;
	UBA expected_head;
	XLogRecPtr pending_lsn;
	const ClusterSemanticAdmissionToken *admission;
	ClusterTTSlotCurrentOwner allocator;
	ClusterUndoBlock0ResolvedRoot root;
	ClusterUndoBlock0Generation generation;
	ClusterUndoBlock0CurrentGuard guard;
	ClusterUndoBlock0Pin pin;
	UndoSegmentHeaderData *resident;
	TTSlot predecessor;
	TTSlot successor;
	bool tt_v2;
	xl_undo_tt_slot_set_head_operation_v2 record_v2;
	TTSlotV2 predecessor_v2;
	TTSlotV2 successor_v2;
} TTLiveHeadStage;

static TTLiveHeadStage tt_live_head_stage = { .fd = -1, .pin = { .slot = -1 } };

static void tt_live_head_fail(int level, const char *stage) pg_attribute_noreturn();

static void
tt_live_head_fail(int level, const char *stage)
{
	ereport(level,
			(errcode(ERRCODE_DATA_CORRUPTED),
			 errmsg("cannot publish canonical savepoint undo head: %s", stage),
			 errhint("Keep the transaction's undo and inspect its canonical TT binding before "
					 "attempting recovery.")));
	pg_unreachable();
}

static bool
tt_live_head_actor_valid(const xl_undo_tt_slot_set_head_operation *record,
						 const ClusterSemanticAdmissionToken *admission)
{
	return cluster_undo_head_operation_valid(record) && cluster_shared_config
		   && cluster_node_id >= 0 && record->head.instance == (uint32)cluster_node_id + 1
		   && record->operation.canonical_segment_generation != UINT32_MAX && admission != NULL
		   && admission->entered
		   && (admission->side == CLUSTER_SEMANTIC_SOURCE_SIDE
			   || admission->side == CLUSTER_SEMANTIC_TARGET_SIDE)
		   && MyProc != NULL && LocalTransactionIdIsValid(MyProc->lxid) && CritSectionCount == 0
		   && !tt_live_head_stage.busy && !tt_commit_stage.armed;
}

static bool
tt_live_head_input_valid(const xl_undo_tt_slot_set_head_operation *record, UBA expected_head,
						 XLogRecPtr pending_lsn, const ClusterSemanticAdmissionToken *admission)
{
	UndoRecordHeader owner = { 0 };

	if (!tt_live_head_actor_valid(record, admission) || XLogRecPtrIsInvalid(pending_lsn))
		return false;
	owner.origin_node_id = record->head.instance - 1;
	owner.tt_slot_id = record->head.slot_offset + 1;
	return cluster_undo_rollback_address_valid(&owner, expected_head, true);
}

static void
tt_live_head_begin(TTLiveHeadStage *stage, const xl_undo_tt_slot_set_head_operation *record,
				   const ClusterSemanticAdmissionToken *admission)
{
	stage->busy = true;
	stage->record = *record;
	stage->admission = admission;
	stage->lxid = MyProc->lxid;
	stage->proc = MyProc;
	stage->allocator.segment_id = record->head.segment_id;
	stage->allocator.xid = record->head.xid;
	stage->allocator.slot_offset = record->head.slot_offset;
	stage->allocator.wrap = record->head.wrap;
	stage->allocator.status = CTS_ACTIVE;
}

static bool
tt_live_head_resolve(TTLiveHeadStage *stage, ClusterUndoBlock0ResolvedRoot *root)
{
	const xl_undo_tt_slot_set_head *head = &stage->record.head;

	memset(root, 0, sizeof(*root));
	return stage->admission->side == CLUSTER_SEMANTIC_TARGET_SIDE
			   ? cluster_semantic_activation_resolve_shared_undo_root(
					 stage->admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, head->instance,
					 head->segment_id, root)
			   : cluster_semantic_activation_resolve_shared_undo_root_live_owner_source(
					 stage->admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, head->instance,
					 head->segment_id, root);
}

static void
tt_live_head_acquire(TTLiveHeadStage *stage)
{
	ClusterUndoBlock0LogicalKey key = { 0 };
	ClusterUndoBlock0Result failure = CLUSTER_UNDO_BLOCK0_AUTHORITY_DENIED;
	ClusterUndoBlock0CurrentStep step;

	key.segment_id = stage->record.head.segment_id;
	key.owner_instance = stage->record.head.instance;
	if (!tt_allocator_corroborates_or_rolled_away(&stage->allocator)
		|| !tt_live_head_resolve(stage, &stage->root))
		tt_live_head_fail(ERROR, "local owner or shared root is unavailable");
	step
		= stage->admission->side == CLUSTER_SEMANTIC_TARGET_SIDE
			  ? cluster_undo_block0_current_acquire_begin_live_owner_target(
					&key, cluster_ges_request_timeout_ms, stage->admission, &stage->guard, &failure)
			  : cluster_undo_block0_current_acquire_begin_live_owner_source(
					&key, cluster_ges_request_timeout_ms, stage->admission, &stage->guard,
					&failure);
	if (step == CLUSTER_UNDO_BLOCK0_CURRENT_FAILED)
		tt_live_head_fail(ERROR, "block-zero current authority is unavailable");
	stage->current_held = true;
	while (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING) {
		CHECK_FOR_INTERRUPTS();
		step = cluster_undo_block0_current_acquire_poll(&stage->guard, &failure);
		if (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING
			&& !cluster_undo_block0_current_wait_reply(&stage->guard,
													   CLUSTER_UNDO_BLOCK0_WAIT_TT_ACTIVE_ACQUIRE))
			pg_usleep(1000L);
	}
	if (step != CLUSTER_UNDO_BLOCK0_CURRENT_HELD
		|| !tt_allocator_corroborates_or_rolled_away(&stage->allocator))
		tt_live_head_fail(ERROR, "block-zero current owner changed");
	if (cluster_undo_block0_current_sample_generation_exclusive(&stage->guard, &stage->root,
																&stage->generation)
			!= CLUSTER_UNDO_BLOCK0_OK
		|| !stage->generation.known
		|| stage->generation.value != stage->record.operation.canonical_segment_generation)
		tt_live_head_fail(ERROR, "canonical generation is unavailable");
	if (cluster_undo_block0_current_pin_exclusive(&stage->guard, &stage->root, &stage->generation,
												  &stage->pin, (char **)&stage->resident)
		!= CLUSTER_UNDO_BLOCK0_OK)
		tt_live_head_fail(ERROR, "canonical content is unavailable");
	stage->pin_locked = true;
	if (stage->resident == NULL)
		tt_live_head_fail(ERROR, "canonical content is absent");
}

static bool
tt_live_head_header_matches(TTLiveHeadStage *stage, const UndoSegmentHeaderData *header)
{
	const xl_undo_tt_slot_set_head *head = &stage->record.head;

	if (header == NULL)
		return false;
	if (stage->tt_v2) {
		if (!UndoSegmentHeaderV2_identity_matches((const char *)header, BLCKSZ,
												 head->segment_id, head->instance))
			return false;
	} else if (!tt_legacy_layout_matches(header->_pad_57))
		return false;
	return header->segment_id == head->segment_id
		   && header->owner_instance == head->instance
		   && header->tt_slots_count == TT_SLOTS_PER_SEGMENT
		   && (stage->tt_v2 ? ((const UndoSegmentHeaderDataV2 *)header)->wrap_count
							: header->wrap_count) == stage->generation.value
		   && cluster_undo_segment_header_integrity(header) == CLUSTER_UNDO_HEADER_VALID;
}

/* Only the original protected slot supplies FullXid. The public legacy
 * request contributes the operation identity to compare, never a TT40 write. */
static bool
tt_live_head_predecessor_matches(const TTLiveHeadStage *stage)
{
	uint16 offset = stage->record.head.slot_offset;

	if (stage->tt_v2) {
		const UndoSegmentHeaderDataV2 *header = (const UndoSegmentHeaderDataV2 *)stage->resident;

		return memcmp(&header->tt_slots[offset], &stage->predecessor_v2,
					  sizeof(TTSlotV2)) == 0;
	}
	return memcmp(&stage->resident->tt_slots[offset], &stage->predecessor,
				  sizeof(TTSlot)) == 0;
}

static void
tt_live_head_snapshot(TTLiveHeadStage *stage, bool sampling)
{
	PGAlignedBlock disk;
	const UndoSegmentHeaderData *header = (const UndoSegmentHeaderData *)disk.data;
	const xl_undo_tt_slot_set_head *head = &stage->record.head;
	ClusterUndoHeadOperationDecision decision;
	UndoRecordHeader owner = { 0 };
	bool read_ok;

	cluster_tt_durable_io_wait_start();
	read_ok = cluster_undo_smgr_read_block(stage->root.intent, head->segment_id, head->instance, 0,
										   disk.data);
	cluster_tt_durable_io_wait_end();
	if (!read_ok)
		tt_live_head_fail(ERROR, "canonical disk predecessor is unavailable");
	stage->tt_v2 = (uint8)header->_pad_57[0] == CLUSTER_UNDO_TT_LAYOUT_V2;
	if (!tt_live_head_header_matches(stage, header)
		|| !tt_live_head_header_matches(stage, stage->resident))
		tt_live_head_fail(ERROR, "canonical disk and resident framing differ");
	if (stage->tt_v2) {
		const UndoSegmentHeaderDataV2 *v2 = (const UndoSegmentHeaderDataV2 *)header;
		xl_undo_tt_identity_v2 *identity = &stage->record_v2.head.identity;

		if (memcmp(disk.data, stage->resident, BLCKSZ) != 0)
			tt_live_head_fail(ERROR, "canonical TT40 disk and resident page differ");
		stage->predecessor_v2 = v2->tt_slots[head->slot_offset];
		memcpy(&stage->predecessor, &stage->predecessor_v2, sizeof(TTSlot));
		identity->segment_id = head->segment_id;
		identity->segment_generation = stage->generation.value;
		identity->xid = head->xid;
		identity->slot_offset = head->slot_offset;
		identity->wrap = head->wrap;
		identity->instance = head->instance;
		identity->format_version = CLUSTER_UNDO_TT_IDENTITY_V2_VERSION;
		identity->flags = CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG;
		identity->original_full_xid = stage->predecessor_v2.original_full_xid;
		stage->record_v2.head.first_undo_block = head->first_undo_block;
		stage->record_v2.operation = stage->record.operation;
		decision = cluster_undo_head_operation_v2_decide(stage->generation.value,
			&stage->predecessor_v2, &stage->record_v2);
	} else {
		stage->predecessor = header->tt_slots[head->slot_offset];
		if (!tt_live_head_predecessor_matches(stage))
			tt_live_head_fail(ERROR, "canonical disk and resident predecessor differ");
		decision = cluster_undo_head_operation_decide(stage->generation.value,
			&stage->predecessor, &stage->record);
	}
	owner.origin_node_id = head->instance - 1;
	owner.tt_slot_id = head->slot_offset + 1;
	if ((decision != CLUSTER_UNDO_HEAD_OPERATION_APPLY
		 && decision != CLUSTER_UNDO_HEAD_OPERATION_ALREADY)
		|| !cluster_undo_rollback_address_valid(&owner, stage->predecessor.first_undo_block, true)
		|| (!sampling
			&& !cluster_undo_record_uba_equal(stage->expected_head,
											  stage->predecessor.first_undo_block)))
		tt_live_head_fail(ERROR, "canonical ACTIVE retained head is not exact");
	stage->successor = stage->predecessor;
	stage->successor.first_undo_block = head->first_undo_block;
	if (stage->tt_v2) {
		stage->successor_v2 = stage->predecessor_v2;
		stage->successor_v2.first_undo_block = head->first_undo_block;
	}
}

static bool
tt_live_head_recheck(TTLiveHeadStage *stage)
{
	ClusterUndoBlock0ResolvedRoot final_root;

	return tt_live_head_resolve(stage, &final_root)
		   && cluster_undo_block0_root_matches(&stage->root, &final_root) && MyProc == stage->proc
		   && MyProc->lxid == stage->lxid
		   && cluster_semantic_activation_modifier_recheck(stage->admission, true)
		   && cluster_undo_block0_current_recheck_exclusive(&stage->guard) == CLUSTER_UNDO_BLOCK0_OK
		   && tt_allocator_corroborates_or_rolled_away(&stage->allocator)
		   && tt_live_head_header_matches(stage, stage->resident)
		   && tt_live_head_predecessor_matches(stage);
}

static void
tt_live_head_prepare(TTLiveHeadStage *stage)
{
	const xl_undo_tt_slot_set_head *head = &stage->record.head;

	tt_live_head_acquire(stage);
	tt_live_head_snapshot(stage, false);
	if (!tt_live_head_recheck(stage))
		tt_live_head_fail(ERROR, "canonical authority changed before head WAL");
	stage->fd = cluster_undo_smgr_header_writer_open(stage->root.intent, head->segment_id,
													 head->instance);
	if (stage->fd < 0)
		tt_live_head_fail(ERROR, "canonical header writer is unavailable");
	cluster_undo_block0_pin_downgrade(&stage->pin);
	stage->pin_locked = false;
	stage->pin_reserved = true;
	cluster_undo_block0_current_cancel(&stage->guard);
	stage->current_held = false;
}

static void
tt_live_head_apply(TTLiveHeadStage *stage, XLogRecPtr cut)
{
	ClusterUndoBlock0ResolvedRoot final_root;
	const xl_undo_tt_slot_set_head *head = &stage->record.head;
	char *page = NULL;
	bool write_ok;

	if (MyProc != stage->proc || MyProc->lxid != stage->lxid || CritSectionCount == 0
		|| (MyProc->delayChkptFlags & DELAY_CHKPT_START) == 0 || GetFlushRecPtr(NULL) < cut
		|| !tt_live_head_resolve(stage, &final_root)
		|| !cluster_undo_block0_root_matches(&stage->root, &final_root)
		|| !cluster_semantic_activation_modifier_recheck(stage->admission, true))
		tt_live_head_fail(PANIC, "head WAL flush or publication authority is unproven");
	if (cluster_undo_block0_lock_content(&stage->pin, &stage->generation,
										 CLUSTER_UNDO_BLOCK0_EXCLUSIVE, &page)
			!= CLUSTER_UNDO_BLOCK0_OK
		|| page == NULL)
		tt_live_head_fail(PANIC, "reserved canonical content is unavailable after head WAL");
	stage->pin_reserved = false;
	stage->pin_locked = true;
	stage->resident = (UndoSegmentHeaderData *)page;
	if (!tt_live_head_header_matches(stage, stage->resident)
		|| !tt_live_head_predecessor_matches(stage))
		tt_live_head_fail(PANIC, "canonical predecessor changed after head WAL");
	if (memcmp(&stage->predecessor, &stage->successor, sizeof(TTSlot)) == 0)
		return;
	if (stage->tt_v2) {
		PGAlignedBlock image;
		UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)image.data;

		/* Merge into the current protected page: other slots may have made
		 * progress while this original reserved pin bridged the WAL flush. */
		memcpy(image.data, stage->resident, BLCKSZ);
		header->tt_slots[head->slot_offset] = stage->successor_v2;
		if (!cluster_undo_segment_header_seal(image.data))
			tt_live_head_fail(PANIC, "canonical TT40 head image cannot be sealed");
		cluster_tt_durable_io_wait_start();
		write_ok = cluster_undo_smgr_header_writer_write(stage->fd, stage->root.intent,
			head->segment_id, head->instance, 0, image.data, BLCKSZ);
		cluster_tt_durable_io_wait_end();
		if (!write_ok)
			tt_live_head_fail(PANIC, "canonical TT40 head write failed after head WAL");
		memcpy(stage->resident, image.data, BLCKSZ);
	} else {
		cluster_tt_durable_io_wait_start();
		write_ok = cluster_undo_smgr_header_writer_write(
			stage->fd, stage->root.intent, head->segment_id, head->instance,
			tt_slot_file_offset(head->slot_offset), (const char *)&stage->successor, sizeof(TTSlot));
		cluster_tt_durable_io_wait_end();
		if (!write_ok)
			tt_live_head_fail(PANIC, "canonical head write failed after head WAL");
		tt_slot_install_resident(stage->resident, head->slot_offset, &stage->successor);
	}
}

static void
tt_live_head_release(TTLiveHeadStage *stage)
{
	if (stage->pin_locked)
		cluster_undo_block0_unpin(&stage->pin);
	else if (stage->pin_reserved)
		cluster_undo_block0_release_reservation(&stage->pin);
	if (stage->current_held)
		cluster_undo_block0_current_cancel(&stage->guard);
	cluster_undo_smgr_header_writer_close(stage->fd);
	memset(stage, 0, sizeof(*stage));
	stage->fd = -1;
	stage->pin.slot = -1;
}

/* Spec: 2026-10-26-pre2-p013-full-savepoint-design.md.
 * Observe the canonical predecessor without creating publication authority.
 * Its consumer must still prove retained ancestry and exact head publication. */
bool
cluster_tt_slot_durable_sample_operation_head(const xl_undo_tt_slot_set_head_operation *record,
											  const ClusterSemanticAdmissionToken *admission,
											  UBA *out)
{
	TTLiveHeadStage *stage = &tt_live_head_stage;
	UBA sampled;

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (!tt_live_head_actor_valid(record, admission))
		tt_live_head_fail(ERROR, "invalid local head sample request");
	tt_live_head_begin(stage, record, admission);
	PG_TRY();
	{
		tt_live_head_acquire(stage);
		tt_live_head_snapshot(stage, true);
		if (!tt_live_head_recheck(stage))
			tt_live_head_fail(ERROR, "canonical authority changed before head sample return");
		sampled = stage->predecessor.first_undo_block;
	}
	PG_FINALLY();
	{
		tt_live_head_release(stage);
	}
	PG_END_TRY();
	*out = sampled;
	return true;
}

XLogRecPtr
cluster_tt_slot_durable_publish_operation_head(const xl_undo_tt_slot_set_head_operation *record,
											   UBA expected_head, XLogRecPtr pending_lsn,
											   const ClusterSemanticAdmissionToken *admission)
{
	TTLiveHeadStage *stage = &tt_live_head_stage;
	PGPROC *proc = MyProc;
	volatile XLogRecPtr cut = InvalidXLogRecPtr;
	uint32 saved_critical = CritSectionCount;
	int saved_flags;

	if (!tt_live_head_input_valid(record, expected_head, pending_lsn, admission))
		tt_live_head_fail(ERROR, "invalid local publication request");
	saved_flags = proc->delayChkptFlags;
	tt_live_head_begin(stage, record, admission);
	stage->expected_head = expected_head;
	stage->pending_lsn = pending_lsn;
	PG_TRY();
	{
		tt_live_head_prepare(stage);
		START_CRIT_SECTION();
		proc->delayChkptFlags |= DELAY_CHKPT_START;
		cut = stage->tt_v2
			? cluster_undo_emit_tt_slot_set_head_operation_v2(&stage->record_v2)
			: cluster_undo_emit_tt_slot_set_head_operation(&stage->record);
		if (XLogRecPtrIsInvalid(cut) || cut <= stage->pending_lsn)
			tt_live_head_fail(PANIC, "head WAL does not follow the installed PENDING control");
		XLogFlush(cut);
		tt_live_head_apply(stage, cut);
		END_CRIT_SECTION();
	}
	PG_FINALLY();
	{
		proc->delayChkptFlags = saved_flags;
		CritSectionCount = saved_critical;
		tt_live_head_release(stage);
	}
	PG_END_TRY();
	return (XLogRecPtr)cut;
}


/*
 * stage == NULL applies (apply_transition) or only verifies the transition
 * under the current authority. stage != NULL keeps a verified transition
 * staged without writing; only prepared finish can stage ABORT plus its
 * captured head. Normal commit and abort pass no prepared head.
 */
static uint8
tt_slot_durable_terminal_exact(uint32 segment_id, uint32 segment_generation, uint16 slot_offset,
							   TransactionId xid, uint16 wrap, uint8 terminal_status,
							   SCN terminal_scn, bool apply_transition,
							   const ClusterSemanticAdmissionToken *admission, TTCommitStage *stage,
							   TTSlot *successor_out, const xl_undo_tt_identity_v2 *expected_identity,
							   xl_undo_tt_identity_v2 *identity_out, const UBA *prepared_head)
{
	uint8 owner = tt_owner_instance_for_segment(segment_id);
	ClusterTTSlotCurrentOwner expected_owner;
	ClusterUndoBlock0LogicalKey key;
	ClusterUndoBlock0ResolvedRoot root;
	ClusterUndoBlock0ResolvedRoot final_root;
	ClusterUndoBlock0Generation generation = { false, 0 };
	ClusterUndoBlock0CurrentGuard guard = { 0 };
	ClusterUndoBlock0Pin local_pin;
	ClusterUndoBlock0Pin *pin = stage != NULL ? &stage->pin : &local_pin;
	ClusterUndoBlock0CurrentStep step;
	ClusterUndoBlock0Result result = CLUSTER_UNDO_BLOCK0_AUTHORITY_DENIED;
	ClusterUndoBlock0Result current_failure = CLUSTER_UNDO_BLOCK0_AUTHORITY_DENIED;
	const ClusterGesTimeoutDetail *ges_failure;
	PGAlignedBlock disk_block;
	UndoSegmentHeaderData *disk_header = (UndoSegmentHeaderData *)disk_block.data;
	UndoSegmentHeaderData *resident_header = NULL;
	ClusterTTTerminalTransitionDecision decision;
	TTSlot predecessor;
	TTSlot successor;
	TTSlot final_expected;
	TTSlotV2 predecessor_v2 = { 0 }, successor_v2 = { 0 };
	UndoSegmentHeaderDataV2 *disk_v2 = (UndoSegmentHeaderDataV2 *)disk_block.data;
	UndoSegmentHeaderDataV2 *resident_v2;
	static const uint8 legacy_reserved[7] = { 0 };
	bool tt_v2;
	bool root_available;
	volatile bool current_active = false;
	volatile bool pin_held = false;
	bool target_side;

	Assert(slot_offset < TT_SLOTS_PER_SEGMENT);
	Assert(TransactionIdIsValid(xid));
	Assert((terminal_status == TT_SLOT_COMMITTED) == SCN_VALID(terminal_scn));
	if (admission == NULL || successor_out == NULL || !admission->entered
		|| slot_offset >= TT_SLOTS_PER_SEGMENT || !TransactionIdIsNormal(xid)
		|| wrap == TT_WRAP_INVALID || terminal_scn == UINT64_MAX
		|| segment_generation == UINT32_MAX
		|| (terminal_status != TT_SLOT_COMMITTED && terminal_status != TT_SLOT_ABORTED)
		|| (stage != NULL
			&& (stage->armed || apply_transition
				|| (terminal_status != TT_SLOT_COMMITTED && prepared_head == NULL)))
		|| (admission->side != CLUSTER_SEMANTIC_SOURCE_SIDE
			&& admission->side != CLUSTER_SEMANTIC_TARGET_SIDE)
		|| cluster_node_id < 0 || owner != (uint8)(cluster_node_id + 1))
		ereport(ERROR,
				(errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
				 errmsg("cannot commit a transaction without local undo block-zero authority")));

	key.segment_id = segment_id;
	key.owner_instance = owner;
	memset(&expected_owner, 0, sizeof(expected_owner));
	expected_owner.segment_id = segment_id;
	expected_owner.xid = xid;
	expected_owner.slot_offset = slot_offset;
	expected_owner.wrap = wrap;
	expected_owner.status = CTS_ACTIVE;
	expected_owner.commit_scn = InvalidScn;
	memset(&root, 0, sizeof(root));
	memset(&final_root, 0, sizeof(final_root));
	memset(pin, 0, sizeof(*pin));
	pin->slot = -1;
	target_side = admission->side == CLUSTER_SEMANTIC_TARGET_SIDE;
	root_available
		= target_side ? cluster_semantic_activation_resolve_shared_undo_root(
							admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner, segment_id, &root)
					  : cluster_semantic_activation_resolve_shared_undo_root_live_owner_source(
							admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner, segment_id, &root);
	if (!tt_allocator_corroborates_or_rolled_away(&expected_owner))
		ereport(ERROR, (errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
						errmsg("cannot commit a transaction: allocator identity is not exact")));

	step = target_side
			   ? cluster_undo_block0_current_acquire_begin_live_owner_target(
					 &key, cluster_ges_request_timeout_ms, admission, &guard, &current_failure)
			   : cluster_undo_block0_current_acquire_begin_live_owner_source(
					 &key, cluster_ges_request_timeout_ms, admission, &guard, &current_failure);
	if (step == CLUSTER_UNDO_BLOCK0_CURRENT_FAILED) {
		ges_failure = cluster_ges_timeout_detail_get();
		ereport(
			ERROR,
			(errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
			 errmsg(
				 "cannot commit a transaction: undo block-zero current authority is unavailable"),
			 errdetail("PGRAC_FAMILY=BLOCK0_CURRENT PGRAC_REASON=CALLER_CAUSE_UNPROVEN "
					   "PGRAC_NODE=%d PGRAC_ATTEMPT=0 "
					   "segment=%u result=%d source=%s master=%d attempts=%d",
					   cluster_node_id, segment_id, (int)current_failure,
					   cluster_ges_timeout_src_text(ges_failure->source), ges_failure->master_node,
					   ges_failure->attempts)));
	}
	current_active = true;

	/*
	 * spec-3.18 D4.1 (normal commit): no standalone 0x30.  The caller
	 * (cluster_tt_local_precommit_durable_finish) folds an equivalent
	 * xl_xact_tt_commit delta into the commit record and redo re-stamps via
	 * cluster_tt_durable_redo_stamp_slot() from xact_redo_commit.  The commit
	 * path only stages here; the versioned slot is written after the commit record
	 * is flushed (cluster_tt_slot_durable_commit_apply).  Returns the owner
	 * instance so the caller can fill the delta's path-resolution field.
	 */
	PG_TRY();
	{
		while (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING) {
			CHECK_FOR_INTERRUPTS();
			step = cluster_undo_block0_current_acquire_poll(&guard, &current_failure);
			if (step == CLUSTER_UNDO_BLOCK0_CURRENT_PENDING
				&& !cluster_undo_block0_current_wait_reply(
					&guard, CLUSTER_UNDO_BLOCK0_WAIT_TT_COMMIT_ACQUIRE))
				pg_usleep(1000L);
		}
		if (step != CLUSTER_UNDO_BLOCK0_CURRENT_HELD || !root_available)
			ereport(
				ERROR,
				(errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
				 errmsg("cannot commit a transaction: undo block-zero current acquisition failed"),
				 errdetail("PGRAC_FAMILY=BLOCK0_CURRENT PGRAC_REASON=CALLER_CAUSE_UNPROVEN "
						   "PGRAC_NODE=%d PGRAC_ATTEMPT=0 "
						   "segment=%u result=%d",
						   cluster_node_id, segment_id, (int)current_failure)));

		result
			= cluster_undo_block0_current_sample_generation_exclusive(&guard, &root, &generation);
		if (result != CLUSTER_UNDO_BLOCK0_OK || !generation.known
			|| generation.value != segment_generation)
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
							errmsg("cannot commit a transaction: canonical generation changed")));
		result = cluster_undo_block0_current_pin_exclusive(&guard, &root, &generation, pin,
														   (char **)&resident_header);
		if (result != CLUSTER_UNDO_BLOCK0_OK || resident_header == NULL)
			ereport(
				ERROR,
				(errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
				 errmsg(
					 "cannot commit a transaction: canonical block-zero content is unavailable")));
		pin_held = true;

		cluster_tt_durable_io_wait_start();
		if (!cluster_undo_smgr_read_block(root.intent, segment_id, owner, 0, disk_block.data)) {
			cluster_tt_durable_io_wait_end();
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("cannot read canonical TT block zero for commit")));
		}
		cluster_tt_durable_io_wait_end();
		tt_v2 = (uint8)disk_block.data[57] == CLUSTER_UNDO_TT_LAYOUT_V2;
		resident_v2 = (UndoSegmentHeaderDataV2 *)resident_header;
		/* Dispatch framing before indexing a slot: V1 and V2 have different
		 * strides. Only the canonical protected page supplies FullXid. */
		if (tt_v2) {
			if (!UndoSegmentHeaderV2_identity_matches(disk_block.data, BLCKSZ, segment_id, owner)
				|| disk_v2->wrap_count != segment_generation
				|| disk_v2->pd_checksum != pg_checksum_page(disk_block.data, 0)
				|| memcmp(disk_block.data, resident_header, BLCKSZ) != 0)
				ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("canonical TT V2 terminal identity or page mismatch")));
			predecessor_v2 = disk_v2->tt_slots[slot_offset];
			if (!TransactionIdIsNormal(predecessor_v2.xid)
				|| predecessor_v2.original_full_xid == UINT64_MAX
				|| (TransactionId)predecessor_v2.original_full_xid != predecessor_v2.xid
				|| (predecessor_v2.flags & ~TT_SLOT_FLAGS_KNOWN) != 0
				|| predecessor_v2.commit_scn == UINT64_MAX
				|| (expected_identity != NULL
					&& (expected_identity->format_version != CLUSTER_UNDO_TT_IDENTITY_V2_VERSION
						|| predecessor_v2.original_full_xid != expected_identity->original_full_xid)))
				ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("canonical TT V2 terminal FullXid is not exact")));
			memcpy(&predecessor, &predecessor_v2, sizeof(predecessor));
		} else {
			if ((expected_identity != NULL && expected_identity->format_version != 0)
				|| memcmp(disk_header->_pad_57, legacy_reserved, sizeof(legacy_reserved)) != 0
				|| disk_header->segment_id != segment_id || disk_header->owner_instance != owner
				|| disk_header->tt_slots_count != TT_SLOTS_PER_SEGMENT
				|| disk_header->wrap_count != segment_generation
				|| resident_header->segment_id != disk_header->segment_id
				|| resident_header->owner_instance != disk_header->owner_instance
				|| resident_header->tt_slots_count != disk_header->tt_slots_count
				|| resident_header->wrap_count != disk_header->wrap_count
				|| memcmp(resident_header->_pad_57, legacy_reserved, sizeof(legacy_reserved)) != 0
				|| memcmp(&resident_header->tt_slots[slot_offset], &disk_header->tt_slots[slot_offset],
						  sizeof(TTSlot)) != 0)
				ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("canonical TT commit identity or generation mismatch")));
			predecessor = disk_header->tt_slots[slot_offset];
		}

		/* Repeated prepared ABORT may already carry precisely its PREPARE
		 * head. Normalize only that private decision input; retain all 40B of
		 * the actual predecessor for the final content-X comparison. */
		final_expected = predecessor;
		if (prepared_head != NULL && terminal_status == TT_SLOT_ABORTED
			&& predecessor.status == TT_SLOT_ABORTED
			&& (UBA_is_invalid(predecessor.first_undo_block)
				|| predecessor.flags == TT_FLAGS_RESERVED)
			&& memcmp(&predecessor.first_undo_block, prepared_head, sizeof(UBA)) == 0)
			final_expected.first_undo_block = InvalidUbaVal;
		/* PREPARE owns an explicit head contract; a retained top-level
		 * chain must not turn a conflicting prepared replay idempotent. */
		decision = prepared_head != NULL
			? cluster_tt_terminal_transition_decide(
				  &final_expected, segment_generation, segment_generation, xid, wrap,
				  terminal_status, terminal_scn)
			: cluster_tt_terminal_retained_transition_decide(
				  &final_expected, segment_generation, segment_generation, segment_id,
				  slot_offset, xid, wrap, terminal_status, terminal_scn);
		if (decision != CLUSTER_TT_TERMINAL_APPLY && decision != CLUSTER_TT_TERMINAL_IDEMPOTENT)
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("canonical TT commit predecessor is not exact")));
		successor = predecessor;
		successor.status = terminal_status;
		successor.flags = TT_FLAGS_RESERVED;
		successor.commit_scn = terminal_scn;
		/* Exact top termination retains its original chain. Only a prepared
		 * abort supplies a different, explicitly captured PREPARE head. */
		if (prepared_head != NULL && terminal_status == TT_SLOT_ABORTED)
			successor.first_undo_block = *prepared_head;
		final_expected = apply_transition ? successor : predecessor;
		if (tt_v2) {
			successor_v2 = predecessor_v2;
			memcpy(&successor_v2, &successor, sizeof(successor));
		}

		memset(&final_root, 0, sizeof(final_root));
		if (!(target_side
				  ? cluster_semantic_activation_resolve_shared_undo_root(
						admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner, segment_id, &final_root)
				  : cluster_semantic_activation_resolve_shared_undo_root_live_owner_source(
						admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner, segment_id,
						&final_root))
			|| !cluster_undo_block0_root_matches(&root, &final_root)
			|| !cluster_semantic_activation_modifier_recheck(admission, true)
			|| cluster_undo_block0_current_recheck_exclusive(&guard) != CLUSTER_UNDO_BLOCK0_OK)
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
							errmsg("canonical TT commit authority drifted before transition")));

		if (apply_transition && decision == CLUSTER_TT_TERMINAL_APPLY) {
			bool written;

			cluster_tt_durable_io_wait_start();
			if (tt_v2) {
				disk_v2->tt_slots[slot_offset] = successor_v2;
				disk_v2->pd_checksum = pg_checksum_page(disk_block.data, 0);
				written = cluster_undo_smgr_write_header_bytes(
					root.intent, segment_id, owner, 0, disk_block.data, BLCKSZ);
			} else
				written = cluster_undo_smgr_write_header_bytes(
					root.intent, segment_id, owner, tt_slot_file_offset(slot_offset),
					(const char *)&successor, sizeof(successor));
			cluster_tt_durable_io_wait_end();
			if (!written)
				ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("cannot write canonical terminal TT slot")));
			if (tt_v2)
				memcpy(resident_header, disk_block.data, BLCKSZ);
			else
				tt_slot_install_resident(resident_header, slot_offset, &successor);
		}

		memset(&final_root, 0, sizeof(final_root));
		if (!(target_side
				  ? cluster_semantic_activation_resolve_shared_undo_root(
						admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner, segment_id, &final_root)
				  : cluster_semantic_activation_resolve_shared_undo_root_live_owner_source(
						admission, CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner, segment_id,
						&final_root))
			|| !cluster_undo_block0_root_matches(&root, &final_root)
			|| !cluster_semantic_activation_modifier_recheck(admission, true)
			|| cluster_undo_block0_current_recheck_exclusive(&guard) != CLUSTER_UNDO_BLOCK0_OK
			|| (tt_v2 ? resident_v2->wrap_count : resident_header->wrap_count) != segment_generation
			|| (tt_v2
				? (!UndoSegmentHeaderV2_identity_matches((const char *)resident_header, BLCKSZ, segment_id, owner)
				   || memcmp(&resident_v2->tt_slots[slot_offset],
							 apply_transition ? &successor_v2 : &predecessor_v2,
							 sizeof(TTSlotV2)) != 0)
				: memcmp(&resident_header->tt_slots[slot_offset], &final_expected, sizeof(successor)) != 0)
			|| !tt_allocator_corroborates_or_rolled_away(&expected_owner))
			ereport(ERROR, (errcode(ERRCODE_CLUSTER_RECONFIG_IN_PROGRESS),
							errmsg("canonical TT commit authority drifted after transition")));

		if (stage != NULL) {
			stage->fd = cluster_undo_smgr_header_writer_open(root.intent, segment_id, owner);
			if (stage->fd < 0)
				ereport(ERROR,
						(errcode_for_file_access(),
						 errmsg("cannot open canonical TT block zero of undo segment %u for commit",
								segment_id),
						 errhint("The transaction was refused before its commit record; retry "
								 "is safe.")));
			cluster_undo_block0_pin_downgrade(pin);
			pin_held = false;
			stage->owner = owner;
			stage->slot_offset = slot_offset;
			stage->segment_id = segment_id;
			stage->generation = generation;
			stage->intent = root.intent;
			stage->tt_v2 = tt_v2;
			stage->predecessor = predecessor;
			stage->predecessor_v2 = predecessor_v2;
			stage->successor_v2 = successor_v2;
			stage->successor = successor;
			if (unlikely(cluster_trace_tx_identity))
				(void)cluster_tt_local_get_published_binding(xid, &stage->trace_binding);
			stage->armed = true;
		}
		if (identity_out != NULL) {
			xl_undo_tt_identity_v2 identity = { 0 };

			if (tt_v2) {
				identity.segment_id = segment_id;
				identity.segment_generation = segment_generation;
				identity.xid = predecessor.xid;
				identity.slot_offset = slot_offset;
				identity.wrap = predecessor.wrap;
				identity.instance = owner;
				identity.format_version = CLUSTER_UNDO_TT_IDENTITY_V2_VERSION;
				identity.original_full_xid = predecessor_v2.original_full_xid;
			}
			*identity_out = identity;
		}
		*successor_out = successor;
	}
	PG_FINALLY();
	{
		if (pin_held) {
			cluster_undo_block0_unpin(pin);
			pin_held = false;
		}
		if (stage != NULL && !stage->armed)
			tt_commit_stage_clear(stage);
		if (current_active) {
			/* This is the existing no-wait owned-resource release path.  In
			 * particular, after successor publication it stages reliable remote
			 * release (or drains a local holder) without an interruptible wait
			 * or an ordinary ERROR after the durable bytes changed. */
			cluster_undo_block0_current_cancel(&guard);
			current_active = false;
		}
	}
	PG_END_TRY();
	return owner;
}

uint8
cluster_tt_slot_durable_commit_stage(uint32 segment_id, uint32 segment_generation,
									 uint16 slot_offset, TransactionId xid, uint16 wrap,
									 SCN commit_scn, const ClusterSemanticAdmissionToken *admission,
									 TTSlot *successor_out)
{
	if (tt_commit_stage.armed)
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("a canonical TT commit stamp is already staged")));
	return tt_slot_durable_terminal_exact(segment_id, segment_generation, slot_offset, xid, wrap,
										  TT_SLOT_COMMITTED, commit_scn, false, admission,
										  &tt_commit_stage, successor_out, NULL, NULL, NULL);
}

bool
cluster_tt_slot_durable_commit_staged(uint32 segment_id, uint16 slot_offset, TransactionId xid,
									  uint16 wrap)
{
	const TTCommitStage *stage = &tt_commit_stage;

	return stage->armed && stage->segment_id == segment_id && stage->slot_offset == slot_offset
		   && stage->successor.xid == xid && stage->successor.wrap == wrap;
}


/* Export only the protected predecessor captured by commit_stage. No raw-XID
 * reconstruction or second current transaction sample is permitted here. */
void
cluster_tt_slot_durable_commit_fold(xl_xact_tt_commit_v2 *out)
{
	const TTCommitStage *stage = &tt_commit_stage;
	xl_xact_tt_commit_v2 fold = { 0 };

	if (out == NULL || !stage->armed)
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("no canonical TT commit identity is staged")));
	fold.delta.segment_id = stage->segment_id;
	fold.delta.segment_generation = stage->generation.value;
	fold.delta.xid = stage->successor.xid;
	fold.delta.slot_offset = stage->slot_offset;
	fold.delta.wrap = stage->successor.wrap;
	fold.delta.instance = stage->owner;
	fold.delta.format_version = stage->tt_v2 ? CLUSTER_XACT_TT_COMMIT_V2_VERSION
											 : CLUSTER_XACT_TT_COMMIT_VERSION;
	fold.delta.commit_scn = stage->successor.commit_scn;
	if (stage->tt_v2)
		fold.original_full_xid = stage->successor_v2.original_full_xid;
	*out = fold;
}

/*
 * Write the staged stamp once its commit record is durable.  The caller is in
 * the commit critical section, after its own XLogFlush, before pg_xact is
 * updated and while it still delays checkpoints: no checkpoint can complete
 * with a redo pointer past the commit record before this write is recorded
 * for that checkpoint's fsync.  Every failure is a PANIC; the commit record is
 * durable and redo restamps the slot.
 */
static void
tt_staged_terminal_apply(TTCommitStage *stage)
{
	UndoSegmentHeaderData *resident;
	char *page = NULL;
	PGAlignedBlock sealed;
	const char *write_bytes;
	uint32 write_offset, write_length;
	bool predecessor_matches;
	bool count_commit = stage->successor.status == TT_SLOT_COMMITTED;

	if (!stage->armed)
		ereport(PANIC, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("no canonical TT terminal stamp is staged")));
	if (cluster_undo_block0_lock_content(&stage->pin, &stage->generation,
										 CLUSTER_UNDO_BLOCK0_EXCLUSIVE, &page)
			!= CLUSTER_UNDO_BLOCK0_OK
		|| page == NULL)
		ereport(PANIC, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("staged canonical TT block zero of undo segment %u is gone",
							   stage->segment_id)));
	resident = (UndoSegmentHeaderData *)page;
	if (stage->tt_v2) {
		UndoSegmentHeaderDataV2 *v2 = (UndoSegmentHeaderDataV2 *)page;
		UndoSegmentHeaderDataV2 *image = (UndoSegmentHeaderDataV2 *)sealed.data;

		predecessor_matches = UndoSegmentHeaderV2_identity_matches(
			page, BLCKSZ, stage->segment_id, stage->owner)
			&& v2->wrap_count == stage->generation.value
			&& v2->pd_checksum == pg_checksum_page(page, 0)
			&& memcmp(&v2->tt_slots[stage->slot_offset], &stage->predecessor_v2,
					  sizeof(TTSlotV2)) == 0;
		/* Other transactions can have stamped their distinct slots since
		 * staging. Seal a private copy of the current page while content-X is held. */
		memcpy(sealed.data, page, BLCKSZ);
		image->tt_slots[stage->slot_offset] = stage->successor_v2;
		image->pd_checksum = pg_checksum_page(sealed.data, 0);
		write_bytes = sealed.data;
		write_offset = 0;
		write_length = BLCKSZ;
	} else {
		static const uint8 legacy_reserved[7] = { 0 };

		predecessor_matches = resident->wrap_count == stage->generation.value
			&& memcmp(resident->_pad_57, legacy_reserved, sizeof(legacy_reserved)) == 0
			&& memcmp(&resident->tt_slots[stage->slot_offset], &stage->predecessor,
					  sizeof(TTSlot)) == 0;
		write_bytes = (const char *)&stage->successor;
		write_offset = tt_slot_file_offset(stage->slot_offset);
		write_length = sizeof(TTSlot);
	}
	if (!predecessor_matches)
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("staged canonical TT predecessor of undo segment %u slot %u "
							   "changed before its commit stamp",
							   stage->segment_id, stage->slot_offset)));
	cluster_undo_capacity_write_mark();
	if (!cluster_undo_smgr_header_writer_write(stage->fd, stage->intent, stage->segment_id,
											   stage->owner, write_offset, write_bytes, write_length))
		ereport(PANIC, (errcode_for_file_access(),
						errmsg("could not write canonical TT commit stamp of undo segment %u: %m",
							   stage->segment_id)));
	if (stage->tt_v2)
		memcpy(page, sealed.data, BLCKSZ);
	else
		tt_slot_install_resident(resident, stage->slot_offset, &stage->successor);
	cluster_undo_block0_unpin(&stage->pin);
	tt_commit_stage_clear(stage);
	if (count_commit)
		cluster_tt_durable_count_commit();
}

static void
cluster_tt_slot_durable_commit_apply_capacity_body(XLogRecPtr commit_end)
{
	TTCommitStage traced = tt_commit_stage;
	if (!tt_commit_stage.armed)
		ereport(PANIC, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("no canonical TT commit stamp is staged for this commit record")));
	if (MyProc == NULL || !LocalTransactionIdIsValid(MyProc->lxid) || CritSectionCount == 0
		|| (MyProc->delayChkptFlags & DELAY_CHKPT_START) == 0)
		ereport(PANIC, (errcode(ERRCODE_INTERNAL_ERROR),
					errmsg("canonical TT commit stamp has no native checkpoint protection")));
	if (XLogRecPtrIsInvalid(commit_end) || GetFlushRecPtr(NULL) < commit_end)
		ereport(PANIC, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("canonical TT commit stamp would precede its commit record"),
						errdetail("commit_end=%X/%X", LSN_FORMAT_ARGS(commit_end))));
	tt_staged_terminal_apply(&tt_commit_stage);
	if (unlikely(cluster_trace_tx_identity))
		cluster_native_itl_trace_terminal(CLNITL_TT_COMMITTED, traced.owner,
			traced.segment_id, traced.generation.value, traced.slot_offset,
			&traced.successor, commit_end, &traced.trace_binding);
}

void
cluster_tt_slot_durable_commit_apply(XLogRecPtr commit_end)
{
	bool entered = cluster_undo_capacity_write_scope_begin();

	PG_TRY();
	{
		cluster_tt_slot_durable_commit_apply_capacity_body(commit_end);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
}

/* The commit failed before its record: nothing was written, so just let go. */
void
cluster_tt_slot_durable_commit_unstage(void)
{
	if (!tt_commit_stage.armed)
		return;
	cluster_undo_block0_release_reservation(&tt_commit_stage.pin);
	tt_commit_stage_clear(&tt_commit_stage);
}

XLogRecPtr
cluster_tt_slot_durable_abort_exact(uint32 segment_id, uint32 segment_generation,
									uint16 slot_offset, TransactionId xid, uint16 wrap,
									const ClusterSemanticAdmissionToken *admission,
									TTSlot *successor_out)
{
	TTSlot prepared_successor;
	xl_undo_tt_identity_v2 identity;
	XLogRecPtr abort_lsn;
	uint8 owner;

	owner = tt_slot_durable_terminal_exact(segment_id, segment_generation, slot_offset, xid, wrap,
										   TT_SLOT_ABORTED, InvalidScn, false, admission, NULL,
										   &prepared_successor, NULL, &identity, NULL);

	/*
	 * The record is inserted outside the block-zero content lock: from its
	 * insert until the stamp is written and noted, checkpoints wait
	 * (cluster_undo_smgr.h), or one whose redo point passed the record could
	 * sync headers before the write.
	 */
	Assert((MyProc->delayChkptFlags & DELAY_CHKPT_START) == 0);
	MyProc->delayChkptFlags |= DELAY_CHKPT_START;
	PG_TRY();
	{
		abort_lsn = identity.format_version == CLUSTER_UNDO_TT_IDENTITY_V2_VERSION
			? cluster_undo_emit_tt_slot_abort_v2(&identity)
			: cluster_undo_emit_tt_slot_abort_exact(owner, segment_id, segment_generation,
													 slot_offset, wrap, xid);
		XLogFlush(abort_lsn);
		(void)tt_slot_durable_terminal_exact(segment_id, segment_generation, slot_offset, xid, wrap,
											 TT_SLOT_ABORTED, InvalidScn, true, admission, NULL,
											 successor_out, &identity, NULL, NULL);
	}
	PG_FINALLY();
	{
		MyProc->delayChkptFlags &= ~DELAY_CHKPT_START;
	}
	PG_END_TRY();
	if (unlikely(cluster_trace_tx_identity)) {
		ClusterCanonicalTxnBinding trace_binding;
		(void)cluster_tt_local_get_published_binding(xid, &trace_binding);
		cluster_native_itl_trace_terminal(CLNITL_TT_ABORTED, owner,
			segment_id, segment_generation, slot_offset, successor_out, abort_lsn,
			&trace_binding);
	}
	return abort_lsn;
}


/* The original nonshared pre-open scanner owns selected_base. The content-X
 * guard below compares the complete durable predecessor before WAL and again
 * before the whole-page write. No receiver epoch or shared proof is invented. */
XLogRecPtr
cluster_tt_slot_durable_abort_startup_local(const ClusterTTStartupLocalContext *context,
										 uint32 segment_id, uint16 slot_offset,
										 char selected_base[BLCKSZ])
{
	ClusterUndoBlock0LogicalKey logical;
	ClusterUndoBlock0RecoveryGuard guard;
	PGAlignedBlock before;
	PGAlignedBlock successor;
	UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)successor.data;
	TTSlotV2 *slot;
	xl_undo_tt_identity_v2 identity = {0};
	XLogRecPtr abort_lsn = InvalidXLogRecPtr;
	bool is_v2;

	logical.segment_id = segment_id;
	logical.owner_instance = tt_owner_instance_for_segment(segment_id);
	if (!cluster_tt_startup_local_context_valid(context, logical.owner_instance)
		|| selected_base == NULL || slot_offset >= TT_SLOTS_PER_SEGMENT || MyProc == NULL
		|| (MyProc->delayChkptFlags & DELAY_CHKPT_START) != 0
		|| !durable_scan_header_valid(selected_base, segment_id, logical.owner_instance, &is_v2)
		|| !is_v2 || ((UndoSegmentHeaderDataV2 *)selected_base)->wrap_count == UINT32_MAX
		|| cluster_undo_segment_header_integrity(selected_base) != CLUSTER_UNDO_HEADER_VALID
		|| ((UndoSegmentHeaderDataV2 *)selected_base)->tt_slots[slot_offset].status != TT_SLOT_ACTIVE)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("TT40 startup ABORT requires an exact local ACTIVE base")));

	memset(&guard, 0, sizeof(guard));
	guard.slot = -1;
	PG_TRY();
	{
		ClusterUndoBlock0Result result = cluster_undo_block0_startup_local_begin(
			context, &logical, selected_base, &guard, before.data);

		if (result != CLUSTER_UNDO_BLOCK0_OK)
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("TT40 startup ABORT predecessor refused: %d", (int)result)));
		memcpy(successor.data, before.data, BLCKSZ);
		slot = &header->tt_slots[slot_offset];
		identity.segment_id = segment_id;
		identity.segment_generation = header->wrap_count;
		identity.xid = slot->xid;
		identity.slot_offset = slot_offset;
		identity.wrap = slot->wrap;
		identity.instance = logical.owner_instance;
		identity.format_version = CLUSTER_UNDO_TT_IDENTITY_V2_VERSION;
		identity.original_full_xid = slot->original_full_xid;
		slot->status = TT_SLOT_ABORTED;
		slot->flags = TT_FLAGS_RESERVED;
		slot->commit_scn = InvalidScn;
		slot->first_undo_block = InvalidUbaVal;
		if (!cluster_undo_segment_header_seal(successor.data))
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("cannot seal TT40 startup ABORT")));
		MyProc->delayChkptFlags |= DELAY_CHKPT_START;
		abort_lsn = cluster_undo_emit_tt_slot_abort_v2(&identity);
		cluster_undo_block0_startup_local_finish(&guard, before.data, successor.data, abort_lsn);
		memcpy(selected_base, successor.data, BLCKSZ);
	}
	PG_FINALLY();
	{
		MyProc->delayChkptFlags &= ~DELAY_CHKPT_START;
		cluster_undo_block0_recovery_private_abort(&guard);
	}
	PG_END_TRY();
	return abort_lsn;
}

/*
 * cluster_tt_slot_durable_abort -- spec-3.15 D5 (crash-left ACTIVE resolution).
 *
 *	WAL 0x31 first, then the 32B targeted RMW stamping
 *	TT_SLOT_ABORTED with xid/wrap preserved and commit_scn cleared (V-2:
 *	identity must survive so by-exact-key lookups resolve ABORTED instead
 *	of missing into 53R97).
 */
void
cluster_tt_slot_durable_abort(uint32 segment_id, uint16 slot_offset, TransactionId xid, uint16 wrap)
{
	uint8 owner = tt_owner_instance_for_segment(segment_id);
	uint32 off = tt_slot_file_offset(slot_offset);
	TTSlot slot;

	/* This legacy raw-xid writer clears the undo head and has no exact
	 * generation, top/base, or recovery-source proof. Shared recovery must
	 * use the qualified typed transition, never this local compatibility path. */
	if (cluster_shared_config)
		ereport(
			ERROR,
			(errcode(ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED),
			 errmsg("legacy TT abort cannot supply shared recovery proof"),
			 errhint("Preserve the original DATA and WAL for exact shared transaction recovery.")));
	Assert(slot_offset < TT_SLOTS_PER_SEGMENT);
	Assert(TransactionIdIsValid(xid));

	(void)cluster_undo_emit_tt_slot_abort(owner, segment_id, slot_offset, wrap, xid);

	cluster_tt_durable_io_wait_start();

	if (!cluster_undo_smgr_read_header_bytes(cluster_undo_recovery_intent_for_owner(owner),
											 segment_id, owner, off, (char *)&slot, sizeof(slot))) {
		cluster_tt_durable_io_wait_end();
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cluster durable TT: cannot read slot %u of undo segment %u",
							   slot_offset, segment_id)));
	}

	slot.xid = xid;
	slot.wrap = wrap;
	slot.status = (uint8)TT_SLOT_ABORTED;
	slot.flags = TT_FLAGS_RESERVED;
	slot.commit_scn = InvalidScn;
	slot.first_undo_block = InvalidUbaVal; /* spec-4.8 D7-A (P1#1): cleared; 0x90 re-attaches */

	if (!cluster_undo_smgr_write_header_bytes(cluster_undo_recovery_intent_for_owner(owner),
											  segment_id, owner, off, (const char *)&slot,
											  sizeof(slot))) {
		cluster_tt_durable_io_wait_end();
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cluster durable TT: cannot write slot %u of undo segment %u",
							   slot_offset, segment_id)));
	}

	cluster_tt_durable_io_wait_end();
}


/* Raw-xid APIs expose only the old slot prefix. Keep the complete V2 identity
 * private so a stable read cannot accept an equal raw xid from another epoch
 * or generation. This observation grants no FullXid or retention authority. */
typedef struct DurableSlotObservation {
	TTSlotV2 slot;
	uint32 generation;
	bool is_v2;
} DurableSlotObservation;

static bool
durable_slot_read(uint32 segment_id, uint16 slot_offset, DurableSlotObservation *out)
{
	PGAlignedBlock block;
	uint8 owner;
	bool read_ok;
	bool is_v2;

	if (segment_id == 0 || segment_id > UNDO_OWNER_INSTANCE_MAX * CLUSTER_UNDO_SEGS_PER_INSTANCE
		|| slot_offset >= TT_SLOTS_PER_SEGMENT)
		return false;
	owner = tt_owner_instance_for_segment(segment_id);
	cluster_tt_durable_io_wait_start();
	read_ok = cluster_undo_smgr_read_header_bytes(cluster_undo_recovery_intent_for_owner(owner),
												  segment_id, owner, 0, block.data, BLCKSZ);
	cluster_tt_durable_io_wait_end();
	if (!read_ok || !durable_scan_header_valid(block.data, segment_id, owner, &is_v2)
		|| (is_v2 && cluster_undo_segment_header_integrity(block.data) != CLUSTER_UNDO_HEADER_VALID))
		return false;

	memset(out, 0, sizeof(*out));
	out->is_v2 = is_v2;
	if (is_v2) {
		const UndoSegmentHeaderDataV2 *header = (const UndoSegmentHeaderDataV2 *)block.data;

		out->slot = header->tt_slots[slot_offset];
		out->generation = header->wrap_count;
	} else {
		const UndoSegmentHeaderData *header = (const UndoSegmentHeaderData *)block.data;

		memcpy(&out->slot, &header->tt_slots[slot_offset], sizeof(TTSlot));
		out->generation = header->wrap_count;
	}
	return true;
}

static bool
durable_slot_unchanged(const DurableSlotObservation *first, const DurableSlotObservation *second)
{
	return first->is_v2 == second->is_v2 && first->generation == second->generation
		&& memcmp(&first->slot, &second->slot, sizeof(first->slot)) == 0;
}

bool
cluster_tt_slot_durable_lookup(uint32 segment_id, uint16 slot_offset, TransactionId xid,
							   uint32 expected_wrap, SCN *commit_scn)
{
	DurableSlotObservation read;

	if (commit_scn == NULL || slot_offset >= TT_SLOTS_PER_SEGMENT)
		return false;
	if (!durable_slot_read(segment_id, slot_offset, &read)) {
		cluster_tt_durable_count_lookup(false);
		return false;
	}

	/* Never return the commit SCN of a later slot owner. Callers still owe
	 * the original CLOG cross-check; V2 framing does not replace it. */
	if (!cluster_tt_durable_slot_match(read.slot.status, read.slot.xid, read.slot.wrap,
									   read.slot.commit_scn, xid, expected_wrap)) {
		cluster_tt_durable_count_lookup(false);
		return false;
	}

	*commit_scn = read.slot.commit_scn;
	cluster_tt_durable_count_lookup(true);
	return true;
}

bool
cluster_tt_slot_durable_lookup_committed_stable(uint32 segment_id, uint16 slot_offset,
												TransactionId xid, uint32 expected_wrap,
												ClusterTTDurableXidCommitCheck xid_committed,
												SCN *commit_scn)
{
	DurableSlotObservation first;
	DurableSlotObservation second;

	if (commit_scn == NULL || xid_committed == NULL || slot_offset >= TT_SLOTS_PER_SEGMENT)
		return false;
	if (!durable_slot_read(segment_id, slot_offset, &first))
		return false;

	if (!cluster_tt_durable_slot_match(first.slot.status, first.slot.xid, first.slot.wrap,
									   first.slot.commit_scn, xid, expected_wrap)) {
		cluster_tt_durable_count_lookup(false);
		return false;
	}

	if (!xid_committed(xid)) {
		cluster_tt_durable_count_lookup(false);
		return false;
	}

	if (!durable_slot_read(segment_id, slot_offset, &second)) {
		cluster_tt_durable_count_lookup(false);
		return false;
	}

	if (!durable_slot_unchanged(&first, &second)
		|| !cluster_tt_durable_slot_match(second.slot.status, second.slot.xid, second.slot.wrap,
										  second.slot.commit_scn, xid, expected_wrap)) {
		cluster_tt_durable_count_lookup(false);
		return false;
	}

	*commit_scn = second.slot.commit_scn;
	cluster_tt_durable_count_lookup(true);
	return true;
}

static bool
durable_slot_read_exact_stable(uint32 segment_id, uint16 slot_offset, TransactionId xid,
							  uint16 expected_wrap, bool legacy_only, TTSlot *slot_out)
{
	DurableSlotObservation first;
	DurableSlotObservation second;

	if (slot_out == NULL)
		return false;
	memset(slot_out, 0, sizeof(*slot_out));

	if (segment_id == 0
		|| segment_id > ((uint32)SCN_MAX_VALID_NODE_ID + 1) * CLUSTER_UNDO_SEGS_PER_INSTANCE
		|| slot_offset >= TT_SLOTS_PER_SEGMENT || !TransactionIdIsNormal(xid)
		|| expected_wrap == TT_WRAP_INVALID)
		return false;

	if (!durable_slot_read(segment_id, slot_offset, &first)) {
		cluster_tt_durable_count_lookup(false);
		return false;
	}

	/* A legacy mutation consumer cannot turn a TT40 read-only prefix into
	 * permission for a fixed-stride writer that carries no FullXid. */
	if ((legacy_only && first.is_v2)
		|| first.slot.status > (uint8)TT_SLOT_RECYCLABLE || first.slot.xid != xid
		|| first.slot.wrap != expected_wrap)
		return false;

	if (!durable_slot_read(segment_id, slot_offset, &second))
		return false;

	if (!durable_slot_unchanged(&first, &second) || second.slot.status > (uint8)TT_SLOT_RECYCLABLE
		|| second.slot.xid != xid || second.slot.wrap != expected_wrap)
		return false;

	memcpy(slot_out, &second.slot, sizeof(*slot_out));
	return true;
}


bool
cluster_tt_slot_durable_read_exact_stable(uint32 segment_id, uint16 slot_offset, TransactionId xid,
										  uint16 expected_wrap, TTSlot *slot_out)
{
	return durable_slot_read_exact_stable(segment_id, slot_offset, xid, expected_wrap, false, slot_out);
}

bool
cluster_tt_slot_durable_read_exact_legacy_stable(uint32 segment_id, uint16 slot_offset,
												 TransactionId xid, uint16 expected_wrap,
												 TTSlot *slot_out)
{
	return durable_slot_read_exact_stable(segment_id, slot_offset, xid, expected_wrap, true, slot_out);
}


/* A replayed record whose effect or a newer state the slot already shows:
 * see cluster_undo_smgr_header_unchanged_durable. */
static void
tt_redo_present_durable(uint8 instance, uint32 segment_id)
{
	if (!cluster_undo_smgr_header_unchanged_durable(
			cluster_undo_recovery_intent_for_owner(instance), segment_id, instance)) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC,
				(errcode_for_file_access(),
				 errmsg("could not make undo segment %u durable in TT redo: %m", segment_id)));
	}
}

void
cluster_tt_durable_redo_abort_slot(uint8 instance, uint32 segment_id, uint16 slot_offset,
								   uint16 wrap, TransactionId xid)
{
	uint32 off;
	TTSlot slot;
	ClusterTTRedoDecision decision;

	if (instance == 0 || segment_id == 0 || instance != tt_owner_instance_for_segment(segment_id)
		|| slot_offset >= TT_SLOTS_PER_SEGMENT || !TransactionIdIsNormal(xid)
		|| wrap == TT_WRAP_INVALID)
		ereport(PANIC,
				(errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid typed TT abort redo identity")));
	off = tt_slot_file_offset(slot_offset);
	cluster_tt_durable_io_wait_start();
	if (!tt_redo_read_legacy_slot(cluster_undo_recovery_intent_for_owner(instance),
								 segment_id, instance, slot_offset, &slot)) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cannot read TT slot %u of undo segment %u for abort redo",
							   slot_offset, segment_id)));
	}
	decision = cluster_tt_durable_redo_decide(slot.status, slot.xid, slot.wrap, xid, wrap);
	if (decision == CLUSTER_TT_REDO_BADSTATUS) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("invalid TT status %u in typed abort redo", slot.status)));
	}
	if (decision == CLUSTER_TT_REDO_SKIP) {
		tt_redo_present_durable(instance, segment_id);
		cluster_tt_durable_io_wait_end();
		cluster_vis_bump_recovery_undo_redo_skips();
		return;
	}
	slot.xid = xid;
	slot.wrap = wrap;
	slot.status = TT_SLOT_ABORTED;
	slot.flags = TT_FLAGS_RESERVED;
	slot.commit_scn = InvalidScn;
	slot.first_undo_block = InvalidUbaVal;
	if (!cluster_undo_smgr_write_header_bytes(cluster_undo_recovery_intent_for_owner(instance),
											  segment_id, instance, off, (const char *)&slot,
											  sizeof(slot))
		|| !cluster_undo_smgr_fsync_segment_file(segment_id, instance)) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cannot durably write TT slot %u of undo segment %u for abort redo",
							   slot_offset, segment_id)));
	}
	cluster_tt_durable_io_wait_end();
	cluster_vis_bump_recovery_undo_redo_applies();
}

void
cluster_tt_durable_redo_abort_slot_exact(uint8 instance, uint32 segment_id,
										 uint32 segment_generation, uint16 slot_offset, uint16 wrap,
										 TransactionId xid)
{
	PGAlignedBlock block;
	UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)block.data;
	TTSlot successor;
	ClusterTTTerminalTransitionDecision decision;

	if (instance == 0 || segment_id == 0 || segment_generation == UINT32_MAX
		|| instance != tt_owner_instance_for_segment(segment_id)
		|| slot_offset >= TT_SLOTS_PER_SEGMENT || !TransactionIdIsNormal(xid)
		|| wrap == TT_WRAP_INVALID)
		ereport(PANIC,
				(errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid exact TT abort redo identity")));
	cluster_tt_durable_io_wait_start();
	if (!cluster_undo_smgr_read_block(cluster_undo_recovery_intent_for_owner(instance), segment_id,
									  instance, 0, block.data)) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cannot read undo segment %u for exact abort redo", segment_id)));
	}
	if (!tt_legacy_layout_matches(header->_pad_57)
		|| header->segment_id != segment_id || header->owner_instance != instance
		|| header->tt_slots_count != TT_SLOTS_PER_SEGMENT) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("conflicting undo segment header for exact abort redo")));
	}
	decision = cluster_tt_terminal_retained_transition_decide(
		&header->tt_slots[slot_offset], header->wrap_count, segment_generation, segment_id,
		slot_offset, xid, wrap, TT_SLOT_ABORTED, InvalidScn);
	if (decision == CLUSTER_TT_TERMINAL_STALE) {
		tt_redo_present_durable(instance, segment_id);
		cluster_tt_durable_io_wait_end();
		cluster_vis_bump_recovery_undo_redo_skips();
		return;
	}
	if (decision == CLUSTER_TT_TERMINAL_IDEMPOTENT) {
		tt_redo_present_durable(instance, segment_id);
		cluster_tt_durable_io_wait_end();
		return;
	}
	if (decision != CLUSTER_TT_TERMINAL_APPLY) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("conflicting canonical ACTIVE predecessor for exact abort redo")));
	}
	successor = header->tt_slots[slot_offset];
	successor.status = TT_SLOT_ABORTED;
	successor.flags = TT_FLAGS_RESERVED;
	successor.commit_scn = InvalidScn;
	if (!cluster_undo_smgr_write_header_bytes(
			cluster_undo_recovery_intent_for_owner(instance), segment_id, instance,
			tt_slot_file_offset(slot_offset), (const char *)&successor, sizeof(successor))
		|| !cluster_undo_smgr_fsync_segment_file(segment_id, instance)) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cannot durably write exact ABORTED TT slot")));
	}
	cluster_tt_durable_io_wait_end();
	cluster_vis_bump_recovery_undo_redo_applies();
}


void
cluster_tt_durable_redo_set_head_slot(uint8 instance, uint32 segment_id, uint16 slot_offset,
									  uint16 wrap, TransactionId xid, UBA first_undo_block)
{
	uint32 off;
	TTSlot slot;

	if (instance == 0 || segment_id == 0 || instance != tt_owner_instance_for_segment(segment_id)
		|| slot_offset >= TT_SLOTS_PER_SEGMENT || !TransactionIdIsNormal(xid)
		|| wrap == TT_WRAP_INVALID || UBA_is_invalid(first_undo_block))
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("invalid typed TT set-head redo identity")));
	off = tt_slot_file_offset(slot_offset);
	cluster_tt_durable_io_wait_start();
	if (!tt_redo_read_legacy_slot(cluster_undo_recovery_intent_for_owner(instance),
								 segment_id, instance, slot_offset, &slot)) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cannot read TT slot %u of undo segment %u for set-head redo",
							   slot_offset, segment_id)));
	}
	if (slot.status != TT_SLOT_ABORTED || slot.xid != xid || slot.wrap != wrap) {
		tt_redo_present_durable(instance, segment_id);
		cluster_tt_durable_io_wait_end();
		cluster_vis_bump_recovery_undo_redo_skips();
		return;
	}
	slot.first_undo_block = first_undo_block;
	if (!cluster_undo_smgr_write_header_bytes(cluster_undo_recovery_intent_for_owner(instance),
											  segment_id, instance, off, (const char *)&slot,
											  sizeof(slot))
		|| !cluster_undo_smgr_fsync_segment_file(segment_id, instance)) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("cannot durably write TT slot %u of undo segment %u for set-head redo",
						slot_offset, segment_id)));
	}
	cluster_tt_durable_io_wait_end();
	cluster_vis_bump_recovery_undo_redo_applies();
}


/* Validate retained membership, not child visibility or rollback progress.
 * Legacy records can only name the raw top xid. Extended records must bind
 * the immutable WAL FullXid/generation, including when already discarded. */
static bool
tt_head_operation_member_payload(const xl_undo_tt_slot_set_head_operation *record, UBA address,
								 const UndoRecordHeader *member, const char *payload,
								 bool exact_wal)
{
	UndoOperationTrailer operation;
	UndoSavepointRollbackPayload body;
	UndoItlHistoryTrailer history;
	xl_undo_tt_slot_set_head_operation present = *record;
	uint16 body_length;

	if (member->record_type == UNDO_RECORD_SAVEPOINT_ROLLBACK) {
		if (!cluster_undo_record_decode_rollback_payload(member, payload, member->payload_length,
														 &body, &operation))
			return false;
		present.head.first_undo_block = address;
		present.operation = operation;
		if (!cluster_undo_head_operation_matches_control(&present, member, payload,
														 member->payload_length))
			return false;
	} else {
		if (exact_wal)
			return false;
		if ((member->flags & UNDO_REC_FLAG_HAS_OPERATION) == 0)
			return member->xid == record->head.xid
				   && cluster_undo_record_decode_payload(member, payload, member->payload_length,
														 &body_length, &history);
		if (!cluster_undo_record_decode_operation_payload(member, payload, member->payload_length,
														  &body_length, &history, &operation))
			return false;
	}
	if (operation.canonical_top_fxid != record->operation.canonical_top_fxid
		|| operation.canonical_segment_generation != record->operation.canonical_segment_generation)
		return false;
	if (exact_wal || cluster_undo_record_uba_equal(address, record->head.first_undo_block))
		return memcmp(&operation, &record->operation, sizeof(operation)) == 0;
	return operation.operation_sequence != record->operation.operation_sequence;
}

/* Original recovery namespace only. Geometry and owner checks precede I/O;
 * no physical address or reservation sequence implies publication order. */
static bool
tt_head_operation_read_member(const xl_undo_tt_slot_set_head_operation *record, UBA address,
							  bool exact_wal, UBA *previous_out)
{
	PGAlignedBlock page;
	const UndoBlockHeader *block = (const UndoBlockHeader *)page.data;
	const UndoSlotDirEntry *slot;
	UndoRecordHeader member;
	uint32 segment, block_no;
	uint16 tt_offset, row;

	if (!uba_decode_record(address, &segment, &block_no, &tt_offset, &row)
		|| uba_origin_node_id(address) != record->head.instance - 1
		|| tt_offset != record->head.slot_offset
		|| row >= (BLCKSZ - sizeof(UndoBlockHeader)) / sizeof(UndoSlotDirEntry)
		|| !cluster_undo_smgr_read_block(
			cluster_undo_recovery_intent_for_owner(record->head.instance), segment,
			record->head.instance, block_no, page.data)
		|| block->magic != PGRAC_UNDO_BLOCK_MAGIC || block->block_version != UNDO_BLOCK_VERSION_1
		|| block->block_lsn == InvalidXLogRecPtr
		|| !cluster_undo_record_slot_index_valid(block->slot_count, row))
		return false;
	slot = UNDO_SLOT_DIR_PTR(page.data, row);
	if (!cluster_undo_record_slot_range_valid(block->slot_count, row, slot->record_offset,
											  slot->record_length)
		|| slot->record_length < sizeof(member)
		|| (uint64)slot->record_offset + slot->record_length > block->free_offset
		|| block->free_offset > BLCKSZ - (uint32)block->slot_count * sizeof(*slot))
		return false;
	memcpy(&member, page.data + slot->record_offset, sizeof(member));
	if (slot->record_type != member.record_type || slot->flags != member.flags
		|| member.payload_length != slot->record_length - sizeof(member)
		|| member.origin_node_id != record->head.instance - 1
		|| member.tt_slot_segment_id != record->head.segment_id
		|| member.tt_slot_id != (uint32)record->head.slot_offset + 1
		|| member.tt_wrap_plus1 != (uint32)record->head.wrap + 1
		|| !TransactionIdIsNormal(member.xid) || !SCN_VALID(member.write_scn)
		|| !cluster_undo_rollback_address_valid(&member, member.prev_uba, true)
		|| cluster_undo_record_uba_equal(address, member.prev_uba)
		|| !tt_head_operation_member_payload(
			record, address, &member, page.data + slot->record_offset + sizeof(member), exact_wal))
		return false;
	*previous_out = member.prev_uba;
	return true;
}

/* Brent cycle detection keeps recovery memory constant without accepting a
 * bounded prefix as proof of a complete retained chain. The other walk
 * validates the suffix below a found target; both hits mean a cycle. */
static bool
tt_head_operation_walk(const xl_undo_tt_slot_set_head_operation *record, UBA first, UBA target,
					   bool *found)
{
	UBA current = first, checkpoint = first;
	uint64 power = 1, period = 0;

	*found = false;
	while (!UBA_is_invalid(current)) {
		if (!UBA_is_invalid(target) && cluster_undo_record_uba_equal(current, target)) {
			*found = true;
			return true;
		}
		if (!tt_head_operation_read_member(record, current, false, &current))
			return false;
		period++;
		if (cluster_undo_record_uba_equal(current, checkpoint))
			return false;
		if (period == power) {
			checkpoint = current;
			period = 0;
			if (power > UINT64_MAX / 2)
				return false;
			power *= 2;
		}
	}
	return true;
}

/* An append and a stale replay are opposite ancestry relations. Validate
 * both directions so that a conflicting edge cannot manufacture authority. */
static ClusterUndoHeadOperationDecision
tt_head_operation_existing_order(const xl_undo_tt_slot_set_head_operation *record,
								 UBA existing_head, UBA predecessor)
{
	UBA nil = InvalidUba_init;
	bool publishes_after, already_superseded;

	if (UBA_is_invalid(existing_head)
		|| cluster_undo_record_uba_equal(existing_head, record->head.first_undo_block)) {
		if (!tt_head_operation_walk(record, predecessor, nil, &publishes_after))
			return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
		return UBA_is_invalid(existing_head) ? CLUSTER_UNDO_HEAD_OPERATION_APPLY
											 : CLUSTER_UNDO_HEAD_OPERATION_ALREADY;
	}
	if (!tt_head_operation_walk(record, predecessor, existing_head, &publishes_after)
		|| !tt_head_operation_walk(record, existing_head, record->head.first_undo_block,
								   &already_superseded))
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	if (publishes_after == already_superseded)
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	return publishes_after ? CLUSTER_UNDO_HEAD_OPERATION_APPLY : CLUSTER_UNDO_HEAD_OPERATION_STALE;
}

static ClusterUndoHeadOperationDecision
tt_head_operation_target(const xl_undo_tt_slot_set_head_operation *record, TTSlot *slot_out)
{
	PGAlignedBlock first, second;
	const UndoSegmentHeaderData *a = (const UndoSegmentHeaderData *)first.data;
	const UndoSegmentHeaderData *b = (const UndoSegmentHeaderData *)second.data;
	ClusterUndoHeadOperationDecision decision;
	ClusterUndoPathIntent intent;
	UBA predecessor = InvalidUba_init;

	if (!cluster_undo_head_operation_valid(record))
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	intent = cluster_undo_recovery_intent_for_owner(record->head.instance);
	if (!cluster_undo_smgr_read_block(intent, record->head.segment_id, record->head.instance, 0,
									  first.data)
		|| !UndoSegmentHeader_identity_matches(first.data, record->head.segment_id,
											 record->head.instance))
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	decision = cluster_undo_head_operation_decide(a->wrap_count,
												  &a->tt_slots[record->head.slot_offset], record);
	if (decision == CLUSTER_UNDO_HEAD_OPERATION_BLOCKED)
		return decision;
	if ((decision == CLUSTER_UNDO_HEAD_OPERATION_APPLY
		 || decision == CLUSTER_UNDO_HEAD_OPERATION_ALREADY)
		&& !tt_head_operation_read_member(record, record->head.first_undo_block, true,
										  &predecessor))
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	if (decision == CLUSTER_UNDO_HEAD_OPERATION_APPLY
		|| decision == CLUSTER_UNDO_HEAD_OPERATION_ALREADY) {
		decision = tt_head_operation_existing_order(
			record, a->tt_slots[record->head.slot_offset].first_undo_block, predecessor);
		if (decision == CLUSTER_UNDO_HEAD_OPERATION_BLOCKED)
			return decision;
	}
	if (!cluster_undo_smgr_read_block(intent, record->head.segment_id, record->head.instance, 0,
									  second.data)
		|| !UndoSegmentHeader_identity_matches(second.data, record->head.segment_id,
											 record->head.instance)
		|| b->segment_id != a->segment_id || b->owner_instance != a->owner_instance
		|| b->tt_slots_count != a->tt_slots_count || b->wrap_count != a->wrap_count
		|| memcmp(&a->tt_slots[record->head.slot_offset], &b->tt_slots[record->head.slot_offset],
				  sizeof(TTSlot))
			   != 0)
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	*slot_out = b->tt_slots[record->head.slot_offset];
	return decision;
}

ClusterUndoHeadOperationDecision
cluster_tt_durable_set_head_operation_preflight(const xl_undo_tt_slot_set_head_operation *record)
{
	TTSlot slot;
	ClusterUndoHeadOperationDecision decision;

	cluster_tt_durable_io_wait_start();
	decision = tt_head_operation_target(record, &slot);
	cluster_tt_durable_io_wait_end();
	return decision;
}

void
cluster_tt_durable_redo_set_head_operation(const xl_undo_tt_slot_set_head_operation *record)
{
	TTSlot slot;
	ClusterUndoHeadOperationDecision decision;

	cluster_tt_durable_io_wait_start();
	decision = tt_head_operation_target(record, &slot);
	if (decision == CLUSTER_UNDO_HEAD_OPERATION_BLOCKED) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cannot prove exact operation TT head redo target")));
	}
	if (decision != CLUSTER_UNDO_HEAD_OPERATION_APPLY) {
		tt_redo_present_durable(record->head.instance, record->head.segment_id);
		cluster_tt_durable_io_wait_end();
		cluster_vis_bump_recovery_undo_redo_skips();
		return;
	}
	slot.first_undo_block = record->head.first_undo_block;
	if (!cluster_undo_smgr_write_header_bytes(
			cluster_undo_recovery_intent_for_owner(record->head.instance), record->head.segment_id,
			record->head.instance, tt_slot_file_offset(record->head.slot_offset),
			(const char *)&slot, sizeof(slot))
		|| !cluster_undo_smgr_fsync_segment_file(record->head.segment_id, record->head.instance)) {
		cluster_tt_durable_io_wait_end();
		ereport(PANIC, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("cannot durably publish operation TT head during redo")));
	}
	cluster_tt_durable_io_wait_end();
	cluster_vis_bump_recovery_undo_redo_applies();
}


/* TT40 consumes the same retained control/ancestry algorithm. All 40 owner
 * bytes and the complete native predecessor remain exact across the reads;
 * projection above never authorizes the old 32-byte write primitive. */
ClusterUndoHeadOperationDecision
cluster_tt_durable_set_head_operation_v2_preflight(
	const xl_undo_tt_slot_set_head_operation_v2 *record, const char *expected_block)
{
	PGAlignedBlock first, second;
	const UndoSegmentHeaderDataV2 *header = (const UndoSegmentHeaderDataV2 *)first.data;
	xl_undo_tt_slot_set_head_operation legacy;
	ClusterUndoHeadOperationDecision decision;
	ClusterUndoPathIntent intent;
	UBA predecessor = InvalidUba_init;

	if (expected_block == NULL || !cluster_undo_head_operation_v2_project(record, &legacy))
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	intent = cluster_undo_recovery_intent_for_owner(record->head.identity.instance);
	if (!cluster_undo_smgr_read_block(intent, record->head.identity.segment_id,
									 record->head.identity.instance, 0, first.data)
		|| memcmp(first.data, expected_block, BLCKSZ) != 0
		|| !UndoSegmentHeaderV2_identity_matches(first.data, BLCKSZ,
												 record->head.identity.segment_id,
												 record->head.identity.instance)
		|| ((PageHeader)first.data)->pd_checksum != pg_checksum_page(first.data, 0))
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	decision = cluster_undo_head_operation_v2_decide(
		header->wrap_count, &header->tt_slots[record->head.identity.slot_offset], record);
	if (decision == CLUSTER_UNDO_HEAD_OPERATION_BLOCKED)
		return decision;
	if (decision == CLUSTER_UNDO_HEAD_OPERATION_APPLY
		|| decision == CLUSTER_UNDO_HEAD_OPERATION_ALREADY) {
		if (!tt_head_operation_read_member(&legacy, record->head.first_undo_block, true,
										  &predecessor))
			return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
		decision = tt_head_operation_existing_order(
			&legacy, header->tt_slots[record->head.identity.slot_offset].first_undo_block,
			predecessor);
		if (decision == CLUSTER_UNDO_HEAD_OPERATION_BLOCKED)
			return decision;
	}
	if (!cluster_undo_smgr_read_block(intent, record->head.identity.segment_id,
									 record->head.identity.instance, 0, second.data)
		|| memcmp(first.data, second.data, BLCKSZ) != 0)
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	return decision;
}

ClusterTTDurableResolve
cluster_tt_slot_durable_resolve_by_xid(TransactionId xid, uint32 expected_wrap, SCN *commit_scn,
									   uint16 *out_seg, uint16 *out_slot, uint16 *out_wrap)
{
	/* spec-3.22 own-instance entry; the origin-qualified scan backs it.
	 * spec-5.55 D1: forward the optional match-identity out params. */
	return cluster_tt_slot_durable_resolve_by_xid_origin(cluster_node_id, xid, expected_wrap,
														 commit_scn, out_seg, out_slot, out_wrap);
}


/*
 * cluster_tt_recovery_classify_liveness -- spec-4.8 D1 pure classifier.
 *
 *	Maps the (determinable, did_commit, is_in_progress) facts about a crash-
 *	left ACTIVE slot's owning xid to a liveness verdict.  No I/O, no shmem --
 *	unit-tested truth table (test_cluster_tt_durable).  Precedence (规则 8.A):
 *	  - !determinable  -> AMBIGUOUS (fail-closed -> the caller aborts the slot);
 *	  - did_commit     -> LIVE (never abort a committed xact; an ACTIVE slot for
 *	                     a committed xid is a lost commit_scn stamp, not an abort);
 *	  - is_in_progress -> LIVE (a resurrected prepared 2PC xact still in flight);
 *	  - otherwise      -> DEAD (an in-flight-at-crash, non-prepared xact -> abort).
 *
 *	did_commit takes precedence over is_in_progress: a committed xact is never
 *	"in progress" post-recovery, but the ordering makes the fail-safe explicit.
 */
ClusterTtRecoveryLiveness
cluster_tt_recovery_classify_liveness(bool determinable, bool did_commit, bool is_in_progress)
{
	if (!determinable)
		return CLUSTER_TT_RECOVERY_AMBIGUOUS;
	if (did_commit)
		return CLUSTER_TT_RECOVERY_LIVE;
	if (is_in_progress)
		return CLUSTER_TT_RECOVERY_LIVE;
	return CLUSTER_TT_RECOVERY_DEAD;
}


/*
 * cluster_tt_recovery_remote_authority_covers -- spec-4.8 D2 pure gate.
 *
 *	True iff a survivor may trust a crashed-and-materialized origin's durable TT
 *	outcome for a tuple whose page LSN is `anchor_lsn`.  is_materialized (the
 *	4.5a G6 bool gate, checked by the caller) only proves a merge marker was
 *	published; this LSN gate (4.7 D5 / Q5 lesson) additionally requires the
 *	origin's recovery to have reconciled THROUGH the tuple's page version.  If
 *	the page LSN is beyond recovered_through, the page carries a version the
 *	origin's redo has not reached -- the durable outcome (COMMITTED or ABORTED)
 *	is untrustworthy and the caller must fail closed (规则 8.A).
 *
 *	anchor_lsn == 0 (InvalidXLogRecPtr -- an unwritten page) skips the LSN gate
 *	(is_materialized-only, pre-D2 behaviour).  Pure; no I/O; unit-tested.
 */
bool
cluster_tt_recovery_remote_authority_covers(uint64 recovered_through, uint64 anchor_lsn)
{
	if (anchor_lsn == 0)
		return true;
	return recovered_through >= anchor_lsn;
}


/*
 * cluster_tt_recovery_wrap_suspect -- spec-4.8 D3 pure gate (task#90).
 *
 *	A WRAP_ANY by-xid resolve that found exactly one COMMITTED match cannot tell
 *	a genuine commit from a 2^32-wrapped raw-xid collision (no generation key to
 *	compare).  Returns true (the 1-match is wrap-suspect; the caller must fail
 *	closed -- a narrowed AMBIGUOUS_WRAP -- never resolve to its commit_scn) iff:
 *	  - the resolve had no generation expectation (expected_wrap == WRAP_ANY;
 *	    a wrap-checked caller is already disambiguated -> never suspect), AND
 *	  - retention is NOT reliable (retention_reliable == false), AND
 *	  - the matched commit_scn is strictly below the retention horizon, OR the
 *	    horizon/scn cannot be judged (fail-closed under unreliable retention).
 *
 *	Why the retention_reliable short-circuit (规则 8.A + healthy-op liveness):
 *	with retention reliable, a below-horizon COMMITTED slot is recycled
 *	(spec-3.12), so a 2^32-wrapped collision's old slot is already gone (the
 *	resolve sees 0-match, not this 1-match) and a surviving below-horizon
 *	1-match is a LEGIT recent commit in the recycle-lag window -> trusting it
 *	avoids a spurious 53R9F in healthy operation.  Only when retention is
 *	unreliable (sticky retention_off_recycle_count > 0, mirroring spec-3.22)
 *	can a long-unrecycled wrapped collision survive -> a below-horizon 1-match
 *	is then genuinely ambiguous -> fail closed.  Pure; no I/O; unit-tested.
 */
bool
cluster_tt_recovery_wrap_suspect(uint32 expected_wrap, SCN matched_scn, SCN horizon,
								 bool retention_reliable)
{
	if (expected_wrap != CLUSTER_TT_WRAP_ANY)
		return false;
	if (retention_reliable)
		return false;
	if (!SCN_VALID(horizon) || !SCN_VALID(matched_scn))
		return true; /* unreliable retention + unjudgeable -> fail closed */
	return scn_time_cmp(matched_scn, horizon) < 0;
}


/*
 * cluster_tt_recovery_classify_revert -- spec-4.8 D7 pure gate (index-aware
 *	physical rollback safety matrix; user-approved mini-plan v2).
 *
 *	Decides whether an ABORTED xact's undo record may be PHYSICALLY reverted on
 *	the real heap during recovery WITHOUT an index operation.  Only a DELETE
 *	inverse is index-safe: PG never removes index entries on DELETE (they stay
 *	until vacuum), so clearing the aborted deleter's xmax (restoring the tuple
 *	to live) leaves every existing index entry valid -- no index op needed.
 *	INSERT / UPDATE revert would have to REMOVE index entries, and PG's index AM
 *	has no synchronous per-entry point-delete (only ambulkdelete via vacuum +
 *	lazy kill_prior_tuple), so they cannot be index-safely closed -> fail closed
 *	(the tuple stays; xmin / new-version aborted -> MVCC-invisible; vacuum
 *	reclaims heap+index together -- the I10 fallback).  Never produces a dangling
 *	index entry.  NOT a full Oracle SMON rollback (closure must say so).
 *
 *	Gates (规则 8.A): only a DELETE record; only a genuinely-aborted deleter;
 *	the tuple must still carry exactly this deleter's xmax (identity).  Idempotent:
 *	a tuple whose xmax is already clear is done -> SKIP.  Pure; no I/O; unit-tested.
 */
ClusterTtRecoveryRevertVerdict
cluster_tt_recovery_classify_revert(bool is_delete_record, bool record_xid_aborted,
									bool tuple_xmax_matches, bool tuple_xmax_already_clear)
{
	if (!is_delete_record)
		return CLUSTER_TT_REVERT_FAILCLOSED; /* INSERT/UPDATE: index-unsafe */
	if (!record_xid_aborted)
		return CLUSTER_TT_REVERT_FAILCLOSED; /* only revert an aborted deleter */
	if (tuple_xmax_already_clear)
		return CLUSTER_TT_REVERT_SKIP_DONE; /* idempotent: already reverted */
	if (!tuple_xmax_matches)
		return CLUSTER_TT_REVERT_FAILCLOSED; /* identity gate: tuple no longer this deleter's */
	return CLUSTER_TT_REVERT_APPLY;
}

/* The smgr supplied one complete aligned block. Select its explicit layout
 * before interpreting any slot. A malformed V2 slot poisons the whole scan,
 * including matches/counts found before that slot; this grants no new raw-xid
 * or FullXid authority to any caller. Legacy slot semantics remain unchanged. */
static bool
durable_scan_header_valid(const char block[BLCKSZ], uint32 segment_id, uint8 owner,
						  bool *is_v2)
{
	const UndoSegmentHeaderDataV2 *header = (const UndoSegmentHeaderDataV2 *)block;

	*is_v2 = false;
	if (segment_id == 0 || owner == 0 || owner > UNDO_OWNER_INSTANCE_MAX)
		return false;
	if (!UndoSegmentHeaderV2_identity_matches(block, BLCKSZ, segment_id, owner))
		return UndoSegmentHeader_identity_matches(block, segment_id, owner);
	for (uint16 i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		const TTSlotV2 *slot = &header->tt_slots[i];

		if (slot->status > TT_SLOT_RECYCLABLE || (slot->flags & ~TT_SLOT_FLAGS_KNOWN) != 0
			|| slot->wrap == TT_WRAP_INVALID || slot->commit_scn == UINT64_MAX)
			return false;
		if (slot->status == TT_SLOT_UNUSED) {
			if (!TTSlotV2_is_zero(slot))
				return false;
		} else if (!TransactionIdIsNormal(slot->xid) || slot->original_full_xid == UINT64_MAX
				   || (TransactionId)slot->original_full_xid != slot->xid)
			return false;
		if (slot->status == TT_SLOT_ABORTED && SCN_VALID(slot->commit_scn))
			return false;
	}
	*is_v2 = true;
	return true;
}

/* Both layouts retain the same 32-byte slot prefix. Copy it only after the
 * complete immutable image has passed the corresponding header/slot checks. */
static TTSlot
durable_scan_slot(const char block[BLCKSZ], bool is_v2, uint16 offset)
{
	TTSlot slot;
	Size stride = is_v2 ? sizeof(TTSlotV2) : sizeof(TTSlot);

	Assert(offset < TT_SLOTS_PER_SEGMENT);
	memcpy(&slot, block + offsetof(UndoSegmentHeaderData, tt_slots) + offset * stride,
		   sizeof(slot));
	return slot;
}

/* A failed open and the following existence probe are separate observations.
 * A complete segment may be published between them. Read that image once
 * before declaring the scan incomplete; never skip an existing unreadable
 * segment or treat the earlier absence as a terminal transaction proof. */
static bool
durable_scan_read_header(uint8 owner, uint32 segment_id, char block[BLCKSZ], bool *scan_complete)
{
	ClusterUndoPathIntent intent = cluster_undo_recovery_intent_for_owner(owner);

	if (cluster_undo_smgr_read_block(intent, segment_id, owner, 0, block))
		return true;
	if (!cluster_undo_segment_file_exists(owner, segment_id))
		return false;
	if (cluster_undo_smgr_read_block(intent, segment_id, owner, 0, block))
		return true;
	*scan_complete = false;
	return false;
}

/*
 * cluster_tt_slot_durable_resolve_by_xid_origin -- spec-4.5a G6 (P1 #2): the
 * origin-qualified durable by-xid scan.  A materialized foreign read cannot
 * derive the durable slot offset from the live/CR-image ITL slot (the 8-slot
 * heap cache is reused, so the tuple's slot may point at a NEWER xact's
 * durable slot -- the spec-3.11 offset path is unreliable here).  Scan the
 * origin's whole segment range for COMMITTED slots owning (xid, expected_wrap)
 * instead: exactly one resolved match is the authority, anything else (0 /
 * >1 / unstamped / incomplete scan) fails closed at the caller.
 */
ClusterTTDurableResolve
cluster_tt_slot_durable_resolve_by_xid_origin(int origin_node, TransactionId xid,
											  uint32 expected_wrap, SCN *commit_scn,
											  uint16 *out_seg, uint16 *out_slot, uint16 *out_wrap)
{
	int node;
	uint8 owner;
	uint32 seg_lo;
	uint32 seg_hi;
	uint32 segment_id;
	PGAlignedBlock blockbuf;
	int xid_matches = 0;
	bool match_has_valid_scn = false;
	bool scan_complete = true;
	SCN found = InvalidScn;
	/* spec-5.55 D1: identity of the resolved match (only meaningful on RESOLVED_SCN,
	 * which the classifier guarantees is exactly one valid-scn match). */
	uint16 matched_seg = 0;
	uint16 matched_slot = 0;
	uint16 matched_wrap = 0;
	ClusterTTDurableResolve result;

	if (commit_scn == NULL)
		return CLUSTER_TT_DURABLE_SCAN_UNAVAILABLE; /* programming error: fail-closed */
	*commit_scn = InvalidScn;
	if (!TransactionIdIsNormal(xid))
		return CLUSTER_TT_DURABLE_SCAN_UNAVAILABLE;
	if (origin_node < 0)
		return CLUSTER_TT_DURABLE_SCAN_UNAVAILABLE; /* single-node degraded: no scan */

	node = origin_node;
	owner = (uint8)(node + 1);
	seg_lo = (uint32)node * CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
	seg_hi = seg_lo + CLUSTER_UNDO_SEGS_PER_INSTANCE - 1;

	cluster_tt_durable_count_by_xid_scan();

	/*
	 * spec-3.22: scan the local node's segment headers for COMMITTED slots owned
	 * by xid, counting them INDEPENDENT of commit_scn validity (§2.4).  This is
	 * the soundness split the xmax gate needs:
	 *   - 0 xid-matches after a COMPLETE scan = the slot was recycled to a new
	 *     owner; spec-3.12 only recycles a COMMITTED slot once its commit_scn is
	 *     strictly below the retention horizon, so a 0-match is provably below
	 *     horizon (the caller's retention proof then turns it INVISIBLE);
	 *   - 1 xid-match with an UNSTAMPED commit_scn = a delayed-cleanout slot that
	 *     is RETAINED (not recycled), so it is NOT below horizon -- it must stay
	 *     fail-closed, never be conflated with a 0-match;
	 *   - >1 = raw-xid wrap residue (ambiguous);
	 *   - an EXISTING but unreadable segment makes the scan incomplete, so a
	 *     0-match cannot be trusted (规则 8.A) -> SCAN_UNAVAILABLE.
	 *
	 * Distinguishing "segment absent" (sound skip) from "existing but unreadable"
	 * (incomplete scan): cluster_undo_smgr_read_block returns false for both, so
	 * on a miss we probe cluster_undo_segment_file_exists().  Cost is O(local
	 * segments) as before; spec-3.13's xid index is the scan-cost optimization
	 * (§6 R4), not a correctness change.
	 */
	cluster_tt_durable_io_wait_start();
	for (segment_id = seg_lo; segment_id <= seg_hi; segment_id++) {
		bool is_v2;
		uint16 i;

		if (!durable_scan_read_header(owner, segment_id, blockbuf.data, &scan_complete))
			continue;

		if (!durable_scan_header_valid(blockbuf.data, segment_id, owner, &is_v2)) {
			scan_complete = false;
			continue;
		}
		for (i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
			TTSlot observed = durable_scan_slot(blockbuf.data, is_v2, i);
			const TTSlot *s = &observed;

			/* spec-4.5a G4 (F3): a known expected_wrap excludes a slot recycled
			 * to a same-valued xid of a NEWER generation -- that exclusion turns
			 * the dangerous false 1-match into a sound 0-match (RECYCLED, the
			 * retention theorem then applies).  WRAP_ANY = pre-4.5a behaviour. */
			if (s->status == (uint8)TT_SLOT_COMMITTED && s->xid == xid
				&& (expected_wrap == CLUSTER_TT_WRAP_ANY || s->wrap == (uint16)expected_wrap)) {
				xid_matches++;
				if (SCN_VALID(s->commit_scn)) {
					match_has_valid_scn = true;
					found = s->commit_scn;
					/* spec-5.55 D1: capture the match identity.  segment_id is
					 * bounded by CLUSTER_MAX_NODES * CLUSTER_UNDO_SEGS_PER_INSTANCE
					 * = 32768 < UINT16_MAX (cluster_undo_alloc.h), so the uint16
					 * cast never truncates.  On >1 matches the classifier returns
					 * AMBIGUOUS_WRAP and these are NOT reported (out_* untouched
					 * unless RESOLVED_SCN). */
					matched_seg = (uint16)segment_id;
					matched_slot = i;
					matched_wrap = s->wrap;
				}
			}
		}
	}
	cluster_tt_durable_io_wait_end();

	result = cluster_tt_durable_classify(xid_matches, match_has_valid_scn, scan_complete);
	if (result == CLUSTER_TT_DURABLE_RESOLVED_SCN) {
		*commit_scn = found;
		if (out_seg != NULL)
			*out_seg = matched_seg;
		if (out_slot != NULL)
			*out_slot = matched_slot;
		if (out_wrap != NULL)
			*out_wrap = matched_wrap;
	}
	return result;
}

ClusterTTDurableLocate
cluster_tt_slot_durable_locate_any_by_xid_origin(int origin_node, TransactionId xid,
												 uint16 *out_seg, uint16 *out_slot,
												 uint16 *out_wrap, uint8 *out_status)
{
	uint8 owner;
	uint32 seg_lo;
	uint32 seg_hi;
	uint32 segment_id;
	PGAlignedBlock blockbuf;
	uint32 matches = 0;
	bool scan_complete = true;
	uint16 matched_seg = 0;
	uint16 matched_slot = 0;
	uint16 matched_wrap = 0;
	uint8 matched_status = TT_SLOT_INVALID;

	cluster_tt_durable_count_locator_call();
	if (origin_node < 0 || !TransactionIdIsNormal(xid)) {
		cluster_tt_durable_count_locator_result(CLUSTER_TT_DURABLE_LOCATE_SCAN_UNAVAILABLE);
		return CLUSTER_TT_DURABLE_LOCATE_SCAN_UNAVAILABLE;
	}
	owner = (uint8)(origin_node + 1);
	seg_lo = (uint32)origin_node * CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
	seg_hi = seg_lo + CLUSTER_UNDO_SEGS_PER_INSTANCE - 1;
	cluster_tt_durable_count_by_xid_scan();
	cluster_tt_durable_io_wait_start();
	for (segment_id = seg_lo; segment_id <= seg_hi; segment_id++) {
		bool is_v2;
		uint16 i;

		if (!durable_scan_read_header(owner, segment_id, blockbuf.data, &scan_complete))
			continue;
		if (!durable_scan_header_valid(blockbuf.data, segment_id, owner, &is_v2)) {
			scan_complete = false;
			continue;
		}
		for (i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
			TTSlot observed = durable_scan_slot(blockbuf.data, is_v2, i);
			const TTSlot *slot = &observed;

			if (slot->xid != xid
				|| (slot->status != TT_SLOT_ACTIVE && slot->status != TT_SLOT_COMMITTED
					&& slot->status != TT_SLOT_ABORTED))
				continue;
			matches++;
			matched_seg = (uint16)segment_id;
			matched_slot = i;
			matched_wrap = slot->wrap;
			matched_status = slot->status;
		}
	}
	cluster_tt_durable_io_wait_end();
	if (matches > 1) {
		cluster_tt_durable_count_locator_result(CLUSTER_TT_DURABLE_LOCATE_AMBIGUOUS);
		return CLUSTER_TT_DURABLE_LOCATE_AMBIGUOUS;
	}
	if (!scan_complete) {
		cluster_tt_durable_count_locator_result(CLUSTER_TT_DURABLE_LOCATE_SCAN_UNAVAILABLE);
		return CLUSTER_TT_DURABLE_LOCATE_SCAN_UNAVAILABLE;
	}
	if (matches == 0) {
		cluster_tt_durable_count_locator_result(CLUSTER_TT_DURABLE_LOCATE_MISSING);
		return CLUSTER_TT_DURABLE_LOCATE_MISSING;
	}
	if (out_seg != NULL)
		*out_seg = matched_seg;
	if (out_slot != NULL)
		*out_slot = matched_slot;
	if (out_wrap != NULL)
		*out_wrap = matched_wrap;
	if (out_status != NULL)
		*out_status = matched_status;
	cluster_tt_durable_count_locator_result(CLUSTER_TT_DURABLE_LOCATE_FOUND);
	return CLUSTER_TT_DURABLE_LOCATE_FOUND;
}


bool
cluster_tt_slot_durable_lookup_by_xid(TransactionId xid, SCN *commit_scn)
{
	/*
	 * spec-3.22: thin wrapper preserving the spec-3.11 xmin-side binary contract
	 * (true IFF exactly one resolved match; every other enum -> false).  The
	 * xmax-side gate (spec-3.22) consumes the enum directly via resolve_by_xid.
	 */
	return cluster_tt_slot_durable_resolve_by_xid(xid, CLUSTER_TT_WRAP_ANY, commit_scn, NULL, NULL,
												  NULL)
		   == CLUSTER_TT_DURABLE_RESOLVED_SCN;
}


/*
 * cluster_undo_segment_tt_header_scan_pass -- spec-3.13 D2-B (v0.3
 * scan-only).
 *
 *	READ-ONLY classification of one segment's durable TTSlot[] (block 0
 *	@ offset 112, 48 x 32B V1 or 48 x 40B V2). Produces inventory counts for
 *	the segment-level evaluation (D3) and observability (D6); deliberately writes
 *	NOTHING:
 *	  - rewriting COMMITTED -> RECYCLABLE has zero effect on the segment
 *	    predicate (it only watermarks TT_SLOT_COMMITTED), and
 *	  - it would break cluster_tt_durable_slot_match (COMMITTED-only),
 *	    degrading old unresolved-ITL readers' by-xid resolve to 53R97 —
 *	    worse than the 3.12 lazy status quo.  (spec-3.13 v0.3 ③)
 *
 *	Classification mirror of the shmem predicate, typed for on-disk
 *	TT_SLOT_* (C-R1: shared comparison semantics — strict < horizon,
 *	UNKNOWN retains — without mixing the CTS_* / TT_SLOT_* enums):
 *	  TT_SLOT_COMMITTED + valid scn < horizon  -> below_horizon++
 *	  TT_SLOT_COMMITTED + invalid scn          -> unresolved++ (8.A retain)
 *	  TT_SLOT_ACTIVE                           -> stale_active_skipped++ (HC6)
 *	  UNUSED / ABORTED / RECYCLABLE            -> no inventory impact
 */
bool
cluster_undo_segment_tt_header_scan_pass(uint32 segment_id, uint8 owner_instance, SCN horizon,
										 ClusterUndoCleanerPassStats *stats)
{
	PGAlignedBlock block;
	bool is_v2;
	int i;

	Assert(stats != NULL);

	/* Whole-block read mirrors the by-xid scan shape (one smgr surface). */
	cluster_undo_cleaner_scan_wait_start();
	if (!cluster_undo_smgr_read_block(cluster_undo_recovery_intent_for_owner(owner_instance),
									  segment_id, owner_instance, 0, block.data)) {
		cluster_undo_cleaner_scan_wait_end();
		return false; /* absent / I/O: caller counts and moves on */
	}
	cluster_undo_cleaner_scan_wait_end();
	if (!durable_scan_header_valid(block.data, segment_id, owner_instance, &is_v2))
		return false; /* no partial inventory from an invalid image */

	for (i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		TTSlot observed = durable_scan_slot(block.data, is_v2, i);
		const TTSlot *s = &observed;

		switch (s->status) {
		case TT_SLOT_COMMITTED:
			if (!SCN_VALID(s->commit_scn))
				stats->header_unresolved_committed++;
			else if (SCN_VALID(horizon) && scn_time_cmp(s->commit_scn, horizon) < 0)
				stats->header_tt_slots_below_horizon++;
			else
				stats->header_retained_committed++; /* at/above horizon: pinned signal */
			break;
		case TT_SLOT_ACTIVE:
			stats->stale_active_skipped++; /* HC6: never judged, only counted */
			break;
		default:
			break; /* UNUSED / ABORTED / RECYCLABLE: no inventory impact */
		}
	}

	stats->segments_scanned++;
	return true;
}

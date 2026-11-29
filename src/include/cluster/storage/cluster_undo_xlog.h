/*-------------------------------------------------------------------------
 *
 * cluster_undo_xlog.h
 *	  pgrac undo segment WAL resource manager (RM_CLUSTER_UNDO).
 *
 *	  Stage 1.22 ships ONE subtype: XLOG_UNDO_SEGMENT_INIT (info=0x10),
 *	  emitted when cluster_undo_segment_allocate writes block 0 of a
 *	  fresh seg_<id>.dat file.  redo handler reads the payload and
 *	  pwrites the page image directly to the segment file (no PG buffer
 *	  manager / smgr involvement -- pg_undo/instance_<N>/seg_<id>.dat
 *	  is not in PG's RelFileLocator namespace).
 *
 *	  feature-117 / feature-120 may add additional subtypes (retention
 *	  / recycling / TT slot bind / commit_scn write) to the same RM
 *	  without breaking the spec-1.22 ABI.  Reserve high info bits
 *	  (0x20-0xF0) for those.
 *
 *	  Spec: spec-1.22-undo-tablespace-bootstrap.md §2 + §3.6 + §D14a
 *	  (v0.2 P1-A B-lite修订).
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/storage/cluster_undo_xlog.h
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_UNDO_XLOG_H
#define CLUSTER_UNDO_XLOG_H

#include "access/transam.h"
#include "access/xlogreader.h"
#include "common/relpath.h" /* ForkNumber (spec-5.7 HW records) */
#include "lib/stringinfo.h"
#include "storage/block.h"			/* BlockNumber (spec-5.7 HW records) */
#include "storage/relfilelocator.h" /* RelFileLocator (spec-5.7 HW records) */

#include "cluster/cluster_itl_slot.h" /* UBA (spec-4.8 D7-A xl_undo_tt_slot_set_head) */
#include "cluster/cluster_scn.h"	  /* SCN typedef (spec-3.11 D3 xl_undo_tt_slot_commit) */
#include "cluster/cluster_tt_slot.h"  /* TTSlot + CTRC release flag */
#include "cluster/cluster_undo_record.h" /* unchanged explicit operation/control tail */
#include "cluster/cluster_undo_format.h" /* UndoBlockHeader/UndoSlotDirEntry (spec-3.18 D2 block_write) */


/*
 * RM info bit values for RM_CLUSTER_UNDO records.
 *
 *   Stage 1.22: XLOG_UNDO_SEGMENT_INIT only.  feature-117/120 may add:
 *     0x20 XLOG_UNDO_TT_SLOT_BIND
 *     0x30 XLOG_UNDO_TT_SLOT_COMMIT
 *     0x40 XLOG_UNDO_SEGMENT_RECYCLE (landed: spec-3.13 D3)
 *     0x60 XLOG_UNDO_TT_SLOT_ABORT (landed: spec-3.15 D5)
 *     0x70 XLOG_UNDO_BLOCK_WRITE (landed: spec-3.18 D2)
 *     ... up to 0xF0 (low nibble used for XLR_INFO_MASK by xlog framework).
 */
#define XLOG_UNDO_SEGMENT_INIT 0x10
#define XLOG_UNDO_TT_SLOT_BIND 0x20
#define XLOG_UNDO_TT_SLOT_COMMIT 0x30  /* spec-3.11 D3: durable TT slot commit_scn */
#define XLOG_UNDO_SEGMENT_RECYCLE 0x40 /* spec-3.13 D3: COMMITTED -> RECYCLABLE */
#define XLOG_UNDO_SEGMENT_REUSE 0x50   /* spec-3.13 D4: whole-segment rebirth */
#define XLOG_UNDO_TT_SLOT_ABORT 0x60   /* spec-3.15 D5: prepared rollback targeted abort */
#define XLOG_UNDO_BLOCK_WRITE 0x70 /* spec-3.18 D2: undo data-block change (FPI/3-range delta) */
#define XLOG_UNDO_BLOCK_WRITE_MULTI                                                                \
	0x80 /* spec-3.25 D1b: one record covers N contiguous undo records + their                     \
		  * slot-dir span (deferred per-(xact,block) merge); 0x70 redo kept (Q7-A) */
#define XLOG_UNDO_TT_SLOT_SET_HEAD                                                                 \
	0x90 /* spec-4.8 D7-A: durably set TTSlot.first_undo_block (undo-chain head) from the 2PC       \
		  * record at ROLLBACK PREPARED, so D7 physical rollback can walk it after crash-restart */
#define XLOG_UNDO_TT_SLOT_CTRC_RELEASE 0xA0
/* spec-5.7a D1 (§3.1a M1c; amend #3): HW relation-extend authority durable record. */
#define XLOG_HW_RESERVE 0xB0 /* per-batch HWM advance, flushed before the master replies */
#define XLOG_UNDO_RECOVERY_TT_ABORT 0xC0

StaticAssertDecl((XLOG_UNDO_SEGMENT_INIT & XLR_INFO_MASK) == 0,
				 "cluster undo WAL opcodes must leave XLR_INFO_MASK bits clear");
StaticAssertDecl((XLOG_UNDO_TT_SLOT_BIND & XLR_INFO_MASK) == 0,
				 "cluster undo WAL opcodes must leave XLR_INFO_MASK bits clear");
StaticAssertDecl((XLOG_UNDO_TT_SLOT_COMMIT & XLR_INFO_MASK) == 0,
				 "cluster undo WAL opcodes must leave XLR_INFO_MASK bits clear");
StaticAssertDecl((XLOG_UNDO_SEGMENT_RECYCLE & XLR_INFO_MASK) == 0,
				 "cluster undo WAL opcodes must leave XLR_INFO_MASK bits clear");
StaticAssertDecl((XLOG_UNDO_SEGMENT_REUSE & XLR_INFO_MASK) == 0,
				 "cluster undo WAL opcodes must leave XLR_INFO_MASK bits clear");
StaticAssertDecl((XLOG_UNDO_TT_SLOT_ABORT & XLR_INFO_MASK) == 0,
				 "cluster undo WAL opcodes must leave XLR_INFO_MASK bits clear");
StaticAssertDecl((XLOG_UNDO_BLOCK_WRITE & XLR_INFO_MASK) == 0,
				 "cluster undo WAL opcodes must leave XLR_INFO_MASK bits clear");
StaticAssertDecl((XLOG_UNDO_TT_SLOT_SET_HEAD & XLR_INFO_MASK) == 0,
				 "cluster undo WAL opcodes must leave XLR_INFO_MASK bits clear");
StaticAssertDecl((XLOG_UNDO_TT_SLOT_CTRC_RELEASE & XLR_INFO_MASK) == 0,
				 "cluster undo WAL opcodes must leave XLR_INFO_MASK bits clear");
StaticAssertDecl((XLOG_HW_RESERVE & XLR_INFO_MASK) == 0,
				 "cluster undo WAL opcodes must leave XLR_INFO_MASK bits clear");
StaticAssertDecl((XLOG_UNDO_RECOVERY_TT_ABORT & XLR_INFO_MASK) == 0,
				 "cluster undo WAL opcodes must leave XLR_INFO_MASK bits clear");


/*
 * On-disk WAL payload layout for XLOG_UNDO_SEGMENT_INIT.
 *
 *   payload = 12-byte fixed header + BLCKSZ-byte page image.
 *   Stored sequentially in a single XLogRegisterData block.
 *
 *   v0.2 P1-A: payload uses a custom path-based identification
 *   (instance + segment_id) rather than RelFileLocator/BlockNumber
 *   because pg_undo/ files live outside PG's relfilenode namespace.
 *   redo handler resolves the path via cluster_undo_path_resolve()
 *   and pwrites directly.
 *
 *   Hardening v1.0.4 P2-1: header is 12 bytes (not the "6-byte"
 *   v1.0.3 doc claimed); _pad[1] + _pad2[2] add up to 5 padding bytes
 *   that round segment_id to its uint32 8-byte alignment slot
 *   (1 + 1 + 4 + 4 = 10 bytes data; layout pads to offset 8 for
 *   segment_id, total struct size 12).  StaticAssertDecl below locks
 *   the on-disk WAL ABI; future maintainers see the assert fire if
 *   a field add / reorder breaks cross-version replay.
 */
typedef struct xl_cluster_undo_segment_init {
	uint8 instance;	   /* offset 0; 1 byte; owner instance (1..128); spec-1.21 Q5 */
	uint8 _pad[1];	   /* offset 1; 1 byte; alignment pad */
	uint16 _pad2[2];   /* offset 2; 4 bytes; pad up to uint32 alignment */
	uint32 segment_id; /* offset 8; 4 bytes */
					   /* Followed by char page_image[BLCKSZ] (segment header block 0). */
} xl_cluster_undo_segment_init;

/*
 * WAL ABI invariants (Hardening v1.0.4 P2-1; lessons SSOT L45 ext).
 *
 *   StaticAssertDecl locks struct size + segment_id offset so cross-
 *   version replay (mixed 1.22 / 1.23+ binaries) catches incompatible
 *   field add / reorder at compile time.
 */
StaticAssertDecl(sizeof(xl_cluster_undo_segment_init) == 12,
				 "xl_cluster_undo_segment_init must be exactly 12 bytes "
				 "(WAL ABI lock; Hardening v1.0.4 P2-1)");
StaticAssertDecl(offsetof(xl_cluster_undo_segment_init, segment_id) == 8,
				 "xl_cluster_undo_segment_init.segment_id must be at offset 8 "
				 "(uint32 8-byte alignment slot; Hardening v1.0.4 P2-1)");

#define CLUSTER_UNDO_TT_BIND_VERSION 1

typedef struct xl_undo_tt_slot_bind {
	uint32 segment_id;
	uint32 segment_generation;
	TransactionId xid;
	uint16 slot_offset;
	uint16 wrap;
	uint8 instance;
	uint8 format_version;
	uint8 flags;
	uint8 reserved8;
	uint32 reserved32;
} xl_undo_tt_slot_bind;

StaticAssertDecl(sizeof(xl_undo_tt_slot_bind) == 24,
				 "xl_undo_tt_slot_bind must be exactly 24 bytes");
StaticAssertDecl(offsetof(xl_undo_tt_slot_bind, segment_generation) == 4,
				 "bind segment generation offset must remain fixed");
StaticAssertDecl(offsetof(xl_undo_tt_slot_bind, xid) == 8, "bind xid offset must remain fixed");
StaticAssertDecl(offsetof(xl_undo_tt_slot_bind, instance) == 16,
				 "bind identity trailer offset must remain fixed");

/* Explicit V2 identity prefix. V1's reserved bytes keep their old meaning. */
#define CLUSTER_UNDO_TT_IDENTITY_V2_VERSION 2

typedef struct xl_undo_tt_identity_v2 {
	uint32 segment_id;
	uint32 segment_generation;
	TransactionId xid;
	uint16 slot_offset;
	uint16 wrap;
	uint8 instance;
	uint8 format_version;
	uint16 flags;
	uint32 reserved;
	uint64 original_full_xid;
} xl_undo_tt_identity_v2;

StaticAssertDecl(sizeof(xl_undo_tt_identity_v2) == 32,
				 "TT V2 identity prefix must be exactly 32 bytes");
StaticAssertDecl(offsetof(xl_undo_tt_identity_v2, segment_id) == 0,
				 "TT V2 segment offset must remain fixed");
StaticAssertDecl(offsetof(xl_undo_tt_identity_v2, segment_generation) == 4,
				 "TT V2 generation offset must remain fixed");
StaticAssertDecl(offsetof(xl_undo_tt_identity_v2, xid) == 8,
				 "TT V2 xid offset must remain fixed");
StaticAssertDecl(offsetof(xl_undo_tt_identity_v2, slot_offset) == 12,
				 "TT V2 slot offset must remain fixed");
StaticAssertDecl(offsetof(xl_undo_tt_identity_v2, wrap) == 14,
				 "TT V2 wrap offset must remain fixed");
StaticAssertDecl(offsetof(xl_undo_tt_identity_v2, instance) == 16,
				 "TT V2 instance offset must remain fixed");
StaticAssertDecl(offsetof(xl_undo_tt_identity_v2, format_version) == 17,
				 "TT V2 version offset must remain fixed");
StaticAssertDecl(offsetof(xl_undo_tt_identity_v2, flags) == 18,
				 "TT V2 flags offset must remain fixed");
StaticAssertDecl(offsetof(xl_undo_tt_identity_v2, reserved) == 20,
				 "TT V2 reserved offset must remain fixed");
StaticAssertDecl(offsetof(xl_undo_tt_identity_v2, original_full_xid) == 24,
				 "TT V2 original FullXid offset must remain fixed");

/* Pure shape/identity parse, also used by frontend rmgrdesc. Copy first:
 * main data need not be aligned. No epoch inference or target authority. */
static inline bool
cluster_undo_tt_bind_v2_decode(const void *payload, Size length, xl_undo_tt_identity_v2 *out)
{
	xl_undo_tt_identity_v2 rec;

	if (payload == NULL || out == NULL || length != sizeof(rec))
		return false;
	memcpy(&rec, payload, sizeof(rec));
	if (rec.format_version != CLUSTER_UNDO_TT_IDENTITY_V2_VERSION || rec.flags != 0
		|| rec.reserved != 0 || !TransactionIdIsNormal(rec.xid)
		|| rec.original_full_xid == UINT64_MAX
		|| (TransactionId)rec.original_full_xid != rec.xid)
		return false;
	*out = rec;
	return true;
}

typedef struct xl_undo_tt_slot_commit_v2 {
	xl_undo_tt_identity_v2 identity;
	SCN commit_scn;
} xl_undo_tt_slot_commit_v2;

typedef struct xl_undo_tt_slot_set_head_v2 {
	xl_undo_tt_identity_v2 identity;
	UBA first_undo_block;
} xl_undo_tt_slot_set_head_v2;

StaticAssertDecl(sizeof(xl_undo_tt_slot_commit_v2) == 40
				 && offsetof(xl_undo_tt_slot_commit_v2, identity) == 0
				 && offsetof(xl_undo_tt_slot_commit_v2, commit_scn) == 32,
				 "TT V2 standalone commit is a 32-byte identity followed by SCN");
StaticAssertDecl(sizeof(xl_undo_tt_slot_set_head_v2) == 48
				 && offsetof(xl_undo_tt_slot_set_head_v2, identity) == 0
				 && offsetof(xl_undo_tt_slot_set_head_v2, first_undo_block) == 32,
				 "TT V2 top-only head is a 32-byte identity followed by UBA");

static inline bool
cluster_undo_tt_commit_v2_decode(const void *payload, Size length,
								 xl_undo_tt_slot_commit_v2 *out)
{
	xl_undo_tt_slot_commit_v2 rec;

	if (payload == NULL || out == NULL || length != sizeof(rec))
		return false;
	memcpy(&rec, payload, sizeof(rec));
	if (!cluster_undo_tt_bind_v2_decode(&rec.identity, sizeof(rec.identity), &rec.identity)
		|| !SCN_VALID(rec.commit_scn) || rec.commit_scn == UINT64_MAX)
		return false;
	*out = rec;
	return true;
}

static inline bool
cluster_undo_tt_set_head_v2_decode(const void *payload, Size length,
								   xl_undo_tt_slot_set_head_v2 *out)
{
	xl_undo_tt_slot_set_head_v2 rec;

	if (payload == NULL || out == NULL || length != sizeof(rec))
		return false;
	memcpy(&rec, payload, sizeof(rec));
	if (!cluster_undo_tt_bind_v2_decode(&rec.identity, sizeof(rec.identity), &rec.identity))
		return false;
	*out = rec;
	return true;
}

/*
 * On-disk WAL payload for XLOG_HW_RESERVE (spec-5.7a D1, §3.1a M1c).
 *
 *   A durable HWM advance.  The master writes + XLogFlush's this BEFORE it
 *   replies a block range, so the advanced HWM is durable before any block is
 *   used (a master crash between the advance and the flush loses the volatile
 *   shmem HWM and the unflushed record, but the reply never went out, so the
 *   range is never used -- no block is ever used without a durable reservation).
 *   new_hwm is the next-free block after the batch; granted is the batch size
 *   (observability).  Redo / remaster rebuild raises the authority HWM to
 *   new_hwm (monotone).  24-byte fixed record, no page image.
 */
typedef struct xl_hw_reserve {
	uint32 dbOid;	  /* offset 0 */
	uint32 relNumber; /* offset 4 */
	uint32 spcOid;	  /* offset 8 */
	uint32 fork;	  /* offset 12 */
	uint32 new_hwm;	  /* offset 16; BlockNumber after the advance */
	uint32 granted;	  /* offset 20; blocks granted in this batch */
} xl_hw_reserve;

StaticAssertDecl(sizeof(xl_hw_reserve) == 24, "xl_hw_reserve WAL ABI lock (spec-5.7a §3.1a M1c)");


/*
 * On-disk WAL payload for XLOG_UNDO_TT_SLOT_COMMIT (spec-3.11 D3).
 *
 *   24-byte fixed delta record (NO page image): identifies one TTSlot in the
 *   undo segment header block 0 and the commit_scn to durably stamp.  Unlike
 *   XLOG_UNDO_SEGMENT_INIT (full page image), this is a delta -- redo does a
 *   block-0 read-modify-write of the single slot, gated by the last-writer-wins
 *   wrap predicate (spec-3.11 v0.3 F1): rec.wrap >= slot.wrap applies (fresh
 *   UNUSED slot, FREE-path same-wrap reuse, recycle, or idempotent replay);
 *   rec.wrap < slot.wrap is stale and skipped.  A legal same-wrap/different-xid
 *   record can occur because BIND is not WAL-logged and FREE-path slot reuse
 *   does not bump wrap.
 *
 *   `instance` is carried in-record (like xl_cluster_undo_segment_init) so the
 *   redo handler resolves pg_undo/instance_<N>/seg_<id>.dat without depending on
 *   cluster_node_id (path-based, outside RelFileLocator namespace).
 *
 *   spec-3.11 v0.2.1 §2.3 carried no instance field; coding (step 1) found redo
 *   path resolution requires it -- folded into the 24B layout's pad slot (规则 10
 *   sync: spec §2.3 to amend at step-7 review).
 */
typedef struct xl_undo_tt_slot_commit {
	uint32 segment_id;	  /* offset 0;  4 B */
	uint16 slot_offset;	  /* offset 4;  2 B; [0, TT_SLOTS_PER_SEGMENT-1] raw (L48) */
	uint16 wrap;		  /* offset 6;  2 B; reuse generation */
	TransactionId xid;	  /* offset 8;  4 B; slot owner xid */
	uint8 instance;		  /* offset 12; 1 B; owner instance (1..128) */
	uint8 _pad[3];		  /* offset 13; 3 B; pad up to SCN 8-byte alignment */
	SCN commit_scn;		  /* offset 16; 8 B */
} xl_undo_tt_slot_commit; /* total 24 B */

/*
 * On-disk WAL payload for XLOG_UNDO_TT_SLOT_ABORT (spec-3.15 D5).
 *
 *   ROLLBACK PREPARED's durable TT resolve: stamp the slot
 *   TT_SLOT_ABORTED while PRESERVING xid/wrap identity (V-2: clearing
 *   to UNUSED would make later by-exact-key lookups miss and fail
 *   closed 53R97 where a silent invisible is the correct answer).
 *   Redo reuses the 0x30 last-writer-wins decision table
 *   (cluster_tt_durable_redo_decide): same wrap/xid ordering, APPLY
 *   writes ABORTED + InvalidScn.
 */
typedef struct xl_undo_tt_slot_abort {
	uint32 segment_id;
	uint16 slot_offset;
	uint16 wrap;
	TransactionId xid;
	uint8 instance;
	uint8 _pad[3];
} xl_undo_tt_slot_abort;

StaticAssertDecl(sizeof(xl_undo_tt_slot_abort) == 16,
				 "spec-3.15: xl_undo_tt_slot_abort is 16 bytes, no implicit padding");

#define CLUSTER_UNDO_TT_ABORT_EXACT_VERSION ((uint8)1)

typedef struct xl_undo_tt_slot_abort_exact {
	uint32 segment_id;
	uint32 segment_generation;
	TransactionId xid;
	uint16 slot_offset;
	uint16 wrap;
	uint8 instance;
	uint8 format_version;
	uint16 flags;
	uint32 reserved;
} xl_undo_tt_slot_abort_exact;

StaticAssertDecl(sizeof(xl_undo_tt_slot_abort_exact) == 24,
				 "exact TT abort WAL payload must be 24 bytes");
StaticAssertDecl(offsetof(xl_undo_tt_slot_abort_exact, segment_generation) == 4,
				 "exact TT abort generation must be at offset 4");

/*
 * On-disk WAL payload for XLOG_UNDO_TT_SLOT_SET_HEAD (spec-4.8 D7-A).
 *
 *   Durably stamps TTSlot.first_undo_block (the undo-chain head) onto block 0,
 *   gated by the slot still owning (xid, wrap) -- it does NOT change slot.status
 *   (a separate 0x60 abort sets ABORTED).  Emitted at ROLLBACK PREPARED
 *   prefinish from the 2PC record's captured head, so D7 physical rollback can
 *   walk the chain after a crash-restart.  The 16-byte fixed prefix mirrors
 *   xl_undo_tt_slot_abort; first_undo_block follows.
 */
typedef struct xl_undo_tt_slot_set_head {
	uint32 segment_id;
	uint16 slot_offset;
	uint16 wrap;
	TransactionId xid;
	uint8 instance;
	uint8 _pad[3];
	UBA first_undo_block; /* 16B undo-chain head */
} xl_undo_tt_slot_set_head;

StaticAssertDecl(sizeof(xl_undo_tt_slot_set_head) == 32,
				 "spec-4.8 D7-A: xl_undo_tt_slot_set_head is 32 bytes, no implicit padding");

/* Explicit 80B operation branch of the existing 0x90 opcode. The flag is
 * illegal in a 32B record; a zero flag is illegal in an 80B record. */
#define CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG 0x01

typedef struct xl_undo_tt_slot_set_head_operation {
	xl_undo_tt_slot_set_head head;
	UndoOperationTrailer operation;
} xl_undo_tt_slot_set_head_operation;

StaticAssertDecl(sizeof(xl_undo_tt_slot_set_head_operation) == 80, "operation head WAL is 80B");
StaticAssertDecl(offsetof(xl_undo_tt_slot_set_head_operation, operation) == 32,
				 "operation head tail starts at byte 32");

typedef enum ClusterUndoHeadOperationDecision {
	CLUSTER_UNDO_HEAD_OPERATION_BLOCKED,
	CLUSTER_UNDO_HEAD_OPERATION_APPLY,
	CLUSTER_UNDO_HEAD_OPERATION_ALREADY,
	CLUSTER_UNDO_HEAD_OPERATION_STALE
} ClusterUndoHeadOperationDecision;

static inline bool
cluster_undo_head_operation_valid(const xl_undo_tt_slot_set_head_operation *record)
{
	UndoRecordHeader child = { 0 };
	uint32 segment, block;
	uint16 slot, row;
	const xl_undo_tt_slot_set_head *head;

	if (record == NULL)
		return false;
	head = &record->head;
	child.xid = (TransactionId)record->operation.operation_fxid;
	return head->instance > 0 && head->instance <= SCN_MAX_VALID_NODE_ID + 1 && head->segment_id > 0
		   && (head->segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE + 1 == head->instance
		   && head->slot_offset < TT_SLOTS_PER_SEGMENT && head->wrap != TT_WRAP_INVALID
		   && TransactionIdIsNormal(head->xid)
		   && head->_pad[0] == CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG && head->_pad[1] == 0
		   && head->_pad[2] == 0
		   && uba_decode_record(head->first_undo_block, &segment, &block, &slot, &row)
		   && slot == head->slot_offset
		   && row < (BLCKSZ - sizeof(UndoBlockHeader)) / sizeof(UndoSlotDirEntry)
		   && uba_origin_node_id(head->first_undo_block) == head->instance - 1
		   && cluster_undo_operation_trailer_valid(&child, &record->operation)
		   && record->operation.effect_state == CLUSTER_SAVEPOINT_EFFECT_LIVE
		   && (TransactionId)record->operation.canonical_top_fxid == head->xid;
}

/* Structural TT candidate only. Native redo additionally proves the exact
 * control at the retained UBA; E1 installs its candidates in source WAL order. */
static inline ClusterUndoHeadOperationDecision
cluster_undo_head_operation_decide(uint32 generation, const TTSlot *slot,
								   const xl_undo_tt_slot_set_head_operation *record)
{
	if (!cluster_undo_head_operation_valid(record) || slot == NULL || generation == UINT32_MAX
		|| slot->status > TT_SLOT_RECYCLABLE)
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	if (generation > record->operation.canonical_segment_generation)
		return CLUSTER_UNDO_HEAD_OPERATION_STALE;
	if (generation < record->operation.canonical_segment_generation)
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	if (slot->wrap > record->head.wrap && slot->wrap != TT_WRAP_INVALID)
		return CLUSTER_UNDO_HEAD_OPERATION_STALE;
	if (slot->wrap != record->head.wrap || slot->xid != record->head.xid)
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	if (slot->status == TT_SLOT_COMMITTED || slot->status == TT_SLOT_ABORTED) {
		if ((slot->flags & ~TT_SLOT_FLAGS_KNOWN) != 0
			|| (slot->status == TT_SLOT_COMMITTED) != SCN_VALID(slot->commit_scn))
			return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
		return CLUSTER_UNDO_HEAD_OPERATION_STALE;
	}
	if (slot->status != TT_SLOT_ACTIVE || slot->flags != TT_FLAGS_RESERVED
		|| slot->commit_scn != InvalidScn)
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	return cluster_undo_record_uba_equal(slot->first_undo_block, record->head.first_undo_block)
			   ? CLUSTER_UNDO_HEAD_OPERATION_ALREADY
			   : CLUSTER_UNDO_HEAD_OPERATION_APPLY;
}

static inline bool
cluster_undo_head_operation_matches_control(const xl_undo_tt_slot_set_head_operation *record,
											const UndoRecordHeader *control, const void *payload,
											size_t payload_bytes)
{
	UndoSavepointRollbackPayload body;
	UndoOperationTrailer operation;

	return cluster_undo_head_operation_valid(record) && control != NULL
		   && cluster_undo_record_decode_rollback_payload(control, payload, payload_bytes, &body,
														  &operation)
		   && body.phase != UNDO_SAVEPOINT_ROLLBACK_RESERVED
		   && body.rollback_sequence == record->operation.operation_sequence
		   && memcmp(&operation, &record->operation, sizeof(operation)) == 0
		   && control->origin_node_id == record->head.instance - 1
		   && control->tt_slot_segment_id == record->head.segment_id
		   && control->tt_slot_id == (uint32)record->head.slot_offset + 1
		   && control->tt_wrap_plus1 == (uint32)record->head.wrap + 1
		   && !cluster_undo_record_uba_equal(record->head.first_undo_block, body.start_uba)
		   && !cluster_undo_record_uba_equal(record->head.first_undo_block, body.stop_uba)
		   && !cluster_undo_record_uba_equal(record->head.first_undo_block, body.next_uba);
}

/* Explicit TT40 operation branch: the original 48B trailer is unchanged.
 * The prefix binds the canonical top, never the child operation FullXid. */
typedef struct xl_undo_tt_slot_set_head_operation_v2 {
	xl_undo_tt_slot_set_head_v2 head;
	UndoOperationTrailer operation;
} xl_undo_tt_slot_set_head_operation_v2;

StaticAssertDecl(sizeof(xl_undo_tt_slot_set_head_operation_v2) == 96,
				 "TT40 operation head WAL is 96B");
StaticAssertDecl(offsetof(xl_undo_tt_slot_set_head_operation_v2, operation) == 48,
				 "TT40 operation tail starts at byte 48");

/* Pure structural projection for the original retained-chain/control checks.
 * It is never a legacy mutation request or a source of an inferred epoch. */
static inline bool
cluster_undo_head_operation_v2_project(const xl_undo_tt_slot_set_head_operation_v2 *record,
									  xl_undo_tt_slot_set_head_operation *legacy)
{
	xl_undo_tt_identity_v2 identity;
	xl_undo_tt_slot_set_head_operation candidate = { 0 };

	if (record == NULL || legacy == NULL
		|| record->head.identity.flags != CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG)
		return false;
	identity = record->head.identity;
	identity.flags = 0;
	if (!cluster_undo_tt_bind_v2_decode(&identity, sizeof(identity), &identity)
		|| identity.segment_generation != record->operation.canonical_segment_generation
		|| identity.original_full_xid != record->operation.canonical_top_fxid)
		return false;
	candidate.head.segment_id = identity.segment_id;
	candidate.head.slot_offset = identity.slot_offset;
	candidate.head.wrap = identity.wrap;
	candidate.head.xid = identity.xid;
	candidate.head.instance = identity.instance;
	candidate.head._pad[0] = CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG;
	candidate.head.first_undo_block = record->head.first_undo_block;
	candidate.operation = record->operation;
	if (!cluster_undo_head_operation_valid(&candidate))
		return false;
	*legacy = candidate;
	return true;
}

static inline bool
cluster_undo_tt_set_head_operation_v2_decode(const void *payload, Size length,
											xl_undo_tt_slot_set_head_operation_v2 *out)
{
	xl_undo_tt_slot_set_head_operation_v2 record;
	xl_undo_tt_slot_set_head_operation legacy;

	if (payload == NULL || out == NULL || length != sizeof(record))
		return false;
	memcpy(&record, payload, sizeof(record));
	if (!cluster_undo_head_operation_v2_project(&record, &legacy))
		return false;
	*out = record;
	return true;
}

/* Same-generation/wrap TT40 ownership requires the whole original FullXid.
 * A numerically newer FullXid is never used as a stale/reuse proof. */
static inline ClusterUndoHeadOperationDecision
cluster_undo_head_operation_v2_decide(uint32 generation, const TTSlotV2 *slot,
									 const xl_undo_tt_slot_set_head_operation_v2 *record)
{
	xl_undo_tt_slot_set_head_operation legacy;
	TTSlot prefix;

	if (slot == NULL || !cluster_undo_head_operation_v2_project(record, &legacy))
		return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	if (generation == record->head.identity.segment_generation) {
		if (slot->wrap == TT_WRAP_INVALID || (slot->flags & ~TT_SLOT_FLAGS_KNOWN) != 0
			|| slot->commit_scn == UINT64_MAX)
			return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
		if (slot->status == TT_SLOT_UNUSED) {
			if (!TTSlotV2_is_zero(slot))
				return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
		} else if (!TransactionIdIsNormal(slot->xid) || slot->original_full_xid == UINT64_MAX
				   || (TransactionId)slot->original_full_xid != slot->xid)
			return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
		if (slot->wrap == record->head.identity.wrap
			&& slot->original_full_xid != record->head.identity.original_full_xid)
			return CLUSTER_UNDO_HEAD_OPERATION_BLOCKED;
	}
	memcpy(&prefix, slot, sizeof(prefix));
	return cluster_undo_head_operation_decide(generation, &prefix, &legacy);
}

/* Existing recovery authority and retained-control proof, before any write. */
extern ClusterUndoHeadOperationDecision
cluster_tt_durable_set_head_operation_preflight(const xl_undo_tt_slot_set_head_operation *record);
extern void
cluster_tt_durable_redo_set_head_operation(const xl_undo_tt_slot_set_head_operation *record);
extern ClusterUndoHeadOperationDecision
cluster_tt_durable_set_head_operation_v2_preflight(
	const xl_undo_tt_slot_set_head_operation_v2 *record, const char *expected_block);
extern XLogRecPtr
cluster_undo_emit_tt_slot_set_head_operation_v2(
	const xl_undo_tt_slot_set_head_operation_v2 *record);

/* Spec 8.4D §12.10: field-coded canonical terminal-reference release
 * certificate.  The struct is the decoded logical form; WAL always carries
 * the exact little-endian 96-byte encoding produced below. */
#define CLUSTER_UNDO_TT_CTRC_RELEASE_VERSION UINT8_C(1)
#define CLUSTER_UNDO_TT_CTRC_RELEASE_ALL_TOUCHED_ACKED UINT8_C(0x01)
#define CLUSTER_UNDO_TT_CTRC_RELEASE_BYTES 96

typedef struct xl_undo_tt_slot_ctrc_release_v1 {
	uint32 segment_id;
	uint32 segment_generation;
	TransactionId xid;
	uint32 cluster_epoch;
	uint64 root_id;
	uint64 root_generation;
	uint64 formation_epoch;
	uint64 admission_record_generation;
	uint64 seal_generation;
	uint64 touched_nodes_low;
	uint64 touched_nodes_high;
	uint8 ack_set_digest[16];
	uint16 slot_offset;
	uint16 slot_wrap;
	uint8 owner_instance;
	uint8 terminal_status;
	uint8 format_version;
	uint8 flags;
} xl_undo_tt_slot_ctrc_release_v1;

StaticAssertDecl(sizeof(xl_undo_tt_slot_ctrc_release_v1) == CLUSTER_UNDO_TT_CTRC_RELEASE_BYTES,
				 "CTRC release WAL payload must remain exactly 96 bytes");
StaticAssertDecl(offsetof(xl_undo_tt_slot_ctrc_release_v1, ack_set_digest) == 72,
				 "CTRC release digest offset must remain fixed");
StaticAssertDecl(offsetof(xl_undo_tt_slot_ctrc_release_v1, slot_offset) == 88,
				 "CTRC release identity trailer offset must remain fixed");

static inline void
cluster_undo_tt_ctrc_put_u16_le(uint8 *bytes, uint16 value)
{
	bytes[0] = (uint8)value;
	bytes[1] = (uint8)(value >> 8);
}

static inline void
cluster_undo_tt_ctrc_put_u32_le(uint8 *bytes, uint32 value)
{
	bytes[0] = (uint8)value;
	bytes[1] = (uint8)(value >> 8);
	bytes[2] = (uint8)(value >> 16);
	bytes[3] = (uint8)(value >> 24);
}

static inline void
cluster_undo_tt_ctrc_put_u64_le(uint8 *bytes, uint64 value)
{
	int i;

	for (i = 0; i < 8; i++)
		bytes[i] = (uint8)(value >> (i * 8));
}

static inline uint16
cluster_undo_tt_ctrc_get_u16_le(const uint8 *bytes)
{
	return (uint16)bytes[0] | ((uint16)bytes[1] << 8);
}

static inline uint32
cluster_undo_tt_ctrc_get_u32_le(const uint8 *bytes)
{
	return (uint32)bytes[0] | ((uint32)bytes[1] << 8) | ((uint32)bytes[2] << 16)
		   | ((uint32)bytes[3] << 24);
}

static inline uint64
cluster_undo_tt_ctrc_get_u64_le(const uint8 *bytes)
{
	uint64 value = 0;
	int i;

	for (i = 0; i < 8; i++)
		value |= ((uint64)bytes[i]) << (i * 8);
	return value;
}

static inline bool
cluster_undo_tt_ctrc_release_valid(const xl_undo_tt_slot_ctrc_release_v1 *record)
{
	return record != NULL && record->segment_id != 0 && TransactionIdIsNormal(record->xid)
		   && record->root_id != 0 && record->root_generation != 0
		   && record->admission_record_generation != 0 && record->seal_generation != 0
		   && record->touched_nodes_high == 0
		   && (record->touched_nodes_low & ~UINT64_C(0xffff)) == 0
		   && record->slot_offset < TT_SLOTS_PER_SEGMENT && record->slot_wrap != TT_WRAP_INVALID
		   && record->owner_instance != 0 && record->owner_instance <= 128
		   && (record->terminal_status == TT_SLOT_COMMITTED
			   || record->terminal_status == TT_SLOT_ABORTED)
		   && record->format_version == CLUSTER_UNDO_TT_CTRC_RELEASE_VERSION
		   && record->flags == CLUSTER_UNDO_TT_CTRC_RELEASE_ALL_TOUCHED_ACKED;
}

static inline bool
cluster_undo_tt_ctrc_release_encode(const xl_undo_tt_slot_ctrc_release_v1 *record,
									uint8 bytes[CLUSTER_UNDO_TT_CTRC_RELEASE_BYTES])
{
	if (bytes != NULL)
		memset(bytes, 0, CLUSTER_UNDO_TT_CTRC_RELEASE_BYTES);
	if (bytes == NULL || !cluster_undo_tt_ctrc_release_valid(record))
		return false;
	cluster_undo_tt_ctrc_put_u32_le(bytes + 0, record->segment_id);
	cluster_undo_tt_ctrc_put_u32_le(bytes + 4, record->segment_generation);
	cluster_undo_tt_ctrc_put_u32_le(bytes + 8, record->xid);
	cluster_undo_tt_ctrc_put_u32_le(bytes + 12, record->cluster_epoch);
	cluster_undo_tt_ctrc_put_u64_le(bytes + 16, record->root_id);
	cluster_undo_tt_ctrc_put_u64_le(bytes + 24, record->root_generation);
	cluster_undo_tt_ctrc_put_u64_le(bytes + 32, record->formation_epoch);
	cluster_undo_tt_ctrc_put_u64_le(bytes + 40, record->admission_record_generation);
	cluster_undo_tt_ctrc_put_u64_le(bytes + 48, record->seal_generation);
	cluster_undo_tt_ctrc_put_u64_le(bytes + 56, record->touched_nodes_low);
	cluster_undo_tt_ctrc_put_u64_le(bytes + 64, record->touched_nodes_high);
	memcpy(bytes + 72, record->ack_set_digest, sizeof(record->ack_set_digest));
	cluster_undo_tt_ctrc_put_u16_le(bytes + 88, record->slot_offset);
	cluster_undo_tt_ctrc_put_u16_le(bytes + 90, record->slot_wrap);
	bytes[92] = record->owner_instance;
	bytes[93] = record->terminal_status;
	bytes[94] = record->format_version;
	bytes[95] = record->flags;
	return true;
}

static inline bool
cluster_undo_tt_ctrc_release_decode(const uint8 bytes[CLUSTER_UNDO_TT_CTRC_RELEASE_BYTES],
									xl_undo_tt_slot_ctrc_release_v1 *record_out)
{
	xl_undo_tt_slot_ctrc_release_v1 record;

	if (record_out != NULL)
		memset(record_out, 0, sizeof(*record_out));
	if (bytes == NULL || record_out == NULL)
		return false;
	memset(&record, 0, sizeof(record));
	record.segment_id = cluster_undo_tt_ctrc_get_u32_le(bytes + 0);
	record.segment_generation = cluster_undo_tt_ctrc_get_u32_le(bytes + 4);
	record.xid = cluster_undo_tt_ctrc_get_u32_le(bytes + 8);
	record.cluster_epoch = cluster_undo_tt_ctrc_get_u32_le(bytes + 12);
	record.root_id = cluster_undo_tt_ctrc_get_u64_le(bytes + 16);
	record.root_generation = cluster_undo_tt_ctrc_get_u64_le(bytes + 24);
	record.formation_epoch = cluster_undo_tt_ctrc_get_u64_le(bytes + 32);
	record.admission_record_generation = cluster_undo_tt_ctrc_get_u64_le(bytes + 40);
	record.seal_generation = cluster_undo_tt_ctrc_get_u64_le(bytes + 48);
	record.touched_nodes_low = cluster_undo_tt_ctrc_get_u64_le(bytes + 56);
	record.touched_nodes_high = cluster_undo_tt_ctrc_get_u64_le(bytes + 64);
	memcpy(record.ack_set_digest, bytes + 72, sizeof(record.ack_set_digest));
	record.slot_offset = cluster_undo_tt_ctrc_get_u16_le(bytes + 88);
	record.slot_wrap = cluster_undo_tt_ctrc_get_u16_le(bytes + 90);
	record.owner_instance = bytes[92];
	record.terminal_status = bytes[93];
	record.format_version = bytes[94];
	record.flags = bytes[95];
	if (!cluster_undo_tt_ctrc_release_valid(&record))
		return false;
	*record_out = record;
	return true;
}

/* V2 retains the original field-coded offsets and appends the exact FullXid.
 * The nested V1 type describes those fields; its version is explicitly 2 here. */
#define CLUSTER_UNDO_TT_CTRC_RELEASE_V2_VERSION UINT8_C(2)
#define CLUSTER_UNDO_TT_CTRC_RELEASE_V2_BYTES 104

typedef struct xl_undo_tt_slot_ctrc_release_v2 {
	xl_undo_tt_slot_ctrc_release_v1 release;
	uint64 original_full_xid;
} xl_undo_tt_slot_ctrc_release_v2;

StaticAssertDecl(sizeof(xl_undo_tt_slot_ctrc_release_v2) == 104
				 && offsetof(xl_undo_tt_slot_ctrc_release_v2, release) == 0
				 && offsetof(xl_undo_tt_slot_ctrc_release_v1, format_version) == 94
				 && offsetof(xl_undo_tt_slot_ctrc_release_v2, original_full_xid) == 96,
				 "TT V2 release version and FullXid must be at bytes 94 and 96");

static inline bool
cluster_undo_tt_ctrc_release_v2_valid(const xl_undo_tt_slot_ctrc_release_v2 *record)
{
	xl_undo_tt_slot_ctrc_release_v1 fields;

	if (record == NULL
		|| record->release.format_version != CLUSTER_UNDO_TT_CTRC_RELEASE_V2_VERSION
		|| record->original_full_xid == UINT64_MAX
		|| (TransactionId)record->original_full_xid != record->release.xid)
		return false;
	fields = record->release;
	fields.format_version = CLUSTER_UNDO_TT_CTRC_RELEASE_VERSION;
	return cluster_undo_tt_ctrc_release_valid(&fields);
}

static inline bool
cluster_undo_tt_ctrc_release_v2_encode(const xl_undo_tt_slot_ctrc_release_v2 *record,
									 uint8 bytes[CLUSTER_UNDO_TT_CTRC_RELEASE_V2_BYTES])
{
	xl_undo_tt_slot_ctrc_release_v1 fields;

	if (bytes != NULL)
		memset(bytes, 0, CLUSTER_UNDO_TT_CTRC_RELEASE_V2_BYTES);
	if (bytes == NULL || !cluster_undo_tt_ctrc_release_v2_valid(record))
		return false;
	fields = record->release;
	fields.format_version = CLUSTER_UNDO_TT_CTRC_RELEASE_VERSION;
	if (!cluster_undo_tt_ctrc_release_encode(&fields, bytes))
		return false;
	bytes[94] = CLUSTER_UNDO_TT_CTRC_RELEASE_V2_VERSION;
	cluster_undo_tt_ctrc_put_u64_le(bytes + 96, record->original_full_xid);
	return true;
}

static inline bool
cluster_undo_tt_ctrc_release_v2_decode(const void *payload, Size length,
									 xl_undo_tt_slot_ctrc_release_v2 *out)
{
	xl_undo_tt_slot_ctrc_release_v2 rec;
	uint8 fields[CLUSTER_UNDO_TT_CTRC_RELEASE_BYTES];
	const uint8 *bytes = (const uint8 *)payload;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (payload == NULL || out == NULL || length != CLUSTER_UNDO_TT_CTRC_RELEASE_V2_BYTES)
		return false;
	if (bytes[94] != CLUSTER_UNDO_TT_CTRC_RELEASE_V2_VERSION)
		return false;
	/* Reuse the original complete field validation without changing input. */
	memcpy(fields, bytes, sizeof(fields));
	fields[94] = CLUSTER_UNDO_TT_CTRC_RELEASE_VERSION;
	if (!cluster_undo_tt_ctrc_release_decode(fields, &rec.release))
		return false;
	rec.release.format_version = CLUSTER_UNDO_TT_CTRC_RELEASE_V2_VERSION;
	rec.original_full_xid = cluster_undo_tt_ctrc_get_u64_le(bytes + 96);
	if (!cluster_undo_tt_ctrc_release_v2_valid(&rec))
		return false;
	*out = rec;
	return true;
}

typedef enum ClusterUndoTtCtrcReleaseRedoDecision {
	CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_APPLY = 0,
	CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_IDEMPOTENT,
	CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_SKIP_STALE,
	CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_CONFLICT
} ClusterUndoTtCtrcReleaseRedoDecision;

static inline ClusterUndoTtCtrcReleaseRedoDecision
cluster_undo_tt_ctrc_release_redo_decide(uint32 disk_generation, const TTSlot *slot,
										 const xl_undo_tt_slot_ctrc_release_v1 *record)
{
	if (slot == NULL || !cluster_undo_tt_ctrc_release_valid(record))
		return CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_CONFLICT;
	if (disk_generation > record->segment_generation)
		return CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_SKIP_STALE;
	if (disk_generation < record->segment_generation)
		return CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_CONFLICT;
	if (slot->wrap > record->slot_wrap)
		return CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_SKIP_STALE;
	if (slot->wrap < record->slot_wrap || slot->xid != record->xid
		|| slot->status != record->terminal_status || (slot->flags & ~TT_SLOT_FLAGS_KNOWN) != 0
		|| (slot->status == TT_SLOT_COMMITTED) != SCN_VALID(slot->commit_scn))
		return CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_CONFLICT;
	return (slot->flags & TT_SLOT_FLAG_CTRC_RELEASE_PROVEN) != 0
			   ? CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_IDEMPOTENT
			   : CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_APPLY;
}

/* Shared cold/online exact block-0 primitive for the decoded 0xA0 record. */
extern ClusterUndoTtCtrcReleaseRedoDecision
cluster_tt_durable_ctrc_release_preflight_exact(const xl_undo_tt_slot_ctrc_release_v1 *record);
extern void
cluster_tt_durable_redo_ctrc_release_slot_exact(const xl_undo_tt_slot_ctrc_release_v1 *record);

/*
 * On-disk WAL payload for XLOG_UNDO_SEGMENT_RECYCLE (spec-3.13 D3).
 *
 *   Generation-ordered state delta: redo applies new_state to block 0
 *   when the on-disk wrap_count equals expected_generation and the
 *   on-disk state is any legal not-newer lifecycle state.  Direct pg_undo
 *   header writes before the recycle transition are not all fsync-protected,
 *   so crash redo may legitimately see ALLOCATED / ACTIVE / COMMITTED even
 *   though the WAL recycle record proves the segment had reached COMMITTED
 *   at insert time.  spec-4.12a relies on exactly this tolerance: a *record*
 *   segment now also advances ACTIVE -> COMMITTED via a no-WAL direct header
 *   write (cluster_undo_try_mark_record_segment_committed), identical in shape
 *   to the TT-segment mark_committed, so its post-crash on-disk state is the
 *   same set of not-newer values and needs no new redo opcode.  A HIGHER disk
 *   generation means a later whole-segment
 *   reuse is already durable -> stale skip.  A LOWER disk generation is
 *   impossible once the preceding XLOG_UNDO_SEGMENT_REUSE has replayed ->
 *   corruption, PANIC (spec-3.13 v0.3 (2): no silent skip).
 *
 *   12 bytes, no implicit padding (explicit _pad).
 */
typedef struct xl_undo_segment_recycle {
	uint32 segment_id;			/* absolute segment id */
	uint32 expected_generation; /* hdr->wrap_count at transition time */
	uint8 instance;				/* owner instance (1-based) */
	uint8 old_state;			/* SEGMENT_COMMITTED */
	uint8 new_state;			/* SEGMENT_RECYCLABLE */
	uint8 _pad;					/* explicit padding */
} xl_undo_segment_recycle;

StaticAssertDecl(sizeof(xl_undo_segment_recycle) == 12,
				 "spec-3.13: xl_undo_segment_recycle is 12 bytes, no implicit padding");

/*
 * Pure redo decision for XLOG_UNDO_SEGMENT_RECYCLE (cluster_unit-tested;
 * spec-3.13 §2.4 redo table).  Header-inline so the table is testable
 * without linking the WAL machinery.
 */
typedef enum ClusterUndoSegRecycleRedo {
	CLUSTER_SEGRECYCLE_REDO_APPLY = 0,
	CLUSTER_SEGRECYCLE_REDO_SKIP_STALE = 1,		/* disk gen > rec gen: later reuse durable */
	CLUSTER_SEGRECYCLE_REDO_BAD_GENERATION = 2, /* disk gen < rec gen: impossible -> PANIC */
	CLUSTER_SEGRECYCLE_REDO_BAD_STATE = 3		/* same gen, illegal lifecycle state */
} ClusterUndoSegRecycleRedo;

static inline ClusterUndoSegRecycleRedo
cluster_undo_segment_recycle_redo_decide(uint32 disk_generation, uint8 disk_state,
										 const xl_undo_segment_recycle *rec)
{
	if (disk_generation > rec->expected_generation)
		return CLUSTER_SEGRECYCLE_REDO_SKIP_STALE;
	if (disk_generation < rec->expected_generation)
		return CLUSTER_SEGRECYCLE_REDO_BAD_GENERATION;
	if (disk_state <= rec->new_state)
		return CLUSTER_SEGRECYCLE_REDO_APPLY;
	return CLUSTER_SEGRECYCLE_REDO_BAD_STATE;
}


/*
 * On-disk WAL payload header for XLOG_UNDO_SEGMENT_REUSE (spec-3.13 D4).
 *
 *   Followed in the WAL record by the full BLCKSZ fresh block-0 image
 *   (state SEGMENT_ALLOCATED, TT slots zeroed, wrap_count ==
 *   new_generation).  Redo writes the image when the on-disk generation
 *   is not newer:
 *     disk gen >  new_generation -> stale skip (later reuse durable);
 *     disk gen <  old_generation -> PANIC (earlier REUSE replays must
 *                                   have aligned; lost-write corruption);
 *     otherwise (== old / == new / unreadable-fresh) -> APPLY image
 *     (idempotent; also repairs torn block-0 writes).
 */
typedef struct xl_undo_segment_reuse {
	uint32 segment_id;
	uint32 old_generation; /* generation being retired */
	uint32 new_generation; /* == old_generation + 1 */
	uint8 instance;
	uint8 _pad[3];
} xl_undo_segment_reuse;

StaticAssertDecl(sizeof(xl_undo_segment_reuse) == 16,
				 "spec-3.13: xl_undo_segment_reuse is 16 bytes, no implicit padding");

typedef enum ClusterUndoSegReuseRedo {
	CLUSTER_SEGREUSE_REDO_APPLY = 0,
	CLUSTER_SEGREUSE_REDO_SKIP_STALE = 1,
	CLUSTER_SEGREUSE_REDO_BAD_GENERATION = 2
} ClusterUndoSegReuseRedo;

static inline ClusterUndoSegReuseRedo
cluster_undo_segment_reuse_redo_decide(bool disk_header_valid, uint32 disk_generation,
									   const xl_undo_segment_reuse *rec)
{
	if (!disk_header_valid)
		return CLUSTER_SEGREUSE_REDO_APPLY; /* fresh / torn block 0: image repairs */
	if (disk_generation > rec->new_generation)
		return CLUSTER_SEGREUSE_REDO_SKIP_STALE;
	if (disk_generation < rec->old_generation)
		return CLUSTER_SEGREUSE_REDO_BAD_GENERATION;
	return CLUSTER_SEGREUSE_REDO_APPLY;
}

StaticAssertDecl(sizeof(xl_undo_tt_slot_commit) == 24,
				 "xl_undo_tt_slot_commit must be exactly 24 bytes (WAL ABI lock; "
				 "spec-3.11 §2.3 + L45/L48)");
StaticAssertDecl(offsetof(xl_undo_tt_slot_commit, commit_scn) == 16,
				 "xl_undo_tt_slot_commit.commit_scn must be at offset 16 "
				 "(SCN 8-byte alignment slot; spec-3.11 L45)");


/*
 * Bytes of UndoBlockHeader carried in a XLOG_UNDO_BLOCK_WRITE delta -- the
 * header up to (but excluding) block_lsn.  block_lsn is the record's own LSN
 * and is set from it on both write and redo;  it never travels in the WAL
 * body, so the delta's header prefix stops here (spec-3.18 D2 §2.6 v0.7).
 */
#define UNDO_BLOCK_HDR_PREFIX_LEN ((uint32)offsetof(UndoBlockHeader, block_lsn))

/*
 * On-disk WAL payload header for XLOG_UNDO_BLOCK_WRITE (spec-3.18 D2).
 *
 *   Protects an undo data-block change (block_no >= 1) once the undo buffer
 *   pool defers data-file flushes (D2b).  Two shapes, by has_fpi:
 *
 *     has_fpi=1: first post-checkpoint touch of this block (or a fresh block).
 *                The full BLCKSZ new-state image follows the header;  redo
 *                writes it wholesale, repairing any torn pre-checkpoint write.
 *     has_fpi=0: a later touch in the same checkpoint cycle.  Undo data blocks
 *                are append-only, so exactly three disjoint regions change,
 *                carried back-to-back after the header:
 *                  hdr_prefix : block[0, UNDO_BLOCK_HDR_PREFIX_LEN)
 *                  record     : block[rec_off, rec_off + rec_len)
 *                  slot       : block[slot_off, slot_off + sizeof(UndoSlotDirEntry))
 *
 *   Redo is unconditional + idempotent (no generation/LSN skip): recovery
 *   starts at the checkpoint redo point, so the first record seen for any
 *   block is its FPI and later deltas replay forward in LSN order.  After
 *   applying, redo sets the block's block_lsn = the record's own end LSN.
 *
 *   block 0 (segment header) is never carried here -- it keeps its own
 *   synchronous write-through + XLOG_UNDO_SEGMENT_INIT/REUSE full-image path.
 *
 *   16 bytes, no implicit padding (uint16 fields naturally aligned).
 */
typedef struct xl_undo_block_write {
	uint32 segment_id; /* offset  0;  4 B */
	uint32 block_no;   /* offset  4;  4 B; >= 1 (block 0 never carried here) */
	uint8 instance;	   /* offset  8;  1 B; owner instance (1..128) */
	uint8 has_fpi;	   /* offset  9;  1 B; 1 => BLCKSZ image; 0 => 3-range delta */
	uint16 rec_off;	   /* offset 10;  2 B; delta: new record start offset */
	uint16 rec_len;	   /* offset 12;  2 B; delta: new record length */
	uint16 slot_off;   /* offset 14;  2 B; delta: new slot dir entry offset */
} xl_undo_block_write; /* total 16 B */

StaticAssertDecl(sizeof(xl_undo_block_write) == 16,
				 "spec-3.18: xl_undo_block_write is 16 bytes, no implicit padding");

/*
 * cluster_undo_apply_block_write_fpi -- D2a full-page-image apply (pure;
 * cluster_unit-tested).  Restores the WAL image wholesale, then stamps
 * block_lsn with the record's own end LSN.  block_lsn never travels in the
 * WAL body (it IS the record LSN), so the image's block_lsn bytes are stale
 * and overwritten here -- the same way PG redo sets a page LSN (§2.6).
 */
static inline void
cluster_undo_apply_block_write_fpi(const char *fpi_image, XLogRecPtr record_lsn, char *out_block)
{
	memcpy(out_block, fpi_image, BLCKSZ);
	((UndoBlockHeader *)out_block)->block_lsn = record_lsn;
}

/*
 * cluster_undo_apply_block_write_delta -- D2b 3-range delta apply (pure;
 * cluster_unit-tested).  Patches an existing block image in place with the
 * header prefix [0, UNDO_BLOCK_HDR_PREFIX_LEN), the new record [rec_off,
 * +rec_len), and the new slot dir entry [slot_off, +sizeof(UndoSlotDirEntry))
 * carried back-to-back in delta_body, then stamps block_lsn from the record
 * LSN (never in the body -- §2.6).  The redo caller MUST have validated
 * rec_off / rec_len / slot_off bounds before calling.
 */
static inline void
cluster_undo_apply_block_write_delta(char *block, const xl_undo_block_write *rec,
									 const char *delta_body, XLogRecPtr record_lsn)
{
	const char *p = delta_body;

	/* header prefix [0, UNDO_BLOCK_HDR_PREFIX_LEN=40); excludes block_lsn @40
	 * (set from the record LSN, never carried in the delta body). */
	memcpy(block, p, UNDO_BLOCK_HDR_PREFIX_LEN);
	p += UNDO_BLOCK_HDR_PREFIX_LEN;
	memcpy(block + rec->rec_off, p, rec->rec_len); /* new record */
	p += rec->rec_len;
	memcpy(block + rec->slot_off, p, sizeof(UndoSlotDirEntry)); /* new slot dir entry */
	((UndoBlockHeader *)block)->block_lsn = record_lsn;
}

/*
 * spec-3.25 D1b: multi-record sibling of xl_undo_block_write.  One record
 * covers N physically contiguous undo records one transaction appended to one
 * block, plus their N contiguous slot-dir entries as a single span (slot_off =
 * the LOWEST entry offset, slot_len = N * sizeof(UndoSlotDirEntry)); has_fpi=1
 * degenerates to a BLCKSZ image applied by the shared FPI helper.
 *
 *   delta body layout: hdr prefix [0,40) ++ records span ++ slot-dir span
 */
typedef struct xl_undo_block_write_multi {
	uint32 segment_id;		 /* offset  0;  4 B */
	uint32 block_no;		 /* offset  4;  4 B; >= 1 */
	uint8 instance;			 /* offset  8;  1 B */
	uint8 has_fpi;			 /* offset  9;  1 B; 1 => BLCKSZ image; 0 => 3-span delta */
	uint16 rec_off;			 /* offset 10;  2 B; records span start */
	uint16 rec_len;			 /* offset 12;  2 B; records span length */
	uint16 slot_off;		 /* offset 14;  2 B; slot-dir span start (lowest offset) */
	uint16 slot_len;		 /* offset 16;  2 B; slot-dir span length */
	uint16 _pad;			 /* offset 18;  2 B; explicit (uint32 members align to 4; L45) */
} xl_undo_block_write_multi; /* total 20 B */

StaticAssertDecl(sizeof(xl_undo_block_write_multi) == 20,
				 "spec-3.25: xl_undo_block_write_multi is 20 bytes, no implicit padding");

/*
 * cluster_undo_apply_block_write_multi_delta -- D1b 3-span delta apply (pure;
 * cluster_unit-tested).  Same contract as the single-record delta apply, with
 * the slot-dir span length carried in the record.  The redo caller MUST have
 * validated all bounds (fail-closed) before calling.
 */
static inline void
cluster_undo_apply_block_write_multi_delta(char *block, const xl_undo_block_write_multi *rec,
										   const char *delta_body, XLogRecPtr record_lsn)
{
	const char *p = delta_body;

	memcpy(block, p, UNDO_BLOCK_HDR_PREFIX_LEN);
	p += UNDO_BLOCK_HDR_PREFIX_LEN;
	memcpy(block + rec->rec_off, p, rec->rec_len); /* records span */
	p += rec->rec_len;
	memcpy(block + rec->slot_off, p, rec->slot_len); /* slot-dir span */
	((UndoBlockHeader *)block)->block_lsn = record_lsn;
}


/*
 * Public API.
 */

/*
 * cluster_undo_emit_segment_init
 *	  Backend: emit a XLOG_UNDO_SEGMENT_INIT WAL record carrying the
 *	  full 8 KB segment header page image.  Caller owns page image
 *	  buffer (typically just-written via PageInitUndoSegmentHeader).
 *	  Returns the resulting LSN (caller may use for fsync / dirty
 *	  buffer LSN tracking).
 */
extern XLogRecPtr cluster_undo_emit_segment_init(uint8 instance, uint32 segment_id,
												 const char *page_image);

/* Publish one exact canonical ACTIVE transaction-table identity. */
extern XLogRecPtr cluster_undo_emit_tt_slot_bind(uint8 instance, uint32 segment_id,
												 uint32 segment_generation, uint16 slot_offset,
												 uint16 wrap, TransactionId xid);

/* Same opcode, explicit 32-byte V2 identity; invalid input errors before WAL. */
extern XLogRecPtr cluster_undo_emit_tt_slot_bind_v2(const xl_undo_tt_identity_v2 *identity);
extern XLogRecPtr cluster_undo_emit_tt_slot_abort_v2(const xl_undo_tt_identity_v2 *identity);

/*
 * cluster_undo_emit_tt_slot_commit (spec-3.11 D3)
 *	  Backend: emit XLOG_UNDO_TT_SLOT_COMMIT for a durable commit_scn stamp on
 *	  one TT slot.  Caller emits this BEFORE the transaction's commit XLOG
 *	  record (spec-3.11 C1); the commit record's XLogFlush / group commit makes
 *	  it durable -- no independent fsync (spec-3.11 C10).  Returns the LSN.
 */
extern XLogRecPtr cluster_undo_emit_tt_slot_commit(uint8 instance, uint32 segment_id,
												   uint16 slot_offset, uint16 wrap,
												   TransactionId xid, SCN commit_scn);

/*
 * cluster_tt_durable_redo_stamp_slot (spec-3.11 D3 / spec-3.18 D4.1)
 *	  Recovery-side block-0 RMW stamping one TTSlot COMMITTED + commit_scn,
 *	  shared by the standalone 0x30 redo (cluster_undo_redo_tt_slot_commit) and
 *	  the folded xl_xact_tt_commit redo (xact_redo_commit).  PANICs on I/O error
 *	  / missing segment (WAL ordering violation).  Idempotent (last-writer-wins
 *	  wrap predicate); fsyncs the stamped block before returning.
 */
extern void cluster_tt_durable_redo_stamp_slot(uint8 instance, uint32 segment_id,
											   uint16 slot_offset, uint16 wrap, TransactionId xid,
											   SCN commit_scn);
extern void cluster_tt_durable_redo_stamp_slot_exact(uint8 instance, uint32 segment_id,
													 uint32 segment_generation, uint16 slot_offset,
													 uint16 wrap, TransactionId xid,
													 SCN commit_scn);

/* Recovery only: exact TT40 delta, full-page fsync and same-descriptor
 * post-read. The original recovery path/source authority must be active. */
struct ClusterUndoDecoded;
extern void cluster_tt_durable_redo_tt_v2(const struct ClusterUndoDecoded *decoded);
struct xl_xact_tt_commit;
extern void cluster_tt_durable_redo_xact_commit(const struct xl_xact_tt_commit *delta,
											 uint64 original_full_xid);

/* spec-3.15 D5: emit XLOG_UNDO_TT_SLOT_ABORT (prepared rollback). */
extern XLogRecPtr cluster_undo_emit_tt_slot_abort(uint8 instance, uint32 segment_id,
												  uint16 slot_offset, uint16 wrap,
												  TransactionId xid);
extern XLogRecPtr cluster_undo_emit_tt_slot_abort_exact(uint8 instance, uint32 segment_id,
														uint32 segment_generation,
														uint16 slot_offset, uint16 wrap,
														TransactionId xid);

/* Prepared finish: the original protected TT40 identity, same opcodes. */
extern XLogRecPtr cluster_undo_emit_tt_slot_commit_v2(const xl_undo_tt_identity_v2 *identity,
													  SCN commit_scn);
extern XLogRecPtr cluster_undo_emit_tt_slot_set_head_v2(const xl_undo_tt_identity_v2 *identity,
														UBA first_undo_block);

/* spec-4.8 D7-A: emit XLOG_UNDO_TT_SLOT_SET_HEAD (durable undo-chain head). */
extern XLogRecPtr
cluster_undo_emit_tt_slot_set_head_operation(const xl_undo_tt_slot_set_head_operation *record);

extern XLogRecPtr cluster_undo_emit_tt_slot_set_head(uint8 instance, uint32 segment_id,
													 uint16 slot_offset, uint16 wrap,
													 TransactionId xid, UBA first_undo_block);

/* Spec 8.4D: insert the exact 96-byte CTRC release certificate.  The caller
 * must flush the returned LSN before publishing the release bit. */
extern XLogRecPtr
cluster_undo_xlog_insert_tt_ctrc_release(const xl_undo_tt_slot_ctrc_release_v1 *record);
/* Explicit TT40 certificate, same opcode and original durability owner. */
extern XLogRecPtr
cluster_undo_xlog_insert_tt_ctrc_release_v2(const xl_undo_tt_slot_ctrc_release_v2 *record);

/* spec-3.13 D3: emit XLOG_UNDO_SEGMENT_RECYCLE (caller XLogFlush + pwrite + fsync). */
extern XLogRecPtr cluster_undo_emit_segment_recycle(uint8 instance, uint32 segment_id,
													uint32 expected_generation, uint8 old_state,
													uint8 new_state);

/* spec-3.13 D4: emit XLOG_UNDO_SEGMENT_REUSE (rec header + BLCKSZ fresh image). */
extern XLogRecPtr cluster_undo_emit_segment_reuse(uint8 instance, uint32 segment_id,
												  uint32 old_generation, uint32 new_generation,
												  const char *fresh_header_image);

/* spec-5.7a D1: emit the HW authority HWM-advance record.  Caller XLogFlush(lsn)
 * before replying the granted range (durable reservation before use; amend #3:
 * the only HWM source, authority owns each (rel,fork) from block 0). */
extern XLogRecPtr cluster_hw_emit_reserve(RelFileLocator rloc, ForkNumber fork, BlockNumber new_hwm,
										  uint32 granted);

/*
 * cluster_undo_emit_block_write (spec-3.18 D2)
 *	  Emit XLOG_UNDO_BLOCK_WRITE for one undo data block (block_no >= 1).
 *	  block_image is the full new block; old_block_lsn is its page-LSN before
 *	  this write; rec_off/rec_len/slot_off describe the appended record + slot
 *	  for the delta form.
 *
 *	  Write-back gated off (D2a): always full image (has_fpi=1) -- torn-write
 *	  safe, no checkpoint-relative decision.  Write-back on (D2b): full image
 *	  only on the block's first touch since the last checkpoint (or
 *	  full_page_writes off / fresh block), else a 3-range delta.  The D2b caller
 *	  MUST hold DELAY_CHKPT_START across this call + the block write so a racing
 *	  checkpoint cannot complete before the block is flushed (§2.6 v0.8).
 *	  Returns the record LSN; the caller stamps it into block_lsn.
 */
extern XLogRecPtr cluster_undo_emit_block_write(uint8 instance, uint32 segment_id, uint32 block_no,
												const char *block_image, XLogRecPtr old_block_lsn,
												uint16 rec_off, uint16 rec_len, uint16 slot_off);

/*
 * cluster_undo_redo
 *	  RM redo handler entry point.  Dispatches by xl_info.
 */
extern void cluster_undo_redo(XLogReaderState *record);

/*
 * cluster_undo_desc
 *	  RM record description for pg_waldump / xlog dumps.
 */
extern void cluster_undo_desc(StringInfo buf, XLogReaderState *record);

/*
 * cluster_undo_identify
 *	  RM info code -> human-readable subtype name.  Returns NULL for
 *	  unknown subtypes.
 */
extern const char *cluster_undo_identify(uint8 info);

/*
 * cluster_undo_emit_block_write_multi (spec-3.25 D1b)
 *	  Backend: emit one XLOG_UNDO_BLOCK_WRITE_MULTI covering all records this
 *	  transaction appended to one undo data block (deferred merge).  Same
 *	  FPI-vs-delta decision as cluster_undo_emit_block_write; old_block_lsn is
 *	  the block LSN captured when the pending image was loaded.  Returns the
 *	  record LSN.
 */
extern XLogRecPtr cluster_undo_emit_block_write_multi(uint8 instance, uint32 segment_id,
													  uint32 block_no, const char *block_image,
													  XLogRecPtr old_block_lsn, uint16 rec_off,
													  uint16 rec_len, uint16 slot_off,
													  uint16 slot_len);

#endif /* CLUSTER_UNDO_XLOG_H */

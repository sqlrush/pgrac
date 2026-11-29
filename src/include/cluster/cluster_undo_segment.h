/*-------------------------------------------------------------------------
 *
 * cluster_undo_segment.h
 *	  pgrac Undo Segment header type definition (placeholder).
 *
 *	  Stage 1.21 shipped ONLY the on-disk struct (8192-byte block),
 *	  the segment_state enum, seven sentinel constants, six
 *	  StaticAssertDecl invariants, and three inline helpers.
 *
 *	  Stage 1.22 (spec-1.22 ATOMIC BATCH) activated:
 *	    - PageInitUndoSegmentHeader caller in cluster_undo_alloc.c
 *	    - PD_UNDO_SEG_HEADER pd_flags bit 0x0010 in storage/bufpage.h
 *	    - dedicated undo tablespace pg_undo (UNDOTABLESPACE_OID = 9100)
 *	    - per-instance subdir layout $PGDATA/pg_undo/instance_<N>/
 *	    - initdb seed segment writer (frontend-safe via D14c helper)
 *	    - RM_CLUSTER_UNDO WAL resource manager + XLOG_UNDO_SEGMENT_INIT
 *	      record (D14a B-lite; XLOG_FPI rejected per v0.2 P1-A)
 *	    - catversion bump 202605181 -> 202605190
 *
 *	  Still deferred to feature-117 / feature-120: TT slot real
 *	  allocation + commit_scn write + segment recycling / retention.
 *
 *	  Byte layout (8192 bytes total; matches PG block size):
 *
 *	    offset  size  field group
 *	    ------  ----  ----------------------------------------
 *	    0       32    PG standard PageHeader prefix (mirrors
 *	                  PageHeaderData field layout; SizeOfPageHeaderData
 *	                  is 32 under USE_PGRAC_CLUSTER per spec-1.4).
 *	                  Reused for buffer manager LSN / checksum /
 *	                  pd_pagesize_version sanity checks; pd_prune_xid
 *	                  and pd_block_scn are present for layout parity
 *	                  but unused by the undo path.
 *	    32      32    Segment metadata (segment_id, segment_size_bytes,
 *	                  segment_state, owner_instance, tt_slots_count,
 *	                  head_block, tail_block, last_recyclable_block,
 *	                  segment_flags + 7-byte alignment pad to push the
 *	                  next SCN field to an 8-byte boundary).
 *	    64      32    Retention info (oldest_active_scn,
 *	                  commit_horizon_scn, created_at, last_used_at).
 *	    96      16    Statistics (total_records_written,
 *	                  total_bytes_used).
 *	    112     1536  TT slots array (48 × 32 B; spec-1.20 TTSlot).
 *	    1648    8     TT slot management counters (tt_next_free_slot,
 *	                  tt_active_count).
 *	    1656    1024  Free block bitmap (8192 blocks / 8 = 1024 B).
 *	    2680    5512  Reserved padding (future per-instance epoch +
 *	                  extent map + cleanout marker + cross-instance
 *	                  handoff state; all zero-init in Stage 1).
 *	    ----  total: 8192 bytes (one PG block).
 *
 *	  NOTE on offsets: the spec-1.21 v0.2 §2.1 body table listed segment
 *	  metadata as 28 bytes ending at offset 60, but C natural alignment
 *	  forces SCN (uint64) fields to 8-byte boundaries.  After
 *	  segment_flags lands at offset 56, _pad_57[7] (not [3]) pushes the
 *	  next SCN field to offset 64.  Net effect: every offset after
 *	  segment_flags shifts +4 vs the spec body table; total size remains
 *	  8192 bytes.  Hardening v1.0.1 amends spec-1.21; the on-disk
 *	  invariant is "all field offsets respect their type alignment, total
 *	  = 8192 bytes," not the literal byte values from v0.2.
 *
 *	  Status field semantics (offset 32, 1 byte):
 *	    0  = SEGMENT_ALLOCATED   freshly created, in pool, no tx yet
 *	                             (permanent placeholder; not "active")
 *	    1  = SEGMENT_ACTIVE      one or more tx using TT slots
 *	    2  = SEGMENT_COMMITTED   all tx committed; awaits retention
 *	    3  = SEGMENT_RECYCLABLE  safe to reuse for new segment
 *	    0xFF = SEGMENT_INVALID   corruption sentinel
 *
 *	  IMPORTANT: status value 0 is permanently "freshly allocated, no
 *	  tx activity yet", NOT "active" -- zero-init undo segment headers
 *	  (memset) and freshly allocated arrays land at status==0.
 *
 *	  owner_instance (offset 41, 1 byte; per current C struct layout
 *	  with 8-byte SCN alignment shift) holds (cluster_node_id + 1)
 *	  in [1, 128] when the segment is bound to an instance.  Value 0 is
 *	  the "unallocated" sentinel.  Mapping is implemented in spec-1.22
 *	  with explicit range validation; see Spec spec-1.21 §3.4.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_undo_segment.h
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Spec: spec-1.21-undo-segment-header.md
 *
 *	  The PageHeader prefix is mirrored manually (not embedded via
 *	  PageHeaderData) because PageHeaderData has a FLEXIBLE_ARRAY_MEMBER
 *	  pd_linp tail that prevents safe embedding as a non-last struct
 *	  member.  Field-by-field mirroring matches the on-disk byte layout
 *	  PG buffer manager expects when reading the segment header block.
 *
 *	  Frontend-safe: this header has no backend-only includes beyond
 *	  storage/bufpage.h (which itself is frontend-safe via the
 *	  POSTGRES_H gate).
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_UNDO_SEGMENT_H
#define CLUSTER_UNDO_SEGMENT_H

#include "c.h"						 /* uint8/16/32, bool, BLCKSZ */
#include "access/transam.h"			 /* TransactionId */
#include "datatype/timestamp.h"		 /* TimestampTz */
#include "storage/block.h"			 /* BlockNumber */
#include "storage/bufpage.h"		 /* PageXLogRecPtr, LocationIndex, etc. */
#include "cluster/cluster_scn.h"	 /* SCN, InvalidScn */
#include "cluster/cluster_tt_slot.h" /* TTSlot, TT_SLOTS_PER_SEGMENT */


/*
 * UndoSegmentState -- per-segment lifecycle state.
 *
 *   Value 0 (SEGMENT_ALLOCATED) is permanently the "freshly allocated"
 *   sentinel and MUST NOT be reassigned by future stages.  See file
 *   header for the "0 is NOT active" note.
 */
typedef enum UndoSegmentState {
	SEGMENT_ALLOCATED = 0,	/* permanent: freshly allocated, no tx yet */
	SEGMENT_ACTIVE = 1,		/* tx using TT slots (Stage 3+) */
	SEGMENT_COMMITTED = 2,	/* all tx committed; awaits retention */
	SEGMENT_RECYCLABLE = 3, /* safe to reuse for new segment */
	SEGMENT_INVALID = 0xFF	/* corruption sentinel */
} UndoSegmentState;


/*
 * Sentinel constants.  Stage 2+ extensions MUST NOT change these
 * values; cluster_unit invariants pin them.
 */
#define UNDO_SEGMENT_SIZE_BYTES (64 * 1024 * 1024) /* 64 MB */
#define UNDO_SEGMENT_HEADER_SIZE 8192			   /* 8 KB block */
#define UNDO_BLOCKS_PER_SEGMENT (UNDO_SEGMENT_SIZE_BYTES / BLCKSZ)
#define UNDO_FREE_BITMAP_BYTES 1024 /* 8192 blocks / 8 */

#define UNDO_OWNER_INSTANCE_INVALID ((uint8)0)
#define UNDO_OWNER_INSTANCE_MAX ((uint8)128) /* matches cluster.node_id 0..127 + 1 */

#define UNDO_SEGMENT_FLAGS_RESERVED ((uint8)0)

/*
 * UndoSegmentHeaderData.segment_flags bitfield (spec-3.8 D1 真激活).
 *
 *   UNDO_SEGMENT_FLAG_FULL (0x01): segment is write-closed — all blocks
 *   exhausted (free_block_bitmap full).  State remains ACTIVE per spec
 *   §3.3 I2 — 仅 fullness ≠ SEGMENT_COMMITTED (F3 codex review).  Set
 *   by cluster_undo_segment_mark_full() when bitmap shows no usable
 *   block left;  cleared on segment recycle (spec-3.12).
 */
#define UNDO_SEGMENT_FLAG_FULL ((uint8)0x01)


/*
 * State machine helper API (spec-3.8 D1):
 *   - cluster_undo_segment_mark_active() — ALLOCATED → ACTIVE
 *     transition on first successful record write
 *   - cluster_undo_segment_mark_full() — set UNDO_SEGMENT_FLAG_FULL
 *     when free_block_bitmap shows segment exhausted;  state remains
 *     ACTIVE (per spec §3.3 I2)
 *
 *   Per Hardening v1.0.1 H-1: spec-3.8 §3.3 I5 / §3.7 use
 *   "first_active_block" name;  linkdb SSOT field is tail_block
 *   (UndoSegmentHeaderData offset 48, 4B, spec-1.21 ship).
 *   Semantic: "oldest unrecycled block" = retention base.
 *   Implementation uses tail_block;  spec terminology maps:
 *   first_active_block ≡ tail_block (retention base).
 *
 *   Per Hardening v1.0.1 H-2: spec-3.8 §3.5 wrap_count text 暗示 field
 *   already exists;  linkdb SSOT has no segment-level wrap_count field.
 *   TT slot wrap (per-slot, spec-1.20) preserved as-is;  segment-level
 *   wrap_count landed at spec-3.13 D3 (offset 2680, see below).
 *   D4 changed to "TT slot wrap invariant preserve" (no-op per spec-1.20
 *   SSOT).
 */
extern bool cluster_undo_segment_mark_active(uint32 segment_id, uint8 owner_instance);
extern bool cluster_undo_segment_mark_full(uint32 segment_id, uint8 owner_instance);

/*
 * spec-3.12 D3: ACTIVE -> COMMITTED minimal lazy transition (a drained segment
 * rolled away by the TT-slot retention rollover).  cluster_undo_segment_
 * recyclable() (cluster_undo_retention.h) gates COMMITTED -> reclaim; proactive
 * reclaim is spec-3.13.
 */
extern bool cluster_undo_segment_mark_committed(uint32 segment_id, uint8 owner_instance);

/* D6 free_block_bitmap helpers (spec-3.8). */
extern bool cluster_undo_segment_mark_block_used(uint32 segment_id, uint8 owner_instance,
												 uint32 block_no);
extern bool cluster_undo_segment_is_full(uint32 segment_id, uint8 owner_instance);

/* spec-3.18 D3.2 (review P1-C): on-disk segment lifecycle state, or
 * SEGMENT_INVALID if unreadable.  The extent claim uses it to init tail_block
 * only for a fresh (ALLOCATED) segment, not a restart-resumed ACTIVE one. */
extern uint8 cluster_undo_segment_read_state(uint32 segment_id, uint8 owner_instance);

/* spec-3.18 D3.2:  batch mark a [first_block, first_block+nblocks) range used
 * in ONE block-0 read + write + fsync (A1; the extent-claim batch mark).  NOT
 * a loop over the per-block helper.  Range out of bounds -> false fail-closed.
 * Caller holds lifecycle_lock. */
extern bool cluster_undo_segment_mark_block_range_used(uint32 segment_id, uint8 owner_instance,
													   uint32 first_block, uint32 nblocks);
/* spec-3.18 D3.2:  restart high-water resume (B1) -- first free data block in
 * the segment's bitmap (>= 1), 0 if full / on a corrupt (holey) bitmap. */
extern uint32 cluster_undo_segment_first_free_block(uint32 segment_id, uint8 owner_instance);

/* D5 retention base (tail_block) update (spec-3.8). */
extern bool cluster_undo_segment_tail_block_init(uint32 segment_id, uint8 owner_instance,
												 BlockNumber initial_tail);


/*
 * UndoSegmentHeaderData -- 8192-byte on-disk segment header.
 *
 *   Block 0 of every undo segment.  Field layout is the on-disk ABI;
 *   offsets are locked at compile time by the StaticAssertDecl block
 *   below.  spec-1.22 will populate fields when allocating segments;
 *   Stage 3 will update tt_slots when transactions write undo records.
 */
typedef struct UndoSegmentHeaderData {
	/* === 32 bytes: PG standard PageHeader prefix === */
	PageXLogRecPtr pd_lsn;		/* offset 0;  8 B */
	uint16 pd_checksum;			/* offset 8;  2 B */
	uint16 pd_flags;			/* offset 10; 2 B */
	LocationIndex pd_lower;		/* offset 12; 2 B */
	LocationIndex pd_upper;		/* offset 14; 2 B */
	LocationIndex pd_special;	/* offset 16; 2 B */
	uint16 pd_pagesize_version; /* offset 18; 2 B */
	TransactionId pd_prune_xid; /* offset 20; 4 B; unused by undo path */
	SCN pd_block_scn;			/* offset 24; 8 B; spec-1.4 cluster ext */

	/* === 32 bytes: segment metadata === */
	uint32 segment_id;				   /* offset 32; 4 B; global unique ID */
	uint32 segment_size_bytes;		   /* offset 36; 4 B; default 64 MB */
	uint8 segment_state;			   /* offset 40; 1 B; UndoSegmentState enum */
	uint8 owner_instance;			   /* offset 41; 1 B; (node_id + 1) ∈ [1, 128]; 0 = invalid */
	uint16 tt_slots_count;			   /* offset 42; 2 B; default TT_SLOTS_PER_SEGMENT (48) */
	BlockNumber head_block;			   /* offset 44; 4 B; current write position */
	BlockNumber tail_block;			   /* offset 48; 4 B; oldest unrecycled block */
	BlockNumber last_recyclable_block; /* offset 52; 4 B; recycle horizon */
	uint8 segment_flags;			   /* offset 56; 1 B; reserved + cleanout */
	uint8 _pad_57[7];				   /* offset 57-63; align next SCN to 8 */

	/* === 32 bytes: retention info === */
	SCN oldest_active_scn;	  /* offset 64; 8 B */
	SCN commit_horizon_scn;	  /* offset 72; final record-drain bound, not a TT commit */
	TimestampTz created_at;	  /* offset 80; 8 B */
	TimestampTz last_used_at; /* offset 88; 8 B */

	/* === 16 bytes: statistics === */
	uint64 total_records_written; /* offset 96;  8 B */
	uint64 total_bytes_used;	  /* offset 104; 8 B */

	/* === 1536 bytes: TT slots array (48 × 32 B) === */
	TTSlot tt_slots[TT_SLOTS_PER_SEGMENT]; /* offset 112 */

	/* === 8 bytes: TT slot management counters === */
	uint32 tt_next_free_slot; /* offset 1648; 4 B; next free slot index */
	uint32 tt_active_count;	  /* offset 1652; 4 B; active slot count */

	/* === 1024 bytes: free block bitmap === */
	uint8 free_block_bitmap[UNDO_FREE_BITMAP_BYTES]; /* offset 1656 */

	/* === 5512 bytes: reserved padding to 8192 byte total ===
	 *
	 *   Reserved for future fields: per-instance epoch (AD-012 例外
	 *   9-10), extent map, cleanout marker, cross-instance handoff
	 *   state, etc.  All zero-init in Stage 1; Stage 2+ specs may
	 *   carve named fields here (with catversion bump).
	 */
	/*
	 * spec-3.13 D3: segment reuse generation.  0 for a never-reused
	 * segment (zero-init template); ++ on every whole-segment reuse
	 * (XLOG_UNDO_SEGMENT_REUSE).  generation == wrap_count; redo of
	 * 0x40/0x50 orders by it (stale-skip / impossible-state PANIC).
	 * Lands in the first 4 bytes of the former _reserved area so all
	 * prior field offsets are unchanged (catversion bumped).
	 */
	uint32 wrap_count;			  /* offset 2680 */
	uint8 _reserved[8192 - 2684]; /* offset 2684 */
								  /* total: 8192 bytes (one PG block) */
} UndoSegmentHeaderData;

/* V2 is a separate explicit view while V1 remains the live layout. Never
 * cast a legacy page to this view before checking its fixed-prefix marker. */
#define CLUSTER_UNDO_TT_LAYOUT_V2 2
#define CLUSTER_UNDO_TT_SLOT_V2_BYTES 40

typedef struct UndoSegmentHeaderDataV2 {
	PageXLogRecPtr pd_lsn;
	uint16 pd_checksum;
	uint16 pd_flags;
	LocationIndex pd_lower;
	LocationIndex pd_upper;
	LocationIndex pd_special;
	uint16 pd_pagesize_version;
	TransactionId pd_prune_xid;
	SCN pd_block_scn;
	uint32 segment_id;
	uint32 segment_size_bytes;
	uint8 segment_state;
	uint8 owner_instance;
	uint16 tt_slots_count;
	BlockNumber head_block;
	BlockNumber tail_block;
	BlockNumber last_recyclable_block;
	uint8 segment_flags;
	uint8 tt_layout_version;
	uint16 tt_slot_bytes;
	uint32 tt_layout_reserved;
	SCN oldest_active_scn;
	SCN commit_horizon_scn;
	TimestampTz created_at;
	TimestampTz last_used_at;
	uint64 total_records_written;
	uint64 total_bytes_used;
	TTSlotV2 tt_slots[TT_SLOTS_PER_SEGMENT];
	uint32 tt_next_free_slot;
	uint32 tt_active_count;
	uint8 free_block_bitmap[UNDO_FREE_BITMAP_BYTES];
	uint32 wrap_count;
	uint8 _reserved[8192 - 3068];
} UndoSegmentHeaderDataV2;

StaticAssertDecl(sizeof(UndoSegmentHeaderDataV2) == UNDO_SEGMENT_HEADER_SIZE,
				 "TT V2 block zero must remain exactly 8192 bytes");
StaticAssertDecl(offsetof(UndoSegmentHeaderDataV2, segment_id) == 32,
				 "TT V2 segment identity offset must remain fixed");
StaticAssertDecl(offsetof(UndoSegmentHeaderDataV2, tt_layout_version) == 57,
				 "TT V2 version must be at byte 57");
StaticAssertDecl(offsetof(UndoSegmentHeaderDataV2, tt_slot_bytes) == 58,
				 "TT V2 stride must be at byte 58");
StaticAssertDecl(offsetof(UndoSegmentHeaderDataV2, tt_layout_reserved) == 60,
				 "TT V2 reserved word must be at byte 60");
StaticAssertDecl(offsetof(UndoSegmentHeaderDataV2, oldest_active_scn) == 64,
				 "TT V2 retention prefix offset must remain fixed");
StaticAssertDecl(offsetof(UndoSegmentHeaderDataV2, tt_slots) == 112,
				 "TT V2 slot array must remain at byte 112");
StaticAssertDecl(sizeof(((UndoSegmentHeaderDataV2 *)0)->tt_slots) == 1920,
				 "TT V2 slot array must occupy exactly 1920 bytes");
StaticAssertDecl(offsetof(UndoSegmentHeaderDataV2, tt_next_free_slot) == 2032,
				 "TT V2 next slot must be at byte 2032");
StaticAssertDecl(offsetof(UndoSegmentHeaderDataV2, tt_active_count) == 2036,
				 "TT V2 active count must be at byte 2036");
StaticAssertDecl(offsetof(UndoSegmentHeaderDataV2, free_block_bitmap) == 2040,
				 "TT V2 bitmap must be at byte 2040");
StaticAssertDecl(offsetof(UndoSegmentHeaderDataV2, wrap_count) == 3064,
				 "TT V2 segment generation must be at byte 3064");
StaticAssertDecl(offsetof(UndoSegmentHeaderDataV2, _reserved) == 3068,
				 "TT V2 reserve must begin at byte 3068");
StaticAssertDecl(112 + TT_SLOTS_PER_SEGMENT * sizeof(TTSlotV2) <= 4096,
				 "TT V2 slots must remain within the first half page");


/*
 * On-disk ABI invariants -- enforced at compile time.
 *
 *   Spec: spec-1.21-undo-segment-header.md §2.3.
 */
StaticAssertDecl(sizeof(UndoSegmentHeaderData) == UNDO_SEGMENT_HEADER_SIZE,
				 "spec-1.21 invariant: UndoSegmentHeaderData on-disk size MUST stay "
				 "8192 bytes (one PG block)");
StaticAssertDecl(offsetof(UndoSegmentHeaderData, segment_id) == 32,
				 "spec-1.21 invariant: segment_id at byte 32 (after 32-byte PageHeader prefix)");
StaticAssertDecl(offsetof(UndoSegmentHeaderData, tt_slots) == 112,
				 "spec-1.21 invariant: tt_slots embedded at byte 112 "
				 "(C natural alignment shifts the v0.2 body table value 108 by +4)");
StaticAssertDecl(offsetof(UndoSegmentHeaderData, tt_slots) + TT_SLOTS_PER_SEGMENT * sizeof(TTSlot)
					 <= 4096,
				 "spec-8.4A invariant: durable TT slots must fit in the first half page");
StaticAssertDecl(offsetof(UndoSegmentHeaderData, free_block_bitmap) == 1656,
				 "spec-1.21 invariant: free_block_bitmap at byte 1656 "
				 "(C natural alignment shifts the v0.2 body table value 1652 by +4)");
StaticAssertDecl(offsetof(UndoSegmentHeaderData, wrap_count) == 2680,
				 "spec-3.13 D3: wrap_count at byte 2680 (first 4B of former "
				 "_reserved; no prior offset moves)");
StaticAssertDecl(offsetof(UndoSegmentHeaderData, _reserved) == 2684,
				 "spec-3.13 D3: _reserved shrinks to byte 2684");
StaticAssertDecl(UNDO_BLOCKS_PER_SEGMENT == 8192,
				 "spec-1.21 invariant: 64 MB segment / 8 KB block = 8192 blocks");
/*
 * P2-2 (v0.2 amend): pgrac requires BLCKSZ == 8192.  All bitmap /
 * header / TT slot count math derives from this assumption.  If a
 * future PG fork build configures BLCKSZ != 8192, this assert fires
 * at compile time before any runtime corruption can occur.
 */
StaticAssertDecl(BLCKSZ == 8192, "spec-1.21 invariant: pgrac requires BLCKSZ == 8192 for "
								 "undo segment header layout; building with "
								 "configure --with-blocksize != 8 is not supported");


/*
 * Inline helpers -- frontend-safe; no runtime state.
 *
 *   UndoSegmentHeader_is_available: returns true iff the segment may
 *   be bound to a new transaction by the allocator.  Stage 1 always
 *   returns true for SEGMENT_ALLOCATED; Stage 3+ also returns true
 *   for SEGMENT_RECYCLABLE so callers don't break across stages.
 *
 *   Naming note (spec-1.21 v0.2 P3-1): an earlier draft called this
 *   is_unallocated() but that is misleading -- SEGMENT_ALLOCATED
 *   literally means "in the allocator pool" (not "unallocated").
 *   "is_available" reflects what the allocator actually checks.
 *
 *   UndoSegmentHeader_is_active: returns true iff the segment has at
 *   least one active transaction in its TT slots.
 *
 *   UndoSegmentHeader_owner: returns the owner instance value
 *   (cluster_node_id + 1; 0 if unallocated).  Stage 3+ visibility
 *   paths use this to route TT slot lookups.
 */
static inline bool
UndoSegmentHeader_is_available(const UndoSegmentHeaderData *hdr)
{
	return hdr->segment_state == SEGMENT_ALLOCATED || hdr->segment_state == SEGMENT_RECYCLABLE;
}

static inline bool
UndoSegmentHeader_is_active(const UndoSegmentHeaderData *hdr)
{
	return hdr->segment_state == SEGMENT_ACTIVE;
}

static inline uint8
UndoSegmentHeader_owner(const UndoSegmentHeaderData *hdr)
{
	return hdr->owner_instance;
}


/*
 * spec-4.12a record_seal_upper_scn alias (Q10-A).
 *
 *   The retention-info slot oldest_active_scn (offset 64, 8 B) has been
 *   declared-unused since spec-1.21 (never read or written).  spec-4.12a
 *   repurposes it as record_seal_upper_scn: the conservative SCN upper bound
 *   stamped into a record segment's header when the segment is SEALED (rolled
 *   away by record-cursor autoextend).  It is the input to the ACTIVE ->
 *   COMMITTED drain gate (cluster_undo_record_segment_drainable): every
 *   in-flight undo writer registered its first_undo_scn BEFORE claiming an
 *   extent in (hence before sealing) this segment, so a seal upper_scn strictly
 *   below the oldest active-write boundary proves no in-flight writer can have
 *   undo here.
 *
 *   No catversion: the on-disk offset/layout is unchanged, and an old segment
 *   (or a never-sealed ACTIVE one) carries InvalidScn here, which the drain
 *   gate reads as "unknown -> retain" (8.A fail-closed).  The accessors keep
 *   the alias explicit at every call site so the dual meaning is auditable.
 */
static inline SCN
UndoSegmentHeader_record_seal_upper_scn(const UndoSegmentHeaderData *hdr)
{
	return hdr->oldest_active_scn;
}

static inline void
UndoSegmentHeader_set_record_seal_upper_scn(UndoSegmentHeaderData *hdr, SCN scn)
{
	hdr->oldest_active_scn = scn;
}

/* Persisted semantics since catalog 202609120. The seal orders admission of
 * writers; this later bound is sampled only after those writers have drained.
 * Zero is unknown and cannot authorize record-byte reuse. */
static inline SCN
UndoSegmentHeader_record_drain_upper_scn(const UndoSegmentHeaderData *hdr)
{
	return hdr->commit_horizon_scn;
}

static inline void
UndoSegmentHeader_set_record_drain_upper_scn(UndoSegmentHeaderData *hdr, SCN scn)
{
	hdr->commit_horizon_scn = scn;
}


/*
 * spec-3.8 Fix #375:  pure-logic kernels extracted from cluster_undo_alloc.c
 * so cluster_unit behavioural tests can exercise the lifecycle invariants
 * without postgres shmem / file I/O.  The backend wrappers in alloc.c call
 * these same kernels on the in-memory header buffer after pread(),  so the
 * cluster_unit tests cover the actual invariant logic.
 *
 *   UndoSegmentBitmap_mark_used:  set bit for block_no; returns true iff
 *	   the bit changed (idempotency proof). Caller must ensure block_no in
 *	   [0, UNDO_BLOCKS_PER_SEGMENT).
 *
 *   UndoSegmentBitmap_count_free_capped:  count clear bits up to cap + 1
 *	   then short-circuit.  Used by is_full(margin = 1).
 *
 *   UndoSegmentBitmap_is_full:  free count <= 1 (1 = safety margin per
 *	   spec §3.7).
 *
 *   UndoSegmentState_can_become_active:  ALLOCATED → true (legal transition),
 *	   ACTIVE → true (idempotent), others → false (fail-closed per spec §3.3 I3).
 *
 *   UndoSegmentFlags_is_full:  pure flag read.
 */
static inline bool
UndoSegmentBitmap_mark_used(uint8 *bitmap, uint32 block_no)
{
	uint32 byte_idx = block_no / 8;
	uint8 bit_mask = (uint8)(1u << (block_no % 8));

	if ((bitmap[byte_idx] & bit_mask) != 0)
		return false;
	bitmap[byte_idx] |= bit_mask;
	return true;
}

static inline uint32
UndoSegmentBitmap_count_free_capped(const uint8 *bitmap, uint32 bytes, uint32 cap)
{
	uint32 free_count = 0;
	uint32 i;

	for (i = 0; i < bytes; i++) {
		uint8 byte = bitmap[i];
		uint8 j;

		for (j = 0; j < 8; j++) {
			if ((byte & ((uint8)1u << j)) == 0) {
				free_count++;
				if (free_count > cap)
					return free_count;
			}
		}
	}
	return free_count;
}

static inline bool
UndoSegmentBitmap_is_full(const uint8 *bitmap, uint32 bytes)
{
	return UndoSegmentBitmap_count_free_capped(bitmap, bytes, 1) <= 1;
}

/*
 * spec-3.18 D3.2 (A1):  mark a whole [first_block, first_block + nblocks) data
 * range used in one pass (the extent-claim batch mark; the backend wrapper
 * does ONE block-0 read + ONE write + fsync around this, not N).  Returns
 * false (fail-closed) when the range is out of bounds:  first_block must be a
 * data block (>= 1) and the range must stay within [1, blocks_per_segment);
 * block 0 (the header) is never markable here.  Idempotent: bits already set
 * are left set.  uint64 math avoids first_block + nblocks overflow.
 */
static inline bool
UndoSegmentBitmap_mark_range_used(uint8 *bitmap, uint32 first_block, uint32 nblocks,
								  uint32 blocks_per_segment)
{
	uint64 last;
	uint32 b;

	if (first_block < 1 || nblocks == 0)
		return false;
	last = (uint64)first_block + nblocks;
	if (last > (uint64)blocks_per_segment)
		return false;

	for (b = first_block; b < first_block + nblocks; b++)
		(void)UndoSegmentBitmap_mark_used(bitmap, b); /* idempotent */
	return true;
}

/*
 * spec-3.18 D3.2 (B1):  reconstruct the extent high-water on restart -- the
 * first free data block (>= 1), or 0 when the segment is full.  In the extent
 * model the bitmap is a contiguous prefix (blocks [1, high-water) are all
 * claimed-and-marked, [high-water, end) all free), because extents allocate
 * sequentially and mark precedes any record write -- so the first free block
 * IS the high-water, and resuming there never overwrites a block that holds
 * data (marked ⊇ has-data).  As a corruption guard (8.A) the scan fail-closes
 * (returns 0) if it finds a used block AFTER a free one (a hole => the prefix
 * invariant is broken => do not resume into it; force autoextend/rollover).
 */
static inline uint32
UndoSegmentBitmap_first_free_block(const uint8 *bitmap, uint32 blocks_per_segment)
{
	uint32 b;
	uint32 first_free = 0;

	for (b = 1; b < blocks_per_segment; b++) {
		uint32 byte_idx = b / 8;
		uint8 bit_mask = (uint8)(1u << (b % 8));
		bool used = (bitmap[byte_idx] & bit_mask) != 0;

		if (!used) {
			if (first_free == 0)
				first_free = b; /* first hole */
		} else if (first_free != 0) {
			return 0; /* used block after a free one: prefix broken -> fail-closed */
		}
	}
	return first_free; /* 0 => segment full (no free data block) */
}

/* In TT32 the version, stride and reserved bytes are all zero. */
static inline bool
UndoSegmentHeader_has_legacy_slot_layout(const UndoSegmentHeaderData *hdr)
{
	const uint8 legacy_reserved[7] = { 0 };

	return hdr->tt_slots_count == TT_SLOTS_PER_SEGMENT
		   && memcmp(hdr->_pad_57, legacy_reserved, sizeof(legacy_reserved)) == 0;
}

#ifdef USE_PGRAC_CLUSTER
/* Mutable segment headers retain identity across TT/bitmap/state changes.
 * Caller supplies a complete aligned block; this predicate grants no I/O or
 * recovery authority and does not require a fresh allocation template. */
static inline bool
UndoSegmentHeader_identity_matches(const char *blockbuf, uint32 segment_id, uint8 owner_instance)
{
	PageHeader ph = (PageHeader)blockbuf;
	const UndoSegmentHeaderData *hdr = (const UndoSegmentHeaderData *)blockbuf;

	/* Reject new/unknown framing before a caller can use the V1 slot stride. */
	if (blockbuf == NULL || !UndoSegmentHeader_has_legacy_slot_layout(hdr))
		return false;
	if ((ph->pd_flags & PD_UNDO_SEG_HEADER) == 0 || PageGetPageSize((Page)blockbuf) != BLCKSZ
		|| PageGetPageLayoutVersion((Page)blockbuf) != PG_PAGE_LAYOUT_VERSION
		|| hdr->segment_id != segment_id || hdr->segment_size_bytes != UNDO_SEGMENT_SIZE_BYTES
		|| hdr->owner_instance != owner_instance)
		return false;
	return hdr->segment_state == SEGMENT_ALLOCATED || hdr->segment_state == SEGMENT_ACTIVE
		   || hdr->segment_state == SEGMENT_COMMITTED || hdr->segment_state == SEGMENT_RECYCLABLE;
}

/* Complete aligned block only. Check the fixed prefix before interpreting
 * any V2 slot, counter, bitmap or generation. No checksum/current authority. */
static inline bool
UndoSegmentHeaderV2_identity_matches(const char *blockbuf, Size length, uint32 segment_id,
									uint8 owner_instance)
{
	const UndoSegmentHeaderDataV2 *hdr;
	uint8 version;
	uint16 stride;
	uint32 reserved;

	if (blockbuf == NULL || length != UNDO_SEGMENT_HEADER_SIZE)
		return false;
	memcpy(&version, blockbuf + 57, sizeof(version));
	memcpy(&stride, blockbuf + 58, sizeof(stride));
	memcpy(&reserved, blockbuf + 60, sizeof(reserved));
	if (version != CLUSTER_UNDO_TT_LAYOUT_V2 || stride != CLUSTER_UNDO_TT_SLOT_V2_BYTES
		|| reserved != 0)
		return false;
	hdr = (const UndoSegmentHeaderDataV2 *)blockbuf;
	if ((hdr->pd_flags & PD_UNDO_SEG_HEADER) == 0 || PageGetPageSize((Page)blockbuf) != BLCKSZ
		|| PageGetPageLayoutVersion((Page)blockbuf) != PG_PAGE_LAYOUT_VERSION
		|| segment_id == 0 || owner_instance == 0 || owner_instance > UNDO_OWNER_INSTANCE_MAX
		|| hdr->segment_id != segment_id || hdr->segment_size_bytes != UNDO_SEGMENT_SIZE_BYTES
		|| hdr->owner_instance != owner_instance || hdr->tt_slots_count != TT_SLOTS_PER_SEGMENT
		|| hdr->tt_next_free_slot > TT_SLOTS_PER_SEGMENT || hdr->tt_active_count > TT_SLOTS_PER_SEGMENT)
		return false;
	return hdr->segment_state == SEGMENT_ALLOCATED || hdr->segment_state == SEGMENT_ACTIVE
		   || hdr->segment_state == SEGMENT_COMMITTED || hdr->segment_state == SEGMENT_RECYCLABLE;
}
#endif

/* A live undo head retains its segment regardless of the slot state. Check
 * the complete layout tag before indexing either physical slot array. */
static inline bool
UndoSegmentHeader_undo_heads_empty(const UndoSegmentHeaderData *hdr)
{
	if (hdr == NULL)
		return false;
	if (UndoSegmentHeader_has_legacy_slot_layout(hdr)) {
		for (unsigned i = 0; i < TT_SLOTS_PER_SEGMENT; i++)
			if (!UBA_is_invalid(hdr->tt_slots[i].first_undo_block))
				return false;
		return true;
	}
#ifdef USE_PGRAC_CLUSTER
	if (UndoSegmentHeaderV2_identity_matches((const char *)hdr, BLCKSZ,
											hdr->segment_id, hdr->owner_instance)) {
		const UndoSegmentHeaderDataV2 *v2 = (const UndoSegmentHeaderDataV2 *)hdr;

		for (unsigned i = 0; i < TT_SLOTS_PER_SEGMENT; i++)
			if (!UBA_is_invalid(v2->tt_slots[i].first_undo_block))
				return false;
		return true;
	}
#endif
	return false;
}

static inline bool
UndoSegmentState_can_become_active(uint8 state)
{
	return state == SEGMENT_ALLOCATED || state == SEGMENT_ACTIVE;
}

static inline bool
UndoSegmentFlags_is_full(uint8 flags)
{
	return (flags & UNDO_SEGMENT_FLAG_FULL) != 0;
}


#endif /* CLUSTER_UNDO_SEGMENT_H */

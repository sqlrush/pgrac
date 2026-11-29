/*-------------------------------------------------------------------------
 *
 * cluster_tt_durable.h
 *	  pgrac durable Transaction Table (TT) slot commit_scn -- write / lookup
 *	  / by-xid scan (spec-3.11, own-instance).
 *
 *	  The durable TT slot lives in the undo segment header block 0
 *	  (UndoSegmentHeaderData.tt_slots[slot_offset], 32 bytes @ file offset
 *	  112 + slot_offset*32; commit_scn @ slot+8).  spec-3.4b reserved the
 *	  on-disk format; spec-3.11 activates the durable write + crash-recovery
 *	  (XLOG_UNDO_TT_SLOT_COMMIT, cluster_undo_xlog.c) + lookup so visibility /
 *	  CR can resolve commit_scn after overlay eviction or restart, retiring the
 *	  spec-3.10 watermark fail-closed for the still-bound case.
 *
 *	  Durable writes are per-slot 32-byte targeted pwrites: each committing
 *	  xact owns a distinct slot (non-overlapping byte range), so writes are
 *	  lock-free, and they are WAL-protected (no data-file fsync; redo recovers
 *	  a torn write -- spec-3.11 §2.2 / C10 / Q10).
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
 *	  src/include/cluster/cluster_tt_durable.h
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_TT_DURABLE_H
#define CLUSTER_TT_DURABLE_H

#include "cluster/cluster_itl_slot.h" /* UBA (spec-4.8 D7-A set_head) */
#include "cluster/cluster_scn.h"	  /* SCN */
#include "cluster/cluster_tt_slot.h"  /* TTSlot */
#include "cluster/storage/cluster_undo_xlog.h"

extern ClusterUndoHeadOperationDecision
cluster_tt_durable_set_head_operation_preflight(const xl_undo_tt_slot_set_head_operation *record);
extern void
cluster_tt_durable_redo_set_head_operation(const xl_undo_tt_slot_set_head_operation *record);
#include "cluster/cluster_tt_startup.h"

typedef struct ClusterSemanticAdmissionToken ClusterSemanticAdmissionToken;

/*
 * Publish an exact local ACTIVE retained head through the original TT owner.
 * The caller has quiesced effects and proved the exact PENDING control, its
 * retained ancestry and original references. Neither this function nor its
 * structural request checks grants control/DATA read or discard authority.
 * pending_lsn is the original installed control's WAL end, not a durability
 * claim. The returned 0x90 cut is flushed and covers that earlier record.
 * Ordinary errors are possible only before head WAL; the enclosing rollback
 * owner must still fail stop if its already-installed PENDING cannot finish.
 * Call without heap/content locks or a critical section; admission is borrowed.
 */
#define CLUSTER_TT_LIVE_OPERATION_HEAD_PRESENT 1
extern XLogRecPtr
cluster_tt_slot_durable_publish_operation_head(const xl_undo_tt_slot_set_head_operation *record,
											   UBA expected_head, XLogRecPtr pending_lsn,
											   const ClusterSemanticAdmissionToken *admission);

/* Sample the exact local ACTIVE predecessor through that same current owner.
 * No WAL or header writer is prepared. The result is only a compare input:
 * later publication must independently recheck it and the complete identity.
 * Borrow admission; call without content locks or a critical section.
 * Unproven identity/current/content raises ERROR and leaves out canonical nil;
 * false is possible only for a NULL output. Not historical/read authority. */
#define CLUSTER_TT_SAMPLE_OPERATION_HEAD_PRESENT 1
extern bool
cluster_tt_slot_durable_sample_operation_head(const xl_undo_tt_slot_set_head_operation *record,
											  const ClusterSemanticAdmissionToken *admission,
											  UBA *out);

/*
 * Pure decision predicates (no I/O) -- shared by the runtime lookup/redo paths
 * and exercised directly by cluster_unit (file I/O behavior is e2e in t/219).
 */

/* Redo decision (spec-3.11 §2.3): last-writer-wins by wrap generation. */
typedef enum ClusterTTRedoDecision {
	CLUSTER_TT_REDO_APPLY,	  /* rec.wrap >= slot.wrap: fresh / reuse / recycle / idempotent */
	CLUSTER_TT_REDO_SKIP,	  /* rec.wrap < slot.wrap (stale; a newer commit is already durable) */
	CLUSTER_TT_REDO_BADSTATUS /* on-disk slot.status out of [0,4] (garbage; PANIC) */
} ClusterTTRedoDecision;

/* Exact compare-before-transition result for canonical ACTIVE. */
typedef enum ClusterTTActiveTransitionDecision {
	CLUSTER_TT_ACTIVE_APPLY = 0,
	CLUSTER_TT_ACTIVE_IDEMPOTENT,
	CLUSTER_TT_ACTIVE_STALE,
	CLUSTER_TT_ACTIVE_CONFLICT,
	CLUSTER_TT_ACTIVE_CORRUPT
} ClusterTTActiveTransitionDecision;

extern ClusterTTActiveTransitionDecision
cluster_tt_active_transition_decide(const TTSlot *predecessor, uint32 disk_generation,
									uint32 expected_generation, TransactionId xid, uint16 wrap,
									bool identity_authorized);

/* Exact ACTIVE-to-terminal compare-before-transition result. */
typedef enum ClusterTTTerminalTransitionDecision {
	CLUSTER_TT_TERMINAL_APPLY = 0,
	CLUSTER_TT_TERMINAL_IDEMPOTENT,
	CLUSTER_TT_TERMINAL_STALE,
	CLUSTER_TT_TERMINAL_CONFLICT,
	CLUSTER_TT_TERMINAL_CORRUPT
} ClusterTTTerminalTransitionDecision;

extern ClusterTTTerminalTransitionDecision
cluster_tt_terminal_transition_decide(const TTSlot *predecessor, uint32 disk_generation,
									  uint32 expected_generation, TransactionId xid, uint16 wrap,
									  uint8 terminal_status, SCN commit_scn);

/* Exact top-only terminal comparison for the original canonical slot. A
 * nonempty head must be a record address in that origin's retained chain
 * with the same TT slot. This preserves the pointer; it proves neither
 * control completion nor retention, recovery authority or capacity release.
 * Callers retain their original admission/commit/recovery prerequisites. */
extern ClusterTTTerminalTransitionDecision
cluster_tt_terminal_retained_transition_decide(const TTSlot *predecessor, uint32 disk_generation,
											   uint32 expected_generation, uint32 segment_id,
											   uint16 slot_offset, TransactionId xid, uint16 wrap,
											   uint8 terminal_status, SCN commit_scn);

/*
 * Publish the canonical physical ACTIVE predecessor for one exact current
 * allocator owner.  This may wait for block-zero current authority and perform
 * WAL/I/O, so callers must invoke it before taking heap content locks.
 * InvalidXLogRecPtr with generation UINT32_MAX and an all-zero successor is
 * a normal, strictly pre-BIND allocator-rollover result: this call acquired
 * no CTRC reservation and wrote nothing; all current/pin holdings are gone.
 * The backend may discard only its unpublished local reservation and retry.
 * Explicit V2 pages bind the protected original FullXid into the 40-byte
 * slot and 32-byte WAL identity. successor_out remains only the legacy
 * 32-byte prefix and is never a source of FullXid qualification.
 * Every other failure raises ERROR.  In particular a BIND emitter failure
 * never returns this retry result, and zero outputs after ERROR prove nothing.
 */
extern XLogRecPtr
cluster_tt_slot_durable_publish_active(const ClusterTTSlotCurrentOwner *expected_owner,
									   const ClusterSemanticAdmissionToken *admission,
									   uint32 *segment_generation_out, TTSlot *successor_out);

/* Recovery/online-replay exact BIND predecessor classification and apply. */
extern ClusterTTActiveTransitionDecision
cluster_tt_durable_bind_preflight_exact(uint8 instance, uint32 segment_id,
										uint32 segment_generation, uint16 slot_offset, uint16 wrap,
										TransactionId xid);
extern ClusterTTTerminalTransitionDecision
cluster_tt_durable_abort_preflight_exact(uint8 instance, uint32 segment_id,
										 uint32 segment_generation, uint16 slot_offset, uint16 wrap,
										 TransactionId xid);
extern void cluster_tt_durable_redo_bind_slot(uint8 instance, uint32 segment_id,
											  uint32 segment_generation, uint16 slot_offset,
											  uint16 wrap, TransactionId xid);

/*
 * cluster_tt_durable_redo_decide -- decide what an XLOG_UNDO_TT_SLOT_COMMIT
 *	redo should do to the on-disk slot, given the slot's current
 *	(status, xid, wrap) and the record's (xid, wrap).  Pure; no I/O.
 */
extern ClusterTTRedoDecision cluster_tt_durable_redo_decide(uint8 slot_status,
															TransactionId slot_xid,
															uint16 slot_wrap, TransactionId rec_xid,
															uint16 rec_wrap);

/*
 * CLUSTER_TT_WRAP_ANY -- "no wrap expectation" sentinel for the durable
 *	lookup/match/scan APIs (spec-4.5a G4).  uint32-wide so it can never
 *	collide with a real uint16 slot wrap value.
 */
#define CLUSTER_TT_WRAP_ANY 0xFFFFFFFFU

/*
 * cluster_tt_durable_slot_match -- true iff a durable slot with the given
 *	(status, xid, commit_scn) is a valid still-bound COMMITTED match for the
 *	wanted xid (spec-3.11 C5).  Pure; no I/O.
 *
 *	spec-4.5a G4 (F3): xid alone cannot detect a slot recycled to a NEW
 *	generation whose 32-bit xid wrapped to the SAME value -- the match would
 *	return the new generation's commit_scn for the old tuple.  When the
 *	caller knows the binding-time generation (expected_wrap, carried by the
 *	ITL TT ref / undo record header tt_wrap_plus1 fields), a wrap mismatch
 *	is the recycle detector; CLUSTER_TT_WRAP_ANY preserves the xid-only
 *	pre-4.5a behaviour for callers with no expectation.
 */
extern bool cluster_tt_durable_slot_match(uint8 slot_status, TransactionId slot_xid,
										  uint16 slot_wrap, SCN slot_commit_scn,
										  TransactionId want_xid, uint32 expected_wrap);

/*
 * spec-3.22: durable by-xid RESOLVE result.  Splits the spec-3.21 recycled-slot
 * fail-closed into the provably-invisible case (RECYCLED_ZERO_MATCH after a
 * complete scan) versus the genuinely-unresolvable edges, fixing the §2.4
 * conflation: a 0-xid-match (slot recycled to a new owner -> commit_scn proven
 * below the retention horizon by the caller's proof) is NOT the same as a
 * 1-xid-match whose commit_scn is not yet stamped (delayed cleanout -> retained,
 * NOT below horizon).  Only the caller's retention proof turns RECYCLED_ZERO_MATCH
 * into INVISIBLE; every other result fails closed (53R9F).
 */
typedef enum ClusterTTDurableResolve {
	CLUSTER_TT_DURABLE_RESOLVED_SCN,		  /* 1 match, valid commit_scn */
	CLUSTER_TT_DURABLE_RECYCLED_ZERO_MATCH,	  /* 0 matches, complete scan */
	CLUSTER_TT_DURABLE_XID_MATCH_INVALID_SCN, /* 1 match, unstamped scn (delayed cleanout) */
	CLUSTER_TT_DURABLE_AMBIGUOUS_WRAP,		  /* >1 matches (raw-xid wrap residue) */
	CLUSTER_TT_DURABLE_SCAN_UNAVAILABLE		  /* degraded / unreadable segment */
} ClusterTTDurableResolve;

/*
 * cluster_tt_durable_classify -- pure classifier mapping the by-xid scan tallies
 *	to the resolve verdict.  No I/O; unit-tested truth table (spec-3.22 D1).
 *
 *	  xid_matches        : COMMITTED durable slots whose xid == the target,
 *	                       counted INDEPENDENT of commit_scn validity (§2.4).
 *	  match_has_valid_scn: when xid_matches == 1, whether that slot's commit_scn
 *	                       is valid (RESOLVED) or unstamped (XID_MATCH_INVALID_SCN).
 *	  scan_complete      : the full existing-segment range was read with no
 *	                       unreadable existing segment, on an own-instance node.
 *
 *	Precedence: >1 is definitive AMBIGUOUS_WRAP (wins even over an incomplete
 *	scan); else an incomplete scan is SCAN_UNAVAILABLE (a 0/1 tally is untrusted);
 *	else 0 -> RECYCLED_ZERO_MATCH, 1+valid -> RESOLVED_SCN, 1+invalid ->
 *	XID_MATCH_INVALID_SCN.
 */
extern ClusterTTDurableResolve
cluster_tt_durable_classify(int xid_matches, bool match_has_valid_scn, bool scan_complete);

/*
 * Two-phase finish (F-D-31).  _prepared_stage proves one prepared transaction
 * binding (the slot must still name xid/wrap) and opens the descriptor of its
 * write; ereport(ERROR) on failure, leaving the transaction prepared.  Inside
 * the COMMIT/ROLLBACK PREPARED critical section, _prepared_emit inserts the
 * binding's standalone TT WAL (0x30, or 0x31 and 0x90 for a captured undo-chain
 * head) just before the record, and _prepared_apply writes the successor after
 * the record is flushed (PANIC on failure). TT40 borrows the existing modifier
 * admission and retains a canonical content reservation; its FullXid comes
 * only from that protected slot. _prepared_release never throws.
 */
struct TTCommitStage;
typedef struct ClusterTTPreparedStage {
	uint32 segment_id;
	uint16 slot_offset;
	uint8 owner;
	uint8 intent; /* ClusterUndoPathIntent of the write */
	int fd;		  /* private write descriptor, -1 when none */
	bool emit_head;
	TTSlot successor;
	struct TTCommitStage *canonical_stage; /* private TT40 reservation, not persisted */
} ClusterTTPreparedStage;

extern void cluster_tt_slot_durable_prepared_stage(uint32 segment_id, uint16 slot_offset,
												   TransactionId xid, uint16 wrap, bool commit,
												   SCN commit_scn, UBA head,
												   const ClusterSemanticAdmissionToken *admission,
												   ClusterTTPreparedStage *stage);
extern void cluster_tt_slot_durable_prepared_emit(const ClusterTTPreparedStage *stage);
extern void cluster_tt_slot_durable_prepared_apply(ClusterTTPreparedStage *stage);
extern void cluster_tt_slot_durable_prepared_release(ClusterTTPreparedStage *stage);

/*
 * cluster_tt_slot_durable_commit_stage -- spec-3.18 D4.1 (normal commit).
 *	Proves the per-slot 32-byte COMMITTED transition against the exact canonical ACTIVE
 *	predecessor, WITHOUT the standalone XLOG_UNDO_TT_SLOT_COMMIT (0x30) and
 *	without writing: the caller folds an equivalent xl_xact_tt_commit delta
 *	into the commit record and calls cluster_tt_slot_durable_commit_apply()
 *	once that record is flushed, or cluster_tt_slot_durable_commit_unstage()
 *	if the commit fails before it.  Returns the owner instance (1..128) for the
 *	delta's path-resolution field and copies the exact successor to
 *	`successor_out`, preserving the predecessor's retained undo head. The
 *	caller supplies its already-held normal modifier
 *	admission and keeps it until apply or unstage; this function borrows it
 *	while acquiring the exact local block0 current and resident content
 *	authority.  ereport(ERROR) on authority or I/O failure.  Redo side:
 *	cluster_tt_durable_redo_stamp_slot_exact() (cluster_undo_xlog.c), driven by
 *	xact_redo_commit instead of the 0x30 redo.
 */
extern uint8 cluster_tt_slot_durable_commit_stage(uint32 segment_id, uint32 segment_generation,
												  uint16 slot_offset, TransactionId xid,
												  uint16 wrap, SCN commit_scn,
												  const ClusterSemanticAdmissionToken *admission,
												  TTSlot *successor_out);
/* True when exactly this transaction's slot stamp is staged and unwritten. */
extern bool cluster_tt_slot_durable_commit_staged(uint32 segment_id, uint16 slot_offset,
												  TransactionId xid, uint16 wrap);
/* Copy the original staged identity into the versioned native COMMIT tail. */
struct xl_xact_tt_commit_v2;
extern void cluster_tt_slot_durable_commit_fold(struct xl_xact_tt_commit_v2 *out);
/* Ordinary-transaction commit only: requires a valid native VXID, the commit
 * critical section and DELAY_CHKPT_START held since before WAL insertion.
 * Write the staged stamp after WAL flush; PANIC on any failure. */
extern void cluster_tt_slot_durable_commit_apply(XLogRecPtr commit_end);
/* Never throws: release a staged stamp that was never written. */
extern void cluster_tt_slot_durable_commit_unstage(void);

/* Ordinary top abort: verify exact ACTIVE, emit+flush the original exact
 * carrier, then apply ABORTED while preserving its retained undo head.
 * A retained head is not an allocator or CTRC capacity-release proof. */
extern XLogRecPtr cluster_tt_slot_durable_abort_exact(
	uint32 segment_id, uint32 segment_generation, uint16 slot_offset, TransactionId xid,
	uint16 wrap, const ClusterSemanticAdmissionToken *admission, TTSlot *successor_out);

/*
 * cluster_tt_slot_durable_abort -- legacy nonshared crash-left resolution.
 * Stamps TT_SLOT_ABORTED preserving xid/wrap, but clears the undo head and
 * lacks an exact generation/recovery proof. Shared mode refuses before WAL
 * or IO; ordinary exact abort and typed terminal redo are separate owners.
 */
extern void cluster_tt_slot_durable_abort(uint32 segment_id, uint16 slot_offset, TransactionId xid,
										  uint16 wrap);

/*
 * cluster_tt_slot_durable_lookup -- read the durable TT slot (segment_id,
 *	slot_offset) and return its commit_scn iff the slot is still bound to
 *	`xid` and COMMITTED with a valid commit_scn.  xid mismatch (slot recycled
 *	by a later owner) or UNUSED -> false (never returns another owner's
 *	commit_scn -- spec-3.11 C5).  Returns true + *commit_scn on hit.  Callers
 *	must apply the C1b CLOG cross-check (the slot is stamped at pre-commit).
 * Selects the actual V1/V2 stride from a complete header; V2 checksum and all
 * slot identities must validate. This raw-xid interface grants no FullXid
 * authority and leaves commit_scn unchanged on rejection.
 */
extern bool cluster_tt_slot_durable_lookup(uint32 segment_id, uint16 slot_offset, TransactionId xid,
										   uint32 expected_wrap, SCN *commit_scn);

typedef bool (*ClusterTTDurableXidCommitCheck)(TransactionId xid);

/*
 * cluster_tt_slot_durable_lookup_committed_stable -- durable lookup variant for
 * visibility paths that need the CLOG cross-check inside the slot-read window.
 *
 * Selects the slot from a complete V1/V2 header, verifies COMMITTED/exact
 * xid/optional wrap, verifies xid_committed(xid), then re-reads the same slot.
 * Layout, segment generation and all 32/40 slot bytes must be unchanged before
 * returning commit_scn. V2 also requires a valid checksum and all 48 slot
 * identities. The raw-xid API supplies no new epoch/history authority.
 * This fail-closes a reader racing a redo/data-file RMW of the same slot.
 * Use this API instead of lookup()+external CLOG check when a torn slot
 * cannot be tolerated.
 */
extern bool cluster_tt_slot_durable_lookup_committed_stable(
	uint32 segment_id, uint16 slot_offset, TransactionId xid, uint32 expected_wrap,
	ClusterTTDurableXidCommitCheck xid_committed, SCN *commit_scn);

/*
 * cluster_tt_slot_durable_read_exact_stable -- R4 D5 exact durable slot
 * snapshot. Selects the explicit V1/V2 layout from complete header reads,
 * requiring unchanged layout/generation and all 32/40 slot bytes. Publishes
 * only the original 32-byte prefix when the status is in the closed on-disk
 * domain, and both images match the exact xid/wrap identity.  This API never
 * scans by xid and never writes durable or shared state.  On every rejection,
 * a non-NULL slot_out remains canonical zero.
 */
extern bool cluster_tt_slot_durable_read_exact_stable(uint32 segment_id, uint16 slot_offset,
													  TransactionId xid, uint16 expected_wrap,
													  TTSlot *slot_out);

/* Same zero-on-refusal stable snapshot, strictly V1. Legacy WAL mutation
 * consumers must use this entry point: the generic read-only V2 prefix is
 * never permission to invoke a fixed-32B writer. */
extern bool cluster_tt_slot_durable_read_exact_legacy_stable(
	uint32 segment_id, uint16 slot_offset, TransactionId xid, uint16 expected_wrap, TTSlot *slot_out);

/*
 * Recovery-only typed TT mutations.  Unlike the normal transaction helpers,
 * these emit no successor WAL: the caller has already decoded and retained
 * the authoritative failed-origin record.  Each applied mutation fsyncs the
 * exact undo segment before returning; a stale/newer identity is a no-op and
 * must be detected by the caller's exact post-read.
 */
extern void cluster_tt_durable_redo_abort_slot(uint8 instance, uint32 segment_id,
											   uint16 slot_offset, uint16 wrap, TransactionId xid);
extern void cluster_tt_durable_redo_abort_slot_exact(uint8 instance, uint32 segment_id,
													 uint32 segment_generation, uint16 slot_offset,
													 uint16 wrap, TransactionId xid);
extern void cluster_tt_durable_redo_set_head_slot(uint8 instance, uint32 segment_id,
												  uint16 slot_offset, uint16 wrap,
												  TransactionId xid, UBA first_undo_block);

extern ClusterTTDurableResolve
cluster_tt_slot_durable_resolve_by_xid_origin(int origin_node, TransactionId xid,
											  uint32 expected_wrap, SCN *commit_scn,
											  uint16 *out_seg, uint16 *out_slot, uint16 *out_wrap);

typedef enum ClusterTTDurableLocate {
	CLUSTER_TT_DURABLE_LOCATE_FOUND = 0,
	CLUSTER_TT_DURABLE_LOCATE_MISSING,
	CLUSTER_TT_DURABLE_LOCATE_AMBIGUOUS,
	CLUSTER_TT_DURABLE_LOCATE_SCAN_UNAVAILABLE
} ClusterTTDurableLocate;

/* Recovery projection locator: find exactly one durable ACTIVE/COMMITTED/
 * ABORTED owner without interpreting that state as terminal authority. */
extern ClusterTTDurableLocate
cluster_tt_slot_durable_locate_any_by_xid_origin(int origin_node, TransactionId xid,
												 uint16 *out_seg, uint16 *out_slot,
												 uint16 *out_wrap, uint8 *out_status);

/* Local diagnostic labels only; they do not affect locator decisions. */
#define CLUSTER_TT_DURABLE_LOCATOR_FAMILY_STATS_V1 1
typedef enum ClusterTTDurableLocatorFamily {
	CLUSTER_TT_LOCATOR_RUNTIME_ACTIVE = 0,
	CLUSTER_TT_LOCATOR_RUNTIME_TERMINAL,
	CLUSTER_TT_LOCATOR_MX_CURRENT_ORIGIN,
	CLUSTER_TT_LOCATOR_MX_PROJECTION,
	CLUSTER_TT_LOCATOR_FAMILY_COUNT
} ClusterTTDurableLocatorFamily;

extern ClusterTTDurableLocate cluster_tt_slot_durable_locate_any_by_xid_origin_profiled(
	ClusterTTDurableLocatorFamily family, int origin_node, TransactionId xid, uint16 *out_seg,
	uint16 *out_slot, uint16 *out_wrap, uint8 *out_status);

/*
 * cluster_tt_slot_durable_lookup_by_xid -- scan the local node's undo segment
 *	headers for a COMMITTED TT slot owned by `xid`.  Used by the spec-3.10
 *	watermark gate (the ITL slot was recycled, so ITL->UBA->slot is unavailable;
 *	resolve by xid).  Exactly one match -> true + *commit_scn; zero matches
 *	(recycled / overwritten) or more than one (xid wrap residue ambiguity) ->
 *	false -> caller fail-closes (53R9F; spec-3.11 §2.2 / C4 / 规则 8.A).
 *	Cost O(local_segments * TT_SLOTS_PER_SEGMENT); bounded by spec-3.12 retention.
 *
 *	spec-3.22: a thin wrapper over cluster_tt_slot_durable_resolve_by_xid that is
 *	true IFF RESOLVED_SCN -- the xmin-side caller (spec-3.11) keeps its existing
 *	binary contract untouched while the xmax-side gate (spec-3.22) consumes the
 *	finer-grained enum below.
 */
extern bool cluster_tt_slot_durable_lookup_by_xid(TransactionId xid, SCN *commit_scn);

/*
 * cluster_tt_slot_durable_resolve_by_xid -- spec-3.22: the by-xid scan returning
 *	the finer-grained ClusterTTDurableResolve enum (instead of lookup_by_xid's
 *	bool).  Counts xid-matches independent of commit_scn validity so a delayed-
 *	cleanout slot (XID_MATCH_INVALID_SCN) is never conflated with a recycled slot
 *	(RECYCLED_ZERO_MATCH).  Distinguishes an unreadable existing segment / degraded
 *	node (SCAN_UNAVAILABLE) from a genuine 0-match, so the xmax gate can only treat
 *	a 0-match as proof-of-below-horizon after a complete scan.  Sets *commit_scn on
 *	RESOLVED_SCN, else InvalidScn.
 *
 *	spec-5.55 D1: optional out_seg/out_slot/out_wrap report the matched durable TT
 *	slot identity (held at the match point) on RESOLVED_SCN -- the shared resolver
 *	cache caches this {seg,slot,wrap} as a SEARCH position hint so a peer backend
 *	can re-validate the slot in O(1) instead of re-running the O(segments) scan.
 *	NULL = legacy callers; the resolve/classify verdict and the TTSlot on-disk ABI
 *	are unchanged (no catversion bump).
 */
extern ClusterTTDurableResolve
cluster_tt_slot_durable_resolve_by_xid(TransactionId xid, uint32 expected_wrap, SCN *commit_scn,
									   uint16 *out_seg, uint16 *out_slot, uint16 *out_wrap);


/*
 * spec-4.8 D1 -- crash-left ACTIVE TT slot recovery resolution.
 *
 *	After redo + prepared-xact recovery, any TT slot still TT_SLOT_ACTIVE
 *	belongs to a transaction that was in flight at crash.  The by-xid resolver
 *	only matches TT_SLOT_COMMITTED, so an unresolved crash-left ACTIVE slot
 *	yields a 0-match that the spec-3.22 retention theorem can mis-attribute as
 *	"recycled committed-below-horizon" rather than the truth ("aborted").  D1
 *	resolves each crash-left ACTIVE slot to a final verdict so cluster
 *	visibility never treats an in-flight-at-crash xact as committed (规则 8.A).
 */

/*
 * Liveness verdict for a crash-left ACTIVE slot's owning xid.  DEAD and
 * AMBIGUOUS both resolve the slot to TT_SLOT_ABORTED (fail-closed: an ACTIVE
 * slot we cannot prove live is aborted); LIVE keeps the slot ACTIVE.
 */
typedef enum ClusterTtRecoveryLiveness {
	CLUSTER_TT_RECOVERY_DEAD,	  /* not committed, not in-progress -> ABORTED */
	CLUSTER_TT_RECOVERY_LIVE,	  /* committed, or resurrected prepared 2PC -> keep */
	CLUSTER_TT_RECOVERY_AMBIGUOUS /* cannot determine -> fail-closed ABORTED */
} ClusterTtRecoveryLiveness;

/*
 * cluster_tt_recovery_classify_liveness -- pure classifier (no I/O, no shmem;
 *	unit-tested truth table).  Precedence: an indeterminable xid is AMBIGUOUS
 *	(fail-closed); a committed xid is LIVE (never abort a committed xact, even
 *	if its slot is still ACTIVE -- a lost commit_scn stamp is not an abort);
 *	an in-progress xid is LIVE (resurrected prepared 2PC); otherwise DEAD.
 */
extern ClusterTtRecoveryLiveness
cluster_tt_recovery_classify_liveness(bool determinable, bool did_commit, bool is_in_progress);

/*
 * cluster_tt_recovery_remote_authority_covers -- spec-4.8 D2 pure gate: may a
 *	survivor trust a materialized origin's durable TT outcome for a tuple at
 *	page LSN anchor_lsn?  Requires recovered_through >= anchor_lsn (4.7 D5 LSN
 *	gate); anchor_lsn == 0 skips the gate (is_materialized-only).  Pure; no I/O.
 */
extern bool cluster_tt_recovery_remote_authority_covers(uint64 recovered_through,
														uint64 anchor_lsn);

/*
 * cluster_tt_recovery_wrap_suspect -- spec-4.8 D3 pure gate (task#90): is a
 *	WRAP_ANY by-xid 1-match a 2^32-wrapped raw-xid collision?  True (fail-closed,
 *	narrowed AMBIGUOUS_WRAP) iff expected_wrap == WRAP_ANY AND retention is NOT
 *	reliable AND the matched commit_scn is below the horizon (or unjudgeable).
 *	retention_reliable short-circuits to false (a below-horizon collision's slot
 *	is already recycled, so a surviving below-horizon 1-match is a legit
 *	recycle-lag commit).  Pure; no I/O.
 */
extern bool cluster_tt_recovery_wrap_suspect(uint32 expected_wrap, SCN matched_scn, SCN horizon,
											 bool retention_reliable);

/*
 * spec-4.8 D7 -- index-aware physical rollback verdict (mini-plan v2).  Only a
 * DELETE inverse (clear the aborted deleter's xmax) is index-safe; INSERT/UPDATE
 * need a synchronous per-entry index point-delete that PG lacks -> fail-closed.
 */
typedef enum ClusterTtRecoveryRevertVerdict {
	CLUSTER_TT_REVERT_APPLY,	 /* DELETE inverse: clear xmax (index-safe) */
	CLUSTER_TT_REVERT_SKIP_DONE, /* idempotent: xmax already clear */
	CLUSTER_TT_REVERT_FAILCLOSED /* not index-safely revertable -> MVCC fallback */
} ClusterTtRecoveryRevertVerdict;

/*
 * cluster_tt_recovery_classify_revert -- spec-4.8 D7 pure gate: may an ABORTED
 *	xact's undo record be physically reverted on the real heap WITHOUT an index
 *	op?  APPLY iff a DELETE record + aborted deleter + the tuple still carries
 *	this deleter's xmax (identity); SKIP_DONE if the xmax is already clear
 *	(idempotent); FAILCLOSED otherwise (INSERT/UPDATE index-unsafe, or identity
 *	mismatch).  Pure; no I/O.
 */
extern ClusterTtRecoveryRevertVerdict
cluster_tt_recovery_classify_revert(bool is_delete_record, bool record_xid_aborted,
									bool tuple_xmax_matches, bool tuple_xmax_already_clear);

/*
 * cluster_tt_recovery_xact_liveness -- backend wrapper that consults PG's CLOG
 *	(TransactionIdDidCommit) and proc array (TransactionIdIsInProgress) for xid,
 *	then classifies via cluster_tt_recovery_classify_liveness.  Implemented in
 *	cluster_tt_recovery.c (backend-only; not linked into cluster_unit).
 */
extern ClusterTtRecoveryLiveness cluster_tt_recovery_xact_liveness(TransactionId xid);

/*
 * cluster_tt_recovery_resolve_active_slots -- legacy instance-local scan.
 *	Shared scans skip only absent final paths; present segments must pass the
 *	original full-size/identity probe, including noncurrent/generation-0 slots.
 *	Shared ACTIVE slots refuse before local CLOG/process lookup or mutation;
 *	nonshared slots retain the original liveness-based ABORTED transition.
 *	Called once from StartupXLOG after recovery completes (WAL
 *	writes enabled, prepared set loaded), gated by cluster.enabled +
 *	cluster.tt_recovery_resolve_active.  Returns the number of slots resolved
 *	to ABORTED, not a complete shared inventory or service proof.
 *	Backend-only (cluster_tt_recovery.c).
 */
extern int cluster_tt_recovery_resolve_active_slots(void);

/* Exact TT40 predecessor from the original local Startup scanner. Returns
 * the sealed successor in selected_base for the next slot in the same scan. */
extern XLogRecPtr cluster_tt_slot_durable_abort_startup_local(
	const ClusterTTStartupLocalContext *context, uint32 segment_id, uint16 slot_offset,
	char selected_base[BLCKSZ]);

/*
 * cluster_tt_recovery_observe_scn_highwater -- spec-4.8 D5 (L222): scan this
 *	instance's durable TT slots for the max commit_scn and Lamport-observe it
 *	into cluster_scn at startup, so a post-crash-restart read_scn is not left
 *	below the durable high-watermark (which over-fail-closes CR "snapshot too
 *	old").  Monotonic; correctness-safe.  Returns 0/1.  Backend-only.
 */
extern int cluster_tt_recovery_observe_scn_highwater(void);

/*
 * cluster_tt_recovery_physical_rollback -- spec-4.8 D7 part 2 (mini-plan v2):
 *	index-aware physical rollback of ABORTED xacts' DELETE writes (durably-
 *	ABORTED TT slot chains only).  Clears the aborted deleter's xmax
 *	(HEAP_XMAX_INVALID hint; WAL-free, idempotent, index-safe).  INSERT/UPDATE
 *	+ crash-left in-flight (no durable head) are matrix fail-closed (I10).
 *	Gated by classify_revert + identity.  Returns tuples reverted.  Backend-only.
 */
extern int cluster_tt_recovery_physical_rollback(void);


/*
 * Observability (spec-3.11 D7/D8) -- implemented in cluster_tt_durable_stat.c
 * so the pure logic above links into cluster_unit without shmem / wait-event
 * backend symbols (the unit test stubs the hooks below as no-ops).
 */

/* shmem counter region (5 atomic counters, 0 LWLock). */
extern Size cluster_tt_durable_shmem_size(void);
extern void cluster_tt_durable_shmem_init(void);
extern void cluster_tt_durable_shmem_register(void);

/* counter bump hooks. */
extern void cluster_tt_durable_count_commit(void);
extern void cluster_tt_durable_count_lookup(bool hit);
extern void cluster_tt_durable_count_by_xid_scan(void);
extern void cluster_tt_durable_count_redo_apply(void);

/* Local postmaster-lifetime locator diagnostics, independent atomic samples.
 * A FOUND identity is not terminal authority. False preserves the output. */
#define CLUSTER_TT_DURABLE_LOCATOR_STATS_V1 1
typedef struct ClusterTTDurableLocatorFamilyStats {
	uint64 fallback_count;
	uint64 found_count;
	uint64 missing_count;
	uint64 ambiguous_count;
	uint64 unavailable_count;
} ClusterTTDurableLocatorFamilyStats;

typedef struct ClusterTTDurableLocatorStats {
	int32 origin_node_id;
	uint64 fallback_count;
	uint64 found_count;
	uint64 missing_count;
	uint64 ambiguous_count;
	uint64 unavailable_count;
	ClusterTTDurableLocatorFamilyStats families[CLUSTER_TT_LOCATOR_FAMILY_COUNT];
} ClusterTTDurableLocatorStats;

extern void cluster_tt_durable_count_locator_call(void);
extern void cluster_tt_durable_count_locator_result(ClusterTTDurableLocate result);
extern bool cluster_tt_durable_locator_stats_snapshot(ClusterTTDurableLocatorStats *out);

/* wait-event bracket hooks (WAIT_EVENT_UNDO_TT_DURABLE_IO). */
extern void cluster_tt_durable_io_wait_start(void);
extern void cluster_tt_durable_io_wait_end(void);

/* counter accessors (dump_undo / pg_cluster_state). */
extern uint64 cluster_tt_durable_commit_count(void);
extern uint64 cluster_tt_durable_lookup_hit_count(void);
extern uint64 cluster_tt_durable_lookup_miss_count(void);
extern uint64 cluster_tt_durable_by_xid_scan_count(void);
extern uint64 cluster_tt_durable_redo_apply_count(void);

/*
 * spec-4.8 D1-D7 -- tt_recovery counters (8), surfaced under dump category
 * 'tt_recovery'.  Bumped by the recovery resolution / cross-node authority /
 * wrap-generation / liveness-relax / SCN-recovery / physical-revert paths.
 */
extern void cluster_tt_recovery_count_active_resolved_aborted(void);		 /* D1 */
extern void cluster_tt_recovery_count_remote_active_failclosed(void);		 /* D2 */
extern void cluster_tt_recovery_count_wrap_generation_disambiguated(void);	 /* D3 */
extern void cluster_tt_recovery_count_recycled_liveness_relaxed(void);		 /* D4 */
extern void cluster_tt_recovery_count_scn_highwater_recovered(void);		 /* D5 */
extern void cluster_tt_recovery_count_recovery_verdict_failclosed(void);	 /* D2/D7 */
extern void cluster_tt_recovery_count_heap_tuples_physically_reverted(void); /* D7 */
extern void cluster_tt_recovery_count_undo_revert_failclosed(void);			 /* D7 */

extern uint64 cluster_tt_recovery_active_resolved_aborted_count(void);
extern uint64 cluster_tt_recovery_remote_active_failclosed_count(void);
extern uint64 cluster_tt_recovery_wrap_generation_disambiguated_count(void);
extern uint64 cluster_tt_recovery_recycled_liveness_relaxed_count(void);
extern uint64 cluster_tt_recovery_scn_highwater_recovered_count(void);
extern uint64 cluster_tt_recovery_recovery_verdict_failclosed_count(void);
extern uint64 cluster_tt_recovery_heap_tuples_physically_reverted_count(void);
extern uint64 cluster_tt_recovery_undo_revert_failclosed_count(void);

#endif /* CLUSTER_TT_DURABLE_H */

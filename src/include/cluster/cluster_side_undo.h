/*-------------------------------------------------------------------------
 *
 * cluster_side_undo.h
 *	  RF-SIDE D-SIDE-02 — decode/apply separation for the shared
 *	  TT/undo truth: one decode primitive + one preflight gate.
 *
 *	  Spec: specs/spec-rf-side-typed-recovery-and-shared-terminal.md
 *	  §1.2 D-SIDE-02 ("将 decode 与 apply 分离；normal TT/undo truth
 *	  只走一份 primitive；不得宣称现有 recovery writer 已安全"), §2.1
 *	  single-parser contract (decode once -> parsed components -> no
 *	  raw-record re-read; preflight ALL components before any mutation;
 *	  apply receives parsed only), §5.1 U-SIDE-04 (malformed length /
 *	  illegal modifiers pre-mutation BLOCKED).
 *
 *	  DELIVERED HERE:
 *	    - cluster_undo_decode: PURE parsing of one RM_CLUSTER_UNDO record
 *	      into caller-owned immutable fields (length check + field
 *	      extraction only; no I/O, no mutation, no raw-record re-read);
 *	      unknown/illegal info -> false (BLOCKED);
 *	    - cluster_undo_preflight: the §2.1-2 gate — route (D-SIDE-01:
 *	      TT_UNDO rows pass, XLOG_HW_RESERVE stays BLOCKED under
 *	      STOP-RF-SIDE-SPACE-ABI) + field-integrity checks (e.g. TT slot
 *	      offset bounds).  Any false means ZERO mutation.
 *
 *	  DELIVERED FOR TT RECORDS:
 *	    - exact durable target classification before mutation;
 *	    - the shared TT commit/abort/set-head mutation primitive;
 *	    - exact durable post-read verification.
 *	  Physical undo-block and segment-lifecycle apply remain fail-closed.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_side_undo.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_SIDE_UNDO_H
#define CLUSTER_SIDE_UNDO_H

#include "access/xlogreader.h"
#include "cluster/cluster_scn.h"	  /* SCN */
#include "cluster/cluster_itl_slot.h" /* UBA */
#include "cluster/cluster_tt_slot.h"
#include "cluster/storage/cluster_undo_xlog.h"
#include "storage/itemptr.h" /* TransactionId */

typedef enum ClusterUndoDecodedKind {
	CLUSTER_UNDO_KIND_SEGMENT_INIT = 0,
	CLUSTER_UNDO_KIND_TT_BIND,
	CLUSTER_UNDO_KIND_TT_COMMIT,
	CLUSTER_UNDO_KIND_TT_ABORT,
	CLUSTER_UNDO_KIND_TT_SET_HEAD,
	CLUSTER_UNDO_KIND_TT_CTRC_RELEASE,
	CLUSTER_UNDO_KIND_SEGMENT_RECYCLE,
	CLUSTER_UNDO_KIND_SEGMENT_REUSE,
	CLUSTER_UNDO_KIND_BLOCK_WRITE,
	CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI,
	CLUSTER_UNDO_KIND_HW_RESERVE, /* BLOCKED: STOP-RF-SIDE-SPACE-ABI */
	CLUSTER_UNDO_KIND_UNKNOWN
} ClusterUndoDecodedKind;

/*
 * Parsed immutable fields of one RM_CLUSTER_UNDO record.  `opcode` is the
 * rmgr info byte (after XLR_INFO_MASK) so the D-SIDE-01 route can be
 * re-derived; the per-kind fields are filled only for the kinds that
 * carry them (0 otherwise).
 */
typedef struct ClusterUndoDecoded {
	ClusterUndoDecodedKind kind;
	uint16 opcode;	/* rmgr info after XLR_INFO_MASK */
	uint8 instance; /* owner instance (1..128) */
	uint32 segment_id;
	uint16 slot_offset; /* TT slot offset */
	uint16 wrap;		/* TT reuse generation */
	TransactionId xid;	/* TT slot owner */
	SCN commit_scn;		/* TT commit SCN */
	uint32 block_no;	/* BLOCK_WRITE target block */
	bool has_payload;	/* BLOCK_WRITE carries a payload image */
	bool has_fpi;		/* BLOCK_WRITE payload is a full page */
	uint16 rec_off;
	uint16 rec_len;
	uint16 slot_off;
	uint16 slot_len;
	uint32 payload_offset; /* immutable-copy range in record main data */
	uint32 payload_length;
	uint32 expected_generation;
	uint32 new_generation;
	uint32 cluster_epoch;
	uint64 root_id;
	uint64 root_generation;
	uint64 formation_epoch;
	uint64 admission_record_generation;
	uint64 seal_generation;
	uint64 touched_nodes_low;
	uint64 touched_nodes_high;
	uint8 ack_set_digest[16];
	uint8 format_version;
	uint8 flags;
	uint8 terminal_status;
	uint8 old_state;
	uint8 new_state;
	uint8 reserved_zero[1];
	UBA first_undo_block;
	uint64 original_full_xid; /* explicit V2 identity; zero for legacy records */
	UndoOperationTrailer head_operation; /* explicit 80B/96B operation only */
} ClusterUndoDecoded;

/*
 * §2.1-1 decode: pure parse of one record into parsed fields.  Returns
 * false (BLOCKED) on NULL inputs, unknown/illegal info, or a malformed
 * payload length — the caller must not mutate anything (U-SIDE-04).
 */
extern bool cluster_undo_head_operation_from_decoded(const ClusterUndoDecoded *decoded,
													 xl_undo_tt_slot_set_head_operation *record);

extern bool cluster_undo_decode(XLogReaderState *record, ClusterUndoDecoded *out);
extern bool cluster_undo_head_operation_from_decoded(
	const ClusterUndoDecoded *decoded, xl_undo_tt_slot_set_head_operation *record);
extern bool cluster_undo_head_operation_v2_from_decoded(
	const ClusterUndoDecoded *decoded, xl_undo_tt_slot_set_head_operation_v2 *record);

/*
 * §2.1-2 preflight: route (D-SIDE-01) + field integrity for the parsed
 * components.  false -> ZERO mutation (the record's whole component set
 * stays frozen).  XLOG_HW_RESERVE is always false while
 * STOP-RF-SIDE-SPACE-ABI is active.
 */
extern bool cluster_undo_preflight(const ClusterUndoDecoded *decoded);
/* Pure V2 TT shape/route check. It grants no target or write authority;
 * legacy SIDE target APIs remain closed to TT40 records. */
extern bool cluster_undo_preflight_tt_v2(const ClusterUndoDecoded *decoded);
/* Read-only PI keeps exact generation zero and requires a release digest. */
extern bool cluster_undo_inspect_pi_tt_v2(const ClusterUndoDecoded *decoded);
/* Historical record classification only; never permits a TT transition. */
extern bool cluster_undo_inspect_pi(const ClusterUndoDecoded *decoded);

/* Prepare one typed data block from owned immutable payload. Caller proves
 * source/target generation, isolation and durability; this is not authority.
 * Delta needs a nonzero-LSN base. No output change on refusal; base may equal
 * out. The returned block still requires the caller's write/fsync/post-read. */
extern bool cluster_undo_prepare_block_v1(const ClusterUndoDecoded *decoded, const uint8 *payload,
										  Size payload_length, XLogRecPtr replay_end,
										  const char *base, char *out);

typedef enum ClusterUndoHeaderPrepareResultV1 {
	CLUSTER_UNDO_HEADER_BLOCKED = 0,
	CLUSTER_UNDO_HEADER_APPLY,
	CLUSTER_UNDO_HEADER_SKIP_STALE,
	CLUSTER_UNDO_HEADER_ALREADY
} ClusterUndoHeaderPrepareResultV1;

/* Native lifecycle/TT preparation, not recovery authority. INIT/REUSE validate
 * header identity, allocated state and generation; RECYCLE needs a valid base.
 * Native generation decisions are preserved, including REUSE's torn-header
 * repair. TT records use the existing exact generation/slot transition tables
 * and preserve all unrelated header bytes. Only APPLY changes out; base and
 * out may alias. ALREADY is a byte-identical TT result, not a stale generation.
 * Explicit V2 standalone TT records dispatch only to a validated TT40 base;
 * BIND establishes original FullXid and every later delta must preserve it.
 * The V1 execution/target APIs below still reject these V2 identities. */
extern ClusterUndoHeaderPrepareResultV1
cluster_undo_prepare_header_v1(const ClusterUndoDecoded *decoded, const uint8 *payload,
							   Size payload_length, const char *base, char *out);

/* The ordinary XACT COMMIT's folded exact TT delta uses the same native
 * generation/terminal decision. Only APPLY changes out. */
extern ClusterUndoHeaderPrepareResultV1
cluster_undo_prepare_commit_v1(uint8 instance, uint32 segment_id, uint32 generation,
							   uint16 slot_offset, uint16 wrap, TransactionId xid, SCN commit_scn,
							   const char *base, char *out);

/* Bounded folded input dispatch into the original V1 or exact TT40 private
 * successor. No target/write authority; legacy identity cannot enter TT40. */
struct xl_xact_tt_commit;
extern ClusterUndoHeaderPrepareResultV1
cluster_undo_prepare_xact_commit_v1(const struct xl_xact_tt_commit *delta,
								  uint64 original_full_xid, const char *base, char *out);

typedef enum ClusterUndoApplyResultV1 {
	CLUSTER_UNDO_APPLY_OK = 0,
	CLUSTER_UNDO_APPLY_BLOCKED = 1,
	CLUSTER_UNDO_APPLY_POST_READ_FAILED = 2
} ClusterUndoApplyResultV1;

typedef enum ClusterUndoTargetPreflightV1 {
	CLUSTER_UNDO_TARGET_APPLY = 0,
	CLUSTER_UNDO_TARGET_PROVED_NOOP = 1,
	CLUSTER_UNDO_TARGET_BLOCKED = 2
} ClusterUndoTargetPreflightV1;

/* The legacy terminal/set-head admission shared by virtual and durable slots. */
extern ClusterUndoTargetPreflightV1
cluster_undo_preflight_legacy_slot_v1(const ClusterUndoDecoded *decoded, const TTSlot *slot);

/* Classify the exact durable TT target without mutating it. */
extern ClusterUndoTargetPreflightV1
cluster_undo_preflight_tt_target_v1(const ClusterUndoDecoded *decoded);

/* Apply one already-decoded TT operation and verify the exact durable slot. */
extern ClusterUndoApplyResultV1 cluster_undo_apply_tt_v1(const ClusterUndoDecoded *decoded);

#endif /* CLUSTER_SIDE_UNDO_H */

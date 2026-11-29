/*-------------------------------------------------------------------------
 *
 * cluster_side_undo.c
 *	  RF-SIDE D-SIDE-02 — TT/undo decode + preflight primitives
 *	  (implementation).
 *
 *	  Spec: specs/spec-rf-side-typed-recovery-and-shared-terminal.md
 *	  §1.2 D-SIDE-02 / §2.1 / §5.1 U-SIDE-04.
 *
 *	  decode() is pure parsing: length check + field extraction, no I/O,
 *	  no mutation, no raw-record re-read.  preflight() combines the
 *	  D-SIDE-01 route with field-integrity checks; any false means the
 *	  caller performs ZERO mutation.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_side_undo.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#ifdef USE_PGRAC_CLUSTER

#include "access/rmgr.h"
#include "access/xact.h"
#include "access/xlogrecord.h"
#include "cluster/cluster_side_route.h"
#include "cluster/cluster_tt_durable.h"
#include "cluster/cluster_tt_slot.h" /* TT_SLOTS_PER_SEGMENT */
#include "cluster/cluster_uba.h"
#include "cluster/cluster_undo_segment.h"
#include "cluster/cluster_side_undo.h"
#include "cluster/storage/cluster_undo_alloc.h"
#include "cluster/storage/cluster_undo_xlog.h"

/* Reconstruct the immutable carrier without losing its operation identity. */
bool
cluster_undo_head_operation_from_decoded(const ClusterUndoDecoded *decoded,
										 xl_undo_tt_slot_set_head_operation *record)
{
	if (decoded == NULL || record == NULL || decoded->kind != CLUSTER_UNDO_KIND_TT_SET_HEAD
		|| decoded->opcode != XLOG_UNDO_TT_SLOT_SET_HEAD
		|| decoded->flags != CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG || decoded->format_version != 0
		|| decoded->original_full_xid != 0
		|| decoded->expected_generation != decoded->head_operation.canonical_segment_generation)
		return false;
	memset(record, 0, sizeof(*record));
	record->head.segment_id = decoded->segment_id;
	record->head.slot_offset = decoded->slot_offset;
	record->head.wrap = decoded->wrap;
	record->head.xid = decoded->xid;
	record->head.instance = decoded->instance;
	record->head._pad[0] = decoded->flags;
	record->head.first_undo_block = decoded->first_undo_block;
	record->operation = decoded->head_operation;
	return cluster_undo_head_operation_valid(record);
}

static pg_attribute_unused() bool
undo_decode_head(XLogReaderState *record, ClusterUndoDecoded *out)
{
	xl_undo_tt_slot_set_head_operation carrier = { 0 };
	xl_undo_tt_slot_set_head *head = &carrier.head;
	uint32 length = XLogRecGetDataLen(record);

	if (length != sizeof(*head) && length != sizeof(carrier))
		return false;
	memcpy(&carrier, XLogRecGetData(record), length);
	if (length == sizeof(carrier)) {
		if (!cluster_undo_head_operation_valid(&carrier))
			return false;
		out->flags = head->_pad[0];
		out->expected_generation = carrier.operation.canonical_segment_generation;
		out->head_operation = carrier.operation;
	} else if (head->_pad[0] != 0 || head->_pad[1] != 0 || head->_pad[2] != 0)
		return false;
	out->instance = head->instance;
	out->segment_id = head->segment_id;
	out->slot_offset = head->slot_offset;
	out->wrap = head->wrap;
	out->xid = head->xid;
	out->first_undo_block = head->first_undo_block;
	return true;
}

bool
cluster_undo_head_operation_v2_from_decoded(const ClusterUndoDecoded *decoded,
										 xl_undo_tt_slot_set_head_operation_v2 *record)
{
	xl_undo_tt_slot_set_head_operation_v2 candidate = { 0 };
	xl_undo_tt_slot_set_head_operation legacy;

	if (decoded == NULL || record == NULL || decoded->kind != CLUSTER_UNDO_KIND_TT_SET_HEAD
		|| decoded->opcode != XLOG_UNDO_TT_SLOT_SET_HEAD
		|| decoded->format_version != CLUSTER_UNDO_TT_IDENTITY_V2_VERSION
		|| decoded->flags != CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG)
		return false;
	candidate.head.identity.segment_id = decoded->segment_id;
	candidate.head.identity.segment_generation = decoded->expected_generation;
	candidate.head.identity.xid = decoded->xid;
	candidate.head.identity.slot_offset = decoded->slot_offset;
	candidate.head.identity.wrap = decoded->wrap;
	candidate.head.identity.instance = decoded->instance;
	candidate.head.identity.format_version = decoded->format_version;
	candidate.head.identity.flags = decoded->flags;
	candidate.head.identity.original_full_xid = decoded->original_full_xid;
	candidate.head.first_undo_block = decoded->first_undo_block;
	candidate.operation = decoded->head_operation;
	if (!cluster_undo_head_operation_v2_project(&candidate, &legacy))
		return false;
	*record = candidate;
	return true;
}

static bool
undo_delta_ranges_valid(uint16 rec_off, uint16 rec_len, uint16 slot_off, uint16 slot_len)
{
	return rec_off >= sizeof(UndoBlockHeader) && rec_len != 0
		   && (uint32)rec_off + rec_len <= slot_off && slot_len != 0
		   && slot_len % sizeof(UndoSlotDirEntry) == 0 && (uint32)slot_off + slot_len <= BLCKSZ;
}

static ClusterUndoDecodedKind
cluster_undo_kind_for_opcode(uint16 opcode)
{
	switch (opcode) {
	case XLOG_UNDO_SEGMENT_INIT:
		return CLUSTER_UNDO_KIND_SEGMENT_INIT;
	case XLOG_UNDO_TT_SLOT_BIND:
		return CLUSTER_UNDO_KIND_TT_BIND;
	case XLOG_UNDO_TT_SLOT_COMMIT:
		return CLUSTER_UNDO_KIND_TT_COMMIT;
	case XLOG_UNDO_TT_SLOT_ABORT:
		return CLUSTER_UNDO_KIND_TT_ABORT;
	case XLOG_UNDO_TT_SLOT_SET_HEAD:
		return CLUSTER_UNDO_KIND_TT_SET_HEAD;
	case XLOG_UNDO_TT_SLOT_CTRC_RELEASE:
		return CLUSTER_UNDO_KIND_TT_CTRC_RELEASE;
	case XLOG_UNDO_SEGMENT_RECYCLE:
		return CLUSTER_UNDO_KIND_SEGMENT_RECYCLE;
	case XLOG_UNDO_SEGMENT_REUSE:
		return CLUSTER_UNDO_KIND_SEGMENT_REUSE;
	case XLOG_UNDO_BLOCK_WRITE:
		return CLUSTER_UNDO_KIND_BLOCK_WRITE;
	case XLOG_UNDO_BLOCK_WRITE_MULTI:
		return CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI;
	case XLOG_HW_RESERVE:
		return CLUSTER_UNDO_KIND_HW_RESERVE;
	}
	return CLUSTER_UNDO_KIND_UNKNOWN;
}

bool
cluster_undo_decode(XLogReaderState *record, ClusterUndoDecoded *out)
{
	uint16 opcode;
	ClusterUndoDecodedKind kind;

	if (record == NULL || record->record == NULL || out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (XLogRecGetRmid(record) != RM_CLUSTER_UNDO_ID)
		return false; /* not a cluster-undo record */
	/* Every supported kind requires a nonempty main payload. */
	if (XLogRecGetData(record) == NULL)
		return false;
	opcode = XLogRecGetInfo(record) & XLR_RMGR_INFO_MASK;
	kind = cluster_undo_kind_for_opcode(opcode);
	if (kind == CLUSTER_UNDO_KIND_UNKNOWN)
		return false; /* unknown/illegal info: BLOCKED */
	out->kind = kind;
	out->opcode = opcode;

	/* Per-kind parse: exact payload length + field extraction (the same
	 * shapes the production redo handlers validate). */
	switch (kind) {
	case CLUSTER_UNDO_KIND_TT_BIND: {
		xl_undo_tt_slot_bind rec;

		if (XLogRecGetDataLen(record) == sizeof(xl_undo_tt_identity_v2)) {
			xl_undo_tt_identity_v2 v2;

			if (!cluster_undo_tt_bind_v2_decode(XLogRecGetData(record),
											  XLogRecGetDataLen(record), &v2))
				return false;
			out->instance = v2.instance;
			out->segment_id = v2.segment_id;
			out->expected_generation = v2.segment_generation;
			out->slot_offset = v2.slot_offset;
			out->wrap = v2.wrap;
			out->xid = v2.xid;
			out->format_version = v2.format_version;
			out->original_full_xid = v2.original_full_xid;
			break;
		}
		if (XLogRecGetDataLen(record) != sizeof(rec))
			return false;
		memcpy(&rec, XLogRecGetData(record), sizeof(rec));
		if (rec.format_version != CLUSTER_UNDO_TT_BIND_VERSION || rec.flags != 0
			|| rec.reserved8 != 0 || rec.reserved32 != 0)
			return false;
		out->instance = rec.instance;
		out->segment_id = rec.segment_id;
		out->expected_generation = rec.segment_generation;
		out->slot_offset = rec.slot_offset;
		out->wrap = rec.wrap;
		out->xid = rec.xid;
		out->format_version = rec.format_version;
		out->flags = rec.flags;
		break;
	}
	case CLUSTER_UNDO_KIND_TT_COMMIT: {
		xl_undo_tt_slot_commit rec;

		if (XLogRecGetDataLen(record) == sizeof(xl_undo_tt_slot_commit_v2)) {
			xl_undo_tt_slot_commit_v2 v2;

			if (!cluster_undo_tt_commit_v2_decode(XLogRecGetData(record),
												XLogRecGetDataLen(record), &v2))
				return false;
			out->instance = v2.identity.instance;
			out->segment_id = v2.identity.segment_id;
			out->expected_generation = v2.identity.segment_generation;
			out->slot_offset = v2.identity.slot_offset;
			out->wrap = v2.identity.wrap;
			out->xid = v2.identity.xid;
			out->format_version = v2.identity.format_version;
			out->original_full_xid = v2.identity.original_full_xid;
			out->commit_scn = v2.commit_scn;
			break;
		}
		if (XLogRecGetDataLen(record) != sizeof(rec))
			return false; /* malformed: BLOCKED (U-SIDE-04) */
		memcpy(&rec, XLogRecGetData(record), sizeof(rec));
		if (rec._pad[0] != 0 || rec._pad[1] != 0 || rec._pad[2] != 0)
			return false;
		out->instance = rec.instance;
		out->segment_id = rec.segment_id;
		out->slot_offset = rec.slot_offset;
		out->wrap = rec.wrap;
		out->xid = rec.xid;
		out->commit_scn = rec.commit_scn;
		break;
	}
	case CLUSTER_UNDO_KIND_TT_ABORT: {
		if (XLogRecGetDataLen(record) == sizeof(xl_undo_tt_identity_v2)) {
			xl_undo_tt_identity_v2 v2;

			if (!cluster_undo_tt_bind_v2_decode(XLogRecGetData(record),
											  XLogRecGetDataLen(record), &v2))
				return false;
			out->instance = v2.instance;
			out->segment_id = v2.segment_id;
			out->expected_generation = v2.segment_generation;
			out->slot_offset = v2.slot_offset;
			out->wrap = v2.wrap;
			out->xid = v2.xid;
			out->format_version = v2.format_version;
			out->original_full_xid = v2.original_full_xid;
		} else if (XLogRecGetDataLen(record) == sizeof(xl_undo_tt_slot_abort_exact)) {
			xl_undo_tt_slot_abort_exact rec;

			memcpy(&rec, XLogRecGetData(record), sizeof(rec));
			if (rec.format_version != CLUSTER_UNDO_TT_ABORT_EXACT_VERSION || rec.flags != 0
				|| rec.reserved != 0)
				return false;
			out->instance = rec.instance;
			out->segment_id = rec.segment_id;
			out->expected_generation = rec.segment_generation;
			out->slot_offset = rec.slot_offset;
			out->wrap = rec.wrap;
			out->xid = rec.xid;
			out->format_version = rec.format_version;
			out->flags = rec.flags;
		} else {
			xl_undo_tt_slot_abort rec;

			if (XLogRecGetDataLen(record) != sizeof(rec))
				return false;
			memcpy(&rec, XLogRecGetData(record), sizeof(rec));
			if (rec._pad[0] != 0 || rec._pad[1] != 0 || rec._pad[2] != 0)
				return false;
			out->instance = rec.instance;
			out->segment_id = rec.segment_id;
			out->slot_offset = rec.slot_offset;
			out->wrap = rec.wrap;
			out->xid = rec.xid;
		}
		break;
	}
	case CLUSTER_UNDO_KIND_TT_SET_HEAD: {
		xl_undo_tt_slot_set_head rec;

		if (XLogRecGetDataLen(record) == sizeof(xl_undo_tt_slot_set_head_v2)) {
			xl_undo_tt_slot_set_head_v2 v2;

			if (!cluster_undo_tt_set_head_v2_decode(XLogRecGetData(record),
												  XLogRecGetDataLen(record), &v2))
				return false;
			out->instance = v2.identity.instance;
			out->segment_id = v2.identity.segment_id;
			out->expected_generation = v2.identity.segment_generation;
			out->slot_offset = v2.identity.slot_offset;
			out->wrap = v2.identity.wrap;
			out->xid = v2.identity.xid;
			out->format_version = v2.identity.format_version;
			out->original_full_xid = v2.identity.original_full_xid;
			out->first_undo_block = v2.first_undo_block;
			break;
		}
		if (XLogRecGetDataLen(record) == sizeof(xl_undo_tt_slot_set_head_operation_v2)) {
			xl_undo_tt_slot_set_head_operation_v2 v2;

			if (!cluster_undo_tt_set_head_operation_v2_decode(XLogRecGetData(record),
														 XLogRecGetDataLen(record), &v2))
				return false;
			out->instance = v2.head.identity.instance;
			out->segment_id = v2.head.identity.segment_id;
			out->expected_generation = v2.head.identity.segment_generation;
			out->slot_offset = v2.head.identity.slot_offset;
			out->wrap = v2.head.identity.wrap;
			out->xid = v2.head.identity.xid;
			out->format_version = v2.head.identity.format_version;
			out->flags = v2.head.identity.flags;
			out->original_full_xid = v2.head.identity.original_full_xid;
			out->first_undo_block = v2.head.first_undo_block;
			out->head_operation = v2.operation;
			break;
		}
		if (XLogRecGetDataLen(record) == sizeof(xl_undo_tt_slot_set_head_operation)) {
			xl_undo_tt_slot_set_head_operation operation;

			memcpy(&operation, XLogRecGetData(record), sizeof(operation));
			if (!cluster_undo_head_operation_valid(&operation))
				return false;
			rec = operation.head;
			out->flags = rec._pad[0];
			out->expected_generation = operation.operation.canonical_segment_generation;
			out->head_operation = operation.operation;
		} else {
			if (XLogRecGetDataLen(record) != sizeof(rec))
				return false;
			memcpy(&rec, XLogRecGetData(record), sizeof(rec));
			if (rec._pad[0] != 0 || rec._pad[1] != 0 || rec._pad[2] != 0)
				return false;
		}
		out->instance = rec.instance;
		out->segment_id = rec.segment_id;
		out->slot_offset = rec.slot_offset;
		out->wrap = rec.wrap;
		out->xid = rec.xid;
		out->first_undo_block = rec.first_undo_block;
		break;	}

	case CLUSTER_UNDO_KIND_TT_CTRC_RELEASE: {
		xl_undo_tt_slot_ctrc_release_v1 rec;

		if (XLogRecGetDataLen(record) == CLUSTER_UNDO_TT_CTRC_RELEASE_V2_BYTES) {
			xl_undo_tt_slot_ctrc_release_v2 v2;

			if (!cluster_undo_tt_ctrc_release_v2_decode(XLogRecGetData(record),
													  XLogRecGetDataLen(record), &v2))
				return false;
			rec = v2.release;
			out->original_full_xid = v2.original_full_xid;
		} else if (XLogRecGetDataLen(record) != CLUSTER_UNDO_TT_CTRC_RELEASE_BYTES
			|| !cluster_undo_tt_ctrc_release_decode((const uint8 *)XLogRecGetData(record), &rec))
			return false;
		out->instance = rec.owner_instance;
		out->segment_id = rec.segment_id;
		out->expected_generation = rec.segment_generation;
		out->slot_offset = rec.slot_offset;
		out->wrap = rec.slot_wrap;
		out->xid = rec.xid;
		out->cluster_epoch = rec.cluster_epoch;
		out->root_id = rec.root_id;
		out->root_generation = rec.root_generation;
		out->formation_epoch = rec.formation_epoch;
		out->admission_record_generation = rec.admission_record_generation;
		out->seal_generation = rec.seal_generation;
		out->touched_nodes_low = rec.touched_nodes_low;
		out->touched_nodes_high = rec.touched_nodes_high;
		memcpy(out->ack_set_digest, rec.ack_set_digest, sizeof(out->ack_set_digest));
		out->format_version = rec.format_version;
		out->flags = rec.flags;
		out->terminal_status = rec.terminal_status;
		break;
	}
	case CLUSTER_UNDO_KIND_SEGMENT_RECYCLE: {
		xl_undo_segment_recycle rec;

		if (XLogRecGetDataLen(record) != sizeof(rec))
			return false;
		memcpy(&rec, XLogRecGetData(record), sizeof(rec));
		if (rec._pad != 0)
			return false;
		out->instance = rec.instance;
		out->segment_id = rec.segment_id;
		out->expected_generation = rec.expected_generation;
		out->old_state = rec.old_state;
		out->new_state = rec.new_state;
		break;
	}
	case CLUSTER_UNDO_KIND_SEGMENT_REUSE: {
		xl_undo_segment_reuse rec;

		if (XLogRecGetDataLen(record) != sizeof(rec) + BLCKSZ)
			return false;
		memcpy(&rec, XLogRecGetData(record), sizeof(rec));
		if (rec._pad[0] != 0 || rec._pad[1] != 0 || rec._pad[2] != 0)
			return false;
		out->instance = rec.instance;
		out->segment_id = rec.segment_id;
		out->expected_generation = rec.old_generation;
		out->new_generation = rec.new_generation;
		out->has_payload = true;
		out->has_fpi = true;
		out->payload_offset = sizeof(rec);
		out->payload_length = BLCKSZ;
		break;
	}
	case CLUSTER_UNDO_KIND_BLOCK_WRITE: {
		xl_undo_block_write rec;
		uint32 body_len;

		if (XLogRecGetDataLen(record) < sizeof(rec))
			return false;
		memcpy(&rec, XLogRecGetData(record), sizeof(rec));
		body_len = XLogRecGetDataLen(record) - sizeof(rec);
		if (rec.has_fpi > 1 || rec.block_no == 0)
			return false;
		if (rec.has_fpi == 1) {
			if (body_len != BLCKSZ || rec.rec_off != 0 || rec.rec_len != 0 || rec.slot_off != 0)
				return false;
		} else {
			uint32 expected = UNDO_BLOCK_HDR_PREFIX_LEN + rec.rec_len + sizeof(UndoSlotDirEntry);

			if (!undo_delta_ranges_valid(rec.rec_off, rec.rec_len, rec.slot_off,
										 sizeof(UndoSlotDirEntry))
				|| body_len != expected)
				return false;
		}
		out->instance = rec.instance;
		out->segment_id = rec.segment_id;
		out->block_no = rec.block_no;
		out->has_payload = true;
		out->has_fpi = rec.has_fpi == 1;
		out->rec_off = rec.rec_off;
		out->rec_len = rec.rec_len;
		out->slot_off = rec.slot_off;
		out->slot_len = sizeof(UndoSlotDirEntry);
		out->payload_offset = sizeof(rec);
		out->payload_length = body_len;
		break;
	}
	case CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI: {
		xl_undo_block_write_multi rec;
		uint32 body_len;

		if (XLogRecGetDataLen(record) < sizeof(rec))
			return false;
		memcpy(&rec, XLogRecGetData(record), sizeof(rec));
		body_len = XLogRecGetDataLen(record) - sizeof(rec);
		if (rec._pad != 0 || rec.has_fpi > 1 || rec.block_no == 0)
			return false;
		if (rec.has_fpi == 1) {
			if (body_len != BLCKSZ || rec.rec_off != 0 || rec.rec_len != 0 || rec.slot_off != 0
				|| rec.slot_len != 0)
				return false;
		} else {
			uint32 expected = UNDO_BLOCK_HDR_PREFIX_LEN + rec.rec_len + rec.slot_len;

			if (!undo_delta_ranges_valid(rec.rec_off, rec.rec_len, rec.slot_off, rec.slot_len)
				|| body_len != expected)
				return false;
		}
		out->instance = rec.instance;
		out->segment_id = rec.segment_id;
		out->block_no = rec.block_no;
		out->has_payload = true;
		out->has_fpi = rec.has_fpi == 1;
		out->rec_off = rec.rec_off;
		out->rec_len = rec.rec_len;
		out->slot_off = rec.slot_off;
		out->slot_len = rec.slot_len;
		out->payload_offset = sizeof(rec);
		out->payload_length = body_len;
		break;
	}
	case CLUSTER_UNDO_KIND_SEGMENT_INIT: {
		xl_cluster_undo_segment_init rec;

		if (XLogRecGetDataLen(record) != sizeof(rec) + BLCKSZ)
			return false;
		memcpy(&rec, XLogRecGetData(record), sizeof(rec));
		if (rec._pad[0] != 0 || rec._pad2[0] != 0 || rec._pad2[1] != 0)
			return false;
		out->instance = rec.instance;
		out->segment_id = rec.segment_id;
		out->has_payload = true;
		out->has_fpi = true;
		out->payload_offset = sizeof(rec);
		out->payload_length = BLCKSZ;
		break;
	}
	case CLUSTER_UNDO_KIND_HW_RESERVE: {
		const xl_hw_reserve *rec;

		if (XLogRecGetDataLen(record) != sizeof(*rec))
			return false;
		rec = (const xl_hw_reserve *)XLogRecGetData(record);
		/* HWM carries relation/block facts, not undo segment
				 * identity; it stays BLOCKED at preflight anyway
				 * (STOP-RF-SIDE-SPACE-ABI). */
		out->block_no = rec->new_hwm;
		break;
	}
	default:
		return false;
	}
	return true;
}

static bool
cluster_undo_preflight_fields(const ClusterUndoDecoded *decoded)
{
	ClusterSideRouteRow route;
	uint16 opcode;

	if (decoded == NULL || decoded->kind == CLUSTER_UNDO_KIND_UNKNOWN)
		return false;
	/* Staged V2 readers must not feed raw-only TT32 mutation/inspection.
	 * Also reject a caller relabelling a retained full identity as legacy. */
	if ((decoded->kind == CLUSTER_UNDO_KIND_TT_BIND
		 || decoded->kind == CLUSTER_UNDO_KIND_TT_COMMIT
		 || decoded->kind == CLUSTER_UNDO_KIND_TT_ABORT
		 || decoded->kind == CLUSTER_UNDO_KIND_TT_SET_HEAD
		 || decoded->kind == CLUSTER_UNDO_KIND_TT_CTRC_RELEASE)
		&& (decoded->format_version == CLUSTER_UNDO_TT_IDENTITY_V2_VERSION
			|| decoded->original_full_xid != 0))
		return false;

	/* §2.1-2 route: the D-SIDE-01 registry is the single judgement.
	 * XLOG_HW_RESERVE routes BLOCKED while STOP-RF-SIDE-SPACE-ABI is
	 * active (spec §3.2: never raise shmem and call complete). */
	opcode = decoded->opcode;
	if (!cluster_side_route_lookup(RM_CLUSTER_UNDO_ID, opcode, &route))
		return false;
	if (route.kind != CLUSTER_SIDE_ROUTE_TT_UNDO)
		return false;

	/* Field integrity: TT slots must be in range (mirrors the production
	 * handler's PANIC checks as pre-mutation gates — a malformed record
	 * is BLOCKED, never half-applied). */
	if (decoded->kind != CLUSTER_UNDO_KIND_HW_RESERVE) {
		uint32 owner;

		if (decoded->instance == 0 || decoded->instance > 128 || decoded->segment_id == 0)
			return false;
		owner = ((decoded->segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) + 1;
		if (owner != decoded->instance)
			return false;
	}
	switch (decoded->kind) {
	case CLUSTER_UNDO_KIND_TT_BIND:
		/* V2 is readable, but cannot enter a raw-only TT32 mutation path. */
		if (decoded->slot_offset >= TT_SLOTS_PER_SEGMENT || !TransactionIdIsNormal(decoded->xid)
			|| decoded->wrap == TT_WRAP_INVALID
			|| decoded->format_version != CLUSTER_UNDO_TT_BIND_VERSION || decoded->flags != 0
			|| decoded->original_full_xid != 0)
			return false;
		break;
	case CLUSTER_UNDO_KIND_TT_COMMIT:
	case CLUSTER_UNDO_KIND_TT_SET_HEAD:
		if (decoded->kind == CLUSTER_UNDO_KIND_TT_SET_HEAD && decoded->flags != 0) {
			xl_undo_tt_slot_set_head_operation carrier;

			return cluster_undo_head_operation_from_decoded(decoded, &carrier);
		}
		if (decoded->slot_offset >= TT_SLOTS_PER_SEGMENT)
			return false;
		if (!TransactionIdIsNormal(decoded->xid) || decoded->wrap == 0)
			return false;
		if (decoded->kind == CLUSTER_UNDO_KIND_TT_COMMIT && !SCN_VALID(decoded->commit_scn))
			return false;
		if (decoded->kind == CLUSTER_UNDO_KIND_TT_SET_HEAD) {
			uint32 segment_id;
			uint32 block_no;
			uint16 slot_offset;
			uint16 row_offset;

			if (!uba_decode_record(decoded->first_undo_block, &segment_id, &block_no, &slot_offset,
								   &row_offset)
				|| segment_id != decoded->segment_id || slot_offset != decoded->slot_offset)
				return false;
		}
		break;
	case CLUSTER_UNDO_KIND_TT_ABORT:
		if (decoded->slot_offset >= TT_SLOTS_PER_SEGMENT || !TransactionIdIsNormal(decoded->xid))
			return false;
		if (decoded->format_version == CLUSTER_UNDO_TT_ABORT_EXACT_VERSION) {
			if (decoded->expected_generation == UINT32_MAX || decoded->wrap == TT_WRAP_INVALID
				|| decoded->flags != 0)
				return false;
		} else if (decoded->format_version != 0 || decoded->wrap == 0)
			return false;
		break;
	case CLUSTER_UNDO_KIND_TT_CTRC_RELEASE:
		/* INIT publishes generation zero. Keep that exact identity for
		 * native redo; only the unknown generation sentinel is invalid. */
		if (decoded->slot_offset >= TT_SLOTS_PER_SEGMENT || !TransactionIdIsNormal(decoded->xid)
			|| decoded->expected_generation == UINT32_MAX || decoded->wrap == TT_WRAP_INVALID
			|| decoded->cluster_epoch == 0 || decoded->root_id == 0 || decoded->root_generation == 0
			|| decoded->formation_epoch == 0 || decoded->admission_record_generation == 0
			|| decoded->seal_generation == 0 || decoded->touched_nodes_high != 0
			|| (decoded->touched_nodes_low & ~UINT64_C(0xffff)) != 0
			|| (decoded->terminal_status != TT_SLOT_COMMITTED
				&& decoded->terminal_status != TT_SLOT_ABORTED)
			|| decoded->format_version != CLUSTER_UNDO_TT_CTRC_RELEASE_VERSION
			|| decoded->flags != CLUSTER_UNDO_TT_CTRC_RELEASE_ALL_TOUCHED_ACKED)
			return false;
		break;
	case CLUSTER_UNDO_KIND_SEGMENT_RECYCLE:
		if (decoded->old_state != SEGMENT_COMMITTED || decoded->new_state != SEGMENT_RECYCLABLE)
			return false;
		break;
	case CLUSTER_UNDO_KIND_SEGMENT_REUSE:
		if (decoded->expected_generation == UINT32_MAX
			|| decoded->new_generation != decoded->expected_generation + 1 || !decoded->has_fpi
			|| decoded->payload_length != BLCKSZ)
			return false;
		break;
	case CLUSTER_UNDO_KIND_SEGMENT_INIT:
		if (!decoded->has_fpi || decoded->payload_length != BLCKSZ)
			return false;
		break;
	case CLUSTER_UNDO_KIND_BLOCK_WRITE:
	case CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI:
		if (decoded->block_no == 0 || !decoded->has_payload || decoded->payload_length == 0)
			return false;
		break;
	default:
		break;
	}
	return true;
}

bool
cluster_undo_preflight(const ClusterUndoDecoded *decoded)
{
	return cluster_undo_preflight_fields(decoded);
}

bool
cluster_undo_inspect_pi(const ClusterUndoDecoded *decoded)
{
	/* Field validity is shared with redo. Inspection alone does not
	 * provide source authority or an exact target transition. */
	uint8 digest = 0;

	if (!cluster_undo_preflight_fields(decoded))
		return false;
	if (decoded->kind != CLUSTER_UNDO_KIND_TT_CTRC_RELEASE)
		return true;
	for (Size i = 0; i < sizeof(decoded->ack_set_digest); i++)
		digest |= decoded->ack_set_digest[i];
	return digest != 0;
}

/* Byte preparation only. The caller supplies the exact origin's retained WAL,
 * target/base and mutation authority; no LSN comparison here can prove any of
 * those facts. Keep the native nonzero delta-base interlock and make refusal
 * leave the caller's output untouched, including in-place preparation. */
bool
cluster_undo_prepare_block_v1(const ClusterUndoDecoded *decoded, const uint8 *payload,
							  Size payload_length, XLogRecPtr replay_end, const char *base,
							  char *out)
{
	PGAlignedBlock prepared;
	bool multi;
	uint16 slot_length;

	if (decoded == NULL || payload == NULL || out == NULL || XLogRecPtrIsInvalid(replay_end)
		|| !cluster_undo_preflight(decoded)
		|| (decoded->kind != CLUSTER_UNDO_KIND_BLOCK_WRITE
			&& decoded->kind != CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI)
		|| decoded->kind != cluster_undo_kind_for_opcode(decoded->opcode) || !decoded->has_payload
		|| payload_length != decoded->payload_length)
		return false;
	multi = decoded->kind == CLUSTER_UNDO_KIND_BLOCK_WRITE_MULTI;
	slot_length = multi ? decoded->slot_len : sizeof(UndoSlotDirEntry);
	if (decoded->has_fpi) {
		if (payload_length != BLCKSZ || decoded->rec_off != 0 || decoded->rec_len != 0
			|| decoded->slot_off != 0 || decoded->slot_len != (multi ? 0 : slot_length))
			return false;
		memcpy(prepared.data, payload, BLCKSZ);
	} else {
		UndoBlockHeader header;

		if (base == NULL || decoded->slot_len != slot_length
			|| !undo_delta_ranges_valid(decoded->rec_off, decoded->rec_len, decoded->slot_off,
										slot_length)
			|| payload_length != UNDO_BLOCK_HDR_PREFIX_LEN + decoded->rec_len + slot_length)
			return false;
		memcpy(&header, base, sizeof(header));
		if (XLogRecPtrIsInvalid(header.block_lsn))
			return false;
		memcpy(prepared.data, base, BLCKSZ);
		memcpy(prepared.data, payload, UNDO_BLOCK_HDR_PREFIX_LEN);
		memcpy(prepared.data + decoded->rec_off, payload + UNDO_BLOCK_HDR_PREFIX_LEN,
			   decoded->rec_len);
		memcpy(prepared.data + decoded->slot_off,
			   payload + UNDO_BLOCK_HDR_PREFIX_LEN + decoded->rec_len, slot_length);
	}
	((UndoBlockHeader *)prepared.data)->block_lsn = replay_end;
	memcpy(out, prepared.data, BLCKSZ);
	return true;
}

static bool cluster_undo_ctrc_release_from_decoded(const ClusterUndoDecoded *decoded,
												   xl_undo_tt_slot_ctrc_release_v1 *record);

/* Work only on the caller's private header. The native transition tables
 * remain the single source of generation/slot decisions. */
static ClusterUndoHeaderPrepareResultV1
undo_prepare_tt_slot(const ClusterUndoDecoded *decoded, UndoSegmentHeaderData *header)
{
	static const UBA invalid_head = InvalidUba_init;
	TTSlot *slot = &header->tt_slots[decoded->slot_offset];
	TTSlot before = *slot;

	if (decoded->has_payload || decoded->has_fpi || decoded->payload_length != 0)
		return CLUSTER_UNDO_HEADER_BLOCKED;
	switch (decoded->kind) {
	case CLUSTER_UNDO_KIND_TT_BIND: {
		ClusterTTActiveTransitionDecision decision = cluster_tt_active_transition_decide(
			slot, header->wrap_count, decoded->expected_generation, decoded->xid, decoded->wrap,
			true);

		if (decision == CLUSTER_TT_ACTIVE_STALE)
			return CLUSTER_UNDO_HEADER_SKIP_STALE;
		if (decision == CLUSTER_TT_ACTIVE_IDEMPOTENT)
			return CLUSTER_UNDO_HEADER_ALREADY;
		if (decision != CLUSTER_TT_ACTIVE_APPLY)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		memset(slot, 0, sizeof(*slot));
		slot->xid = decoded->xid;
		slot->wrap = decoded->wrap;
		slot->status = TT_SLOT_ACTIVE;
		slot->first_undo_block = invalid_head;
		break;
	}
	case CLUSTER_UNDO_KIND_TT_COMMIT:
	case CLUSTER_UNDO_KIND_TT_ABORT:
		if (decoded->kind == CLUSTER_UNDO_KIND_TT_ABORT
			&& decoded->format_version == CLUSTER_UNDO_TT_ABORT_EXACT_VERSION) {
			ClusterTTTerminalTransitionDecision decision = cluster_tt_terminal_transition_decide(
				slot, header->wrap_count, decoded->expected_generation, decoded->xid, decoded->wrap,
				TT_SLOT_ABORTED, InvalidScn);

			if (decision == CLUSTER_TT_TERMINAL_STALE)
				return CLUSTER_UNDO_HEADER_SKIP_STALE;
			if (decision == CLUSTER_TT_TERMINAL_IDEMPOTENT)
				return CLUSTER_UNDO_HEADER_ALREADY;
			if (decision != CLUSTER_TT_TERMINAL_APPLY)
				return CLUSTER_UNDO_HEADER_BLOCKED;
		} else {
			ClusterTTRedoDecision decision = cluster_tt_durable_redo_decide(
				slot->status, slot->xid, slot->wrap, decoded->xid, decoded->wrap);

			if (decision == CLUSTER_TT_REDO_SKIP)
				return CLUSTER_UNDO_HEADER_SKIP_STALE;
			if (decision != CLUSTER_TT_REDO_APPLY)
				return CLUSTER_UNDO_HEADER_BLOCKED;
		}
		slot->xid = decoded->xid;
		slot->wrap = decoded->wrap;
		slot->status
			= decoded->kind == CLUSTER_UNDO_KIND_TT_COMMIT ? TT_SLOT_COMMITTED : TT_SLOT_ABORTED;
		slot->flags = TT_FLAGS_RESERVED;
		slot->commit_scn
			= decoded->kind == CLUSTER_UNDO_KIND_TT_COMMIT ? decoded->commit_scn : InvalidScn;
		slot->first_undo_block = invalid_head;
		break;
	case CLUSTER_UNDO_KIND_TT_SET_HEAD:
		if (decoded->flags == CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG) {
			xl_undo_tt_slot_set_head_operation carrier;
			ClusterUndoHeadOperationDecision decision;

			if (!cluster_undo_head_operation_from_decoded(decoded, &carrier))
				return CLUSTER_UNDO_HEADER_BLOCKED;
			decision = cluster_undo_head_operation_decide(header->wrap_count, slot, &carrier);
			if (decision == CLUSTER_UNDO_HEAD_OPERATION_STALE)
				return CLUSTER_UNDO_HEADER_SKIP_STALE;
			if (decision == CLUSTER_UNDO_HEAD_OPERATION_ALREADY)
				return CLUSTER_UNDO_HEADER_ALREADY;
			if (decision != CLUSTER_UNDO_HEAD_OPERATION_APPLY)
				return CLUSTER_UNDO_HEADER_BLOCKED;
			slot->first_undo_block = decoded->first_undo_block;
			break;
		}
		if (slot->status != TT_SLOT_ABORTED || slot->xid != decoded->xid
			|| slot->wrap != decoded->wrap)
			return CLUSTER_UNDO_HEADER_SKIP_STALE;
		slot->first_undo_block = decoded->first_undo_block;
		break;
	case CLUSTER_UNDO_KIND_TT_CTRC_RELEASE: {
		xl_undo_tt_slot_ctrc_release_v1 record;
		ClusterUndoTtCtrcReleaseRedoDecision decision;

		if (!cluster_undo_ctrc_release_from_decoded(decoded, &record))
			return CLUSTER_UNDO_HEADER_BLOCKED;
		decision = cluster_undo_tt_ctrc_release_redo_decide(header->wrap_count, slot, &record);
		if (decision == CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_SKIP_STALE)
			return CLUSTER_UNDO_HEADER_SKIP_STALE;
		if (decision == CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_IDEMPOTENT)
			return CLUSTER_UNDO_HEADER_ALREADY;
		if (decision != CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_APPLY)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		slot->flags = TT_SLOT_FLAG_CTRC_RELEASE_PROVEN;
		break;
	}
	default:
		return CLUSTER_UNDO_HEADER_BLOCKED;
	}
	return memcmp(slot, &before, sizeof(before)) == 0 ? CLUSTER_UNDO_HEADER_ALREADY
													  : CLUSTER_UNDO_HEADER_APPLY;
}

/* V2 has an explicit target layout. It must never pass through the TT32
 * execution gates or borrow identity from a raw-only predecessor. */
static bool
undo_preflight_tt_v2_for_use(const ClusterUndoDecoded *decoded, bool pi_inspection)
{
	ClusterSideRouteRow route;
	xl_undo_tt_identity_v2 identity = { 0 };

	if (decoded == NULL || decoded->kind != cluster_undo_kind_for_opcode(decoded->opcode)
		|| decoded->format_version != CLUSTER_UNDO_TT_IDENTITY_V2_VERSION
		|| decoded->instance == 0 || decoded->instance > UNDO_OWNER_INSTANCE_MAX
		|| decoded->segment_id == 0
		|| ((decoded->segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) + 1 != decoded->instance
		|| decoded->expected_generation == UINT32_MAX
		|| decoded->slot_offset >= TT_SLOTS_PER_SEGMENT || decoded->wrap == TT_WRAP_INVALID
		|| decoded->has_payload || decoded->has_fpi || decoded->payload_length != 0
		|| !cluster_side_route_lookup(RM_CLUSTER_UNDO_ID, decoded->opcode, &route)
		|| route.kind != CLUSTER_SIDE_ROUTE_TT_UNDO)
		return false;
	identity.xid = decoded->xid;
	identity.format_version = decoded->format_version;
	identity.original_full_xid = decoded->original_full_xid;
	if (!cluster_undo_tt_bind_v2_decode(&identity, sizeof(identity), &identity)
		|| (decoded->kind != CLUSTER_UNDO_KIND_TT_CTRC_RELEASE
			&& decoded->kind != CLUSTER_UNDO_KIND_TT_SET_HEAD && decoded->flags != 0))
		return false;
	switch (decoded->kind) {
	case CLUSTER_UNDO_KIND_TT_BIND:
	case CLUSTER_UNDO_KIND_TT_ABORT:
		return true;
	case CLUSTER_UNDO_KIND_TT_COMMIT:
		return SCN_VALID(decoded->commit_scn) && decoded->commit_scn != UINT64_MAX;
	case CLUSTER_UNDO_KIND_TT_SET_HEAD: {
		uint32 segment, block;
		uint16 slot, row;

		if (decoded->flags != 0) {
			xl_undo_tt_slot_set_head_operation_v2 operation;

			return cluster_undo_head_operation_v2_from_decoded(decoded, &operation);
		}
		return uba_decode_record(decoded->first_undo_block, &segment, &block, &slot, &row)
			   && segment == decoded->segment_id && slot == decoded->slot_offset;
	}
	case CLUSTER_UNDO_KIND_TT_CTRC_RELEASE: {
		ClusterUndoDecoded projection = *decoded;
		xl_undo_tt_slot_ctrc_release_v1 record;

		if ((!pi_inspection && decoded->expected_generation == 0) || decoded->cluster_epoch == 0
			|| decoded->formation_epoch == 0)
			return false;
		projection.format_version = CLUSTER_UNDO_TT_CTRC_RELEASE_VERSION;
		return cluster_undo_ctrc_release_from_decoded(&projection, &record);
	}
	default:
		return false;
	}
}

bool
cluster_undo_preflight_tt_v2(const ClusterUndoDecoded *decoded)
{
	return undo_preflight_tt_v2_for_use(decoded, false);
}

bool
cluster_undo_inspect_pi_tt_v2(const ClusterUndoDecoded *decoded)
{
	uint8 digest = 0;

	if (!undo_preflight_tt_v2_for_use(decoded, true))
		return false;
	if (decoded->kind != CLUSTER_UNDO_KIND_TT_CTRC_RELEASE)
		return true;
	for (Size i = 0; i < sizeof(decoded->ack_set_digest); i++)
		digest |= decoded->ack_set_digest[i];
	return digest != 0;
}

/* Private byte preparation only. The existing owner still proves source,
 * current target, isolation, durability and post-read. FullXid is preserved
 * across every non-BIND operation; its numerical order is never a reuse test. */
static ClusterUndoHeaderPrepareResultV1
undo_prepare_tt_header_v2(const ClusterUndoDecoded *decoded, const uint8 *payload,
						 Size payload_length, const char *base, char *out)
{
	PGAlignedBlock prepared;
	UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)prepared.data;
	TTSlotV2 *slot, before;
	TTSlot legacy;
	static const UBA invalid_head = InvalidUba_init;

	if (base == NULL || out == NULL || payload != NULL || payload_length != 0
		|| !cluster_undo_preflight_tt_v2(decoded))
		return CLUSTER_UNDO_HEADER_BLOCKED;
	memcpy(prepared.data, base, BLCKSZ);
	/* Verify the fixed prefix before reading the V2 generation or slots. */
	if (!UndoSegmentHeaderV2_identity_matches(prepared.data, BLCKSZ, decoded->segment_id,
											 decoded->instance))
		return CLUSTER_UNDO_HEADER_BLOCKED;
	if (header->wrap_count > decoded->expected_generation)
		return CLUSTER_UNDO_HEADER_SKIP_STALE;
	if (header->wrap_count < decoded->expected_generation)
		return CLUSTER_UNDO_HEADER_BLOCKED;
	slot = &header->tt_slots[decoded->slot_offset];
	before = *slot;
	memcpy(&legacy, slot, sizeof(legacy));
	if (slot->status > TT_SLOT_RECYCLABLE || slot->wrap == TT_WRAP_INVALID
		|| (slot->flags & ~TT_SLOT_FLAGS_KNOWN) != 0 || slot->commit_scn == UINT64_MAX)
		return CLUSTER_UNDO_HEADER_BLOCKED;
	if (slot->status == TT_SLOT_UNUSED) {
		if (!TTSlotV2_is_zero(slot))
			return CLUSTER_UNDO_HEADER_BLOCKED;
	} else if (!TransactionIdIsNormal(slot->xid) || slot->original_full_xid == UINT64_MAX
			   || (TransactionId)slot->original_full_xid != slot->xid
			   || (slot->wrap == decoded->wrap
				   && slot->original_full_xid != decoded->original_full_xid))
		return CLUSTER_UNDO_HEADER_BLOCKED;

	switch (decoded->kind) {
	case CLUSTER_UNDO_KIND_TT_BIND: {
		ClusterTTActiveTransitionDecision decision = cluster_tt_active_transition_decide(
			&legacy, header->wrap_count, decoded->expected_generation, decoded->xid,
			decoded->wrap, true);

		if (decision == CLUSTER_TT_ACTIVE_STALE)
			return CLUSTER_UNDO_HEADER_SKIP_STALE;
		if (decision == CLUSTER_TT_ACTIVE_IDEMPOTENT)
			return CLUSTER_UNDO_HEADER_ALREADY;
		if (decision != CLUSTER_TT_ACTIVE_APPLY)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		memset(slot, 0, sizeof(*slot));
		slot->xid = decoded->xid;
		slot->wrap = decoded->wrap;
		slot->status = TT_SLOT_ACTIVE;
		slot->first_undo_block = invalid_head;
		slot->original_full_xid = decoded->original_full_xid;
		break;
	}
	case CLUSTER_UNDO_KIND_TT_COMMIT:
	case CLUSTER_UNDO_KIND_TT_ABORT: {
		uint8 status = decoded->kind == CLUSTER_UNDO_KIND_TT_COMMIT ? TT_SLOT_COMMITTED
																		 : TT_SLOT_ABORTED;
		SCN scn = status == TT_SLOT_COMMITTED ? decoded->commit_scn : InvalidScn;
		ClusterTTTerminalTransitionDecision decision;

		/* A durable prepared ABORT+HEAD image can precede replay of its
		 * earlier ABORT. Keep the existing exact head on that idempotent
		 * replay; it remains part of this same FullXid's rollback state. */
		if (status == TT_SLOT_ABORTED && legacy.status == TT_SLOT_ABORTED
			&& !UBA_is_invalid(legacy.first_undo_block)) {
			uint32 segment, block;
			uint16 offset, row;

			if (legacy.flags != TT_FLAGS_RESERVED
				|| !uba_decode_record(legacy.first_undo_block, &segment, &block, &offset, &row)
				|| segment != decoded->segment_id || offset != decoded->slot_offset)
				return CLUSTER_UNDO_HEADER_BLOCKED;
			legacy.first_undo_block = invalid_head;
		}
		decision = cluster_tt_terminal_transition_decide(
			&legacy, header->wrap_count, decoded->expected_generation, decoded->xid,
			decoded->wrap, status, scn);

		if (decision == CLUSTER_TT_TERMINAL_STALE)
			return CLUSTER_UNDO_HEADER_SKIP_STALE;
		if (decision == CLUSTER_TT_TERMINAL_IDEMPOTENT)
			return CLUSTER_UNDO_HEADER_ALREADY;
		if (decision != CLUSTER_TT_TERMINAL_APPLY)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		slot->status = status;
		slot->flags = TT_FLAGS_RESERVED;
		slot->commit_scn = scn;
		slot->first_undo_block = invalid_head;
		break;
	}
	case CLUSTER_UNDO_KIND_TT_SET_HEAD:
		if (decoded->flags == CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG) {
			xl_undo_tt_slot_set_head_operation_v2 record;
			ClusterUndoHeadOperationDecision decision;

			if (!cluster_undo_head_operation_v2_from_decoded(decoded, &record))
				return CLUSTER_UNDO_HEADER_BLOCKED;
			decision = cluster_undo_head_operation_v2_decide(header->wrap_count, slot, &record);
			if (decision == CLUSTER_UNDO_HEAD_OPERATION_STALE)
				return CLUSTER_UNDO_HEADER_SKIP_STALE;
			if (decision == CLUSTER_UNDO_HEAD_OPERATION_ALREADY)
				return CLUSTER_UNDO_HEADER_ALREADY;
			if (decision != CLUSTER_UNDO_HEAD_OPERATION_APPLY)
				return CLUSTER_UNDO_HEADER_BLOCKED;
			slot->first_undo_block = decoded->first_undo_block;
			break;
		}
		if (slot->wrap > decoded->wrap)
			return CLUSTER_UNDO_HEADER_SKIP_STALE;
		if (slot->wrap != decoded->wrap || slot->xid != decoded->xid
			|| slot->status != TT_SLOT_ABORTED || SCN_VALID(slot->commit_scn))
			return CLUSTER_UNDO_HEADER_BLOCKED;
		slot->first_undo_block = decoded->first_undo_block;
		break;
	case CLUSTER_UNDO_KIND_TT_CTRC_RELEASE: {
		ClusterUndoDecoded projection = *decoded;
		xl_undo_tt_slot_ctrc_release_v1 record;
		ClusterUndoTtCtrcReleaseRedoDecision decision;

		projection.format_version = CLUSTER_UNDO_TT_CTRC_RELEASE_VERSION;
		if (!cluster_undo_ctrc_release_from_decoded(&projection, &record))
			return CLUSTER_UNDO_HEADER_BLOCKED;
		decision = cluster_undo_tt_ctrc_release_redo_decide(header->wrap_count, &legacy, &record);
		if (decision == CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_SKIP_STALE)
			return CLUSTER_UNDO_HEADER_SKIP_STALE;
		if (decision == CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_IDEMPOTENT)
			return CLUSTER_UNDO_HEADER_ALREADY;
		if (decision != CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_APPLY)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		slot->flags = TT_SLOT_FLAG_CTRC_RELEASE_PROVEN;
		break;
	}
	default:
		return CLUSTER_UNDO_HEADER_BLOCKED;
	}
	if (memcmp(slot, &before, sizeof(before)) == 0)
		return CLUSTER_UNDO_HEADER_ALREADY;
	memcpy(out, prepared.data, BLCKSZ);
	return CLUSTER_UNDO_HEADER_APPLY;
}

/* Lifecycle WAL keeps its original length: the complete page prefix selects
 * the geometry before any shifted management field is read. Only a fresh
 * INIT/REUSE template may clear the durable transaction identities. */
static ClusterUndoHeaderPrepareResultV1
undo_prepare_lifecycle_header_v2(const ClusterUndoDecoded *decoded, const uint8 *payload,
								 Size payload_length, const char *base, char *out)
{
	PGAlignedBlock prepared, prior;
	UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)prepared.data;
	const UndoSegmentHeaderDataV2 *before = (const UndoSegmentHeaderDataV2 *)prior.data;
	bool base_valid = false;

	if (!cluster_undo_preflight(decoded) || decoded->expected_generation == UINT32_MAX)
		return CLUSTER_UNDO_HEADER_BLOCKED;
	if (base != NULL) {
		memcpy(prior.data, base, BLCKSZ);
		base_valid = UndoSegmentHeaderV2_identity_matches(prior.data, BLCKSZ,
														decoded->segment_id, decoded->instance);
		/* An explicit lifecycle image is not an in-place format upgrade. */
		if (!base_valid || before->wrap_count == UINT32_MAX)
			return CLUSTER_UNDO_HEADER_BLOCKED;
	}
	if (decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_RECYCLE) {
		xl_undo_segment_recycle record = { 0 };
		ClusterUndoSegRecycleRedo decision;

		if (!base_valid || decoded->has_payload || decoded->has_fpi || payload_length != 0)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		record.expected_generation = decoded->expected_generation;
		record.old_state = decoded->old_state;
		record.new_state = decoded->new_state;
		decision = cluster_undo_segment_recycle_redo_decide(before->wrap_count,
															before->segment_state, &record);
		if (decision == CLUSTER_SEGRECYCLE_REDO_SKIP_STALE)
			return CLUSTER_UNDO_HEADER_SKIP_STALE;
		if (decision != CLUSTER_SEGRECYCLE_REDO_APPLY
			|| !UndoSegmentHeader_undo_heads_empty((const UndoSegmentHeaderData *)before))
			return CLUSTER_UNDO_HEADER_BLOCKED;
		prepared = prior;
		header->segment_state = decoded->new_state;
	} else if (decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
			   || decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE) {
		static const TTSlotV2 unused = { 0 };

		if (payload == NULL || payload_length != BLCKSZ || !decoded->has_payload)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		memcpy(prepared.data, payload, BLCKSZ);
		if (!UndoSegmentHeaderV2_identity_matches(prepared.data, BLCKSZ,
												 decoded->segment_id, decoded->instance)
			|| header->segment_state != SEGMENT_ALLOCATED || header->tt_active_count != 0
			|| header->tt_next_free_slot != 0 || header->wrap_count == UINT32_MAX
			|| header->wrap_count != (decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
										 ? 0 : decoded->new_generation))
			return CLUSTER_UNDO_HEADER_BLOCKED;
		for (uint16 s = 0; s < TT_SLOTS_PER_SEGMENT; s++)
			if (memcmp(&header->tt_slots[s], &unused, sizeof(unused)) != 0)
				return CLUSTER_UNDO_HEADER_BLOCKED;
		if (decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE) {
			xl_undo_segment_reuse record = { 0 };
			ClusterUndoSegReuseRedo decision;

			record.old_generation = decoded->expected_generation;
			record.new_generation = decoded->new_generation;
			decision = cluster_undo_segment_reuse_redo_decide(
				base_valid, base_valid ? before->wrap_count : 0, &record);
			if (decision == CLUSTER_SEGREUSE_REDO_SKIP_STALE)
				return CLUSTER_UNDO_HEADER_SKIP_STALE;
			if (decision != CLUSTER_SEGREUSE_REDO_APPLY)
				return CLUSTER_UNDO_HEADER_BLOCKED;
			if (base_valid && before->wrap_count == decoded->expected_generation
				&& !UndoSegmentHeader_undo_heads_empty((const UndoSegmentHeaderData *)before))
				return CLUSTER_UNDO_HEADER_BLOCKED;
		}
	} else
		return CLUSTER_UNDO_HEADER_BLOCKED;
	memcpy(out, prepared.data, BLCKSZ);
	return CLUSTER_UNDO_HEADER_APPLY;
}

static ClusterUndoHeaderPrepareResultV1
undo_prepare_legacy_header(const ClusterUndoDecoded *decoded, const uint8 *payload,
							   Size payload_length, const char *base, char *out)
{
	PGAlignedBlock prepared, prior;
	UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)prepared.data;
	const UndoSegmentHeaderData *before = (const UndoSegmentHeaderData *)prior.data;
	bool base_valid = false;

	if (decoded == NULL || out == NULL || !cluster_undo_preflight(decoded)
		|| decoded->kind != cluster_undo_kind_for_opcode(decoded->opcode))
		return CLUSTER_UNDO_HEADER_BLOCKED;
	if (base != NULL) {
		memcpy(prior.data, base, BLCKSZ);
		base_valid = UndoSegmentHeader_identity_matches(prior.data, decoded->segment_id,
														decoded->instance);
	}
	if (decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_RECYCLE) {
		xl_undo_segment_recycle record = { 0 };
		ClusterUndoSegRecycleRedo decision;

		if (!base_valid || decoded->has_payload || decoded->has_fpi || payload_length != 0)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		record.expected_generation = decoded->expected_generation;
		record.old_state = decoded->old_state;
		record.new_state = decoded->new_state;
		decision = cluster_undo_segment_recycle_redo_decide(before->wrap_count,
															before->segment_state, &record);
		if (decision == CLUSTER_SEGRECYCLE_REDO_SKIP_STALE)
			return CLUSTER_UNDO_HEADER_SKIP_STALE;
		if (decision != CLUSTER_SEGRECYCLE_REDO_APPLY
			|| !UndoSegmentHeader_undo_heads_empty(before))
			return CLUSTER_UNDO_HEADER_BLOCKED;
		prepared = prior;
		header->segment_state = decoded->new_state;
	} else if (decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
			   || decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE) {
		if (payload == NULL || payload_length != BLCKSZ || !decoded->has_payload)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		memcpy(prepared.data, payload, BLCKSZ);
		if (!UndoSegmentHeader_identity_matches(prepared.data, decoded->segment_id,
												decoded->instance)
			|| header->segment_state != SEGMENT_ALLOCATED
			|| header->wrap_count
				   != (decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_INIT ? 0
																	   : decoded->new_generation)
			|| !UndoSegmentHeader_undo_heads_empty(header))
			return CLUSTER_UNDO_HEADER_BLOCKED;
		if (decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE) {
			xl_undo_segment_reuse record = { 0 };
			ClusterUndoSegReuseRedo decision;

			/* The fresh/torn fallback cannot authorize reuse of a recognized
			 * segment header with an indeterminate slot layout. */
			if (base != NULL && (before->pd_flags & PD_UNDO_SEG_HEADER) != 0
				&& !UndoSegmentHeader_has_legacy_slot_layout(before))
				return CLUSTER_UNDO_HEADER_BLOCKED;
			record.old_generation = decoded->expected_generation;
			record.new_generation = decoded->new_generation;
			decision = cluster_undo_segment_reuse_redo_decide(
				base_valid, base_valid ? before->wrap_count : 0, &record);
			if (decision == CLUSTER_SEGREUSE_REDO_SKIP_STALE)
				return CLUSTER_UNDO_HEADER_SKIP_STALE;
			if (decision != CLUSTER_SEGREUSE_REDO_APPLY)
				return CLUSTER_UNDO_HEADER_BLOCKED;
			/* Replacing the old generation destroys its chain. Same-new-gen
			 * image replay keeps the original WAL-order recovery semantics. */
			if (base_valid && before->wrap_count == decoded->expected_generation
				&& !UndoSegmentHeader_undo_heads_empty(before))
				return CLUSTER_UNDO_HEADER_BLOCKED;
		}
	} else {
		ClusterUndoHeaderPrepareResultV1 result;

		if (!base_valid || payload != NULL || payload_length != 0
			|| decoded->slot_offset >= TT_SLOTS_PER_SEGMENT)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		prepared = prior;
		result = undo_prepare_tt_slot(decoded, header);
		if (result != CLUSTER_UNDO_HEADER_APPLY)
			return result;
	}
	memcpy(out, prepared.data, BLCKSZ);
	return CLUSTER_UNDO_HEADER_APPLY;
}

ClusterUndoHeaderPrepareResultV1
cluster_undo_prepare_header_v1(const ClusterUndoDecoded *decoded, const uint8 *payload,
							   Size payload_length, const char *base, char *out)
{
	if (decoded == NULL || out == NULL
		|| decoded->kind != cluster_undo_kind_for_opcode(decoded->opcode))
		return CLUSTER_UNDO_HEADER_BLOCKED;
	if ((decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_INIT
		 || decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_REUSE
		 || decoded->kind == CLUSTER_UNDO_KIND_SEGMENT_RECYCLE)
		&& ((base != NULL && (uint8)base[57] != 0)
			|| (payload != NULL && payload_length == BLCKSZ && payload[57] != 0)))
		return undo_prepare_lifecycle_header_v2(decoded, payload, payload_length, base, out);
	if (decoded != NULL && decoded->format_version == CLUSTER_UNDO_TT_IDENTITY_V2_VERSION)
		return undo_prepare_tt_header_v2(decoded, payload, payload_length, base, out);
	return undo_prepare_legacy_header(decoded, payload, payload_length, base, out);
}

ClusterUndoHeaderPrepareResultV1
cluster_undo_prepare_commit_v1(uint8 instance, uint32 segment_id, uint32 generation,
							   uint16 slot_offset, uint16 wrap, TransactionId xid, SCN commit_scn,
							   const char *base, char *out)
{
	PGAlignedBlock prepared;
	UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)prepared.data;
	TTSlot *slot;
	ClusterTTTerminalTransitionDecision decision;

	if (base == NULL || out == NULL || instance == 0 || instance > 128 || segment_id == 0
		|| ((segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) + 1 != instance
		|| generation == UINT32_MAX || slot_offset >= TT_SLOTS_PER_SEGMENT
		|| wrap == TT_WRAP_INVALID || !TransactionIdIsNormal(xid) || !SCN_VALID(commit_scn))
		return CLUSTER_UNDO_HEADER_BLOCKED;
	memcpy(prepared.data, base, BLCKSZ);
	if (!UndoSegmentHeader_identity_matches(prepared.data, segment_id, instance))
		return CLUSTER_UNDO_HEADER_BLOCKED;
	slot = &header->tt_slots[slot_offset];
	decision = cluster_tt_terminal_retained_transition_decide(slot, header->wrap_count, generation,
															  segment_id, slot_offset, xid, wrap,
															  TT_SLOT_COMMITTED, commit_scn);
	if (decision == CLUSTER_TT_TERMINAL_STALE)
		return CLUSTER_UNDO_HEADER_SKIP_STALE;
	if (decision == CLUSTER_TT_TERMINAL_IDEMPOTENT)
		return CLUSTER_UNDO_HEADER_ALREADY;
	if (decision != CLUSTER_TT_TERMINAL_APPLY)
		return CLUSTER_UNDO_HEADER_BLOCKED;
	slot->status = TT_SLOT_COMMITTED;
	slot->flags = TT_FLAGS_RESERVED;
	slot->commit_scn = commit_scn;
	memcpy(out, prepared.data, BLCKSZ);
	return CLUSTER_UNDO_HEADER_APPLY;
}

ClusterUndoHeaderPrepareResultV1
cluster_undo_prepare_xact_commit_v1(const xl_xact_tt_commit *delta, uint64 original_full_xid,
								  const char *base, char *out)
{
	ClusterUndoDecoded decoded = { 0 };

	if (delta == NULL || delta->flags != 0 || delta->reserved != 0)
		return CLUSTER_UNDO_HEADER_BLOCKED;
	if (delta->format_version == CLUSTER_XACT_TT_COMMIT_VERSION) {
		if (original_full_xid != 0)
			return CLUSTER_UNDO_HEADER_BLOCKED;
		return cluster_undo_prepare_commit_v1(delta->instance, delta->segment_id,
			delta->segment_generation, delta->slot_offset, delta->wrap, delta->xid,
			delta->commit_scn, base, out);
	}
	if (delta->format_version != CLUSTER_XACT_TT_COMMIT_V2_VERSION)
		return CLUSTER_UNDO_HEADER_BLOCKED;
	decoded.kind = CLUSTER_UNDO_KIND_TT_COMMIT;
	decoded.opcode = XLOG_UNDO_TT_SLOT_COMMIT;
	decoded.instance = delta->instance;
	decoded.segment_id = delta->segment_id;
	decoded.expected_generation = delta->segment_generation;
	decoded.slot_offset = delta->slot_offset;
	decoded.wrap = delta->wrap;
	decoded.xid = delta->xid;
	decoded.commit_scn = delta->commit_scn;
	decoded.format_version = CLUSTER_UNDO_TT_IDENTITY_V2_VERSION;
	decoded.original_full_xid = original_full_xid;
	return undo_prepare_tt_header_v2(&decoded, NULL, 0, base, out);
}

static bool
cluster_undo_ctrc_release_from_decoded(const ClusterUndoDecoded *decoded,
									   xl_undo_tt_slot_ctrc_release_v1 *record)
{
	if (decoded == NULL || record == NULL || decoded->kind != CLUSTER_UNDO_KIND_TT_CTRC_RELEASE)
		return false;
	memset(record, 0, sizeof(*record));
	record->segment_id = decoded->segment_id;
	record->segment_generation = decoded->expected_generation;
	record->xid = decoded->xid;
	record->cluster_epoch = decoded->cluster_epoch;
	record->root_id = decoded->root_id;
	record->root_generation = decoded->root_generation;
	record->formation_epoch = decoded->formation_epoch;
	record->admission_record_generation = decoded->admission_record_generation;
	record->seal_generation = decoded->seal_generation;
	record->touched_nodes_low = decoded->touched_nodes_low;
	record->touched_nodes_high = decoded->touched_nodes_high;
	memcpy(record->ack_set_digest, decoded->ack_set_digest, sizeof(record->ack_set_digest));
	record->slot_offset = decoded->slot_offset;
	record->slot_wrap = decoded->wrap;
	record->owner_instance = decoded->instance;
	record->terminal_status = decoded->terminal_status;
	record->format_version = decoded->format_version;
	record->flags = decoded->flags;
	return cluster_undo_tt_ctrc_release_valid(record);
}

ClusterUndoTargetPreflightV1
cluster_undo_preflight_tt_target_v1(const ClusterUndoDecoded *decoded)
{
	TTSlot slot;

	if (!cluster_undo_preflight(decoded))
		return CLUSTER_UNDO_TARGET_BLOCKED;
	if (decoded->kind == CLUSTER_UNDO_KIND_TT_SET_HEAD
		&& decoded->flags == CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG) {
		xl_undo_tt_slot_set_head_operation carrier;
		ClusterUndoHeadOperationDecision decision;

		if (!cluster_undo_head_operation_from_decoded(decoded, &carrier))
			return CLUSTER_UNDO_TARGET_BLOCKED;
		decision = cluster_tt_durable_set_head_operation_preflight(&carrier);
		if (decision == CLUSTER_UNDO_HEAD_OPERATION_APPLY)
			return CLUSTER_UNDO_TARGET_APPLY;
		if (decision == CLUSTER_UNDO_HEAD_OPERATION_ALREADY
			|| decision == CLUSTER_UNDO_HEAD_OPERATION_STALE)
			return CLUSTER_UNDO_TARGET_PROVED_NOOP;
		return CLUSTER_UNDO_TARGET_BLOCKED;
	}
	if (decoded->kind == CLUSTER_UNDO_KIND_TT_BIND) {
		ClusterTTActiveTransitionDecision bind_decision = cluster_tt_durable_bind_preflight_exact(
			decoded->instance, decoded->segment_id, decoded->expected_generation,
			decoded->slot_offset, decoded->wrap, decoded->xid);
		if (bind_decision == CLUSTER_TT_ACTIVE_APPLY)
			return CLUSTER_UNDO_TARGET_APPLY;
		if (bind_decision == CLUSTER_TT_ACTIVE_IDEMPOTENT)
			return CLUSTER_UNDO_TARGET_PROVED_NOOP;
		if (bind_decision == CLUSTER_TT_ACTIVE_STALE)
			return CLUSTER_UNDO_TARGET_PROVED_NOOP;
		return CLUSTER_UNDO_TARGET_BLOCKED;
	}
	if (decoded->kind == CLUSTER_UNDO_KIND_TT_ABORT
		&& decoded->format_version == CLUSTER_UNDO_TT_ABORT_EXACT_VERSION) {
		ClusterTTTerminalTransitionDecision abort_decision
			= cluster_tt_durable_abort_preflight_exact(
				decoded->instance, decoded->segment_id, decoded->expected_generation,
				decoded->slot_offset, decoded->wrap, decoded->xid);
		if (abort_decision == CLUSTER_TT_TERMINAL_APPLY)
			return CLUSTER_UNDO_TARGET_APPLY;
		if (abort_decision == CLUSTER_TT_TERMINAL_IDEMPOTENT
			|| abort_decision == CLUSTER_TT_TERMINAL_STALE)
			return CLUSTER_UNDO_TARGET_PROVED_NOOP;
		return CLUSTER_UNDO_TARGET_BLOCKED;
	}
	if (decoded->kind == CLUSTER_UNDO_KIND_TT_CTRC_RELEASE) {
		ClusterUndoTtCtrcReleaseRedoDecision release_decision;
		xl_undo_tt_slot_ctrc_release_v1 release_record;

		if (!cluster_undo_ctrc_release_from_decoded(decoded, &release_record))
			return CLUSTER_UNDO_TARGET_BLOCKED;
		release_decision = cluster_tt_durable_ctrc_release_preflight_exact(&release_record);
		if (release_decision == CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_APPLY)
			return CLUSTER_UNDO_TARGET_APPLY;
		if (release_decision == CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_IDEMPOTENT
			|| release_decision == CLUSTER_UNDO_TT_CTRC_RELEASE_REDO_SKIP_STALE)
			return CLUSTER_UNDO_TARGET_PROVED_NOOP;
		return CLUSTER_UNDO_TARGET_BLOCKED;
	}
	if (decoded->kind != CLUSTER_UNDO_KIND_TT_COMMIT && decoded->kind != CLUSTER_UNDO_KIND_TT_ABORT
		&& decoded->kind != CLUSTER_UNDO_KIND_TT_SET_HEAD)
		return CLUSTER_UNDO_TARGET_BLOCKED;
	if (!cluster_tt_slot_durable_read_exact_legacy_stable(decoded->segment_id, decoded->slot_offset,
												   decoded->xid, decoded->wrap, &slot))
		return CLUSTER_UNDO_TARGET_BLOCKED;

	return cluster_undo_preflight_legacy_slot_v1(decoded, &slot);
}

ClusterUndoTargetPreflightV1
cluster_undo_preflight_legacy_slot_v1(const ClusterUndoDecoded *decoded, const TTSlot *slot)
{
	if (!cluster_undo_preflight(decoded) || slot == NULL || slot->status > TT_SLOT_RECYCLABLE
		|| slot->xid != decoded->xid || slot->wrap != decoded->wrap)
		return CLUSTER_UNDO_TARGET_BLOCKED;
	switch (decoded->kind) {
	case CLUSTER_UNDO_KIND_TT_COMMIT:
		if (slot->status == TT_SLOT_COMMITTED && slot->commit_scn == decoded->commit_scn
			&& UBA_is_invalid(slot->first_undo_block))
			return CLUSTER_UNDO_TARGET_PROVED_NOOP;
		if (slot->status == TT_SLOT_ACTIVE && !SCN_VALID(slot->commit_scn))
			return CLUSTER_UNDO_TARGET_APPLY;
		break;
	case CLUSTER_UNDO_KIND_TT_ABORT:
		if (slot->status == TT_SLOT_ABORTED && !SCN_VALID(slot->commit_scn)
			&& UBA_is_invalid(slot->first_undo_block))
			return CLUSTER_UNDO_TARGET_PROVED_NOOP;
		if (slot->status == TT_SLOT_ACTIVE && !SCN_VALID(slot->commit_scn))
			return CLUSTER_UNDO_TARGET_APPLY;
		break;
	case CLUSTER_UNDO_KIND_TT_SET_HEAD:
		if (slot->status != TT_SLOT_ABORTED || SCN_VALID(slot->commit_scn))
			break;
		if (memcmp(&slot->first_undo_block, &decoded->first_undo_block, sizeof(UBA)) == 0)
			return CLUSTER_UNDO_TARGET_PROVED_NOOP;
		if (UBA_is_invalid(slot->first_undo_block))
			return CLUSTER_UNDO_TARGET_APPLY;
		break;
	default:
		break;
	}
	return CLUSTER_UNDO_TARGET_BLOCKED;
}

ClusterUndoApplyResultV1
cluster_undo_apply_tt_v1(const ClusterUndoDecoded *decoded)
{
	TTSlot post_slot;
	ClusterUndoTargetPreflightV1 target;
	xl_undo_tt_slot_ctrc_release_v1 release_record;

	target = cluster_undo_preflight_tt_target_v1(decoded);
	if (target == CLUSTER_UNDO_TARGET_BLOCKED)
		return CLUSTER_UNDO_APPLY_BLOCKED;
	if (decoded->kind == CLUSTER_UNDO_KIND_TT_SET_HEAD
		&& decoded->flags == CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG) {
		xl_undo_tt_slot_set_head_operation carrier;
		ClusterUndoHeadOperationDecision post;

		if (!cluster_undo_head_operation_from_decoded(decoded, &carrier))
			return CLUSTER_UNDO_APPLY_BLOCKED;
		cluster_tt_durable_redo_set_head_operation(&carrier);
		post = cluster_tt_durable_set_head_operation_preflight(&carrier);
		return post == CLUSTER_UNDO_HEAD_OPERATION_ALREADY
					   || post == CLUSTER_UNDO_HEAD_OPERATION_STALE
				   ? CLUSTER_UNDO_APPLY_OK
				   : CLUSTER_UNDO_APPLY_POST_READ_FAILED;
	}
	if (target == CLUSTER_UNDO_TARGET_PROVED_NOOP)
		return CLUSTER_UNDO_APPLY_OK;
	switch (decoded->kind) {
	case CLUSTER_UNDO_KIND_TT_BIND:
		cluster_tt_durable_redo_bind_slot(decoded->instance, decoded->segment_id,
										  decoded->expected_generation, decoded->slot_offset,
										  decoded->wrap, decoded->xid);
		break;
	case CLUSTER_UNDO_KIND_TT_COMMIT:
		cluster_tt_durable_redo_stamp_slot(decoded->instance, decoded->segment_id,
										   decoded->slot_offset, decoded->wrap, decoded->xid,
										   decoded->commit_scn);
		break;
	case CLUSTER_UNDO_KIND_TT_ABORT:
		if (decoded->format_version == CLUSTER_UNDO_TT_ABORT_EXACT_VERSION) {
			cluster_tt_durable_redo_abort_slot_exact(
				decoded->instance, decoded->segment_id, decoded->expected_generation,
				decoded->slot_offset, decoded->wrap, decoded->xid);
			if (cluster_tt_durable_abort_preflight_exact(
					decoded->instance, decoded->segment_id, decoded->expected_generation,
					decoded->slot_offset, decoded->wrap, decoded->xid)
				!= CLUSTER_TT_TERMINAL_IDEMPOTENT)
				return CLUSTER_UNDO_APPLY_POST_READ_FAILED;
			return CLUSTER_UNDO_APPLY_OK;
		}
		cluster_tt_durable_redo_abort_slot(decoded->instance, decoded->segment_id,
										   decoded->slot_offset, decoded->wrap, decoded->xid);
		break;
	case CLUSTER_UNDO_KIND_TT_CTRC_RELEASE:
		if (!cluster_undo_ctrc_release_from_decoded(decoded, &release_record))
			return CLUSTER_UNDO_APPLY_BLOCKED;
		cluster_tt_durable_redo_ctrc_release_slot_exact(&release_record);
		if (cluster_undo_preflight_tt_target_v1(decoded) != CLUSTER_UNDO_TARGET_PROVED_NOOP)
			return CLUSTER_UNDO_APPLY_POST_READ_FAILED;
		return CLUSTER_UNDO_APPLY_OK;
	case CLUSTER_UNDO_KIND_TT_SET_HEAD:
		cluster_tt_durable_redo_set_head_slot(decoded->instance, decoded->segment_id,
											  decoded->slot_offset, decoded->wrap, decoded->xid,
											  decoded->first_undo_block);
		break;
	default:
		return CLUSTER_UNDO_APPLY_BLOCKED;
	}
	if (!cluster_tt_slot_durable_read_exact_legacy_stable(decoded->segment_id, decoded->slot_offset,
												   decoded->xid, decoded->wrap, &post_slot))
		return CLUSTER_UNDO_APPLY_POST_READ_FAILED;
	switch (decoded->kind) {
	case CLUSTER_UNDO_KIND_TT_BIND:
		if (post_slot.status != TT_SLOT_ACTIVE || SCN_VALID(post_slot.commit_scn)
			|| post_slot.flags != TT_FLAGS_RESERVED || !UBA_is_invalid(post_slot.first_undo_block))
			return CLUSTER_UNDO_APPLY_POST_READ_FAILED;
		break;
	case CLUSTER_UNDO_KIND_TT_COMMIT:
		if (post_slot.status != TT_SLOT_COMMITTED || post_slot.commit_scn != decoded->commit_scn
			|| !UBA_is_invalid(post_slot.first_undo_block))
			return CLUSTER_UNDO_APPLY_POST_READ_FAILED;
		break;
	case CLUSTER_UNDO_KIND_TT_ABORT:
		if (post_slot.status != TT_SLOT_ABORTED || SCN_VALID(post_slot.commit_scn)
			|| !UBA_is_invalid(post_slot.first_undo_block))
			return CLUSTER_UNDO_APPLY_POST_READ_FAILED;
		break;
	case CLUSTER_UNDO_KIND_TT_SET_HEAD:
		if (post_slot.status != TT_SLOT_ABORTED || SCN_VALID(post_slot.commit_scn)
			|| memcmp(&post_slot.first_undo_block, &decoded->first_undo_block, sizeof(UBA)) != 0)
			return CLUSTER_UNDO_APPLY_POST_READ_FAILED;
		break;
	default:
		return CLUSTER_UNDO_APPLY_BLOCKED;
	}
	return CLUSTER_UNDO_APPLY_OK;
}

#else /* !USE_PGRAC_CLUSTER */

/* Disable-cluster build: this file compiles to nothing. */

#endif /* USE_PGRAC_CLUSTER */

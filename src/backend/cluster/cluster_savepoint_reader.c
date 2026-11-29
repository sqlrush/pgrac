/*-------------------------------------------------------------------------
 *
 * cluster_savepoint_reader.c
 *   Pure dual-identity validation for retained operation records.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *   src/backend/cluster/cluster_savepoint_reader.c
 *
 * NOTES
 *   Pgrac-original validation; original readers retain acquisition authority.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "cluster/cluster_savepoint_reader.h"
#include "cluster/cluster_r4_operation.h"
#include "cluster/cluster_mx_history_record.h"

#ifdef USE_PGRAC_CLUSTER

/* Pure validation only. The original landing owns transport, current-order,
 * retention, capability and exact dependency/worker qualification. */
bool
cluster_r4_peer_operation_extract(const ClusterR4OperationContextWire *request_wire,
								  const ClusterR4PeerOperationWire *proof_wire,
								  const ClusterTxLocator *locator, uint64 admission_generation,
								  const char page[BLCKSZ], char record_out[BLCKSZ],
								  size_t *length_out, ClusterTxLocator *canonical_out)
{
	ClusterR4OperationRequest request;
	ClusterR4PeerOperationProof peer;
	ClusterSavepointReaderIdentity identity = { 0 };
	ClusterSavepointReaderRecord decoded;
	ClusterTxLocator exact;
	if (length_out != NULL)
		*length_out = 0;
	if (canonical_out != NULL)
		memset(canonical_out, 0, sizeof(*canonical_out));
	if (locator == NULL || page == NULL || record_out == NULL || length_out == NULL
		|| canonical_out == NULL || !ClusterR4OperationContextDecode(request_wire, &request)
		|| !ClusterR4PeerOperationDecode(proof_wire, &peer)
		|| peer.admission_generation != admission_generation
		|| !cluster_undo_record_uba_equal(peer.uba, locator->uba)
		|| peer.identity.canonical.xid != locator->xid
		|| (locator->tt_wrap != TT_WRAP_INVALID
			&& locator->tt_wrap != peer.identity.canonical.wrap))
		return false;
	exact = *locator;
	exact.tt_wrap = peer.identity.canonical.wrap;
	if (!(request.retained
			  ? cluster_savepoint_reader_discover_retained_head(
					&request.identity, &request.head, &request.tag, &exact, page, &identity)
			  : cluster_savepoint_reader_discover_head(&request.head, &request.tag, &exact, page,
													   &identity))
		|| memcmp(&identity, &peer.identity, sizeof(identity)) != 0
		|| !cluster_savepoint_reader_extract_identity(&identity, &exact, page, record_out,
													  length_out, &decoded)
		|| (identity.operation_sequence != 0
				? (peer.record_format != 2 || peer.effect != decoded.operation.effect_state)
				: (peer.record_format != 1 || peer.effect != 0))) {
		*length_out = 0;
		return false;
	}
	*canonical_out = exact;
	return true;
}

static bool
savepoint_reader_binding_valid(const ClusterSavepointOperation *expected,
							   const ClusterTxLocator *locator)
{
	const ClusterCanonicalTxnBinding *top = &expected->top;

	return TransactionIdIsNormal(top->xid)
		   && top->xid == XidFromFullTransactionId(expected->top_fxid) && top->segment_id > 0
		   && top->segment_id <= PG_UINT16_MAX && top->segment_generation != PG_UINT32_MAX
		   && top->slot_offset < TT_SLOTS_PER_SEGMENT && top->slot_wrap != TT_WRAP_INVALID
		   && top->origin_instance > 0 && top->origin_instance <= UNDO_OWNER_INSTANCE_MAX
		   && (top->segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE == top->origin_instance - 1
		   && top->publish_state == CLUSTER_CANONICAL_TXN_PUBLISHED && top->reserved16 == 0
		   && !XLogRecPtrIsInvalid(top->active_lsn) && locator->xid == top->xid
		   && locator->tt_wrap == top->slot_wrap;
}

static bool
savepoint_reader_expected_valid(const ClusterSavepointOperation *expected,
								const ClusterTxLocator *locator)
{
	return savepoint_reader_binding_valid(expected, locator)
		   && TransactionIdIsNormal(XidFromFullTransactionId(expected->operation_fxid))
		   && U64FromFullTransactionId(expected->operation_fxid)
				  > U64FromFullTransactionId(expected->top_fxid)
		   && expected->operation_sequence != 0 && expected->command_id != InvalidCommandId
		   && expected->subid > TopSubTransactionId;
}

bool
cluster_savepoint_reader_identity_from_operation(const ClusterSavepointOperation *expected,
												 const ClusterTxLocator *locator,
												 ClusterSavepointReaderIdentity *out)
{
	ClusterSavepointReaderIdentity identity = { 0 };

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (expected == NULL || locator == NULL || !savepoint_reader_expected_valid(expected, locator))
		return false;
	identity.canonical = (ClusterTTSlotPhysicalLocator){ .segment_id = expected->top.segment_id,
														 .xid = expected->top.xid,
														 .slot_offset = expected->top.slot_offset,
														 .wrap = expected->top.slot_wrap };
	identity.canonical_generation = expected->top.segment_generation;
	identity.top_fxid = expected->top_fxid;
	identity.operation_fxid = expected->operation_fxid;
	identity.operation_sequence = expected->operation_sequence;
	identity.command_id = expected->command_id;
	identity.subid = expected->subid;
	*out = identity;
	return true;
}

static bool
savepoint_reader_identity_valid(const ClusterSavepointReaderIdentity *expected,
								const ClusterTxLocator *locator)
{
	const ClusterTTSlotPhysicalLocator *top = &expected->canonical;

	return TransactionIdIsNormal(top->xid)
		   && top->xid == XidFromFullTransactionId(expected->top_fxid) && top->segment_id > 0
		   && top->segment_id <= PG_UINT16_MAX
		   && (top->segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE < UNDO_OWNER_INSTANCE_MAX
		   && expected->canonical_generation != PG_UINT32_MAX
		   && top->slot_offset < TT_SLOTS_PER_SEGMENT && top->wrap <= TT_WRAP_MAX
		   && locator->xid == top->xid && locator->tt_wrap == top->wrap
		   && TransactionIdIsNormal(XidFromFullTransactionId(expected->operation_fxid))
		   && ((U64FromFullTransactionId(expected->operation_fxid)
					> U64FromFullTransactionId(expected->top_fxid)
				&& expected->operation_sequence != 0 && expected->command_id != InvalidCommandId
				&& expected->subid > TopSubTransactionId)
			   || (U64FromFullTransactionId(expected->operation_fxid)
					   == U64FromFullTransactionId(expected->top_fxid)
				   && expected->operation_sequence == 0 && expected->command_id == InvalidCommandId
				   && expected->subid == TopSubTransactionId));
}

/* A transaction predecessor need not be this page's ITL prior. Retain the
 * original owner/slot envelope and same-segment append order nevertheless. */
static bool
savepoint_reader_prev_address_valid(UBA current_uba, const UndoRecordHeader *record)
{
	uint32 current_segment, current_block, previous_segment, previous_block;
	uint16 current_tt, current_row, previous_tt, previous_row;

	if (UBA_is_invalid(record->prev_uba))
		return true;
	if (!cluster_undo_rollback_address_valid(record, record->prev_uba, false)
		|| !uba_decode_record(current_uba, &current_segment, &current_block, &current_tt,
							  &current_row)
		|| !uba_decode_record(record->prev_uba, &previous_segment, &previous_block, &previous_tt,
							  &previous_row))
		return false;
	return previous_segment != current_segment || previous_block < current_block
		   || (previous_block == current_block && previous_row < current_row);
}

bool
cluster_savepoint_reader_decode_identity(const ClusterSavepointReaderIdentity *expected,
										 const ClusterTxLocator *locator, UBA current_uba,
										 const UndoRecordHeader *record, const char *body,
										 size_t payload_length, ClusterSavepointReaderRecord *out)
{
	ClusterSavepointReaderRecord decoded = { 0 };
	UndoRecordHeader canonical;
	uint32 segment;
	uint32 block;
	uint16 tt_offset;
	uint16 row;

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (expected == NULL || locator == NULL || record == NULL || body == NULL
		|| !savepoint_reader_identity_valid(expected, locator)
		|| !uba_decode_record(current_uba, &segment, &block, &tt_offset, &row)
		|| tt_offset != expected->canonical.slot_offset
		|| record->tt_slot_segment_id != expected->canonical.segment_id
		|| record->origin_node_id
			   != (expected->canonical.segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE
		|| record->xid != XidFromFullTransactionId(expected->operation_fxid)
		|| cluster_undo_record_uba_equal(record->prev_uba, current_uba)
		|| (expected->operation_sequence == 0
				? (!(record->flags & UNDO_REC_FLAG_HAS_ITL_HISTORY)
				   || !cluster_undo_record_decode_payload(record, body, payload_length,
														  &decoded.body_length, &decoded.history))
				: !cluster_undo_record_decode_operation_payload(
					  record, body, payload_length, &decoded.body_length, &decoded.history,
					  &decoded.operation)))
		return false;
	if (expected->operation_sequence != 0
		&& (decoded.operation.canonical_top_fxid != U64FromFullTransactionId(expected->top_fxid)
			|| decoded.operation.operation_fxid
				   != U64FromFullTransactionId(expected->operation_fxid)
			|| decoded.operation.canonical_segment_generation != expected->canonical_generation
			|| decoded.operation.operation_sequence != expected->operation_sequence
			|| decoded.operation.command_id != expected->command_id
			|| decoded.operation.subid != expected->subid))
		return false;

	/* The old physical key validator remains top-only. Project only its
	 * private header input; tuple and operation validation keep the raw child. */
	canonical = *record;
	canonical.xid = expected->canonical.xid;
	if (!cluster_undo_record_validate_identity(locator, current_uba, &canonical, NULL)
		|| !savepoint_reader_prev_address_valid(current_uba, record))
		return false;
	*out = decoded;
	return true;
}

/* Locate bytes without interpreting an operation or granting authority. */
static bool
savepoint_reader_record(const ClusterTxLocator *locator, const char page[BLCKSZ],
						UndoRecordHeader *record_out, UndoSlotDirEntry *slot_out)
{
	UndoBlockHeader header;
	UndoSlotDirEntry slot;
	uint32 segment, block;
	uint16 tt_offset, row;
	uint32 directory;

	if (locator == NULL || page == NULL
		|| !uba_decode_record(locator->uba, &segment, &block, &tt_offset, &row))
		return false;
	memcpy(&header, page, sizeof(header));
	if (header.magic != PGRAC_UNDO_BLOCK_MAGIC || header.block_version != UNDO_BLOCK_VERSION_1
		|| header.slot_count == 0 || header.slot_count > (BLCKSZ - sizeof(header)) / sizeof(slot)
		|| row >= header.slot_count)
		return false;
	directory = BLCKSZ - (uint32)header.slot_count * sizeof(slot);
	if (header.free_offset < sizeof(header) || header.free_offset > directory)
		return false;
	memcpy(&slot, page + BLCKSZ - ((uint32)row + 1) * sizeof(slot), sizeof(slot));
	if (slot.record_offset < sizeof(header) || slot.record_length < sizeof(*record_out)
		|| slot.record_offset > header.free_offset
		|| slot.record_length > header.free_offset - slot.record_offset)
		return false;
	memcpy(record_out, page + slot.record_offset, sizeof(*record_out));
	if (slot.record_type != record_out->record_type || slot.flags != record_out->flags
		|| slot.record_length != sizeof(*record_out) + (size_t)record_out->payload_length)
		return false;
	*slot_out = slot;
	return true;
}

bool
cluster_savepoint_reader_extract_identity(const ClusterSavepointReaderIdentity *expected,
										  const ClusterTxLocator *locator, const char page[BLCKSZ],
										  char record_out[BLCKSZ], size_t *record_length_out,
										  ClusterSavepointReaderRecord *out)
{
	UndoRecordHeader record;
	UndoSlotDirEntry slot;
	ClusterSavepointReaderRecord decoded;

	if (record_length_out != NULL)
		*record_length_out = 0;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (expected == NULL || record_out == NULL || record_length_out == NULL || out == NULL
		|| !savepoint_reader_record(locator, page, &record, &slot)
		|| !cluster_savepoint_reader_decode_identity(expected, locator, locator->uba, &record,
													 page + slot.record_offset + sizeof(record),
													 record.payload_length, &decoded))
		return false;
	memmove(record_out, page + slot.record_offset, slot.record_length);
	*record_length_out = slot.record_length;
	*out = decoded;
	return true;
}

static bool
savepoint_mx_target_valid(const ClusterUndoRecordTarget *target)
{
	return target->_pad == 0 && RelFileNumberIsValid(target->locator.relNumber)
		   && target->forknum == MAIN_FORKNUM && target->blockno != InvalidBlockNumber
		   && OffsetNumberIsValid(target->offnum);
}

static bool
savepoint_mx_outcome_valid(ClusterTxOutcome outcome, SCN commit_scn)
{
	return outcome == CLUSTER_TX_COMMITTED
			   ? SCN_VALID(commit_scn)
			   : ((outcome == CLUSTER_TX_IN_PROGRESS || outcome == CLUSTER_TX_ABORTED)
				  && commit_scn == InvalidScn);
}

static bool
savepoint_mx_identity_valid(const ClusterSavepointOperationKey *key,
							const ClusterSavepointReaderIdentity *identity)
{
	uint32 segment, block;
	uint16 tt_offset, row;
	return savepoint_mx_target_valid(&key->target) && identity->canonical.reserved32 == 0
		   && savepoint_reader_identity_valid(identity, &key->locator)
		   && identity->operation_sequence != 0
		   && U64FromFullTransactionId(key->top_fxid) != UINT64_MAX
		   && U64FromFullTransactionId(key->operation_fxid) != UINT64_MAX
		   && FullTransactionIdEquals(key->top_fxid, identity->top_fxid)
		   && FullTransactionIdEquals(key->operation_fxid, identity->operation_fxid)
		   && key->locator.itl_slot_index < CLUSTER_ITL_INITRANS_DEFAULT
		   && ((key->locator.itl_kind >= ITL_FLAG_ACTIVE
				&& key->locator.itl_kind <= ITL_FLAG_NEEDS_CLEANOUT)
			   || ITL_FLAG_IS_LOCK_ONLY(key->locator.itl_kind))
		   && uba_decode_record(key->locator.uba, &segment, &block, &tt_offset, &row)
		   && tt_offset == identity->canonical.slot_offset
		   && uba_origin_node_id(key->locator.uba)
				  == (identity->canonical.segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE;
}

bool
cluster_savepoint_reader_mx_effect_valid(const ClusterSavepointEffectProof *effect)
{
	return effect != NULL && effect->reserved16 == 0
		   && savepoint_mx_identity_valid(&effect->key, &effect->identity)
		   && (effect->effect_state == CLUSTER_SAVEPOINT_EFFECT_LIVE
			   || effect->effect_state == CLUSTER_SAVEPOINT_EFFECT_DISCARDED)
		   && savepoint_mx_outcome_valid(effect->top_outcome, effect->top_commit_scn);
}

/* Payload has already passed the original body/history decoder. Match either
 * explicit UPDATE side, never another row merely sharing the child xid. */
static bool
savepoint_mx_target_matches(const ClusterUndoRecordTarget *target, const UndoRecordHeader *record,
							const char *body)
{
	UndoUpdatePayload update;

	if (target->locator.spcOid != record->target_locator.spcOid
		|| target->locator.dbOid != record->target_locator.dbOid
		|| target->locator.relNumber != record->target_locator.relNumber
		|| target->forknum != record->target_fork)
		return false;
	if (target->blockno == record->target_block && target->offnum == record->target_offset)
		return true;
	if (record->record_type != UNDO_RECORD_UPDATE)
		return false;
	memcpy(&update, body, sizeof(update));
	return target->blockno == update.new_block && target->offnum == update.new_offset;
}

bool
cluster_savepoint_reader_mx_effect(const ClusterSavepointOperationKey *key,
								   const ClusterTxResolution *top, const char page[BLCKSZ],
								   ClusterSavepointEffectProof *out)
{
	ClusterSavepointEffectProof effect = { 0 };
	ClusterSavepointReaderRecord decoded;
	UndoRecordHeader record;
	UndoSlotDirEntry slot;
	const char *body;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (out == NULL || key == NULL || top == NULL || page == NULL
		|| !savepoint_mx_target_valid(&key->target)
		|| top->proof_kind != CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG
		|| !savepoint_mx_outcome_valid(top->outcome, top->commit_scn) || !top->local_canonical_valid
		|| top->local_canonical.reserved32 != 0
		|| !FullTransactionIdEquals(top->local_original_full_xid, key->top_fxid)
		|| top->top_xid != XidFromFullTransactionId(key->top_fxid)
		|| top->authority.origin_epoch > UINT32_MAX || !SCN_VALID(top->authority.authority_scn)
		|| !cluster_tx_locator_reply_matches(&key->locator, &top->locator_echo)
		|| !savepoint_reader_record(&key->locator, page, &record, &slot))
		return false;
	body = page + slot.record_offset + sizeof(record);
	if (!cluster_undo_record_decode_operation_payload(&record, body, record.payload_length,
													  &decoded.body_length, &decoded.history,
													  &decoded.operation))
		return false;
	effect.key = *key;
	effect.identity.canonical = top->local_canonical;
	effect.identity.canonical_generation = top->local_canonical_generation;
	effect.identity.top_fxid = key->top_fxid;
	effect.identity.operation_fxid = key->operation_fxid;
	effect.identity.operation_sequence = decoded.operation.operation_sequence;
	effect.identity.command_id = decoded.operation.command_id;
	effect.identity.subid = decoded.operation.subid;
	effect.cluster_epoch = (uint32)top->authority.origin_epoch;
	effect.top_outcome = top->outcome;
	effect.top_commit_scn = top->commit_scn;
	effect.effect_state = decoded.operation.effect_state;
	if (!cluster_savepoint_reader_mx_effect_valid(&effect)
		|| !cluster_savepoint_reader_decode_identity(&effect.identity, &key->locator,
													 key->locator.uba, &record, body,
													 record.payload_length, &decoded)
		|| !savepoint_mx_target_matches(&key->target, &record, body))
		return false;
	*out = effect;
	return true;
}

bool
cluster_savepoint_reader_discover_mx_operation(const ClusterSavepointOperationKey *key,
											   const char page[BLCKSZ],
											   ClusterSavepointReaderIdentity *out)
{
	ClusterSavepointReaderIdentity identity = { 0 };
	ClusterSavepointReaderRecord decoded;
	UndoRecordHeader record;
	UndoSlotDirEntry slot;
	uint32 segment, block;
	uint16 tt, row;
	const char *body;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (key == NULL || page == NULL || out == NULL
		|| !savepoint_reader_record(&key->locator, page, &record, &slot)
		|| !uba_decode_record(key->locator.uba, &segment, &block, &tt, &row))
		return false;
	body = page + slot.record_offset + sizeof(record);
	if (!cluster_undo_record_decode_operation_payload(&record, body, record.payload_length,
													  &decoded.body_length, &decoded.history,
													  &decoded.operation))
		return false;
	identity.canonical = (ClusterTTSlotPhysicalLocator){ .segment_id = record.tt_slot_segment_id,
														 .xid = key->locator.xid,
														 .slot_offset = tt,
														 .wrap = key->locator.tt_wrap };
	identity.canonical_generation = decoded.operation.canonical_segment_generation;
	identity.top_fxid = key->top_fxid;
	identity.operation_fxid = key->operation_fxid;
	identity.operation_sequence = decoded.operation.operation_sequence;
	identity.command_id = decoded.operation.command_id;
	identity.subid = decoded.operation.subid;
	if (!savepoint_mx_identity_valid(key, &identity)
		|| !cluster_savepoint_reader_decode_identity(&identity, &key->locator, key->locator.uba,
													 &record, body, record.payload_length, &decoded)
		|| !savepoint_mx_target_matches(&key->target, &record, body))
		return false;
	*out = identity;
	return true;
}

bool
cluster_savepoint_reader_decode(const ClusterSavepointOperation *expected,
								const ClusterTxLocator *locator, UBA current_uba,
								const UndoRecordHeader *record, const char *body,
								size_t payload_length, ClusterSavepointReaderRecord *out)
{
	ClusterSavepointReaderIdentity identity;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	return cluster_savepoint_reader_identity_from_operation(expected, locator, &identity)
		   && cluster_savepoint_reader_decode_identity(&identity, locator, current_uba, record,
													   body, payload_length, out);
}

bool
cluster_savepoint_reader_extract(const ClusterSavepointOperation *expected,
								 const ClusterTxLocator *locator, const char page[BLCKSZ],
								 char record_out[BLCKSZ], size_t *record_length_out,
								 ClusterSavepointReaderRecord *out)
{
	ClusterSavepointReaderIdentity identity;

	if (record_length_out != NULL)
		*record_length_out = 0;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	return cluster_savepoint_reader_identity_from_operation(expected, locator, &identity)
		   && cluster_savepoint_reader_extract_identity(&identity, locator, page, record_out,
														record_length_out, out);
}

/* Independently match the immutable page-slot incarnation and addressed head;
 * the tail is not allowed to choose the page owner or its after-image. */
static bool
savepoint_reader_head_matches(const ClusterItlSlotData *head, const BufferTag *tag,
							  const ClusterTxLocator *locator, const UndoItlHistoryTrailer *history)
{
	unsigned i;

	if (head->xid != locator->xid
		|| !cluster_undo_record_uba_equal(head->undo_segment_head, locator->uba))
		return false;
	for (i = 0; i < history->count; i++) {
		const UndoItlHistoryEntry *entry = &history->entries[i];
		uint16 wrap = entry->prior.wrap;
		bool role = entry->after_kind == ITL_FLAG_ACTIVE
						? head->flags >= ITL_FLAG_ACTIVE && head->flags <= ITL_FLAG_NEEDS_CLEANOUT
						: ITL_FLAG_IS_LOCK_ONLY(head->flags);
		bool request_role = entry->after_kind == ITL_FLAG_ACTIVE
								? locator->itl_kind >= ITL_FLAG_ACTIVE
									  && locator->itl_kind <= ITL_FLAG_NEEDS_CLEANOUT
								: ITL_FLAG_IS_LOCK_ONLY(locator->itl_kind);

		if (entry->block != tag->blockNum)
			continue;
		if (entry->prior.flags != ITL_FLAG_FREE
			&& !(entry->prior.flags == entry->after_kind && entry->prior.xid == head->xid))
			wrap++;
		return role && request_role && entry->slot_index == locator->itl_slot_index
			   && head->wrap == wrap && head->write_scn == entry->after_write_scn;
	}
	return false;
}

/* Decode an addressed history record, including non-page predecessors.
 * GLOBAL_PREV deliberately has no ITL slot: validate its physical envelope
 * here without relaxing the original ITL-only validator or inventing a head. */
static bool
history_record_decode(const ClusterMxHistoryRequest *request, const UndoRecordHeader *header,
					  const char *body, size_t length, uint16 offset, ClusterMxHistoryRecord *out)
{
	ClusterMxHistoryRecord record = { 0 };
	ClusterSavepointReaderIdentity *identity = &record.identity;
	ClusterUndoRecordTarget target;
	BufferTag tag;
	uint32 segment, block;
	uint16 tt, row;
	bool owner;
	NodeId origin;

	if (request == NULL || header == NULL || body == NULL
		|| length != sizeof(*header) + (size_t)header->payload_length || length > BLCKSZ
		|| offset < sizeof(UndoBlockHeader) || offset > BLCKSZ - length
		|| request->edge_kind < CMXH_ROOT || request->edge_kind > CMXH_CREATOR_ROOT
		|| (request->flags
			& ~(CLUSTER_MX_HISTORY_EXPECT_OWNER | CLUSTER_MX_HISTORY_EXPECT_DATA_GENERATION))
			   != 0
		|| !TransactionIdIsNormal(request->locator.xid)
		|| !uba_decode_record(request->locator.uba, &segment, &block, &tt, &row)
		|| (origin = uba_origin_node_id(request->locator.uba)) == InvalidNodeId
		|| header->origin_node_id != origin || header->tt_slot_segment_id == 0
		|| header->tt_slot_segment_id > PG_UINT16_MAX
		|| (header->tt_slot_segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE != origin
		|| header->tt_slot_id != (uint32)tt + 1 || header->tt_wrap_plus1 == 0
		|| (uint32)header->tt_wrap_plus1 - 1 > TT_WRAP_MAX
		|| (request->locator.tt_wrap != TT_WRAP_INVALID
			&& request->locator.tt_wrap != header->tt_wrap_plus1 - 1)
		|| !SCN_VALID(header->write_scn))
		return false;
	identity->canonical = (ClusterTTSlotPhysicalLocator){ .segment_id = header->tt_slot_segment_id,
														  .xid = request->locator.xid,
														  .slot_offset = tt,
														  .wrap = header->tt_wrap_plus1 - 1 };
	owner = (request->flags & CLUSTER_MX_HISTORY_EXPECT_OWNER) != 0;
	if (owner
		&& (request->expected_owner.reserved32 != 0
			|| memcmp(&identity->canonical, &request->expected_owner, sizeof(identity->canonical))
				   != 0
			|| request->expected_owner_generation == PG_UINT32_MAX
			|| !FullTransactionIdIsNormal(request->expected_top_fxid)
			|| U64FromFullTransactionId(request->expected_top_fxid) == UINT64_MAX
			|| XidFromFullTransactionId(request->expected_top_fxid) != identity->canonical.xid))
		return false;

	if (header->record_type == UNDO_RECORD_SAVEPOINT_ROLLBACK) {
		if (!cluster_undo_record_decode_rollback_payload(header, body, header->payload_length,
														 &record.control, &record.payload.operation)
			|| record.control.phase == UNDO_SAVEPOINT_ROLLBACK_RESERVED
			|| cluster_undo_rollback_references_self(&record.control, request->locator.uba))
			return false;
		record.record_class = CMXH_ROLLBACK_CONTROL;
		record.payload.body_length = sizeof(record.control);
	} else {
		target = (ClusterUndoRecordTarget){ .locator = header->target_locator,
											.forknum = header->target_fork,
											.blockno = header->target_block,
											.offnum = header->target_offset };
		if (!savepoint_reader_prev_address_valid(request->locator.uba, header)
			|| !savepoint_mx_target_valid(&target) || !(header->flags & UNDO_REC_FLAG_HAS_ITL_HISTORY))
			return false;
		if (header->flags & UNDO_REC_FLAG_HAS_OPERATION) {
			if (!cluster_undo_record_decode_operation_payload(
					header, body, header->payload_length, &record.payload.body_length,
					&record.payload.history, &record.payload.operation))
				return false;
			record.record_class = CMXH_OPERATION;
			record.effect = record.payload.operation.effect_state;
		} else {
			if (header->xid != identity->canonical.xid
				|| !cluster_undo_record_decode_payload(header, body, header->payload_length,
													   &record.payload.body_length,
													   &record.payload.history))
				return false;
			record.record_class = CMXH_V1_TOP;
			record.effect = CLUSTER_SAVEPOINT_EFFECT_LIVE;
			identity->command_id = InvalidCommandId;
			identity->subid = TopSubTransactionId;
			/* No epoch is discovered from a V1 raw xid or a caller's claim. */
			record.canonical_generation_known = owner;
			if (owner)
				identity->canonical_generation = request->expected_owner_generation;
		}
		target = (ClusterUndoRecordTarget){ .locator = request->target_locator,
											.forknum = request->target_fork,
											.blockno = request->target_block,
											.offnum = request->target_offset };
		if (!savepoint_mx_target_valid(&target))
			return false;
		record.matches_target = savepoint_mx_target_matches(&target, header, body);
	}
	if (record.record_class != CMXH_V1_TOP) {
		const UndoOperationTrailer *operation = &record.payload.operation;
		identity->canonical_generation = operation->canonical_segment_generation;
		identity->top_fxid = FullTransactionIdFromU64(operation->canonical_top_fxid);
		identity->operation_fxid = FullTransactionIdFromU64(operation->operation_fxid);
		identity->operation_sequence = operation->operation_sequence;
		identity->command_id = operation->command_id;
		identity->subid = operation->subid;
		record.canonical_generation_known = true;
		if (XidFromFullTransactionId(identity->top_fxid) != identity->canonical.xid
			|| operation->canonical_top_fxid == UINT64_MAX
			|| operation->operation_fxid == UINT64_MAX
			|| (owner
				&& (identity->canonical_generation != request->expected_owner_generation
					|| !FullTransactionIdEquals(identity->top_fxid, request->expected_top_fxid))))
			return false;
	}
	if (request->edge_kind == CMXH_CREATOR_ROOT) {
		bool creation = false;
		if (header->record_type == UNDO_RECORD_INSERT) {
			UndoInsertPayload insert;
			memcpy(&insert, body, sizeof(insert));
			creation = insert.inserted_tuple_len >= SizeofHeapTupleHeader
					   && insert.inserted_tuple_len <= BLCKSZ - SizeOfPageHeaderData
					   && request->target_block == header->target_block
					   && request->target_offset == header->target_offset;
		} else if (header->record_type == UNDO_RECORD_UPDATE) {
			UndoUpdatePayload update;
			memcpy(&update, body, sizeof(update));
			creation = request->target_block == update.new_block
					   && request->target_offset == update.new_offset;
		}
		if (!creation || !record.matches_target || record.effect != CLUSTER_SAVEPOINT_EFFECT_LIVE
			|| (record.record_class != CMXH_V1_TOP
				&& !FullTransactionIdEquals(identity->operation_fxid, identity->top_fxid)))
			return false;
	}
	if (request->edge_kind == CMXH_GLOBAL_PREV) {
		ClusterItlSlotData zero = { 0 };
		if (!owner || request->locator.tt_wrap == TT_WRAP_INVALID || request->locator.itl_kind != 0
			|| request->locator.itl_slot_index != 255 || request->edge_itl_slot != 255
			|| memcmp(&request->edge, &zero, sizeof(zero)) != 0)
			return false;
	} else {
		tag = (BufferTag){ .spcOid = request->target_locator.spcOid,
						   .dbOid = request->target_locator.dbOid,
						   .relNumber = request->target_locator.relNumber,
						   .forkNum = request->target_fork,
						   .blockNum = request->target_block };
		if (record.record_class == CMXH_ROLLBACK_CONTROL || request->edge_itl_slot >= 8
			|| request->locator.itl_slot_index != request->edge_itl_slot
			|| request->edge.flags != request->locator.itl_kind
			|| header->target_locator.spcOid != tag.spcOid
			|| header->target_locator.dbOid != tag.dbOid
			|| header->target_locator.relNumber != tag.relNumber
			|| header->target_fork != tag.forkNum
			|| !savepoint_reader_head_matches(&request->edge, &tag, &request->locator,
											  &record.payload.history))
			return false;
	}
	record.header = *header;
	record.record_offset = offset;
	record.record_length = length;
	*out = record;
	return true;
}

bool
cluster_mx_history_record_capture(const ClusterMxHistoryRequest *request, const char page[BLCKSZ],
								  char record_out[BLCKSZ], ClusterMxHistoryRecord *out)
{
	UndoRecordHeader header;
	UndoSlotDirEntry slot;
	ClusterMxHistoryRecord record;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (record_out != NULL)
		memset(record_out, 0, BLCKSZ);
	if (request == NULL || page == NULL || record_out == NULL || out == NULL
		|| !savepoint_reader_record(&request->locator, page, &header, &slot)
		|| !history_record_decode(request, &header, page + slot.record_offset + sizeof(header),
								  slot.record_length, slot.record_offset, &record))
		return false;
	memcpy(record_out, page + slot.record_offset, slot.record_length);
	*out = record;
	return true;
}

bool
cluster_mx_history_record_from_bytes(const ClusterMxHistoryRequest *request, const char *bytes,
									 size_t length, uint16 offset, ClusterMxHistoryRecord *out)
{
	UndoRecordHeader header;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (bytes == NULL || out == NULL || length < sizeof(header) || length > BLCKSZ)
		return false;
	memcpy(&header, bytes, sizeof(header));
	return history_record_decode(request, &header, bytes + sizeof(header), length, offset, out);
}

bool
cluster_mx_history_record_bind_peer(const ClusterMxHistoryRequest *request,
									const ClusterMxHistoryRecord *record,
									const ClusterMxHistoryPeer *peer,
									ClusterSavepointReaderIdentity *out)
{
	ClusterMxHistoryPeerWire checked;
	ClusterSavepointReaderIdentity identity;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (request == NULL || record == NULL || peer == NULL || out == NULL
		|| !cluster_mx_history_peer_encode(peer, &checked)
		|| peer->proof_kind != CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG
		|| peer->record_class != record->record_class || peer->record_class > CMXH_ROLLBACK_CONTROL
		|| peer->effect != record->effect
		|| !cluster_undo_record_uba_equal(peer->record, request->locator.uba)
		|| !cluster_undo_record_uba_equal(peer->previous, record->header.prev_uba)
		|| memcmp(&peer->canonical, &record->identity.canonical, sizeof(peer->canonical)) != 0
		|| (record->canonical_generation_known
			&& record->identity.canonical_generation != peer->canonical_generation)
		|| (record->record_class != CMXH_V1_TOP
			&& (!FullTransactionIdEquals(record->identity.top_fxid, peer->top_fxid)
				|| !FullTransactionIdEquals(record->identity.operation_fxid, peer->operation_fxid)
				|| record->identity.operation_sequence != peer->operation_sequence))
		|| ((request->flags & CLUSTER_MX_HISTORY_EXPECT_OWNER)
			&& (request->expected_owner_generation != peer->canonical_generation
				|| !FullTransactionIdEquals(request->expected_top_fxid, peer->top_fxid)))
		|| ((request->flags & CLUSTER_MX_HISTORY_EXPECT_DATA_GENERATION)
			&& request->expected_data_generation != peer->data_generation))
		return false;
	identity = record->identity;
	identity.top_fxid = peer->top_fxid;
	identity.canonical_generation = peer->canonical_generation;
	if (record->record_class == CMXH_V1_TOP)
		identity.operation_fxid = identity.top_fxid;
	*out = identity;
	return true;
}
bool
cluster_mx_history_record_bind_top(const ClusterMxHistoryRequest *request,
								   const ClusterMxHistoryRecord *record,
								   const ClusterTxResolution *top,
								   ClusterSavepointReaderIdentity *out)
{
	ClusterSavepointReaderIdentity identity;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (request == NULL || record == NULL || top == NULL || out == NULL
		|| record->record_class < CMXH_V1_TOP || record->record_class > CMXH_ROLLBACK_CONTROL
		|| !top->local_canonical_valid || top->local_canonical.reserved32 != 0
		|| top->proof_kind != CLUSTER_TX_PROOF_ORIGIN_DURABLE_TT_CLOG
		|| !savepoint_mx_outcome_valid(top->outcome, top->commit_scn)
		|| !cluster_tx_locator_reply_matches(&request->locator, &top->locator_echo)
		|| top->locator_echo.tt_wrap != record->identity.canonical.wrap
		|| memcmp(&top->local_canonical, &record->identity.canonical, sizeof(top->local_canonical))
			   != 0
		|| top->local_canonical_generation == PG_UINT32_MAX
		|| (record->canonical_generation_known
			&& top->local_canonical_generation != record->identity.canonical_generation)
		|| !FullTransactionIdIsNormal(top->local_original_full_xid)
		|| U64FromFullTransactionId(top->local_original_full_xid) == UINT64_MAX
		|| XidFromFullTransactionId(top->local_original_full_xid) != top->top_xid
		|| top->top_xid != record->identity.canonical.xid
		|| (record->record_class != CMXH_V1_TOP
			&& !FullTransactionIdEquals(top->local_original_full_xid, record->identity.top_fxid))
		|| ((request->flags & CLUSTER_MX_HISTORY_EXPECT_OWNER)
			&& !FullTransactionIdEquals(top->local_original_full_xid, request->expected_top_fxid)))
		return false;
	if (request->edge_kind == CMXH_CREATOR_ROOT
		&& (top->outcome != CLUSTER_TX_COMMITTED || top->commit_scn == UINT64_MAX
			|| (record->record_class != CMXH_V1_TOP
				&& !FullTransactionIdEquals(record->identity.operation_fxid,
											record->identity.top_fxid))))
		return false;
	identity = record->identity;
	identity.canonical_generation = top->local_canonical_generation;
	identity.top_fxid = top->local_original_full_xid;
	if (record->record_class == CMXH_V1_TOP)
		identity.operation_fxid = identity.top_fxid;
	*out = identity;
	return true;
}

bool
cluster_mx_history_record_recheck(const ClusterMxHistoryRequest *request,
								  const ClusterMxHistoryRecord *first, const char *first_bytes,
								  size_t first_length, const char fresh[BLCKSZ],
								  char record_out[BLCKSZ], ClusterMxHistoryRecord *out)
{
	ClusterMxHistoryRecord old, next;
	UndoRecordHeader header;
	size_t effect;
	bool matches = false;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (record_out != NULL)
		memset(record_out, 0, BLCKSZ);
	if (first == NULL || first_bytes == NULL || out == NULL || record_out == NULL
		|| first_length < sizeof(header) || first_length > BLCKSZ
		|| first_length != first->record_length)
		return false;
	memcpy(&header, first_bytes, sizeof(header));
	if (!history_record_decode(request, &header, first_bytes + sizeof(header), first_length,
							   first->record_offset, &old)
		|| !cluster_mx_history_record_capture(request, fresh, record_out, &next)
		|| next.record_offset != first->record_offset || next.record_length != first_length
		|| next.record_class != old.record_class)
		goto failed;
	if (old.record_class == CMXH_OPERATION) {
		effect = first_length - sizeof(UndoOperationTrailer)
				 + offsetof(UndoOperationTrailer, effect_state);
		matches = (old.effect == CLUSTER_SAVEPOINT_EFFECT_LIVE || old.effect == next.effect)
				  && memcmp(first_bytes, record_out, effect) == 0
				  && memcmp(first_bytes + effect + 1, record_out + effect + 1,
							first_length - effect - 1)
						 == 0;
	} else if (old.record_class == CMXH_ROLLBACK_CONTROL) {
		UndoSavepointRollbackPayload a = old.control, b = next.control;
		bool progress
			= b.phase >= a.phase
			  && ((b.visited_count > a.visited_count
				   && b.last_effect_wal_lsn > a.last_effect_wal_lsn
				   && !cluster_undo_record_uba_equal(a.next_uba, b.next_uba))
				  || (b.visited_count == a.visited_count
					  && cluster_undo_record_uba_equal(a.next_uba, b.next_uba)
					  && a.last_effect_wal_lsn == b.last_effect_wal_lsn))
			  && (a.phase != UNDO_SAVEPOINT_ROLLBACK_COMPLETE || memcmp(&a, &b, sizeof(a)) == 0);
		/* Compare immutable identity after isolating exactly the FSM fields. */
		a.phase = b.phase;
		a.next_uba = b.next_uba;
		a.visited_count = b.visited_count;
		a.last_effect_wal_lsn = b.last_effect_wal_lsn;
		matches = progress && memcmp(&a, &b, sizeof(a)) == 0
				  && memcmp(first_bytes, record_out, sizeof(header)) == 0
				  && memcmp(first_bytes + sizeof(header) + sizeof(a),
							record_out + sizeof(header) + sizeof(a), sizeof(UndoOperationTrailer))
						 == 0;
	} else
		matches = memcmp(first_bytes, record_out, first_length) == 0;
	if (!matches)
		goto failed;
	*out = next;
	return true;

failed:
	memset(record_out, 0, BLCKSZ);
	return false;
}

/* Produce a challenge from protected bytes, not a live-backend binding.
 * Author: SqlRush <sqlrush@gmail.com> */
bool
cluster_savepoint_reader_discover_head(const ClusterItlSlotData *head, const BufferTag *tag,
									   const ClusterTxLocator *locator, const char page[BLCKSZ],
									   ClusterSavepointReaderIdentity *out)
{
	ClusterSavepointReaderIdentity identity = { 0 };
	ClusterSavepointReaderRecord decoded;
	ClusterTxLocator canonical;
	UndoRecordHeader record;
	UndoSlotDirEntry slot;
	uint32 segment, block;
	uint16 tt, row;
	const char *body;

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (head == NULL || tag == NULL || locator == NULL
		|| !savepoint_reader_record(locator, page, &record, &slot))
		return false;
	body = page + slot.record_offset + sizeof(record);
	if (record.target_locator.spcOid != tag->spcOid || record.target_locator.dbOid != tag->dbOid
		|| record.target_locator.relNumber != tag->relNumber || record.target_fork != tag->forkNum
		|| !uba_decode_record(locator->uba, &segment, &block, &tt, &row)
		|| !cluster_undo_record_decode_operation_payload(&record, body, record.payload_length,
														 &decoded.body_length, &decoded.history,
														 &decoded.operation)
		|| !savepoint_reader_head_matches(head, tag, locator, &decoded.history))
		return false;
	identity.canonical
		= (ClusterTTSlotPhysicalLocator){ .segment_id = record.tt_slot_segment_id,
										  .xid = head->xid,
										  .slot_offset = tt,
										  .wrap = (uint16)(record.tt_wrap_plus1 - 1) };
	identity.canonical_generation = decoded.operation.canonical_segment_generation;
	identity.top_fxid = FullTransactionIdFromU64(decoded.operation.canonical_top_fxid);
	identity.operation_fxid = FullTransactionIdFromU64(decoded.operation.operation_fxid);
	identity.operation_sequence = decoded.operation.operation_sequence;
	identity.command_id = decoded.operation.command_id;
	identity.subid = decoded.operation.subid;
	canonical = *locator;
	if (canonical.tt_wrap == TT_WRAP_INVALID)
		canonical.tt_wrap = identity.canonical.wrap;
	if (!cluster_savepoint_reader_decode_identity(&identity, &canonical, locator->uba, &record,
												  body, record.payload_length, &decoded))
		return false;
	*out = identity;
	return true;
}

/* A retained qualified operation supplies only the compare identity missing
 * from V1. The original reader must still sample TT and reacquire DATA. */
bool
cluster_savepoint_reader_discover_retained_head(const ClusterSavepointReaderIdentity *owner,
												const ClusterItlSlotData *head,
												const BufferTag *tag,
												const ClusterTxLocator *locator,
												const char page[BLCKSZ],
												ClusterSavepointReaderIdentity *out)
{
	ClusterSavepointReaderIdentity identity;
	ClusterSavepointReaderRecord decoded;
	ClusterTxLocator exact;
	UndoRecordHeader record;
	UndoSlotDirEntry slot;

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (owner == NULL || head == NULL || tag == NULL || locator == NULL
		|| owner->operation_sequence != 0
		|| !savepoint_reader_record(locator, page, &record, &slot))
		return false;
	exact = *locator;
	if (exact.tt_wrap == TT_WRAP_INVALID)
		exact.tt_wrap = owner->canonical.wrap;
	if (!savepoint_reader_identity_valid(owner, &exact))
		return false;
	if (record.flags & UNDO_REC_FLAG_HAS_OPERATION) {
		if (!cluster_savepoint_reader_discover_head(head, tag, &exact, page, &identity)
			|| identity.canonical_generation != owner->canonical_generation
			|| !FullTransactionIdEquals(identity.top_fxid, owner->top_fxid)
			|| identity.canonical.segment_id != owner->canonical.segment_id
			|| identity.canonical.xid != owner->canonical.xid
			|| identity.canonical.slot_offset != owner->canonical.slot_offset
			|| identity.canonical.wrap != owner->canonical.wrap)
			return false;
	} else {
		identity = *owner;
		if (record.target_locator.spcOid != tag->spcOid || record.target_locator.dbOid != tag->dbOid
			|| record.target_locator.relNumber != tag->relNumber
			|| record.target_fork != tag->forkNum
			|| !cluster_savepoint_reader_decode_identity(&identity, &exact, locator->uba, &record,
														 page + slot.record_offset + sizeof(record),
														 record.payload_length, &decoded)
			|| !savepoint_reader_head_matches(head, tag, &exact, &decoded.history))
			return false;
	}
	*out = identity;
	return true;
}

/* Own-history callers must additionally prove the original publication.
 * Historical holders cannot fabricate that live-backend receipt. */
bool
cluster_savepoint_reader_discover_own_head(const ClusterSavepointOperation *owner,
										   const ClusterItlSlotData *head, const BufferTag *tag,
										   const ClusterTxLocator *locator, const char page[BLCKSZ],
										   ClusterSavepointReaderIdentity *out)
{
	ClusterSavepointReaderIdentity identity = { 0 };
	ClusterTxLocator exact;

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (owner == NULL || locator == NULL
		|| !FullTransactionIdEquals(owner->operation_fxid, owner->top_fxid)
		|| owner->operation_sequence != 0 || owner->command_id != InvalidCommandId
		|| owner->subid != TopSubTransactionId)
		return false;
	exact = *locator;
	if (exact.tt_wrap == TT_WRAP_INVALID)
		exact.tt_wrap = owner->top.slot_wrap;
	if (!savepoint_reader_binding_valid(owner, &exact))
		return false;
	identity.canonical = (ClusterTTSlotPhysicalLocator){ .segment_id = owner->top.segment_id,
														 .xid = owner->top.xid,
														 .slot_offset = owner->top.slot_offset,
														 .wrap = owner->top.slot_wrap };
	identity.canonical_generation = owner->top.segment_generation;
	identity.top_fxid = identity.operation_fxid = owner->top_fxid;
	identity.command_id = InvalidCommandId;
	identity.subid = TopSubTransactionId;
	return cluster_savepoint_reader_discover_retained_head(&identity, head, tag, &exact, page, out);
}

#endif

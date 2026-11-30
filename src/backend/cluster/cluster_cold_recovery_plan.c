/*-------------------------------------------------------------------------
 *
 * cluster_cold_recovery_plan.c
 *	  Pure typed cold-crash replay plan (first, read-only pass).
 *
 *	  Every retained writer generation feeds its decoded records.  Only the
 *	  ordinary-page PageVersion components are kept; record payloads never
 *	  are.  seal() then:
 *
 *	    1. checks that every participant cut was fed completely;
 *	    2. groups components by exact page identity and links them into one
 *	       chain by expected-before == result equality (no numeric order);
 *	    3. places the observed DATA version on the chain and assigns SKIP or
 *	       APPLY per component, refusing history gaps, missing ancestors,
 *	       branches, cycles and incarnation mismatches;
 *	    4. orders the replayable records: per-participant LSN order plus the
 *	       chain predecessor of every APPLY component, choosing the smallest
 *	       (xl_scn, thread, owner incarnation, LSN) key among ready records.
 *
 *	  This file takes the input and serves the sealed steps; storage is in
 *	  cluster_cold_recovery_plan_store.c and seal() in
 *	  cluster_cold_recovery_plan_seal.c.  Nothing here reads WAL or DATA,
 *	  takes locks or grants authority.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_cold_recovery_plan.c
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Spec: spec-s9p2-05-instance-and-cluster-recovery.md
 *	  Spec: spec-s9p2-03-shared-wal-and-checkpoint.md
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#ifdef USE_PGRAC_CLUSTER

#include "access/xact.h"
#include "cluster/cluster_cold_recovery_plan_internal.h"
#include "cluster/cluster_space_reservation.h"
#include "cluster/cluster_xid_stripe_xlog.h"
#include "cluster/storage/cluster_undo_xlog.h"
#include "utils/memutils.h"
#include "utils/relmapper.h"
#include "cluster/cluster_cold_relmap_managed_internal.h"
#include "catalog/pg_tablespace_d.h"

static ClusterColdDetailV1
relmap_inputs_valid(const ClusterColdPlanV1 *plan,
	const ClusterColdRelmapInputV1 *inputs, uint32 count, bool recovery)
{
	for (uint32 i = 0; i < count; ++i) {
		const ClusterColdRelmapInputV1 *in = &inputs[i];
		const ClusterRelmapV2Image *image = &in->staged;
		const ClusterRelmapV2Owner *owner = &image->pending_owner;
		const ClusterWalSourceRef *source = &in->source;

		if (in->participant >= plan->participant_count
			|| (!recovery
				? in->retention == NULL || in->retention_lock == NULL
				: in->retention != NULL || in->retention_lock != NULL)
			|| !cold_relmap_cut_equal(&in->cut,
				&plan->participants[plan->canonical[in->participant]].cut)
			|| in->frame.participant != in->participant || in->frame.history
			|| in->frame.rmid != RM_RELMAP_ID
			|| (in->frame.info != XLOG_RELMAP_UPDATE && in->frame.info != XLOG_RELMAP_UPDATE_V2)
			|| in->frame.page_components != 0 || in->frame.space_effects != 0
			|| in->frame.read_rec_ptr < in->cut.native_redo
			|| in->frame.read_rec_ptr >= in->frame.end_rec_ptr
			|| in->frame.end_rec_ptr > in->cut.tail_end
			|| image->identity.system_identifier == 0 || image->identity.database_incarnation == 0
			|| (image->identity.shared ? OidIsValid(image->identity.dbid)
				: !OidIsValid(image->identity.dbid))
			|| image->committed_generation == 0 || image->committed_generation == PG_UINT64_MAX
			|| image->pending_generation != image->committed_generation + 1
			|| (uint32)owner->node + 1 != in->cut.thread_id
			|| source->claim.identity.origin_node_id != owner->node
			|| owner->admitted_incarnation != in->cut.owner_incarnation
			|| owner->boot_incarnation == 0 || !TransactionIdIsNormal((TransactionId)owner->top_full_xid)
			|| (TransactionId)owner->top_full_xid != in->frame.source_xid
			|| (TransactionIdIsValid(in->frame.source_top_xid)
				&& in->frame.source_top_xid != in->frame.source_xid)
			|| owner->wal_end != in->frame.end_rec_ptr
			|| source->timeline != in->cut.timeline
			|| source->claim.identity.origin_thread_id != in->cut.thread_id
			|| source->claim.identity.origin_owner_incarnation != in->cut.owner_incarnation
			|| source->claim.identity.system_identifier != image->identity.system_identifier
			|| source->claim.database_incarnation != image->identity.database_incarnation
			|| source->claim.max_config_generation == 0
			|| !bytes_nonzero(source->claim.identity.storage_uuid, 16)
			|| !bytes_nonzero(source->claim.claim_sha256, 32))
			return CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
		/* A clean creation and a staged update cannot borrow each other's
		 * namespace/receipt, regardless of declaration order. */
		for (uint32 k = 0; k < plan->relmap_create_count; ++k) {
			const ColdRelmapCreateInput *created = cold_relmap_create_at(plan, k);
			if (created == NULL || (!image->identity.shared
				&& created->input.creation.identity.tablespace_oid == DEFAULTTABLESPACE_OID
				&& created->input.creation.identity.database_oid == image->identity.dbid))
				return CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
		}
		if (in->frame.info == XLOG_RELMAP_UPDATE_V2
			&& (!recovery || in->retention != NULL || in->retention_lock != NULL
				|| in->file_identity.tablespace_oid != (image->identity.shared
					? GLOBALTABLESPACE_OID : DEFAULTTABLESPACE_OID)
				|| memcmp(in->file_identity.storage_uuid, source->claim.identity.storage_uuid, 16) != 0
				|| !cold_relmap_managed_image_matches(in, &in->file_identity, image)))
			return CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
		if (in->frame.info == XLOG_RELMAP_UPDATE && in->file_identity.kind != CLUSTER_RECOVERY_FILE_UNKNOWN_V2)
			return CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
		/* One pending pair per namespace. Multiple writes to that pair need
		 * the original terminal owner, never an implicit stage overwrite. */
		for (uint32 k = 0; k < i; ++k)
			if (inputs[k].staged.identity.dbid == image->identity.dbid
				&& inputs[k].staged.identity.shared == image->identity.shared)
				return CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
	}
	return CLUSTER_COLD_OK;
}

ClusterColdDetailV1
cold_relmap_inputs_valid(const ClusterColdPlanV1 *plan, const ClusterColdRelmapInputV1 *inputs,
	uint32 count)
{
	return relmap_inputs_valid(plan, inputs, count, plan->relmap_recovery != NULL);
}

bool
cold_relmap_wal_input(const ClusterColdPlanV1 *plan, const ClusterWalSourceRef *sources,
	uint32 replay_count, const ClusterColdRelmapWalV1 *wal, ClusterColdRelmapInputV1 *input)
{
	XLogReaderState *reader = wal->reader;
	const DecodedXLogRecord *record;
	ClusterRelmapV2Image checked;
	unsigned char encoded[CLUSTER_RELMAP_V2_FILE_SIZE];

	if (wal->participant >= replay_count || wal->generation < 2
		|| wal->owner.wal_end != 0 || reader == NULL || reader->record == NULL)
		return false;
	record = reader->record;
	if (record->header.xl_rmid != RM_RELMAP_ID
		|| (record->header.xl_info != XLOG_RELMAP_UPDATE && record->header.xl_info != XLOG_RELMAP_UPDATE_V2)
		|| record->main_data == NULL
		|| (record->header.xl_info == XLOG_RELMAP_UPDATE_V2
			? record->main_data_len != CLUSTER_RELMAP_FILE_SIZE_V2
			: record->main_data_len != MinSizeOfRelmapUpdate + sizeof(RelMapFile))
		|| reader->system_identifier != wal->identity.system_identifier
		|| reader->cluster_expected_thread_id != sources[wal->participant].claim.identity.origin_thread_id
		|| reader->seg.ws_tli != sources[wal->participant].timeline)
		return false;
	input->participant = wal->participant;
	input->cut = plan->participants[plan->canonical[wal->participant]].cut;
	input->source = sources[wal->participant];
	input->frame = (ClusterColdRecordFrameV1){reader->ReadRecPtr, reader->EndRecPtr,
		record->header.xl_crc, wal->participant, record->header.xl_xid,
		record->toplevel_xid, 0, 0, record->header.xl_rmid, record->header.xl_info, false};
	if (record->header.xl_info == XLOG_RELMAP_UPDATE_V2) {
		unsigned char bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
		ClusterRelmapV2Image requested;
		input->file_identity = wal->file_identity;
		if (wal->retention != NULL || wal->retention_lock != NULL
			|| !cluster_relmap_wal_rebuild_pending_v2(record->main_data, record->main_data_len,
				&input->file_identity, reader->EndRecPtr, bytes, sizeof(bytes))
			|| !cluster_relmap_file_decode_v2(bytes, sizeof(bytes), &input->file_identity, &input->staged))
			return false;
		requested = input->staged;
		requested.identity = wal->identity;
		requested.pending_generation = wal->generation;
		requested.pending_owner = wal->owner;
		requested.pending_owner.wal_end = reader->EndRecPtr;
		return cold_relmap_managed_image_matches(input, &input->file_identity, &requested)
			&& cold_relmap_record_matches(input, reader);
	}
	if (wal->file_identity.kind != CLUSTER_RECOVERY_FILE_UNKNOWN_V2)
		return false;
	input->staged.identity = wal->identity;
	input->staged.committed_generation = wal->generation - 1;
	input->staged.pending_generation = wal->generation;
	input->staged.pending_owner = wal->owner;
	input->staged.pending_owner.wal_end = reader->EndRecPtr;
	memcpy(&input->staged.pending, record->main_data + MinSizeOfRelmapUpdate, sizeof(RelMapFile));
	input->retention = wal->retention;
	input->retention_lock = wal->retention_lock;
	/* Validate the WAL image before any physical baseline read. This local
	 * duplicate is only codec input; it never supplies the committed base. */
	checked = input->staged;
	checked.committed = checked.pending;
	return cold_relmap_record_matches(input, reader)
		&& cluster_relmap_v2_encode(&checked, encoded, sizeof(encoded)) == CLUSTER_RELMAP_V2_VALID;
}

/* Unlike the explicit whole-batch API, this visitor only knows intents as
 * their original frames arrive. The sealed plan owns every value. It still
 * needs a whole-batch physical preflight under the original serial authority. */
ClusterColdDetailV1
cold_relmap_bind_scanned_update(ClusterColdPlanV1 *plan, uint32 participant,
	const ClusterWalSourceRef *source, XLogReaderState *reader, const ClusterColdRecordV1 *record)
{
	const ClusterColdTypedV1 *typed = plan->relmap_scan_owner;
	const ClusterControlNativeInventoryV2 *inventory = typed->native_registry->inventory;
	const ClusterRecoveryFileIdentityV2 *observed = record->relmap_file_identity;
	const ClusterRecoveryFileIdentityV2 *registered = NULL;
	ClusterColdRelmapWalV1 wal = {0};
	ClusterColdRelmapInputV1 input = {0};
	ColdRelmapInput *grown;
	uint8 birth[CLUSTER_RECOVERY_IDENTITY_REFERENCE_V2_BYTES];

	if (typed->plan != plan || plan->phase != COLD_PHASE_FEEDING || plan->relmap_failed
		|| participant >= typed->replay_count || !observed || !record->relmap_staged
		|| memcmp(source, &typed->sources[participant], sizeof(*source)) != 0
		|| !inventory || inventory->info.mode != CLUSTER_NATIVE_FILES_MANAGED_V2
		|| !inventory->files || inventory->info.count > inventory->info.capacity
		|| !cluster_recovery_file_identity_encode_v2(observed, birth, sizeof(birth)))
		return CLUSTER_COLD_SOURCE_GAP;
	for (uint64 i = 0; i < inventory->info.count; ++i) {
		const ClusterRecoveryFileIdentityV2 *file = &inventory->files[i];
		if (file->kind != observed->kind || file->database_oid != observed->database_oid
			|| file->tablespace_oid != observed->tablespace_oid || file->object_id != observed->object_id)
			continue;
		if (registered || !cluster_recovery_file_identity_matches_v2(birth, sizeof(birth), file))
			return CLUSTER_COLD_SOURCE_GAP;
		registered = file;
	}
	if (!registered)
		return CLUSTER_COLD_SOURCE_GAP;
	wal.participant = participant;
	wal.file_identity = *registered;
	wal.identity = record->relmap_staged->identity;
	wal.generation = record->relmap_staged->pending_generation;
	wal.owner = record->relmap_staged->pending_owner;
	wal.owner.wal_end = 0; /* The original WAL_INTENT has no installed end. */
	wal.reader = reader;
	if (!cold_relmap_wal_input(plan, typed->sources, typed->replay_count, &wal, &input)
		|| relmap_inputs_valid(plan, &input, 1, true) != CLUSTER_COLD_OK)
		return CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
	for (uint32 i = 0; i < plan->relmap_count; ++i) {
		const ClusterRelmapV2Namespace *ns = &plan->relmap_inputs[i].input.staged.identity;
		if (ns->dbid == input.staged.identity.dbid && ns->shared == input.staged.identity.shared)
			return CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
	}
	if (plan->relmap_count >= UINT32_MAX - 1 || !cold_plan_reserve(plan, sizeof(*grown)))
		return CLUSTER_COLD_CAPACITY;
	grown = cold_realloc(plan->relmap_inputs, ((Size)plan->relmap_count + 1) * sizeof(*grown));
	if (!grown) {
		cold_plan_release(plan, sizeof(*grown));
		return CLUSTER_COLD_OOM;
	}
	plan->relmap_inputs = grown;
	memset(&grown[plan->relmap_count], 0, sizeof(*grown));
	grown[plan->relmap_count].input = input;
	++plan->relmap_count;
	plan->relmap_input_capacity = plan->relmap_count;
	return CLUSTER_COLD_OK;
}

ClusterColdDetailV1
cluster_cold_plan_relmap_declare_v1(ClusterColdPlanV1 *plan,
	const ClusterColdRelmapInputV1 *inputs, uint32 count)
{
	Size bytes;
	ClusterColdDetailV1 detail;

	if (!plan_valid(plan) || inputs == NULL || count == 0
		|| count == UINT32_MAX)
		return CLUSTER_COLD_INVALID_ARGUMENT;
	if (plan->phase != COLD_PHASE_FEEDING || plan->input_frame_count != 0
		|| plan->relmap_inputs != NULL)
		return CLUSTER_COLD_STATE;
	/* Bound traversal and multiplication by the original whole-plan budget. */
	if (count > plan->memory_budget / sizeof(ColdRelmapInput))
		return CLUSTER_COLD_CAPACITY;
	detail = cold_relmap_inputs_valid(plan, inputs, count);
	if (detail != CLUSTER_COLD_OK)
		return detail;
	bytes = (Size)count * sizeof(ColdRelmapInput);
	if (!cold_plan_reserve(plan, bytes))
		return CLUSTER_COLD_CAPACITY;
	plan->relmap_inputs = cold_alloc0(bytes);
	if (plan->relmap_inputs == NULL) {
		cold_plan_release(plan, bytes);
		return CLUSTER_COLD_CAPACITY;
	}
	plan->relmap_input_capacity = count;
	plan->relmap_count = count;
	for (uint32 i = 0; i < count; ++i)
		plan->relmap_inputs[i].input = inputs[i];
	return CLUSTER_COLD_OK;
}

/* Values are only declarations. Original Startup independently authenticates
 * the durable expected identity/batch and continuous full-source authority. */
static bool
relmap_create_input_valid(const ClusterColdPlanV1 *plan,
	const ClusterColdRelmapCreateInputV1 *in)
{
	const ClusterRecoveryFileIdentityV2 *id = &in->creation.identity;
	const ClusterWalSourceRef *source = &in->source;
	uint8 canonical[CLUSTER_RELMAP_CREATE_WAL_SIZE_V1];

	return in->participant < plan->participant_count
		&& cold_relmap_cut_equal(&in->cut, &plan->participants[plan->canonical[in->participant]].cut)
		&& in->frame.participant == in->participant && !in->frame.history
		&& in->frame.rmid == RM_RELMAP_ID && in->frame.info == XLOG_RELMAP_CREATE_V1
		&& !in->frame.page_components && !in->frame.space_effects
		&& in->frame.read_rec_ptr >= in->cut.native_redo
		&& in->frame.read_rec_ptr < in->frame.end_rec_ptr && in->frame.end_rec_ptr <= in->cut.tail_end
		&& source->timeline == in->cut.timeline
		&& source->claim.identity.origin_thread_id == in->cut.thread_id
		&& source->claim.identity.origin_owner_incarnation == in->cut.owner_incarnation
		&& source->claim.identity.origin_node_id == id->origin
		&& source->claim.identity.system_identifier == id->system_identifier
		&& source->claim.database_incarnation == id->database_incarnation
		&& source->claim.identity.origin_owner_incarnation == id->creation_generation
		&& !memcmp(source->claim.identity.storage_uuid, id->storage_uuid, 16)
		&& source->claim.max_config_generation != 0 && bytes_nonzero(source->claim.claim_sha256, 32)
		&& cluster_relmap_create_encode_v1(id, in->creation.batch_uuid, &in->creation.committed,
			canonical, sizeof(canonical));
}

static bool
relmap_create_record_matches(const ClusterColdRelmapCreateInputV1 *in,
	uint32 participant, const ClusterColdRecordV1 *record)
{
	uint8 declared[CLUSTER_RELMAP_CREATE_WAL_SIZE_V1], observed[CLUSTER_RELMAP_CREATE_WAL_SIZE_V1];
	const ClusterRelmapCreateWalV1 *value = record->relmap_create;

	return in->participant == participant && cold_relmap_frame_equal(&in->frame, record)
		&& record->relmap_image == NULL && value != NULL
		&& record->relmap_dbid == in->creation.identity.database_oid
		&& record->relmap_tsid == in->creation.identity.tablespace_oid
		&& (record->record_flags == CLUSTER_COLD_RECORD_STRUCTURAL
			|| record->record_flags == (CLUSTER_COLD_RECORD_STRUCTURAL | CLUSTER_COLD_RECORD_SIDE_UNOWNED))
		&& cluster_relmap_create_encode_v1(&in->creation.identity, in->creation.batch_uuid,
			&in->creation.committed, declared, sizeof(declared))
		&& cluster_relmap_create_encode_v1(&value->identity, value->batch_uuid,
			&value->committed, observed, sizeof(observed))
		&& !memcmp(declared, observed, sizeof(declared));
}

ClusterColdDetailV1
cluster_cold_plan_relmap_create_predeclare_v1(ClusterColdPlanV1 *plan,
	const ClusterColdRelmapCreateExpectedV1 *inputs, uint32 count)
{
	ColdRelmapCreateChunk *head = NULL, *tail = NULL;
	uint32 chunks;
	Size bytes;

	if (!plan_valid(plan) || inputs == NULL || count == 0) return CLUSTER_COLD_INVALID_ARGUMENT;
	if (plan->phase != COLD_PHASE_FEEDING || plan->input_frame_count || plan->relmap_creates != NULL)
		return CLUSTER_COLD_STATE;
	chunks = (count - 1) / COLD_RELMAP_CREATE_SEGMENT + 1;
	if (chunks > plan->memory_budget / sizeof(*head)) return CLUSTER_COLD_CAPACITY;
	bytes = (Size)chunks * sizeof(*head);
	/* Validate independent registrations before allocation/publication. No
	 * source, cut, frame or map can be supplied by this entry point. */
	for (uint32 i = 0; i < count; ++i) {
		const ClusterRecoveryFileIdentityV2 *id = &inputs[i].expected;
		uint8 canonical[CLUSTER_RECOVERY_IDENTITY_REFERENCE_V2_BYTES];
		if (id->kind != CLUSTER_RECOVERY_FILE_RELMAP_V2
			|| !OidIsValid(id->database_oid) || !OidIsValid(id->tablespace_oid)
			|| id->tablespace_oid == GLOBALTABLESPACE_OID || id->object_id != 0
			|| !bytes_nonzero(inputs[i].batch_uuid, 16)
			|| !cluster_recovery_file_identity_encode_v2(id, canonical, sizeof(canonical)))
			return CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
		for (uint32 j = 0; j < i; ++j)
			if (inputs[j].expected.database_oid == id->database_oid
				&& inputs[j].expected.tablespace_oid == id->tablespace_oid)
				return CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
		for (uint32 j = 0; j < plan->relmap_count; ++j)
			if (!plan->relmap_inputs[j].input.staged.identity.shared
				&& id->tablespace_oid == DEFAULTTABLESPACE_OID
				&& plan->relmap_inputs[j].input.staged.identity.dbid == id->database_oid)
				return CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
	}
	if (!cold_plan_reserve(plan, bytes)) return CLUSTER_COLD_CAPACITY;
	for (uint32 i = 0; i < count; ++i) {
		if (i % COLD_RELMAP_CREATE_SEGMENT == 0) {
			ColdRelmapCreateChunk *next = cold_alloc0(sizeof(*next));
			if (next == NULL) {
				while (head) { next = head->next; cold_free(head); head = next; }
				cold_plan_release(plan, bytes);
				return CLUSTER_COLD_OOM;
			}
			if (tail) tail->next = next; else head = next;
			tail = next;
		}
		/* A zero frame is unbound; valid RMC1 frames always have a nonzero
		 * end. captured remains the separate original feed receipt. */
		tail->entries[i % COLD_RELMAP_CREATE_SEGMENT].input.participant = CLUSTER_COLD_NO_INDEX;
		tail->entries[i % COLD_RELMAP_CREATE_SEGMENT].input.creation.identity = inputs[i].expected;
		memcpy(tail->entries[i % COLD_RELMAP_CREATE_SEGMENT].input.creation.batch_uuid,
			inputs[i].batch_uuid, 16);
	}
	plan->relmap_creates = head;
	plan->relmap_create_count = count;
	return CLUSTER_COLD_OK;
}

/* Match independently registered identity/batch before retaining this original
 * scanner frame. The source/cut/map remain observations, not new authority. */
ClusterColdDetailV1
cluster_cold_plan_relmap_create_bind_v1(ClusterColdPlanV1 *plan,
	uint32 participant, const ClusterWalSourceRef *source, const ClusterColdRecordV1 *record)
{
	ClusterColdRelmapCreateInputV1 input = {0};
	uint8 canonical[CLUSTER_RECOVERY_IDENTITY_REFERENCE_V2_BYTES];
	ColdRelmapCreateInput *match = NULL;

	if (!plan_valid(plan)) return CLUSTER_COLD_INVALID_ARGUMENT;
	if (plan->phase != COLD_PHASE_FEEDING || plan->relmap_failed) return CLUSTER_COLD_STATE;
	if (source == NULL || record == NULL || participant >= plan->participant_count
		|| record->relmap_create == NULL) goto refused;
	input.participant = participant;
	input.cut = plan->participants[plan->canonical[participant]].cut;
	input.source = *source;
	input.frame = (ClusterColdRecordFrameV1){record->read_rec_ptr, record->end_rec_ptr,
		record->record_crc, participant, record->source_xid, record->source_top_xid,
		record->component_count, record->space_count, record->rmid, record->info, false};
	input.creation = *record->relmap_create;
	if (!relmap_create_input_valid(plan, &input)
		|| !relmap_create_record_matches(&input, participant, record)
		|| !cluster_recovery_file_identity_encode_v2(&input.creation.identity, canonical, sizeof(canonical)))
		goto refused;
	for (uint32 i = 0; i < plan->relmap_create_count; ++i) {
		ColdRelmapCreateInput *entry = cold_relmap_create_at(plan, i);
		if (entry == NULL) goto refused;
		if (entry->input.frame.end_rec_ptr != InvalidXLogRecPtr
			&& entry->input.participant == participant
			&& (entry->input.frame.read_rec_ptr == record->read_rec_ptr
				|| memcmp(&entry->input.source, source, sizeof(*source)))) goto refused;
		if (cluster_recovery_file_identity_matches_v2(canonical, sizeof(canonical),
				&entry->input.creation.identity)
			&& !memcmp(entry->input.creation.batch_uuid, input.creation.batch_uuid, 16)) {
			if (match != NULL || entry->input.frame.end_rec_ptr != InvalidXLogRecPtr) goto refused;
			match = entry;
		}
	}
	if (match == NULL) goto refused;
	match->input = input;
	return CLUSTER_COLD_OK;
refused:
	/* Even an undeclared RMC1 must poison the entered plan, so callers
	 * cannot ignore the refusal and seal another subset of the cut. */
	plan->relmap_failed = true;
	plan->phase = COLD_PHASE_FAILED;
	return CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
}

static uint32
relmap_create_capture(ClusterColdPlanV1 *plan, uint32 participant,
	const ClusterColdRecordV1 *record)
{
	for (uint32 i = 0; i < plan->relmap_create_count; ++i) {
		ColdRelmapCreateInput *entry = cold_relmap_create_at(plan, i);
		if (entry != NULL && !entry->captured
			&& relmap_create_record_matches(&entry->input, participant, record)) {
			entry->captured = true;
			return i;
		}
	}
	return CLUSTER_COLD_NO_INDEX;
}

const ClusterColdRelmapCreateInputV1 *
cluster_cold_plan_relmap_create_captured_v1(const ClusterColdPlanV1 *plan,
	uint32 participant, const ClusterColdRecordV1 *record)
{
	if (!plan_valid(plan) || plan->phase != COLD_PHASE_FEEDING || plan->relmap_failed
		|| record == NULL || participant >= plan->participant_count) return NULL;
	for (uint32 i = 0; i < plan->relmap_create_count; ++i) {
		const ColdRelmapCreateInput *entry = cold_relmap_create_at(plan, i);
		if (entry != NULL && entry->captured
			&& relmap_create_record_matches(&entry->input, participant, record)) return &entry->input;
	}
	return NULL;
}

const ClusterColdRelmapCreateInputV1 *
cluster_cold_plan_relmap_create_step_v1(const ClusterColdPlanV1 *plan,
	const ClusterColdStepV1 *step)
{
	ClusterColdStepV1 expected;
	const ColdRecord *record;
	const ColdRelmapCreateInput *entry;
	if (!plan_valid(plan) || plan->relmap_failed || step == NULL
		|| !cluster_cold_plan_step_v1(plan, step->step_index, &expected)
		|| expected.step_kind != CLUSTER_COLD_STEP_RELMAP || memcmp(step, &expected, sizeof(expected)))
		return NULL;
	record = cold_record(plan, plan->schedule[step->step_index]);
	if (!(record->flags & COLD_RECORD_RELMAP_CREATE)) return NULL;
	entry = cold_relmap_create_at(plan, record->first_component);
	return entry != NULL && entry->captured ? &entry->input : NULL;
}

static uint32
relmap_capture(ClusterColdPlanV1 *plan, uint32 participant, const ClusterColdRecordV1 *record)
{
	if (record->record_flags != CLUSTER_COLD_RECORD_STRUCTURAL
			&& record->record_flags != (CLUSTER_COLD_RECORD_STRUCTURAL | CLUSTER_COLD_RECORD_SIDE_UNOWNED))
		return CLUSTER_COLD_NO_INDEX;
	for (uint32 i = 0; i < plan->relmap_count; ++i) {
		ColdRelmapInput *entry = &plan->relmap_inputs[i];
		const ClusterColdRelmapInputV1 *in = &entry->input;
		if (!entry->captured && in->participant == participant
			&& cold_relmap_frame_equal(&in->frame, record)
			&& record->relmap_image != NULL && record->relmap_dbid == in->staged.identity.dbid
			&& record->relmap_tsid == (in->staged.identity.shared ? GLOBALTABLESPACE_OID : DEFAULTTABLESPACE_OID)
			&& memcmp(record->relmap_image, &in->staged.pending, sizeof(RelMapFile)) == 0
			&& (in->frame.info == XLOG_RELMAP_UPDATE_V2
				? cold_relmap_managed_image_matches(in, record->relmap_file_identity, record->relmap_staged)
				: record->relmap_file_identity == NULL && record->relmap_staged == NULL)) {
			entry->captured = true;
			return i;
		}
	}
	return CLUSTER_COLD_NO_INDEX;
}

bool
cluster_cold_plan_relmap_required_v1(const ClusterColdPlanV1 *plan, uint32 participant)
{
	if (!plan_valid(plan) || participant >= plan->participant_count)
		return false;
	for (uint32 i = 0; i < plan->relmap_count; ++i)
		if (plan->relmap_inputs[i].input.participant == participant)
			return true;
	for (uint32 i = 0; i < plan->relmap_create_count; ++i) {
		const ColdRelmapCreateInput *entry = cold_relmap_create_at(plan, i);
		/* Before binding, source membership is not inferred from an origin
		 * number. All original visitors must retain structural carriers;
		 * only bind() can match the complete identity to the actual source. */
		if (entry != NULL && (entry->input.frame.end_rec_ptr == InvalidXLogRecPtr
			|| entry->input.participant == participant)) return true;
	}
	return false;
}

void
cluster_cold_plan_relmap_invalidate_v1(ClusterColdPlanV1 *plan)
{
	if (plan_valid(plan) && (plan->relmap_count != 0 || plan->relmap_create_count != 0)) {
		plan->relmap_failed = true;
		plan->phase = COLD_PHASE_FAILED;
	}
}

const ClusterColdRelmapInputV1 *
cluster_cold_plan_relmap_captured_v1(const ClusterColdPlanV1 *plan, uint32 participant,
	const ClusterColdRecordV1 *record)
{
	if (!plan_valid(plan) || plan->phase != COLD_PHASE_FEEDING || plan->relmap_failed
		|| participant >= plan->participant_count || record == NULL || record->relmap_image == NULL)
		return NULL;
	for (uint32 i = 0; i < plan->relmap_count; ++i) {
		const ColdRelmapInput *entry = &plan->relmap_inputs[i];
		const ClusterColdRelmapInputV1 *input = &entry->input;
		if (entry->captured && input->participant == participant
			&& cold_relmap_frame_equal(&input->frame, record)
			&& record->relmap_dbid == input->staged.identity.dbid
			&& record->relmap_tsid == (input->staged.identity.shared
				? GLOBALTABLESPACE_OID : DEFAULTTABLESPACE_OID)
			&& memcmp(record->relmap_image, &input->staged.pending, sizeof(RelMapFile)) == 0
			&& (input->frame.info == XLOG_RELMAP_UPDATE_V2
				? cold_relmap_managed_image_matches(input, record->relmap_file_identity, record->relmap_staged)
				: record->relmap_file_identity == NULL && record->relmap_staged == NULL))
			return input;
	}
	return NULL;
}

static int
identity_compare(const RfPageIdentityV1 *left, const RfPageIdentityV1 *right)
{
	int cmp;

#define COLD_CMP_FIELD(field_)                                                                     \
	do {                                                                                           \
		if (left->field_ != right->field_)                                                         \
			return left->field_ < right->field_ ? -1 : 1;                                          \
	} while (0)
	COLD_CMP_FIELD(system_identifier);
	cmp = memcmp(left->storage_uuid, right->storage_uuid, sizeof(left->storage_uuid));
	if (cmp != 0)
		return cmp;
	COLD_CMP_FIELD(locator.spcOid);
	COLD_CMP_FIELD(locator.dbOid);
	COLD_CMP_FIELD(locator.relNumber);
	COLD_CMP_FIELD(forknum);
	COLD_CMP_FIELD(blockno);
	return 0;
#undef COLD_CMP_FIELD
}

static bool
participant_cut_valid(const ClusterColdParticipantV1 *cut)
{
	return cut->thread_id != 0 && cut->reserved_zero == 0 && cut->timeline != 0
		   && cut->owner_incarnation != 0 && cut->physical_lower != InvalidXLogRecPtr
		   && cut->physical_lower <= cut->native_redo && cut->native_redo <= cut->tail_end;
}

static bool
participant_precedes(const ClusterColdParticipantV1 *left, const ClusterColdParticipantV1 *right)
{
	if (left->thread_id != right->thread_id)
		return left->thread_id < right->thread_id;
	return left->owner_incarnation < right->owner_incarnation;
}

ClusterColdDetailV1
cluster_cold_plan_create_v1(const ClusterColdParticipantV1 *participants, uint32 participant_count,
							Size memory_budget, ClusterColdPlanV1 **out_plan)
{
	ClusterColdPlanV1 *plan;
	Size fixed;
	uint32 i;

	if (out_plan == NULL)
		return CLUSTER_COLD_INVALID_ARGUMENT;
	*out_plan = NULL;
	if (participants == NULL || participant_count == 0
		|| participant_count > CLUSTER_COLD_MAX_PARTICIPANTS)
		return CLUSTER_COLD_INVALID_ARGUMENT;
	for (i = 0; i < participant_count; i++) {
		uint32 j;

		if (!participant_cut_valid(&participants[i]))
			return CLUSTER_COLD_PARTICIPANT_INVALID;
		for (j = 0; j < i; j++)
			if (participants[j].thread_id == participants[i].thread_id
				&& participants[j].owner_incarnation == participants[i].owner_incarnation)
				return CLUSTER_COLD_PARTICIPANT_INVALID;
	}
	fixed = sizeof(*plan) + (Size)participant_count * (sizeof(ColdParticipant) + sizeof(uint32));
	if (fixed > memory_budget)
		return CLUSTER_COLD_CAPACITY;
	plan = (ClusterColdPlanV1 *)cold_alloc0(sizeof(*plan));
	if (plan == NULL)
		return CLUSTER_COLD_OOM;
	plan->participants
		= (ColdParticipant *)cold_alloc0((Size)participant_count * sizeof(ColdParticipant));
	plan->canonical = (uint32 *)cold_alloc0((Size)participant_count * sizeof(uint32));
	if (plan->participants == NULL || plan->canonical == NULL) {
		if (plan->participants != NULL)
			cold_free(plan->participants);
		if (plan->canonical != NULL)
			cold_free(plan->canonical);
		cold_free(plan);
		return CLUSTER_COLD_OOM;
	}
	/* Canonical (thread, owner incarnation) order by stable insertion. */
	for (i = 0; i < participant_count; i++) {
		uint32 at = i;

		while (at > 0 && participant_precedes(&participants[i], &plan->participants[at - 1].cut)) {
			plan->participants[at] = plan->participants[at - 1];
			at--;
		}
		plan->participants[at].cut = participants[i];
		plan->participants[at].input_index = i;
	}
	for (i = 0; i < participant_count; i++)
		plan->canonical[plan->participants[i].input_index] = i;
	plan->magic = CLUSTER_COLD_PLAN_MAGIC;
	plan->phase = COLD_PHASE_FEEDING;
	plan->participant_count = participant_count;
	plan->memory_budget = memory_budget;
	plan->memory_used = fixed;
	*out_plan = plan;
	return CLUSTER_COLD_OK;
}

static bool
page_identity_valid(const RfPageIdentityV1 *page)
{
	return page->system_identifier != 0 && bytes_nonzero(page->storage_uuid, 16)
		   && page->locator.relNumber != InvalidRelFileNumber && page->blockno != InvalidBlockNumber
		   && page->reserved_zero == 0
		   && (page->forknum == MAIN_FORKNUM || page->forknum == VISIBILITYMAP_FORKNUM
			   || page->forknum == INIT_FORKNUM);
}

static bool
anchor_flags_valid(uint16 flags)
{
	return flags == (RF_PAGE_EDGE_FULL_IMAGE_APPLY | RF_PAGE_EDGE_FULL_COVERAGE)
		   || flags == (RF_PAGE_EDGE_WILL_INIT | RF_PAGE_EDGE_FULL_COVERAGE)
		   || flags
				  == (RF_PAGE_EDGE_FULL_IMAGE_APPLY | RF_PAGE_EDGE_WILL_INIT
					  | RF_PAGE_EDGE_FULL_COVERAGE);
}

/* Same closed shape the WAL decoder enforces for an ordinary component. */
static bool
component_shape_valid(const ClusterColdComponentV1 *component)
{
	static const uint8 zero[16] = { 0 };

	if (component->page_class != RF_PAGE_CLASS_ORDINARY
		|| component->result_kind != RF_PAGE_STATE_PRESENT || component->block_id > XLR_MAX_BLOCK_ID
		|| !page_identity_valid(&component->page) || !version_present(&component->result)
		|| (component->edge_flags != 0 && !anchor_flags_valid(component->edge_flags)))
		return false;
	switch (component->before_kind) {
	case RF_PAGE_STATE_PRESENT:
		return version_present(&component->before)
			   && incarnation_equal(&component->before, &component->result)
			   && !version_equal(&component->before, &component->result);
	case RF_PAGE_STATE_UNFORMATTED:
		return component->before.mutation_token == 0
			   && incarnation_equal(&component->before, &component->result)
			   && component->edge_flags != 0;
	case RF_PAGE_STATE_ABSENT:
		return component->before.mutation_token == 0
			   && memcmp(component->before.segment_incarnation, zero, 16) == 0
			   && component->edge_flags != 0;
	default:
		return false;
	}
}

static ClusterColdDetailV1
components_validate(ClusterColdPlanV1 *plan, const ClusterColdRecordV1 *record)
{
	uint16 i;

	for (i = 0; i < record->component_count; i++) {
		const ClusterColdComponentV1 *component = &record->components[i];
		uint16 j;

		if (!component_shape_valid(component))
			return CLUSTER_COLD_COMPONENT_INVALID;
		for (j = 0; j < i; j++)
			if (record->components[j].block_id == component->block_id
				|| identity_compare(&record->components[j].page, &component->page) == 0)
				return CLUSTER_COLD_COMPONENT_INVALID;
		if (!plan->namespace_known) {
			plan->system_identifier = component->page.system_identifier;
			memcpy(plan->storage_uuid, component->page.storage_uuid, 16);
			plan->namespace_known = true;
		} else if (component->page.system_identifier != plan->system_identifier
				   || memcmp(component->page.storage_uuid, plan->storage_uuid, 16) != 0)
			return CLUSTER_COLD_COMPONENT_INVALID;
	}
	return CLUSTER_COLD_OK;
}

static ClusterColdDetailV1
record_cursor_check(const ColdParticipant *participant, const ClusterColdRecordV1 *record)
{
	const ClusterColdParticipantV1 *cut = &participant->cut;

	if (record->read_rec_ptr >= record->end_rec_ptr || record->read_rec_ptr < cut->physical_lower
		|| record->end_rec_ptr > cut->tail_end)
		return CLUSTER_COLD_SOURCE_GAP;
	/* Contiguity: each record names its predecessor (xl_prev), so a record
	 * skipped by the feeder cannot hide behind a monotonic LSN. */
	if (!participant->seen ? record->read_rec_ptr != cut->physical_lower
						   : record->read_rec_ptr < participant->last_end
								 || record->prev_rec_ptr != participant->last_read)
		return CLUSTER_COLD_SOURCE_GAP;
	/* History ends at the native redo start; nothing may span it. */
	if (record->read_rec_ptr < cut->native_redo && record->end_rec_ptr > cut->native_redo)
		return CLUSTER_COLD_SOURCE_GAP;
	return CLUSTER_COLD_OK;
}

static ClusterColdDetailV1
record_store(ClusterColdPlanV1 *plan, uint32 canonical, const ClusterColdRecordV1 *record)
{
	uint32 segments[CLUSTER_COLD_MAX_COMPONENTS];
	ColdRecord *stored;
	ClusterColdDetailV1 detail;
	uint16 i;

	if (plan->record_count == UINT32_MAX
		|| (uint64)plan->component_count + record->component_count > UINT32_MAX)
		return CLUSTER_COLD_CAPACITY;
	detail = cold_plan_chunk_reserve(plan, (void ***)&plan->record_chunks,
									 &plan->record_chunk_count, &plan->record_chunk_capacity,
									 (uint64)plan->record_count + 1, sizeof(ColdRecord));
	if (detail == CLUSTER_COLD_OK)
		detail = cold_plan_chunk_reserve(
			plan, (void ***)&plan->component_chunks, &plan->component_chunk_count,
			&plan->component_chunk_capacity,
			(uint64)plan->component_count + record->component_count, sizeof(ColdComponent));
	/* Intern every page before storing anything; the incarnation of the
	 * before-state equals the result's unless it is ABSENT (validated). */
	for (i = 0; i < record->component_count && detail == CLUSTER_COLD_OK; i++) {
		const ClusterColdComponentV1 *source = &record->components[i];
		ColdRelation relation;
		ColdSegment segment;

		memset(&relation, 0, sizeof(relation));
		relation.locator = source->page.locator;
		relation.forknum = source->page.forknum;
		memset(&segment, 0, sizeof(segment));
		detail = cold_plan_intern(plan, &plan->relations, &relation, sizeof(relation),
								  &segment.relation);
		memcpy(segment.incarnation, source->result.segment_incarnation, 16);
		if (detail == CLUSTER_COLD_OK)
			detail
				= cold_plan_intern(plan, &plan->segments, &segment, sizeof(segment), &segments[i]);
	}
	if (detail != CLUSTER_COLD_OK)
		return detail;
	stored = cold_record(plan, plan->record_count);
	memset(stored, 0, sizeof(*stored));
	stored->read_rec_ptr = record->read_rec_ptr;
	stored->end_rec_ptr = record->end_rec_ptr;
	stored->scn = record->scn;
	stored->record_crc = record->record_crc;
	stored->source_xid = record->source_xid;
	stored->source_top_xid = record->source_top_xid;
	stored->participant = (uint8)canonical;
	stored->first_component = plan->component_count;
	stored->component_count = (uint8)record->component_count;
	stored->rmid = record->rmid;
	stored->info = record->info;
	if (record->end_rec_ptr <= plan->participants[canonical].cut.native_redo)
		stored->flags |= COLD_RECORD_HISTORY;
	for (i = 0; i < record->component_count; i++) {
		const ClusterColdComponentV1 *source = &record->components[i];
		ColdComponent *component = cold_component(plan, plan->component_count + i);

		memset(component, 0, sizeof(*component));
		component->before_token = source->before.mutation_token;
		component->result_token = source->result.mutation_token;
		component->segment = segments[i];
		component->blockno = source->page.blockno;
		component->record = plan->record_count;
		component->link = CLUSTER_COLD_NO_INDEX;
		component->edge_flags = source->edge_flags;
		component->block_id = source->block_id;
		component->before_kind = source->before_kind;
	}
	plan->component_count += record->component_count;
	plan->record_count++;
	return CLUSTER_COLD_OK;
}

/* Shape of one SPACE effect; the SPACE owner validates the payload itself. */
static bool
space_op_valid(const ClusterColdSpaceOpV1 *op)
{
	static const uint8 zero[3] = { 0 };
	bool before = bytes_nonzero(op->before_incarnation, 16);
	bool result = bytes_nonzero(op->result_incarnation, 16);

	if (memcmp(op->reserved_zero, zero, sizeof(zero)) != 0 || op->payload == NULL
		|| op->payload_length == 0 || op->locator.relNumber == InvalidRelFileNumber)
		return false;
	switch (op->kind) {
	case CLUSTER_COLD_SPACE_CREATE:
	case CLUSTER_COLD_SPACE_ADVANCE:
		return !before && result;
	case CLUSTER_COLD_SPACE_TRUNCATE:
		return before && result && memcmp(op->before_incarnation, op->result_incarnation, 16) != 0;
	case CLUSTER_COLD_SPACE_DROP:
		return before && !result;
	default:
		return false;
	}
}

/* A CREATE, TRUNCATE or ADVANCE stands alone; only a commit or abort drops
 * several relations at once. */
static bool
space_ops_valid(const ClusterColdRecordV1 *record)
{
	uint32 i;

	for (i = 0; i < record->space_count; i++) {
		const ClusterColdSpaceOpV1 *op = &record->space_ops[i];

		if (!space_op_valid(op) || (record->space_count > 1 && op->kind != CLUSTER_COLD_SPACE_DROP))
			return false;
	}
	return true;
}

/* History keeps the structural effects, without payload. */
static bool
space_op_kept(const ClusterColdSpaceOpV1 *op, bool history)
{
	return !history || op->kind != CLUSTER_COLD_SPACE_ADVANCE;
}

static ClusterColdDetailV1
space_record_store(ClusterColdPlanV1 *plan, uint32 canonical, const ClusterColdRecordV1 *record)
{
	bool history = record->end_rec_ptr <= plan->participants[canonical].cut.native_redo;
	uint32 kept = 0;
	uint8 *packed = NULL;
	ColdRecord *stored;
	ClusterColdDetailV1 detail;
	uint32 i;

	for (i = 0; i < record->space_count; i++)
		kept += space_op_kept(&record->space_ops[i], history) ? 1 : 0;
	if (kept == 0)
		return CLUSTER_COLD_OK;
	if (plan->record_count == UINT32_MAX || (uint64)plan->space_count + kept > UINT32_MAX)
		return CLUSTER_COLD_CAPACITY;
	detail = cold_plan_chunk_reserve(plan, (void ***)&plan->record_chunks,
									 &plan->record_chunk_count, &plan->record_chunk_capacity,
									 (uint64)plan->record_count + 1, sizeof(ColdRecord));
	if (detail == CLUSTER_COLD_OK)
		detail = cold_plan_chunk_reserve(plan, (void ***)&plan->space_chunks,
										 &plan->space_chunk_count, &plan->space_chunk_capacity,
										 (uint64)plan->space_count + kept, sizeof(ColdSpaceOp));
	if (detail != CLUSTER_COLD_OK)
		return detail;
	/* The native decoder supplies one fixed-size tombstone per target. Keep
	 * its original order and total allocation charge when packing that group.
	 * History has no replay payload, including at an old DROP. */
	if (!history && record->space_count > 1 && record->rmid == RM_XACT_ID
		&& (record->info & XLOG_XACT_OPMASK) == XLOG_XACT_COMMIT
		&& (record->info & XLR_INFO_MASK) == XLR_SPECIAL_REL_UPDATE) {
		Size bytes;

		if (record->space_count > MaxAllocSize / CLUSTER_SPACE_STRUCTURE_WAL_BYTES)
			return CLUSTER_COLD_CAPACITY;
		bytes = (Size)record->space_count * CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
		for (i = 0; i < record->space_count; i++)
			if (record->space_ops[i].kind != CLUSTER_COLD_SPACE_DROP
				|| record->space_ops[i].payload_length != CLUSTER_SPACE_STRUCTURE_WAL_BYTES)
				return CLUSTER_COLD_SPACE_INVALID;
		if (!cold_plan_reserve(plan, bytes))
			return CLUSTER_COLD_CAPACITY;
		packed = cold_alloc0(bytes);
		if (packed == NULL) {
			cold_plan_release(plan, bytes);
			return CLUSTER_COLD_OOM;
		}
	}
	stored = cold_record(plan, plan->record_count);
	memset(stored, 0, sizeof(*stored));
	stored->read_rec_ptr = record->read_rec_ptr;
	stored->end_rec_ptr = record->end_rec_ptr;
	stored->scn = record->scn;
	stored->record_crc = record->record_crc;
	stored->source_xid = record->source_xid;
	stored->source_top_xid = record->source_top_xid;
	stored->participant = (uint8)canonical;
	stored->first_component = plan->space_count;
	stored->rmid = record->rmid;
	stored->info = record->info;
	stored->flags = COLD_RECORD_SPACE | (history ? COLD_RECORD_HISTORY : 0);
	/* Only an ADVANCE waits for the end of replay. */
	if (!history && record->space_ops[0].kind != CLUSTER_COLD_SPACE_ADVANCE)
		stored->flags |= COLD_RECORD_SPACE_STEP;
	for (i = 0; i < record->space_count; i++) {
		const ClusterColdSpaceOpV1 *source = &record->space_ops[i];
		ColdSpaceOp *op;

		if (!space_op_kept(source, history))
			continue;
		op = cold_space_op(plan, plan->space_count);
		memset(op, 0, sizeof(*op));
		if (packed != NULL) {
			op->payload = packed + (Size)i * CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
			op->payload_length = source->payload_length;
			memcpy(op->payload, source->payload, source->payload_length);
			op->record_drop_count = record->space_count;
		} else if (!history) {
			if (!cold_plan_reserve(plan, source->payload_length))
				return CLUSTER_COLD_CAPACITY;
			op->payload = cold_alloc0(source->payload_length);
			if (op->payload == NULL) {
				cold_plan_release(plan, source->payload_length);
				return CLUSTER_COLD_OOM;
			}
			memcpy(op->payload, source->payload, source->payload_length);
			op->payload_length = source->payload_length;
		}
		op->record = plan->record_count;
		op->locator = source->locator;
		op->nblocks = source->nblocks;
		op->kind = source->kind;
		memcpy(op->before, source->before_incarnation, 16);
		memcpy(op->result, source->result_incarnation, 16);
		op->relation = CLUSTER_COLD_NO_INDEX;
		op->input = CLUSTER_COLD_NO_INDEX;
		plan->space_count++;
	}
	plan->record_count++;
	return CLUSTER_COLD_OK;
}

/* Planning keeps either every SPACE effect, or none for a lone historical
 * ADVANCE. Reuse its frames; cursor-only and omitted ADVANCE inputs need only
 * their metadata. Both stores share the original planner budget. */
static ClusterColdDetailV1
input_frame_store(ClusterColdPlanV1 *plan, uint32 participant, const ClusterColdRecordV1 *record,
				  uint32 previous_records)
{
	bool planning_record = plan->record_count != previous_records;
	ClusterColdDetailV1 detail;
	ColdInputFrameRef *ref;
	uint32 index = plan->input_frame_count;

	detail = cold_plan_chunk_reserve(
		plan, (void ***)&plan->input_frame_chunks, &plan->input_frame_chunk_count,
		&plan->input_frame_chunk_capacity, (uint64)index + 1, sizeof(ColdInputFrameRef));
	if (detail != CLUSTER_COLD_OK)
		return detail;
	if (!planning_record) {
		ClusterColdRecordFrameV1 *frame;
		uint32 omitted = plan->omitted_frame_count;

		detail = cold_plan_chunk_reserve(plan, (void ***)&plan->omitted_frame_chunks,
										 &plan->omitted_frame_chunk_count,
										 &plan->omitted_frame_chunk_capacity, (uint64)omitted + 1,
										 sizeof(ClusterColdRecordFrameV1));
		if (detail != CLUSTER_COLD_OK)
			return detail;
		frame = &plan->omitted_frame_chunks[omitted >> COLD_CHUNK_SHIFT][omitted & COLD_CHUNK_MASK];
		memset(frame, 0, sizeof(*frame));
		frame->read_rec_ptr = record->read_rec_ptr;
		frame->end_rec_ptr = record->end_rec_ptr;
		frame->record_crc = record->record_crc;
		frame->participant = participant;
		frame->source_xid = record->source_xid;
		frame->source_top_xid = record->source_top_xid;
		frame->page_components = record->component_count;
		frame->space_effects = record->space_count;
		frame->rmid = record->rmid;
		frame->info = record->info;
		frame->history = record->end_rec_ptr
						 <= plan->participants[plan->canonical[participant]].cut.native_redo;
		plan->omitted_frame_count++;
	}
	ref = &plan->input_frame_chunks[index >> COLD_CHUNK_SHIFT][index & COLD_CHUNK_MASK];
	ref->index = planning_record ? previous_records : plan->omitted_frame_count - 1;
	ref->planning_record = planning_record;
	plan->input_frame_count++;
	return CLUSTER_COLD_OK;
}

ClusterColdDetailV1
cluster_cold_plan_feed_v1(ClusterColdPlanV1 *plan, uint32 participant,
						  const ClusterColdRecordV1 *record)
{
	ColdParticipant *owner;
	ClusterColdDetailV1 detail;

	if (!plan_valid(plan))
		return CLUSTER_COLD_INVALID_ARGUMENT;
	if (plan->phase != COLD_PHASE_FEEDING)
		return CLUSTER_COLD_STATE;
	if (record == NULL || participant >= plan->participant_count
		|| record->component_count > CLUSTER_COLD_MAX_COMPONENTS
		|| (record->component_count != 0 && record->components == NULL)
		|| (record->space_count != 0 && record->space_ops == NULL)
		|| (record->record_flags & ~CLUSTER_COLD_RECORD_KNOWN_FLAGS) != 0
		|| record->reserved_zero != 0)
		detail = CLUSTER_COLD_INVALID_ARGUMENT;
	else if (record->space_count != 0 && record->component_count != 0)
		detail = CLUSTER_COLD_COMPONENT_INVALID;
	else {
		uint32 previous_records = plan->record_count;
		uint32 relmap = CLUSTER_COLD_NO_INDEX;

		owner = &plan->participants[plan->canonical[participant]];
		detail = record_cursor_check(owner, record);
		if (detail == CLUSTER_COLD_OK && record->rmid == RM_RELMAP_ID
			&& record->end_rec_ptr > owner->cut.native_redo)
			relmap = record->info == XLOG_RELMAP_CREATE_V1
				? relmap_create_capture(plan, participant, record)
				: relmap_capture(plan, participant, record);
		/* C0 names a separate target. The writer's checkpoint is not
		 * target coverage, including an entirely historical source. */
		if (detail == CLUSTER_COLD_OK && record->rmid == RM_CLUSTER_UNDO_ID
			&& record->info == XLOG_UNDO_RECOVERY_TT_ABORT
			&& record->end_rec_ptr <= owner->cut.native_redo)
			detail = CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
		/* A durable lifecycle change before native redo is history; after
		 * it, its order against other generations needs its own owner. */
		if (detail == CLUSTER_COLD_OK
			&& ((record->record_flags & CLUSTER_COLD_RECORD_UNSUPPORTED) != 0
				|| ((record->record_flags & CLUSTER_COLD_RECORD_STRUCTURAL) != 0
					&& record->end_rec_ptr > owner->cut.native_redo
					&& relmap == CLUSTER_COLD_NO_INDEX)))
			detail = CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
		/* A side effect without a cold owner is never replayed as a no-op. */
		if (detail == CLUSTER_COLD_OK
			&& (record->record_flags & CLUSTER_COLD_RECORD_SIDE_UNOWNED) != 0
			&& relmap == CLUSTER_COLD_NO_INDEX
			&& record->end_rec_ptr > owner->cut.native_redo)
			detail = CLUSTER_COLD_SIDE_OWNER_MISSING;
		/* Every JOIN, including retained history, must agree before any
		 * source can replay. No numeric epoch selection or SCN ordering can
		 * make incompatible activations commute. Other families carry none. */
		if (detail == CLUSTER_COLD_OK) {
			if (record->rmid == RM_CLUSTER_XID_STRIPE_ID
				&& record->info == XLOG_CLUSTER_XID_STRIPE_JOIN) {
				if (record->stripe_floor_full == 0 || record->stripe_epoch == 0
					|| record->component_count != 0 || record->space_count != 0
					|| (record->record_flags != 0
						&& record->record_flags != CLUSTER_COLD_RECORD_FOREIGN_SIDE)
					|| (plan->stripe_floor_full != 0
						&& (record->stripe_floor_full != plan->stripe_floor_full
							|| record->stripe_epoch != plan->stripe_epoch)))
					detail = CLUSTER_COLD_COMPONENT_INVALID;
				else {
					plan->stripe_floor_full = record->stripe_floor_full;
					plan->stripe_epoch = record->stripe_epoch;
				}
			} else if (record->stripe_floor_full != 0 || record->stripe_epoch != 0)
				detail = CLUSTER_COLD_COMPONENT_INVALID;
		}
		if (detail == CLUSTER_COLD_OK)
			detail = components_validate(plan, record);
		if (detail == CLUSTER_COLD_OK && !space_ops_valid(record))
			detail = CLUSTER_COLD_SPACE_INVALID;
		if (detail == CLUSTER_COLD_OK && record->space_count != 0)
			detail = space_record_store(plan, plan->canonical[participant], record);
		if (detail == CLUSTER_COLD_OK
			&& (record->component_count != 0 || relmap != CLUSTER_COLD_NO_INDEX))
			detail = record_store(plan, plan->canonical[participant], record);
		if (detail == CLUSTER_COLD_OK && relmap != CLUSTER_COLD_NO_INDEX) {
			ColdRecord *stored = cold_record(plan, previous_records);
			stored->flags |= COLD_RECORD_RELMAP;
			if (record->info == XLOG_RELMAP_CREATE_V1) stored->flags |= COLD_RECORD_RELMAP_CREATE;
			stored->first_component = relmap;
		}
		if (detail == CLUSTER_COLD_OK)
			detail = input_frame_store(plan, participant, record, previous_records);
		if (detail == CLUSTER_COLD_OK) {
			owner->seen = true;
			owner->last_read = record->read_rec_ptr;
			owner->last_end = record->end_rec_ptr;
			if (record->end_rec_ptr > owner->cut.native_redo)
				owner->replay_records++;
			plan->max_scn = Max(plan->max_scn, record->scn);
		}
	}
	if (detail != CLUSTER_COLD_OK)
		plan->phase = COLD_PHASE_FAILED;
	return detail;
}

/* Expected state of an applied component (see COLD_STATE_*). */
static void
component_expected(const ClusterColdPlanV1 *plan, const ColdComponent *component,
				   ClusterColdBlockStepV1 *block)
{
	const ColdComponent *source;
	uint8 kind;

	/* The block is applied while the SPACE identity carries this component's
	 * incarnation (a TRUNCATE rebases the predecessor's token into it). */
	if ((component->state & COLD_STATE_FIRST_APPLY) == 0) {
		block->expected_kind = CLUSTER_COLD_DATA_PRESENT;
		block->expected_before = cold_plan_component_before(plan, component);
		return;
	}
	if ((component->state & COLD_STATE_EXACT) == 0) {
		block->expected_kind = CLUSTER_COLD_DATA_INVALID;
		return;
	}
	kind = (component->state >> COLD_STATE_DATA_KIND_SHIFT) & COLD_STATE_DATA_KIND_MASK;
	/*
	 * A block DATA did not have yet can exist as a zero page by the time its
	 * anchor applies: redo of a later block extends the relation over it.
	 * The anchor replaces the whole page, so any content is expected.
	 */
	if (kind == CLUSTER_COLD_DATA_ABSENT) {
		Assert(component->verdict != CLUSTER_COLD_BLOCK_APPLY_DELTA);
		block->expected_kind = CLUSTER_COLD_DATA_INVALID;
		return;
	}
	source = cold_component(plan, component->link);
	block->expected_kind = kind;
	if (kind == CLUSTER_COLD_DATA_PRESENT || kind == CLUSTER_COLD_DATA_UNFORMATTED)
		memcpy(block->expected_before.segment_incarnation,
			   cold_segment(plan, component->segment)->incarnation,
			   sizeof(block->expected_before.segment_incarnation));
	if (kind == CLUSTER_COLD_DATA_PRESENT)
		block->expected_before.mutation_token = (component->state & COLD_STATE_DATA_BEFORE) != 0
													? source->before_token
													: source->result_token;
}

uint32
cluster_cold_plan_step_count_v1(const ClusterColdPlanV1 *plan)
{
	return plan_valid(plan) && plan->phase == COLD_PHASE_SEALED ? plan->schedule_count : 0;
}

bool
cluster_cold_plan_step_v1(const ClusterColdPlanV1 *plan, uint32 index, ClusterColdStepV1 *out)
{
	const ColdRecord *record;
	bool any_skip = false;
	bool any_apply = false;
	uint16 i;

	if (out == NULL || !plan_valid(plan) || plan->phase != COLD_PHASE_SEALED
		|| index >= plan->schedule_count)
		return false;
	record = cold_record(plan, plan->schedule[index]);
	memset(out, 0, sizeof(*out));
	out->step_index = index;
	out->participant = plan->participants[record->participant].input_index;
	out->read_rec_ptr = record->read_rec_ptr;
	out->end_rec_ptr = record->end_rec_ptr;
	out->record_crc = record->record_crc;
	out->rmid = record->rmid;
	out->info = record->info;
	if ((record->flags & COLD_RECORD_RELMAP) != 0) {
		out->step_kind = CLUSTER_COLD_STEP_RELMAP;
		return true;
	}
	if ((record->flags & COLD_RECORD_SPACE) != 0) {
		const ColdSpaceOp *op = cold_space_op(plan, record->first_component);

		out->step_kind = CLUSTER_COLD_STEP_SPACE;
		out->space_kind = op->kind;
		out->space_count = cold_record_space_count(plan, plan->schedule[index]);
		out->space_relation = op->relation;
		out->space_input = op->input;
		return true;
	}
	for (i = 0; i < record->component_count; i++) {
		const ColdComponent *component = cold_component(plan, record->first_component + i);
		ClusterColdBlockStepV1 *block = &out->blocks[component->block_id];

		/* Every component of a scheduled record has a verdict; anything else
		 * is a planner bug and must not reach replay as "no action". */
		if (component->verdict == CLUSTER_COLD_BLOCK_NONE) {
			memset(out, 0, sizeof(*out));
			return false;
		}
		block->verdict = component->verdict;
		block->result = cold_plan_component_result(plan, component);
		if (component->verdict == CLUSTER_COLD_BLOCK_SKIP)
			any_skip = true;
		else {
			component_expected(plan, component, block);
			any_apply = true;
		}
	}
	out->all_skip = any_skip && !any_apply;
	out->mixed = any_skip && any_apply;
	return true;
}

bool
cluster_cold_plan_step_space_v1(const ClusterColdPlanV1 *plan, uint32 index, uint32 effect,
								uint32 *relation, uint32 *input)
{
	const ColdRecord *record;
	const ColdSpaceOp *op;

	if (!plan_valid(plan) || plan->phase != COLD_PHASE_SEALED || relation == NULL || input == NULL
		|| index >= plan->schedule_count)
		return false;
	record = cold_record(plan, plan->schedule[index]);
	if ((record->flags & COLD_RECORD_SPACE) == 0
		|| effect >= cold_record_space_count(plan, plan->schedule[index]))
		return false;
	op = cold_space_op(plan, record->first_component + effect);
	*relation = op->relation;
	*input = op->input;
	return true;
}

ClusterColdDetailV1
cluster_cold_plan_set_space_check_v1(ClusterColdPlanV1 *plan, ClusterColdSpaceCheckV1 check,
									 void *arg)
{
	if (!plan_valid(plan) || check == NULL)
		return CLUSTER_COLD_INVALID_ARGUMENT;
	if (plan->phase != COLD_PHASE_FEEDING)
		return CLUSTER_COLD_STATE;
	plan->space_check = check;
	plan->space_check_arg = arg;
	return CLUSTER_COLD_OK;
}

uint32
cluster_cold_plan_space_relation_count_v1(const ClusterColdPlanV1 *plan)
{
	return plan_valid(plan) && plan->phase == COLD_PHASE_SEALED ? plan->space_relation_count : 0;
}

bool
cluster_cold_plan_space_relation_v1(const ClusterColdPlanV1 *plan, uint32 index,
									RelFileLocator *locator, uint32 *input_count)
{
	uint32 first;

	if (!plan_valid(plan) || plan->phase != COLD_PHASE_SEALED || locator == NULL
		|| input_count == NULL || index >= plan->space_relation_count)
		return false;
	first = plan->space_relation_start[index];
	*locator = cold_space_op(plan, plan->space_inputs[first])->locator;
	*input_count = plan->space_relation_start[index + 1] - first;
	return true;
}

bool
cluster_cold_plan_space_input_v1(const ClusterColdPlanV1 *plan, uint32 relation, uint32 input,
								 ClusterColdSpaceInputV1 *out)
{
	const ColdSpaceOp *op;
	uint32 at;

	if (!plan_valid(plan) || plan->phase != COLD_PHASE_SEALED || out == NULL
		|| relation >= plan->space_relation_count)
		return false;
	at = plan->space_relation_start[relation] + input;
	if (input >= plan->space_relation_start[relation + 1] - plan->space_relation_start[relation])
		return false;
	op = cold_space_op(plan, plan->space_inputs[at]);
	cold_space_input_of(plan, op, out);
	return true;
}

uint32
cluster_cold_plan_participant_count_v1(const ClusterColdPlanV1 *plan)
{
	return plan_valid(plan) && plan->phase == COLD_PHASE_SEALED ? plan->participant_count : 0;
}

bool
cluster_cold_plan_participant_matches_v1(const ClusterColdPlanV1 *plan, uint32 participant,
										 const ClusterColdParticipantV1 *cut)
{
	const ClusterColdParticipantV1 *expected;

	if (!plan_valid(plan) || plan->phase != COLD_PHASE_SEALED || cut == NULL
		|| participant >= plan->participant_count)
		return false;
	/* canonical[] maps create()'s caller order to our immutable sorted copy. */
	expected = &plan->participants[plan->canonical[participant]].cut;
	return cut->thread_id == expected->thread_id && cut->reserved_zero == 0
		   && cut->timeline == expected->timeline
		   && cut->owner_incarnation == expected->owner_incarnation
		   && cut->physical_lower == expected->physical_lower
		   && cut->native_redo == expected->native_redo && cut->tail_end == expected->tail_end;
}

bool
cluster_cold_plan_record_frame_count_v1(const ClusterColdPlanV1 *plan, uint32 *out_count)
{
	if (out_count == NULL)
		return false;
	*out_count = 0;
	if (!plan_valid(plan) || plan->phase != COLD_PHASE_SEALED)
		return false;
	*out_count = plan->record_count;
	return true;
}

bool
cluster_cold_plan_record_frame_v1(const ClusterColdPlanV1 *plan, uint32 index,
								  ClusterColdRecordFrameV1 *out)
{
	const ColdRecord *record;

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (!plan_valid(plan) || plan->phase != COLD_PHASE_SEALED || index >= plan->record_count)
		return false;
	record = cold_record(plan, index);
	out->read_rec_ptr = record->read_rec_ptr;
	out->end_rec_ptr = record->end_rec_ptr;
	out->record_crc = record->record_crc;
	out->participant = plan->participants[record->participant].input_index;
	out->source_xid = record->source_xid;
	out->source_top_xid = record->source_top_xid;
	if ((record->flags & COLD_RECORD_SPACE) != 0)
		out->space_effects = cold_record_space_count(plan, index);
	else
		out->page_components = record->component_count;
	out->rmid = record->rmid;
	out->info = record->info;
	out->history = (record->flags & COLD_RECORD_HISTORY) != 0;
	return true;
}

bool
cluster_cold_plan_input_frame_count_v1(const ClusterColdPlanV1 *plan, uint32 *out_count)
{
	if (out_count == NULL)
		return false;
	*out_count = 0;
	if (!plan_valid(plan) || plan->phase != COLD_PHASE_SEALED)
		return false;
	*out_count = plan->input_frame_count;
	return true;
}

bool
cluster_cold_plan_input_frame_v1(const ClusterColdPlanV1 *plan, uint32 index,
								 ClusterColdRecordFrameV1 *out)
{
	const ColdInputFrameRef *ref;

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (!plan_valid(plan) || plan->phase != COLD_PHASE_SEALED || index >= plan->input_frame_count)
		return false;
	ref = &plan->input_frame_chunks[index >> COLD_CHUNK_SHIFT][index & COLD_CHUNK_MASK];
	if (ref->planning_record)
		return cluster_cold_plan_record_frame_v1(plan, ref->index, out);
	if (ref->index >= plan->omitted_frame_count)
		return false;
	*out = plan->omitted_frame_chunks[ref->index >> COLD_CHUNK_SHIFT][ref->index & COLD_CHUNK_MASK];
	return true;
}

uint64
cluster_cold_plan_replay_record_count_v1(const ClusterColdPlanV1 *plan, uint32 participant)
{
	if (!plan_valid(plan) || participant >= plan->participant_count)
		return 0;
	return plan->participants[plan->canonical[participant]].replay_records;
}

uint64
cluster_cold_plan_max_scn_v1(const ClusterColdPlanV1 *plan)
{
	return plan_valid(plan) ? plan->max_scn : 0;
}

bool
cluster_cold_plan_relmap_recovery_held_v1(const ClusterColdPlanV1 *plan)
{
	return plan_valid(plan) && plan->relmap_recovery != NULL
		&& plan->relmap_recovery->count != 0 && !plan->relmap_recovery->transferred;
}

void
cluster_cold_plan_destroy_v1(ClusterColdPlanV1 **plan_address)
{
	ClusterColdPlanV1 *plan;
	uint32 i;

	if (plan_address == NULL || *plan_address == NULL)
		return;
	plan = *plan_address;
	if (plan->magic != CLUSTER_COLD_PLAN_MAGIC)
		return;
	cold_relmap_terminal_cleanup(plan);
	cold_relmap_create_cleanup(plan);
	/* Untransferred recovery debt outlives failed cleanup. */
	if (plan->relmap_recovery != NULL && plan->relmap_recovery->count != 0
		&& !plan->relmap_recovery->transferred)
		return;
	if (plan->relmap_recovery != NULL) {
		ClusterRelmapRecoverySegment *segment = plan->relmap_recovery->segments;
		while (segment != NULL) {
			ClusterRelmapRecoverySegment *next = segment->next;
			cold_free(segment);
			segment = next;
		}
		cold_free(plan->relmap_recovery);
	}
	plan->magic = 0;
	if (plan->schedule != NULL)
		cold_free(plan->schedule);
	for (i = 0; i < plan->component_chunk_count; i++)
		cold_free(plan->component_chunks[i]);
	if (plan->component_chunks != NULL)
		cold_free(plan->component_chunks);
	for (i = 0; i < plan->space_count; i++) {
		ColdSpaceOp *op = cold_space_op(plan, i);
		if (op->payload != NULL && (op->record_drop_count == 0
			|| i == cold_record(plan, op->record)->first_component))
			cold_free(op->payload);
	}
	for (i = 0; i < plan->space_chunk_count; i++)
		cold_free(plan->space_chunks[i]);
	if (plan->space_chunks != NULL)
		cold_free(plan->space_chunks);
	cold_plan_space_release(plan);
	if (plan->space_inputs != NULL)
		cold_free(plan->space_inputs);
	if (plan->space_relation_start != NULL)
		cold_free(plan->space_relation_start);
	for (i = 0; i < plan->record_chunk_count; i++)
		cold_free(plan->record_chunks[i]);
	if (plan->record_chunks != NULL)
		cold_free(plan->record_chunks);
	for (i = 0; i < plan->input_frame_chunk_count; i++)
		cold_free(plan->input_frame_chunks[i]);
	if (plan->input_frame_chunks != NULL)
		cold_free(plan->input_frame_chunks);
	for (i = 0; i < plan->omitted_frame_chunk_count; i++)
		cold_free(plan->omitted_frame_chunks[i]);
	if (plan->omitted_frame_chunks != NULL)
		cold_free(plan->omitted_frame_chunks);
	cold_plan_intern_free(&plan->relations);
	cold_plan_intern_free(&plan->segments);
	if (plan->relmap_inputs != NULL)
		cold_free(plan->relmap_inputs);
	while (plan->relmap_creates != NULL) {
		ColdRelmapCreateChunk *next = plan->relmap_creates->next;
		cold_free(plan->relmap_creates);
		plan->relmap_creates = next;
	}
	cold_free(plan->canonical);
	cold_free(plan->participants);
	cold_free(plan);
	*plan_address = NULL;
}

#endif /* USE_PGRAC_CLUSTER */

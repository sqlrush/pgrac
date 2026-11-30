/*-------------------------------------------------------------------------
 *
 * cluster_cold_recovery_space.c
 *	  Pass-2 SPACE installs of typed cold-crash replay.
 *
 *	  A relation's SPACE inputs were proven and ordered by the SPACE owner
 *	  in pass 1.  Pass 2 asks the same owner to bring the relation's SPACE
 *	  pages (and, for a CREATE or TRUNCATE, its files) through one input:
 *	  at each SPACE step, the step's own input, so pages of an incarnation
 *	  are never replayed under a later one; after every stream is drained,
 *	  all of them.  Each input is stamped with the record end of the
 *	  generation that logged it.  A TRUNCATE's shrink is repeated only at
 *	  its own step and only for the forks pass 1 found no later proof of
 *	  (shrink_forks).
 *
 *	  The install itself (physical action, stamping, write, fsync,
 *	  post-read) belongs to the SPACE owner.  The production typed cold
 *	  handshake below advertises this owner only because this file now
 *	  supplies its complete entry; the readiness gate still refuses every
 *	  plan whose owner or inputs are incomplete before any modification.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_cold_recovery_space.c
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Spec: spec-s9p2-05-instance-and-cluster-recovery.md
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#ifdef USE_PGRAC_CLUSTER

#include "cluster/cluster_cold_recovery.h"
#include "cluster/cluster_space_storage.h"
#include "cluster/cluster_side_online_plan.h"
#include "cluster/cluster_space_recovery.h"
#include "cluster/storage/cluster_drop_witness.h"
#include "utils/memutils.h"

/*
 * This translation unit is the production R-A11 owner.  Keep the capability
 * local to the owner rather than relying on an external build switch: a
 * missing switch would silently advertise a false negative and reject every
 * valid SPACE plan.  All physical work remains behind the existing
 * cluster_space_recovery_cold_relation_install_v1() identity, source,
 * durability and read-back gates.
 */
#define CLUSTER_COLD_SPACE_OWNER_CONSUMER_V1 1

bool
cluster_cold_space_owner_v1(void)
{
#ifdef CLUSTER_COLD_SPACE_OWNER_CONSUMER_V1
	return true;
#else
	return false;
#endif
}

#ifdef CLUSTER_COLD_SPACE_OWNER_CONSUMER_V1
/* The relation's inputs in the owner's order, and who logged each. */
static bool
cold_space_inputs(const ClusterColdTypedV1 *typed, uint32 relation, uint32 count,
				  ClusterSpaceRecoveryInput *inputs, ClusterSpaceColdSourceV1 *sources)
{
	uint32 i;

	for (i = 0; i < count; i++) {
		ClusterColdSpaceInputV1 input;

		if (!cluster_cold_plan_space_input_v1(typed->plan, relation, i, &input)
			|| input.participant >= typed->participant_count)
			return false;
		inputs[i].data = input.payload;
		inputs[i].length = input.payload_length;
		sources[i].origin_thread = typed->participants[input.participant].thread_id;
		sources[i].end_rec_ptr = input.end_rec_ptr;
	}
	return true;
}
#endif

bool
cluster_cold_typed_space_abort_final_v1(const ClusterColdTypedV1 *typed, uint32 relation,
										bool *aborted)
{
	const ClusterColdParticipantV1 *participant;
	const RfSideOnlinePlanV1 *side;
	RfContributorStreamCutV1 cut = { 0 };
	ClusterColdSpaceInputV1 last;
	RelFileLocator locator;
	uint32 count, space = UINT32_MAX, abort, ordinal;

	if (typed == NULL || aborted == NULL || typed->participant_count == 0
		|| typed->participant_count > CLUSTER_COLD_MAX_PARTICIPANTS
		|| !cluster_cold_plan_space_relation_v1(typed->plan, relation, &locator, &count)
		|| count == 0 || !cluster_cold_plan_space_input_v1(typed->plan, relation, count - 1, &last))
		return false;
	if (last.kind == CLUSTER_COLD_SPACE_TRUNCATE) {
		*aborted = false;
		return true;
	}
	if ((last.kind != CLUSTER_COLD_SPACE_CREATE && last.kind != CLUSTER_COLD_SPACE_ADVANCE)
		|| last.participant >= typed->participant_count || last.payload == NULL
		|| last.payload_length == 0 || typed->side_capture_detail[last.participant] != 0
		|| (side = typed->side_plans[last.participant]) == NULL)
		return false;
	participant = &typed->participants[last.participant];
	cut.failed_thread = participant->thread_id;
	cut.timeline_id = participant->timeline;
	cut.origin_owner_incarnation = participant->owner_incarnation;
	cut.scan_begin_inclusive = participant->physical_lower;
	cut.scan_end_exclusive = participant->tail_end;
	cut.flags = RF_CONTRIBUTOR_CUT_COMPLETE;
	if (last.read_rec_ptr < participant->native_redo || XLogRecPtrIsInvalid(last.read_rec_ptr)
		|| last.end_rec_ptr <= last.read_rec_ptr || last.end_rec_ptr > participant->tail_end
		|| !rf_side_online_plan_recovery_source_matches_v1(side, typed->observer.system_identifier,
														   typed->observer.storage_uuid, &cut)
		|| !rf_side_online_plan_replay_start_matches_v1(
			side, participant->thread_id, participant->owner_incarnation,
			typed->observer.database_incarnation, participant->native_redo))
		return false;
	/* Find the exact last cold input in that source's immutable capture.
	 * Payload or locator similarity alone cannot select a deleted result. */
	for (uint32 i = 0; i < rf_side_online_plan_operation_count_v1(side); i++) {
		RfSideOnlineOperationV1 op;

		if (!rf_side_online_plan_operation_v1(side, i, &op))
			return false;
		if (op.kind != RF_SIDE_ONLINE_OPERATION_SPACE
			|| op.identity.record.origin_thread != participant->thread_id
			|| op.identity.record.read_rec_ptr != last.read_rec_ptr
			|| op.identity.record.end_rec_ptr != last.end_rec_ptr
			|| op.owned_payload_length != last.payload_length || op.owned_payload == NULL
			|| memcmp(op.owned_payload, last.payload, last.payload_length) != 0)
			continue;
		if (space != UINT32_MAX || !RelFileLocatorEquals(op.space_key.locator, locator)
			|| op.space_key.system_identifier != typed->observer.system_identifier
			|| op.space_key.database_incarnation != typed->observer.database_incarnation
			|| memcmp(op.space_key.storage_uuid, typed->observer.storage_uuid, 16) != 0)
			return false;
		space = i;
	}
	if (space == UINT32_MAX || !rf_side_online_plan_space_abort_v1(side, space, &abort, &ordinal))
		return false;
	if (abort == UINT32_MAX) {
		*aborted = false;
		return true;
	}
	if (!cluster_space_recovery_cold_abort_result_v1(side, abort, ordinal))
		return false;
	*aborted = true;
	return true;
}

/* The group owner validates every physical member together. Grant this
 * target's missing SPACE seed only when its exact native bytes are present. */
static int
cold_group_member(const ClusterDropWitnessV1 *group, const ClusterSpaceIdentityKey *key,
				  const ClusterSpaceRecoveryInput *input)
{
	ClusterSpaceStructureChange change;
	uint32 ordinal = UINT32_MAX;
	bool *retired;
	int status;

	if (!cluster_space_structure_wal_decode(input->data, input->length, &change)
		|| change.identity.action != CLUSTER_SPACE_WAL_TOMBSTONE
		|| change.identity.result.key.database_incarnation != key->database_incarnation
		|| change.identity.result.key.system_identifier != key->system_identifier
		|| memcmp(change.identity.result.key.storage_uuid, key->storage_uuid, 16) != 0
		|| !RelFileLocatorEquals(change.identity.result.key.locator, key->locator))
		return -1;
	for (uint32 i = 0; i < group->count; i++) {
		if (memcmp(group->payload + (Size)i * input->length, input->data, input->length) != 0)
			continue;
		if (ordinal != UINT32_MAX)
			return -1;
		ordinal = i;
	}
	if (ordinal == UINT32_MAX)
		return -1;
	retired = palloc_extended((Size)group->count * sizeof(*retired), MCXT_ALLOC_NO_OOM);
	if (retired == NULL)
		return -1;
	status = cluster_drop_witness_probe(group, retired);
	if (status == 1 && !retired[ordinal])
		status = 0;
	pfree(retired);
	return status;
}

/* The original ROOT scan decoded the complete native COMMIT into the SPACE
 * plan in WAL order. Its pass-1 view and sealed pass-2 accessor borrow the
 * same group. This remains available for the founder's native replay even
 * when a different operation in that stream has no SIDE execution profile. */
static int
cold_space_drop_state(const ClusterColdTypedV1 *typed, const RelFileLocator *locator,
					  const ClusterColdSpaceInputV1 *at)
{
	const ClusterColdParticipantV1 *part;
	const ClusterWalSourceRef *source;
	ClusterSpaceIdentityKey key = { 0 };
	ClusterSpaceRecoveryInput input = { at->payload, at->payload_length };
	ClusterDropWitnessV1 group = { 0 };

	if (at->kind != CLUSTER_COLD_SPACE_DROP || at->record_drop_count < 2)
		return 0;
	if (at->participant >= typed->replay_count || at->participant >= typed->participant_count
		|| at->participant >= CLUSTER_COLD_MAX_PARTICIPANTS || at->record_drops == NULL
		|| at->record_drop_count > MaxAllocSize / CLUSTER_SPACE_STRUCTURE_WAL_BYTES
		|| input.data == NULL || input.length != CLUSTER_SPACE_STRUCTURE_WAL_BYTES)
		return -1;
	part = &typed->participants[at->participant];
	source = &typed->sources[at->participant];
	if (!cluster_wal_claim_v2_ref_valid(&source->claim)
		|| source->claim.identity.system_identifier != typed->observer.system_identifier
		|| source->claim.database_incarnation != typed->observer.database_incarnation
		|| memcmp(source->claim.identity.storage_uuid, typed->observer.storage_uuid, 16) != 0
		|| source->claim.identity.origin_thread_id != part->thread_id
		|| source->claim.identity.origin_owner_incarnation != part->owner_incarnation
		|| source->timeline != part->timeline || at->read_rec_ptr < part->native_redo
		|| at->end_rec_ptr <= at->read_rec_ptr || at->end_rec_ptr > part->tail_end)
		return -1;
	key.locator = *locator;
	group.system_identifier = key.system_identifier = typed->observer.system_identifier;
	group.database_incarnation = key.database_incarnation = typed->observer.database_incarnation;
	memcpy(key.storage_uuid, typed->observer.storage_uuid, sizeof(key.storage_uuid));
	memcpy(group.storage_uuid, key.storage_uuid, sizeof(group.storage_uuid));
	group.origin_thread = part->thread_id;
	group.read_rec_ptr = at->read_rec_ptr;
	group.end_rec_ptr = at->end_rec_ptr;
	group.xid = at->xid;
	group.record_crc = at->record_crc;
	group.count = at->record_drop_count;
	group.payload = at->record_drops;
	return cold_group_member(&group, &key, &input);
}

/* ADVANCEs have no stand-alone physical replay. The SPACE codec must
 * still order their exact reservation edges before the witnessed DROP.
 * Earlier CREATE/TRUNCATE steps need their own physical owner and seed. */
static bool
cold_witness_order(const ClusterColdTypedV1 *typed, const RelFileLocator *locator,
	const ClusterColdSpaceInputV1 *inputs, uint32 count, uint32 drop, uint32 *order)
{
	ClusterSpaceIdentityKey key = { 0 };
	ClusterSpaceRecoveryInput *owned;
	bool ok;

	if (count == 1) {
		order[0] = 0;
		return true;
	}
	for (uint32 i = 0; i < count; i++)
		if (i != drop && inputs[i].kind != CLUSTER_COLD_SPACE_ADVANCE)
			return false;
	if ((Size)count > MaxAllocSize / sizeof(*owned))
		return false;
	owned = palloc_extended((Size)count * sizeof(*owned), MCXT_ALLOC_NO_OOM);
	if (owned == NULL)
		return false;
	for (uint32 i = 0; i < count; i++)
		owned[i] = (ClusterSpaceRecoveryInput){ inputs[i].payload, inputs[i].payload_length };
	key.system_identifier = typed->observer.system_identifier;
	key.database_incarnation = typed->observer.database_incarnation;
	memcpy(key.storage_uuid, typed->observer.storage_uuid, sizeof(key.storage_uuid));
	key.locator = *locator;
	ok = cluster_space_recovery_order(owned, count, &key, order) && order[count - 1] == drop;
	pfree(owned);
	return ok;
}

bool
cluster_cold_typed_space_check_v1(void *arg, const RelFileLocator *locator,
								  const ClusterColdSpaceInputV1 *inputs, uint32 count, uint32 *order)
{
	ClusterColdTypedV1 *typed = arg;

	if (typed == NULL || locator == NULL || inputs == NULL || order == NULL || count == 0)
		return false;
	for (uint32 i = 0; i < count; i++) {
		int state = cold_space_drop_state(typed, locator, &inputs[i]);
		if (state < 0)
			return false;
		if (state > 0) {
			if (!cold_witness_order(typed, locator, inputs, count, i, order))
				return false;
			typed->observer.space_relations_checked++;
			return true;
		}
	}
	return cluster_cold_space_check_v1(&typed->observer, locator, inputs, count, order);
}

bool
cluster_cold_typed_space_install_v1(ClusterColdTypedV1 *typed, struct ClusterRecoveryFencePlan *fence,
									uint32 relation,
									uint32 through, bool step)
{
#ifdef CLUSTER_COLD_SPACE_OWNER_CONSUMER_V1
	ClusterSpaceIdentityKey key;
	ClusterSpaceRecoveryInput *inputs;
	ClusterSpaceColdSourceV1 *sources;
	ClusterColdSpaceInputV1 at;
	uint32 count = 0;
	bool installed;

	memset(&key, 0, sizeof(key));
	if (typed == NULL
		|| !cluster_cold_plan_space_relation_v1(typed->plan, relation, &key.locator, &count)
		|| through >= count
		|| !cluster_cold_plan_space_input_v1(typed->plan, relation, through, &at))
		return false;
	if (at.kind == CLUSTER_COLD_SPACE_DROP && at.record_drop_count > 1) {
		int state;

		if (!cluster_cold_typed_sources_current_v1(typed, fence))
			return false;
		state = cold_space_drop_state(typed, &key.locator, &at);
		if (state < 0 || !cluster_cold_typed_sources_current_v1(typed, fence))
			return false;
		if (state > 0) {
			/* Only pass 1's sealed terminal DROP and its no-step ADVANCE
			 * predecessors can consume this physical retirement evidence. */
			if (!step || through != count - 1)
				return false;
			for (uint32 i = 0; i < through; i++)
				if (!cluster_cold_plan_space_input_v1(typed->plan, relation, i, &at)
					|| at.kind != CLUSTER_COLD_SPACE_ADVANCE)
					return false;
			return true;
		}
	}
	key.system_identifier = typed->observer.system_identifier;
	key.database_incarnation = typed->observer.database_incarnation;
	memcpy(key.storage_uuid, typed->observer.storage_uuid, 16);
	inputs = (ClusterSpaceRecoveryInput *)palloc_extended((Size)count * sizeof(*inputs),
														  MCXT_ALLOC_HUGE);
	sources = (ClusterSpaceColdSourceV1 *)palloc_extended((Size)count * sizeof(*sources),
														  MCXT_ALLOC_HUGE);
	/* Only at its own step: once later pages are replayed, a shrink would
	 * remove them. */
	installed = cold_space_inputs(typed, relation, count, inputs, sources)
				&& cluster_space_cold_install_v1(&key, inputs, sources, count, through,
												 step ? at.shrink_forks : 0);
	pfree(sources);
	pfree(inputs);
	return installed;
#else
	(void)typed;
	(void)relation;
	(void)through;
	(void)step;
	return false;
#endif
}

#endif /* USE_PGRAC_CLUSTER */

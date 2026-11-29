/*-------------------------------------------------------------------------
 * cluster_cold_recovery_relmap.c
 *     One-shot relmap participant at the original cold replay position.
 *
 * Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *     src/backend/cluster/cluster_cold_recovery_relmap.c
 * NOTES
 *     Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#ifdef USE_PGRAC_CLUSTER
#include "access/xlogreader.h"
#include "access/xlogrecovery.h"
#include "cluster/cluster_cold_recovery_plan_internal.h"
#include "cluster/cluster_cold_relmap_managed_internal.h"
#include "cluster/cluster_relmap_authority.h"
#include "cluster/cluster_relmap_retention.h"
#include "cluster/cluster_relmap_lock.h"
#include "cluster/cluster_relmap_terminal_internal.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_ir.h"
#include "cluster/cluster_thread_recovery.h"
#include "cluster/cluster_recovery_plan.h"
#include "cluster/cluster_recovery_merge.h"
#include "cluster/cluster_wal_writer.h"
#include <unistd.h>
#include "cluster/cluster_side_online_plan.h"
#include "storage/lwlock.h"
#include "utils/relmapper.h"
#include "miscadmin.h"
#include "catalog/pg_tablespace_d.h"
#include "replication/origin.h"
#include "common/cryptohash.h"
#include "common/sha2.h"

static bool
relmap_input_bound(const ClusterColdTypedV1 *typed, const ClusterColdRelmapInputV1 *input)
{
	const ClusterColdPlanV1 *plan = typed->plan;
	uint32 p = input->participant;

	return typed->refusal == CLUSTER_COLD_OK && p < typed->replay_count
		&& typed->participant_count == plan->participant_count
		&& typed->system_identifier == input->staged.identity.system_identifier
		&& cold_relmap_cut_equal(&input->cut, &typed->participants[p])
		&& memcmp(&input->source, &typed->sources[p], sizeof(input->source)) == 0;
}

static bool
relmap_current(ClusterColdTypedV1 *typed, struct ClusterRecoveryFencePlan *fence,
	const ClusterColdRelmapInputV1 *input)
{
	return relmap_input_bound(typed, input) && cluster_cold_typed_sources_current_v1(typed, fence);
}

static bool
relmap_side_matches(const ClusterColdTypedV1 *typed, const ClusterColdRelmapInputV1 *input,
	const XLogReaderState *reader)
{
	const ClusterColdPlanV1 *plan = typed->plan;
	const RfSideOnlinePlanV1 *side;
	uint32 expected = 0;

	if (!cold_relmap_inputs_bounded(plan) || input->participant >= typed->participant_count)
		return false;
	side = typed->side_plans[input->participant];
	if (!rf_side_online_plan_recovery_sources_match_v1(side, typed->sources, typed->participant_count))
		return false;
	for (uint32 i = 0; i < plan->relmap_count; ++i) {
		const ColdRelmapInput *entry = &plan->relmap_inputs[i];
		if (entry->input.participant != input->participant)
			continue;
		if (!entry->captured || !rf_side_online_plan_relmap_input_matches_v1(side, &entry->input))
			return false;
		++expected;
	}
	return expected != 0 && expected == rf_side_online_plan_relmap_count_v1(side, &input->source)
		&& (reader == NULL || rf_side_online_plan_relmap_matches_v1(side, &input->source, reader));
}

typedef enum RelmapPinUse {
	RELMAP_PIN_PREPARED,
	RELMAP_PIN_ARM,
	RELMAP_PIN_STAGED
} RelmapPinUse;

static bool
relmap_pin(const ClusterColdRelmapInputV1 *input, RelmapPinUse use,
	const ClusterRelmapRetentionSnapshot *expected, ClusterRelmapRetentionSnapshot *capture)
{
	const ClusterRelmapV2Image *image = &input->staged;
	const ClusterRelmapV2Owner *owner = &image->pending_owner;
	ClusterRelmapRetentionKey key = {0};
	volatile bool locked = false;
	volatile bool ok = false;
	bool staged = use == RELMAP_PIN_STAGED;

	if (input->retention == NULL || input->retention_lock == NULL || LWLockHeldByMe(input->retention_lock))
		return false;
	key.identity = image->identity;
	key.generation = image->pending_generation;
	key.origin = owner->node;
	key.top_full_xid = owner->top_full_xid;
	key.membership_epoch = owner->membership_epoch;
	key.admitted_incarnation = owner->admitted_incarnation;
	key.boot_incarnation = owner->boot_incarnation;
	PG_TRY();
	{
		LWLockAcquire(input->retention_lock, LW_EXCLUSIVE);
		locked = true;
		if (capture != NULL)
			ok = !staged && expected == NULL
				&& cluster_relmap_retention_prepare_capture(input->retention, &key, capture)
					== CLUSTER_RELMAP_RETENTION_OK;
		else if (expected != NULL)
			ok = cluster_relmap_retention_prepare_matches(input->retention, &key, expected,
				staged, staged ? owner->wal_end : 0) == CLUSTER_RELMAP_RETENTION_OK;
		else
			ok = (staged
				? cluster_relmap_retention_stage_check(input->retention, &key, owner->wal_end)
				: cluster_relmap_retention_prepare_check(input->retention, &key))
				== CLUSTER_RELMAP_RETENTION_OK;
		/* Preserve the exact original pin before any baseline I/O can
		 * expose it to cancellation. A partial batch or later failure keeps
		 * this conservative debt; no declaration cleanup may cancel it. */
		if (ok && use == RELMAP_PIN_ARM)
			ok = expected != NULL && capture == NULL
				&& cluster_relmap_retention_stage_start(input->retention, &key, owner->wal_end)
					== CLUSTER_RELMAP_RETENTION_OK;
		LWLockRelease(input->retention_lock);
		locked = false;
	}
	PG_CATCH();
	{
		HOLD_INTERRUPTS();
		if (locked)
			LWLockRelease(input->retention_lock);
		PG_RE_THROW();
	}
	PG_END_TRY();
	return ok;
}

static bool
relmap_entry_pin(const ClusterColdPlanV1 *plan, const ColdRelmapInput *entry, bool staged)
{
	if (plan->relmap_recovery != NULL) {
		if (entry->cut != RELMAP_CUT_INVALID && entry->cut != RELMAP_CUT_STAGE_STAGE)
			return cluster_relmap_recovery_check_unattempted(plan->relmap_recovery, &entry->input.staged);
		return staged ? cluster_relmap_recovery_check_staged(plan->relmap_recovery, &entry->input.staged)
			: cluster_relmap_recovery_check(plan->relmap_recovery, &entry->input.staged);
	}
	/* Producer snapshots already armed the original pin before pass-1.
	 * Legacy explicit declarations retain their original stage transition. */
	return relmap_pin(&entry->input, staged || entry->has_retention_snapshot
		? RELMAP_PIN_STAGED : RELMAP_PIN_PREPARED,
		entry->has_retention_snapshot ? &entry->retention_snapshot : NULL, NULL);
}

/* Borrow MappingLock from an existing serialized caller, or take it just
 * for the pair operation under Startup's original namespace X. Never
 * upgrade a shared lock or acquire a second LWLock. */
static void
relmap_recheck_held_lock(LWLock *lock, LWLockMode mode, void *arg)
{
	(void) lock;
	(void) mode;
	*(bool *) arg = true;
}

static bool
relmap_mapping_enter(LWLockMode mode, bool allow_held, bool *acquired)
{
	bool held = false;

	*acquired = false;
	if (LWLockHeldByMe(RelationMappingLock))
		return allow_held && (mode == LW_SHARED
			|| LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE));
	if (MyBackendType != B_STARTUP || CritSectionCount || !enableFsync
		|| !cluster_relmap_authority_x_held())
		return false;
	ForEachLWLockHeldByMe(relmap_recheck_held_lock, &held);
	if (held)
		return false;
	LWLockAcquire(RelationMappingLock, mode);
	*acquired = true;
	return true;
}

static bool
relmap_managed_pair_read(const ClusterRecoveryFileIdentityV2 *id,
						 bool allow_held, bool sync, ClusterRelmapFilePairV2 *pair)
{
	bool acquired, ok;

	if (!relmap_mapping_enter(LW_SHARED, allow_held, &acquired))
		return false;
	PG_TRY();
	{
		ok = enableFsync && cluster_relmap_authority_x_held()
			&& (sync ? cluster_relmap_authority_managed_checkpoint_v2(id, pair)
					 : cluster_relmap_authority_managed_read_v2(id, pair))
			&& enableFsync && cluster_relmap_authority_x_held();
	}
	PG_CATCH();
	{
		if (acquired) {
			HOLD_INTERRUPTS();
			LWLockRelease(RelationMappingLock);
		}
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (acquired)
		LWLockRelease(RelationMappingLock);
	return ok;
}


static ClusterRelmapDiskCut
relmap_read_cut(const ClusterColdRelmapInputV1 *input, bool allow_held)
{
	bool acquired;
	ClusterRelmapDiskCut cut = RELMAP_CUT_INVALID;
	if (!relmap_mapping_enter(LW_SHARED, allow_held, &acquired))
		return cut;
	PG_TRY();
	{
		cut = cluster_relmap_recovery_disk_cut(&input->file_identity, &input->staged);
	}
	PG_CATCH();
	{
		if (acquired) { HOLD_INTERRUPTS(); LWLockRelease(RelationMappingLock); }
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (acquired) LWLockRelease(RelationMappingLock);
	return cut;
}

static bool
relmap_disk_inventory(ClusterColdTypedV1 *typed, struct ClusterRecoveryFencePlan *fence, bool bind)
{
	ClusterColdPlanV1 *plan = typed->plan;
	const ClusterControlNativeInventoryV2 *inventory;
	uint32 matched = 0;
	if (!cold_relmap_inputs_bounded(plan) || !typed->native_registry || !typed->native_registry->inventory)
		return false;
	if (!cluster_relmap_authority_x_held() || !cold_relmap_registry_current(typed, fence))
		return false;
	inventory = typed->native_registry->inventory;
	for (uint64 i = 0; i < inventory->info.count; ++i) {
		const ClusterRecoveryFileIdentityV2 *id = &inventory->files[i];
		ColdRelmapInput *entry = NULL;
		uint8 birth[CLUSTER_RECOVERY_IDENTITY_REFERENCE_V2_BYTES];
		if (id->kind != CLUSTER_RECOVERY_FILE_RELMAP_V2) continue;
		if (!cluster_recovery_file_identity_encode_v2(id, birth, sizeof(birth))) return false;
		for (uint32 j = 0; j < plan->relmap_count; ++j) {
			ColdRelmapInput *candidate = &plan->relmap_inputs[j];
			if (cluster_recovery_file_identity_matches_v2(birth, sizeof(birth), &candidate->input.file_identity)) {
				if (entry) return false;
				entry = candidate;
			}
		}
		if (entry) {
			ClusterRelmapDiskCut cut;
			if ((bind && entry->cut != RELMAP_CUT_INVALID) || !entry->captured
				|| !relmap_current(typed, fence, &entry->input)
				|| !relmap_side_matches(typed, &entry->input, NULL))
				return false;
			cut = relmap_read_cut(&entry->input, false);
			if (cut == RELMAP_CUT_INVALID || (!bind && cut != entry->cut)) return false;
			if (bind) entry->cut = cut;
			++matched;
		} else {
			ClusterRelmapFilePairV2 pair;
			if (!relmap_managed_pair_read(id, false, false, &pair) || pair.view.has_pending
				|| memcmp(pair.bytes[0], pair.bytes[1], sizeof(pair.bytes[0])))
				return false;
		}
	}
	return matched == plan->relmap_count && cold_relmap_registry_current(typed, fence);
}

bool
cold_relmap_disk_preflight(ClusterColdTypedV1 *typed, struct ClusterRecoveryFencePlan *fence)
{
	ClusterColdPlanV1 *plan = typed->plan;
	if (!plan->relmap_disk_required) return true;
	if (plan->relmap_disk_checked || plan->relmap_failed) return false;
	plan->relmap_failed = true;
	if (!relmap_disk_inventory(typed, fence, true)) return false;
	if (plan->relmap_count) {
		if (!plan->relmap_recovery || plan->relmap_recovery->count != plan->relmap_count
			|| plan->relmap_recovery->expected != plan->relmap_count || plan->relmap_recovery->restored)
			return false;
		plan->relmap_recovery->restored = true;
	}
	plan->relmap_disk_checked = true;
	plan->relmap_failed = false;
	return true;
}

ClusterColdDetailV1
cluster_cold_plan_relmap_from_wal_v1(ClusterColdPlanV1 *plan,
	const ClusterWalSourceRef *sources, uint32 replay_count,
	const ClusterColdRelmapWalV1 *wal, uint32 count)
{
	ClusterColdRelmapInputV1 *inputs;
	ClusterRelmapRetentionSnapshot *snapshots;
	Size input_bytes, scratch, total;
	volatile ClusterColdDetailV1 detail = CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;

	if (!plan_valid(plan) || sources == NULL || wal == NULL || count == 0
		|| count == UINT32_MAX || replay_count == 0
		|| replay_count > plan->participant_count)
		return CLUSTER_COLD_INVALID_ARGUMENT;
	if (plan->phase != COLD_PHASE_FEEDING || plan->relmap_failed
		|| plan->input_frame_count != 0 || plan->relmap_inputs != NULL)
		return CLUSTER_COLD_STATE;
	/* No reentry once any original provider may be reached. The complete
	 * scratch AND copied declarations must fit the original plan budget. */
	plan->relmap_failed = true;
	plan->phase = COLD_PHASE_FAILED;
	if (count > (plan->memory_budget - Min(plan->memory_used, plan->memory_budget))
		/ (MAXALIGN(sizeof(*inputs)) + sizeof(*snapshots) + sizeof(ColdRelmapInput)))
		return CLUSTER_COLD_CAPACITY;
	input_bytes = MAXALIGN((Size)count * sizeof(*inputs));
	scratch = input_bytes + (Size)count * sizeof(*snapshots);
	total = scratch + (Size)count * sizeof(ColdRelmapInput);
	if (total > plan->memory_budget || plan->memory_used > plan->memory_budget - total)
		return CLUSTER_COLD_CAPACITY;
	inputs = cold_plan_scratch(plan, scratch, NULL);
	if (inputs == NULL)
		return CLUSTER_COLD_CAPACITY;
	snapshots = (ClusterRelmapRetentionSnapshot *)((char *)inputs + input_bytes);
	PG_TRY();
	{
		bool ok = enableFsync && cluster_relmap_authority_x_held();
		for (uint32 i = 0; i < count && ok; ++i)
			ok = cold_relmap_wal_input(plan, sources, replay_count, &wal[i], &inputs[i]);
		if (ok)
			ok = cold_relmap_inputs_valid(plan, inputs, count) == CLUSTER_COLD_OK;
		/* Complete shape/source/namespace and all original pins first. */
		for (uint32 i = 0; i < count && ok; ++i)
			ok = relmap_pin(&inputs[i], RELMAP_PIN_PREPARED, NULL, &snapshots[i]);
		/* Every original pin was checked without mutation. Now arm the
		 * entire batch, under its original short locks, before the first
		 * file open/read. Never undo even a partially completed arm batch. */
		for (uint32 i = 0; i < count && ok; ++i)
			ok = relmap_pin(&inputs[i], RELMAP_PIN_ARM, &snapshots[i], NULL);
		for (uint32 i = 0; i < count && ok; ++i) {
			ClusterRelmapV2View base;
			unsigned char encoded[CLUSTER_RELMAP_V2_FILE_SIZE];
			ok = cluster_relmap_authority_x_held()
				&& relmap_pin(&inputs[i], RELMAP_PIN_STAGED, &snapshots[i], NULL)
				&& cluster_relmap_authority_v2_read(&inputs[i].staged.identity, &base)
					== CLUSTER_RELMAP_V2_PAIR_VALID
				&& base.pending_complete && !base.has_pending
				&& base.committed_generation == inputs[i].staged.committed_generation;
			if (ok) {
				inputs[i].staged.committed = base.committed;
				ok = cluster_relmap_v2_encode(&inputs[i].staged, encoded, sizeof(encoded))
					== CLUSTER_RELMAP_V2_VALID;
			}
		}
		/* A later read may invalidate an earlier pin or reuse its reader.
		 * Recheck the complete original batch before publishing any output. */
		for (uint32 i = 0; i < count && ok; ++i)
			ok = cluster_relmap_authority_x_held()
				&& relmap_pin(&inputs[i], RELMAP_PIN_STAGED, &snapshots[i], NULL)
				&& wal[i].reader != NULL
				&& wal[i].reader->system_identifier == inputs[i].staged.identity.system_identifier
				&& wal[i].reader->cluster_expected_thread_id == inputs[i].cut.thread_id
				&& wal[i].reader->seg.ws_tli == inputs[i].cut.timeline
				&& cold_relmap_record_matches(&inputs[i], wal[i].reader);
		if (ok) {
			plan->phase = COLD_PHASE_FEEDING;
			detail = cluster_cold_plan_relmap_declare_v1(plan, inputs, count);
			if (detail == CLUSTER_COLD_OK)
				for (uint32 i = 0; i < count; ++i) {
					plan->relmap_inputs[i].retention_snapshot = snapshots[i];
					plan->relmap_inputs[i].has_retention_snapshot = true;
				}
		}
	}
	PG_CATCH();
	{
		plan->phase = COLD_PHASE_FAILED;
		cold_free(inputs);
		cold_plan_release(plan, scratch);
		PG_RE_THROW();
	}
	PG_END_TRY();
	cold_free(inputs);
	cold_plan_release(plan, scratch);
	if (detail == CLUSTER_COLD_OK)
		plan->relmap_failed = false;
	else
		plan->phase = COLD_PHASE_FAILED;
	return detail;
}

/* Reserve the original carrier and its full segment chain before filling
 * any entry. Explicit pre-feed declarations also need temporary input space. */
static ClusterColdDetailV1
relmap_recovery_allocate(ClusterColdPlanV1 *plan, uint32 count, Size extra_per_input)
{
	ClusterRelmapRecoveryPins *pins;
	ClusterRelmapRecoverySegment **link;
	Size permanent, remaining;
	uint32 segments;

	remaining = plan->memory_budget - Min(plan->memory_used, plan->memory_budget);
	segments = (count - 1) / CLUSTER_RELMAP_RECOVERY_SEGMENT_ITEMS;
	if (remaining < sizeof(*pins)
		|| segments > (remaining - sizeof(*pins)) / sizeof(ClusterRelmapRecoverySegment))
		return CLUSTER_COLD_CAPACITY;
	permanent = sizeof(*pins) + (Size)segments * sizeof(ClusterRelmapRecoverySegment);
	if (extra_per_input && count > (remaining - permanent) / extra_per_input)
		return CLUSTER_COLD_CAPACITY;
	pins = cold_plan_scratch(plan, sizeof(*pins), NULL);
	if (pins == NULL) return CLUSTER_COLD_CAPACITY;
	plan->relmap_recovery = pins;
	pins->state = CLUSTER_RELMAP_RETENTION_BUILDING;
	pins->expected = count;
	link = &pins->segments;
	for (uint32 i = 0; i < segments; ++i) {
		*link = cold_plan_scratch(plan, sizeof(**link), NULL);
		if (*link == NULL) return CLUSTER_COLD_CAPACITY;
		link = &(*link)->next;
	}
	return CLUSTER_COLD_OK;
}

ClusterColdDetailV1
cold_relmap_retain_scanned_batch(ClusterColdTypedV1 *typed)
{
	ClusterColdPlanV1 *plan = typed->plan;
	ClusterColdDetailV1 detail;
	bool checked[CLUSTER_COLD_MAX_PARTICIPANTS] = {false};

	if (plan->relmap_scan_owner != typed || plan->phase != COLD_PHASE_SEALED
		|| plan->relmap_failed || plan->relmap_recovery || !cold_relmap_inputs_bounded(plan)
		|| typed->replay_count > CLUSTER_COLD_MAX_PARTICIPANTS)
		return CLUSTER_COLD_STATE;
	if (!typed->native_registry || !typed->native_registry->inventory
		|| (typed->native_registry->inventory->info.count && !typed->native_registry->inventory->files)
		|| typed->native_registry->inventory->info.count > typed->native_registry->inventory->info.capacity)
		return CLUSTER_COLD_SOURCE_GAP;
	if (typed->native_registry->inventory->info.mode == CLUSTER_NATIVE_FILES_MANAGED_V2)
		for (uint64 i = 0; i < typed->native_registry->inventory->info.count; ++i)
			if (typed->native_registry->inventory->files[i].kind == CLUSTER_RECOVERY_FILE_RELMAP_V2)
				plan->relmap_disk_required = true;
	if (!plan->relmap_count)
		return CLUSTER_COLD_OK;
	/* Check each sealed source's complete witness set once. This cannot
	 * consult a later scan or grant a file write. */
	for (uint32 i = 0; i < plan->relmap_count; ++i) {
		const ClusterColdRelmapInputV1 *input = &plan->relmap_inputs[i].input;
		uint32 p = input->participant;
		if (p >= typed->replay_count || !plan->relmap_inputs[i].captured
			|| !cold_relmap_cut_equal(&input->cut, &typed->participants[p])
			|| memcmp(&input->source, &typed->sources[p], sizeof(input->source)) != 0
			|| (!checked[p] && !relmap_side_matches(typed, input, NULL)))
			return CLUSTER_COLD_SOURCE_GAP;
		checked[p] = true;
	}
	detail = relmap_recovery_allocate(plan, plan->relmap_count, 0);
	if (detail != CLUSTER_COLD_OK)
		return detail;
	for (uint32 i = 0; i < plan->relmap_count; ++i) {
		ClusterRelmapV2Image *saved = cluster_relmap_recovery_image_at(plan->relmap_recovery, i);
		if (!saved)
			return CLUSTER_COLD_SOURCE_GAP;
		*saved = plan->relmap_inputs[i].input.staged;
		++plan->relmap_recovery->count;
	}
	/* restored stays false until the physical batch is checked under IR. */
	return CLUSTER_COLD_OK;
}

ClusterColdDetailV1
cluster_cold_plan_relmap_from_recovery_wal_v1(ClusterColdPlanV1 *plan,
	const ClusterWalSourceRef *sources, uint32 source_count, uint32 replay_count,
	const ClusterColdRelmapWalV1 *wal, uint32 count)
{
	ClusterColdRelmapInputV1 *inputs;
	ClusterRelmapRecoveryPins *pins;
	Size bytes;
	volatile ClusterColdDetailV1 detail = CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
	if (!plan_valid(plan) || sources == NULL || wal == NULL || count == 0
		|| count == UINT32_MAX || source_count != plan->participant_count
		|| replay_count == 0 || replay_count > source_count)
		return CLUSTER_COLD_INVALID_ARGUMENT;
	if (plan->phase != COLD_PHASE_FEEDING || plan->relmap_failed
		|| plan->input_frame_count != 0 || plan->relmap_inputs != NULL || plan->relmap_recovery != NULL)
		return CLUSTER_COLD_STATE;
	plan->relmap_failed = true;
	plan->phase = COLD_PHASE_FAILED;
	/* All permanent custody, scratch and copied declarations must fit before
	 * any pin or file operation. The carrier stays attached on every failure. */
	detail = relmap_recovery_allocate(plan, count, sizeof(*inputs) + sizeof(ColdRelmapInput));
	if (detail != CLUSTER_COLD_OK)
		return detail;
	detail = CLUSTER_COLD_STRUCTURAL_UNSUPPORTED;
	pins = plan->relmap_recovery;
	bytes = (Size)count * sizeof(*inputs);
	inputs = cold_plan_scratch(plan, bytes, NULL);
	if (inputs == NULL) return CLUSTER_COLD_CAPACITY;
	PG_TRY();
	{
		bool ok = enableFsync && cluster_relmap_authority_x_held();
		for (uint32 i = 0; i < source_count && ok; ++i) {
			const ClusterColdParticipantV1 *cut = &plan->participants[plan->canonical[i]].cut;
			ok = sources[i].claim.identity.origin_thread_id == cut->thread_id
				&& sources[i].timeline == cut->timeline
				&& sources[i].claim.identity.origin_owner_incarnation == cut->owner_incarnation;
		}
		for (uint32 i = 0; i < count && ok; ++i)
			ok = wal[i].retention == NULL && wal[i].retention_lock == NULL
				&& cold_relmap_wal_input(plan, sources, replay_count, &wal[i], &inputs[i]);
		if (ok) ok = cold_relmap_inputs_valid(plan, inputs, count) == CLUSTER_COLD_OK;
		/* Restore the ENTIRE original batch before the first baseline I/O.
		 * Partial or poisoned declarations never become staging authority. */
		for (uint32 i = 0; i < count && ok; ++i) {
			ClusterRelmapV2Image *saved = cluster_relmap_recovery_image_at(pins, i);
			ok = saved != NULL;
			if (ok) { *saved = inputs[i].staged; ++pins->count; }
		}
		for (uint32 i = 0; i < count && ok; ++i) {
			ClusterRelmapV2View base;
			unsigned char encoded[CLUSTER_RELMAP_V2_FILE_SIZE];
			bool managed = inputs[i].frame.info == XLOG_RELMAP_UPDATE_V2;
			if (managed) {
				ClusterRelmapFilePairV2 pair;
				ok = relmap_managed_pair_read(&inputs[i].file_identity, true, false, &pair);
				if (ok) base = pair.view;
			} else
				ok = cluster_relmap_authority_x_held()
					&& cluster_relmap_authority_v2_read(&inputs[i].staged.identity, &base)
						== CLUSTER_RELMAP_V2_PAIR_VALID;
			ok = ok && base.pending_complete && !base.has_pending
				&& base.committed_generation == inputs[i].staged.committed_generation
				&& (!managed || memcmp(&base.committed, &inputs[i].staged.committed, sizeof(RelMapFile)) == 0);
			if (ok) {
				ClusterRelmapV2Image *saved = cluster_relmap_recovery_image_at(pins, i);
				if (!managed) inputs[i].staged.committed = base.committed;
				if (saved != NULL) *saved = inputs[i].staged;
				ok = saved != NULL && cluster_relmap_v2_encode(&inputs[i].staged, encoded, sizeof(encoded))
					== CLUSTER_RELMAP_V2_VALID;
			}
		}
		for (uint32 i = 0; i < count && ok; ++i)
			ok = cluster_relmap_authority_x_held()
				&& wal[i].reader->system_identifier == inputs[i].staged.identity.system_identifier
				&& wal[i].reader->cluster_expected_thread_id == inputs[i].cut.thread_id
				&& wal[i].reader->seg.ws_tli == inputs[i].cut.timeline
				&& cold_relmap_record_matches(&inputs[i], wal[i].reader);
		if (ok) {
			plan->phase = COLD_PHASE_FEEDING;
			detail = cluster_cold_plan_relmap_declare_v1(plan, inputs, count);
			if (detail == CLUSTER_COLD_OK) pins->restored = true;
		}
	}
	PG_CATCH();
	{
		plan->phase = COLD_PHASE_FAILED;
		cold_free(inputs);
		cold_plan_release(plan, bytes);
		PG_RE_THROW();
	}
	PG_END_TRY();
	cold_free(inputs);
	cold_plan_release(plan, bytes);
	if (detail == CLUSTER_COLD_OK) plan->relmap_failed = false;
	else plan->phase = COLD_PHASE_FAILED;
	return detail;
}

bool
cluster_cold_typed_relmap_recovery_transfer_v1(ClusterColdTypedV1 *typed,
	ClusterRelmapRetentionDirectory *const *targets, uint32 count, LWLock *publication_lock)
{
	ClusterColdPlanV1 *plan;
	if (typed == NULL || typed->refusal != CLUSTER_COLD_OK || !plan_valid(typed->plan)
		|| publication_lock == NULL || CritSectionCount == 0
		|| !LWLockHeldByMeInMode(publication_lock, LW_EXCLUSIVE))
		return false;
	plan = typed->plan;
	if (plan->phase != COLD_PHASE_SEALED || plan->relmap_failed || plan->relmap_recovery == NULL
		|| !cold_relmap_inputs_bounded(plan)
		|| count == 0 || count != plan->relmap_count || count != plan->relmap_recovery->count
		|| typed->participant_count != plan->participant_count || plan->relmap_inputs == NULL)
		return false;
	for (uint32 i = 0; i < count; ++i) {
		const ColdRelmapInput *entry = &plan->relmap_inputs[i];
		uint32 p = entry->input.participant;
		if (!entry->captured || !entry->attempted || !entry->applied || p >= typed->replay_count
			|| !cold_relmap_cut_equal(&entry->input.cut, &typed->participants[p])
			|| memcmp(&entry->input.source, &typed->sources[p], sizeof(entry->input.source)) != 0
			|| !cluster_relmap_recovery_check(plan->relmap_recovery, &entry->input.staged))
			return false;
	}
	return cluster_relmap_recovery_transfer(plan->relmap_recovery, targets, count);
}

static bool
relmap_staged_recheck(const ClusterColdRelmapInputV1 *input, bool allow_held_mapping)
{
	ClusterRelmapFilePairV2 pair;
	unsigned char bytes[CLUSTER_RELMAP_FILE_SIZE_V2];

	if (input->frame.info != XLOG_RELMAP_UPDATE_V2)
		return cluster_relmap_authority_v2_check_staged(&input->staged);
	return cluster_relmap_file_encode_v2(&input->file_identity, &input->staged, bytes, sizeof(bytes))
		&& relmap_managed_pair_read(&input->file_identity, allow_held_mapping, false, &pair)
		&& memcmp(pair.bytes[0], bytes, sizeof(bytes)) == 0
		&& memcmp(pair.bytes[1], bytes, sizeof(bytes)) == 0;
}

static bool
relmap_entry_recheck(const ColdRelmapInput *entry, bool allow_held)
{
	if (entry->cut == RELMAP_CUT_INVALID)
		return relmap_staged_recheck(&entry->input, allow_held);
	return relmap_read_cut(&entry->input, allow_held) ==
		(entry->settled == RELMAP_CUT_INVALID ? entry->cut : entry->settled);
}

static bool
relmap_managed_stage(ClusterColdTypedV1 *typed, struct ClusterRecoveryFencePlan *fence,
					 const ClusterColdRelmapInputV1 *input, XLogReaderState *reader,
					 ClusterRelmapRecoveryPins *pins)
{
	bool acquired, ok;

	if (!pins || !relmap_mapping_enter(LW_EXCLUSIVE, true, &acquired))
		return false;
	PG_TRY();
	{
		/* The original fence may have changed while MappingLock was queued. */
		ok = relmap_input_bound(typed, input) && cold_relmap_write_sources_current(typed, fence)
			&& cluster_relmap_authority_managed_replay_v2(&input->file_identity,
			&input->staged, &input->source, reader, pins)
			&& relmap_staged_recheck(input, true);
	}
	PG_CATCH();
	{
		if (acquired) {
			HOLD_INTERRUPTS();
			LWLockRelease(RelationMappingLock);
		}
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (acquired)
		LWLockRelease(RelationMappingLock);
	return ok;
}

bool
cluster_cold_typed_relmap_record_v1(ClusterColdTypedV1 *typed,
	struct ClusterRecoveryFencePlan *fence, const ClusterColdStepV1 *step, XLogReaderState *reader)
{
	ClusterColdPlanV1 *plan;
	ClusterColdStepV1 expected;
	const ColdRecord *record;
	ColdRelmapInput *entry;
	const ClusterColdRelmapInputV1 *input;
	ClusterRelmapV2View base;
	unsigned char encoded[CLUSTER_RELMAP_V2_FILE_SIZE];
	bool ok = false;

	if (typed == NULL || fence == NULL || step == NULL || !plan_valid(typed->plan))
		return false;
	plan = typed->plan;
	if (plan->relmap_failed || !cluster_cold_plan_step_v1(plan, step->step_index, &expected)
		|| expected.step_kind != CLUSTER_COLD_STEP_RELMAP || memcmp(step, &expected, sizeof(expected)) != 0)
		return false;
	record = cold_record(plan, plan->schedule[step->step_index]);
	/* A clean creation cannot be executed through a pending-stage slot. */
	if ((record->flags & COLD_RECORD_RELMAP_CREATE) != 0
		|| record->first_component >= plan->relmap_count)
		return false;
	entry = &plan->relmap_inputs[record->first_component];
	input = &entry->input;
	if (entry->attempted && !entry->applied)
		return false;
	/* Fail sticky before any provider, pin or I/O can throw. Applied repeats
	 * only verify the old receipt and complete pair; they never enter stage. */
	entry->attempted = true;
	plan->relmap_failed = true;
	PG_TRY();
	{
		if (entry->captured && relmap_current(typed, fence, input)
			&& relmap_side_matches(typed, input, reader)
			&& cold_relmap_record_matches(input, reader)
			&& cluster_relmap_v2_encode(&input->staged, encoded, sizeof(encoded)) == CLUSTER_RELMAP_V2_VALID
			&& relmap_entry_pin(plan, entry, entry->applied)) {
			if (plan->relmap_disk_required) {
				ok = plan->relmap_disk_checked && entry->cut != RELMAP_CUT_INVALID
					&& relmap_entry_recheck(entry, true);
				if (ok && !entry->applied && entry->cut == RELMAP_CUT_STAGE_STAGE) {
					ClusterRelmapFilePairV2 synced;
					/* Only synced, exact staged files may issue the original staged receipt. */
					ok = cluster_relmap_recovery_stage_start(plan->relmap_recovery, &input->staged)
						&& relmap_managed_pair_read(&input->file_identity, true, true, &synced)
						&& relmap_entry_recheck(entry, true)
						&& cluster_relmap_recovery_stage_finish(plan->relmap_recovery, &input->staged);
				}
			} else if (entry->applied)
				ok = relmap_staged_recheck(input, true);
			else if (input->frame.info == XLOG_RELMAP_UPDATE_V2)
				ok = relmap_managed_stage(typed, fence, input, reader, plan->relmap_recovery);
			else if (cluster_relmap_authority_v2_read(&input->staged.identity, &base)
					== CLUSTER_RELMAP_V2_PAIR_VALID && !base.has_pending
				&& base.committed_generation == input->staged.committed_generation
				&& memcmp(&base.committed, &input->staged.committed, sizeof(RelMapFile)) == 0
				&& relmap_current(typed, fence, input) && relmap_side_matches(typed, input, reader)
				&& relmap_entry_pin(plan, entry, false))
				ok = (plan->relmap_recovery != NULL
					? cluster_relmap_authority_v2_write_recovery_pending(&input->staged, plan->relmap_recovery)
					: cluster_relmap_authority_v2_write_pending(&input->staged.identity,
					input->staged.pending_generation, &input->staged.pending_owner,
					&input->staged.pending, input->retention, input->retention_lock))
					&& cluster_relmap_authority_v2_check_staged(&input->staged);
			ok = ok && relmap_current(typed, fence, input) && relmap_entry_pin(plan, entry, true)
				&& relmap_side_matches(typed, input, reader);
		}
	}
	PG_CATCH();
	{
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (ok) {
		entry->applied = true;
		plan->relmap_failed = false;
	}
	return ok;
}

static bool
relmap_ready(ClusterColdTypedV1 *typed, struct ClusterRecoveryFencePlan *fence, bool pending_only)
{
	ClusterColdPlanV1 *plan;
	bool ok = true;

	if (typed == NULL || fence == NULL || !plan_valid(typed->plan))
		return false;
	plan = typed->plan;
	if (plan->phase != COLD_PHASE_SEALED || plan->relmap_failed
		|| !cold_relmap_inputs_bounded(plan)
		|| (!pending_only && plan->relmap_create_count != 0))
		return false;
	for (uint32 i = 0; i < plan->relmap_count; ++i)
		if (!plan->relmap_inputs[i].captured || !plan->relmap_inputs[i].applied)
			return false;
	/* Querying an incomplete batch grants nothing but does not consume it.
	 * Once all receipts exist, even an ERROR during revalidation is sticky. */
	if (plan->relmap_count == 0)
		return true;
	plan->relmap_failed = true;
	for (uint32 i = 0; i < plan->relmap_count && ok; ++i) {
		const ColdRelmapInput *entry = &plan->relmap_inputs[i];
		const ClusterColdRelmapInputV1 *input = &entry->input;
		ok = relmap_current(typed, fence, input) && relmap_side_matches(typed, input, NULL)
			&& relmap_entry_pin(plan, entry, true)
			&& relmap_entry_recheck(entry, true)
			&& relmap_current(typed, fence, input) && relmap_entry_pin(plan, entry, true)
			&& relmap_side_matches(typed, input, NULL);
	}
	if (ok)
		plan->relmap_failed = false;
	return ok;
}

/* The original plan owns these immutable saved values across EOR. Reading
 * them cannot reuse pass-2's expired replay window as current authority. */
static uint32
relmap_replay_count(const ClusterColdTypedV1 *typed, bool pending_only)
{
	const ClusterColdPlanV1 *plan;

	if (typed == NULL || typed->refusal != CLUSTER_COLD_OK || !plan_valid(typed->plan))
		return UINT32_MAX;
	plan = typed->plan;
	if (plan->phase != COLD_PHASE_SEALED || plan->relmap_failed
		|| (!pending_only && plan->relmap_create_count != 0)
		|| !cold_relmap_inputs_bounded(plan))
		return UINT32_MAX;
	if (plan->relmap_count == 0)
		return plan->relmap_inputs == NULL ? 0 : UINT32_MAX;
	if (plan->relmap_inputs == NULL || typed->replay_count == 0
		|| typed->replay_count > typed->participant_count
		|| typed->participant_count > CLUSTER_COLD_MAX_PARTICIPANTS
		|| typed->participant_count != plan->participant_count)
		return UINT32_MAX;
	for (uint32 i = 0; i < plan->relmap_count; ++i) {
		const ColdRelmapInput *entry = &plan->relmap_inputs[i];
		const ClusterColdRelmapInputV1 *input = &entry->input;
		uint32 p = input->participant;

		if (!entry->captured || !entry->attempted || !entry->applied
			|| p >= typed->replay_count || input->frame.participant != p
			|| input->staged.identity.system_identifier != typed->system_identifier
			|| !cold_relmap_cut_equal(&input->cut, &typed->participants[p])
			|| memcmp(&input->source, &typed->sources[p], sizeof(input->source)) != 0)
			return UINT32_MAX;
	}
	return plan->relmap_count;
}

/* Pending and creation remain separate conjuncts. Sharing their original
 * pending checks does not let older consumers accept a creation obligation. */
bool
cluster_cold_typed_relmap_ready_v1(ClusterColdTypedV1 *typed, struct ClusterRecoveryFencePlan *fence)
{
	return relmap_ready(typed, fence, false);
}

bool
cluster_cold_typed_relmap_pending_ready_v1(ClusterColdTypedV1 *typed,
	struct ClusterRecoveryFencePlan *fence)
{
	return relmap_ready(typed, fence, true);
}

uint32
cluster_cold_typed_relmap_replay_count_v1(const ClusterColdTypedV1 *typed)
{
	return relmap_replay_count(typed, false);
}

uint32
cluster_cold_typed_relmap_pending_count_v1(const ClusterColdTypedV1 *typed)
{
	return relmap_replay_count(typed, true);
}

static ClusterColdRelmapReplayReceiptV1
relmap_replay_input(const ClusterColdTypedV1 *typed, uint32 index, bool pending_only)
{
	ClusterColdRelmapReplayReceiptV1 value = {0};
	uint32 count = relmap_replay_count(typed, pending_only);

	if (count == UINT32_MAX || index >= count)
		return value;
	value.count = count;
	value.index = index;
	memcpy(&value.input, &typed->plan->relmap_inputs[index].input, sizeof(value.input));
	return value;
}

ClusterColdRelmapReplayReceiptV1
cluster_cold_typed_relmap_replay_input_v1(const ClusterColdTypedV1 *typed, uint32 index)
{
	return relmap_replay_input(typed, index, false);
}

ClusterColdRelmapReplayReceiptV1
cluster_cold_typed_relmap_pending_input_v1(const ClusterColdTypedV1 *typed, uint32 index)
{
	return relmap_replay_input(typed, index, true);
}

typedef struct RelmapReplayCheck {
	const struct ClusterRecoveryStartV1 *start;
	const ClusterColdTypedV1 *typed;
	ClusterColdPlanV1 *plan;
	const ColdRelmapInput *original, *saved;
	uint32 count, replay_count, participant_count;
	uint64 system_identifier;
} RelmapReplayCheck;

static bool
relmap_recheck_current(const RelmapReplayCheck *check)
{
	const ClusterColdTypedV1 *typed = check->typed;
	const ClusterColdPlanV1 *plan = check->plan;

	/* Revalidate the opaque owner before dereferencing its borrowed inputs.
	 * The saved array also detects a provider changing a receipt already read. */
	if (!ClusterColdRecoveryRelmapCurrent(check->start)
		|| ClusterColdRecoveryTxInputs(check->start) != typed
		|| typed->refusal != CLUSTER_COLD_OK || typed->plan != plan || !plan_valid(plan)
		|| plan->phase != COLD_PHASE_SEALED || !plan->relmap_failed
		|| plan->relmap_inputs != check->original || plan->relmap_count != check->count
		|| typed->replay_count != check->replay_count
		|| typed->participant_count != check->participant_count
		|| plan->participant_count != check->participant_count
		|| typed->system_identifier != check->system_identifier
		|| memcmp(check->original, check->saved, (Size)check->count * sizeof(*check->saved)) != 0)
		return false;
	for (uint32 i = 0; i < check->count; ++i) {
		const ClusterColdRelmapInputV1 *input = &check->saved[i].input;
		uint32 p = input->participant;
		if (p >= check->replay_count || !cold_relmap_cut_equal(&input->cut, &typed->participants[p])
			|| memcmp(&input->source, &typed->sources[p], sizeof(input->source)) != 0)
			return false;
	}
	return true;
}

static bool
relmap_replay_recheck(const struct ClusterRecoveryStartV1 *start, bool pending_only)
{
	RelmapReplayCheck check = {0};
	ColdRelmapInput *volatile saved = NULL;
	ClusterColdPlanV1 *volatile cleanup_plan = NULL;
	volatile Size bytes = 0;
	volatile bool ok = false;
	bool held = false;

	if (start == NULL || MyBackendType != B_STARTUP || CritSectionCount != 0)
		return false;
	ForEachLWLockHeldByMe(relmap_recheck_held_lock, &held);
	if (held)
		return false;
	PG_TRY();
	{
		do {
			if (!ClusterColdRecoveryRelmapCurrent(start))
				break;
			check.start = start;
			check.typed = ClusterColdRecoveryTxInputs(start);
			check.count = relmap_replay_count(check.typed, pending_only);
			if (check.typed == NULL || !plan_valid(check.typed->plan))
				break;
			check.plan = cleanup_plan = check.typed->plan;
			/* The first Start provider is inside TRY too. Once original inputs
			 * are located, all incomplete batches and provider/I/O failures are
			 * sticky before any further external call or allocation. */
			check.plan->relmap_failed = true;
			if (check.count == 0 || check.count == UINT32_MAX)
				break;
			check.original = check.plan->relmap_inputs;
			check.replay_count = check.typed->replay_count;
			check.participant_count = check.typed->participant_count;
			check.system_identifier = check.typed->system_identifier;
			saved = cold_plan_scratch(check.plan, (Size)check.count * sizeof(*saved), NULL);
			if (saved == NULL)
				break;
			bytes = (Size)check.count * sizeof(*saved);
			memcpy(saved, check.original, bytes);
			check.saved = saved;
			ok = enableFsync && cluster_relmap_authority_x_held() && relmap_recheck_current(&check);
			/* Complete the original batch preflight before opening any file. */
			for (uint32 i = 0; i < check.count && ok; ++i) {
				const ColdRelmapInput *entry = &check.saved[i];
				ok = (entry->cut == RELMAP_CUT_INVALID || entry->cut == RELMAP_CUT_STAGE_STAGE
					|| entry->settled == RELMAP_CUT_NEW_NEW || entry->settled == RELMAP_CUT_OLD_OLD)
					&& cold_relmap_inputs_valid(check.plan, &entry->input, 1) == CLUSTER_COLD_OK
					&& relmap_side_matches(check.typed, &entry->input, NULL)
					&& relmap_entry_pin(check.plan, entry, true);
			}
			for (uint32 i = 0; i < check.count && ok; ++i) {
				const ColdRelmapInput *entry = &check.saved[i];
				ok = relmap_recheck_current(&check) && relmap_entry_pin(check.plan, entry, true)
					&& relmap_entry_recheck(entry, false)
					&& relmap_recheck_current(&check) && relmap_entry_pin(check.plan, entry, true)
					&& relmap_side_matches(check.typed, &entry->input, NULL);
			}
			/* A later file/provider may invalidate an earlier pin. Recheck the
			 * entire original batch and owner before publishing this observation. */
			for (uint32 i = 0; i < check.count && ok; ++i)
				ok = relmap_entry_pin(check.plan, &check.saved[i], true)
					&& relmap_side_matches(check.typed, &check.saved[i].input, NULL);
			ok = ok && relmap_recheck_current(&check);
		} while (false);
	}
	PG_CATCH();
	{
		ClusterColdRecoveryRelmapFail(start);
		if (saved != NULL) {
			cold_free(saved);
			cold_plan_release(cleanup_plan, bytes);
		}
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (saved != NULL) {
		cold_free(saved);
		cold_plan_release(cleanup_plan, bytes);
	}
	if (ok)
		check.plan->relmap_failed = false;
	else
		ClusterColdRecoveryRelmapFail(start);
	return ok;
}

bool
cluster_cold_relmap_replay_recheck_v1(const struct ClusterRecoveryStartV1 *start)
{
	return relmap_replay_recheck(start, false);
}

bool
cluster_cold_relmap_pending_replay_recheck_v1(const struct ClusterRecoveryStartV1 *start)
{
	return relmap_replay_recheck(start, true);
}

/* Immutable evidence lives in the original typed plan, not in Start's output.
 * All FD custody is local; failure never retires the original pin carrier. */
typedef struct ColdRelmapTerminalEntry {
	ColdRelmapInput input;
	ClusterRelmapTerminalCustodyV1 native;
} ColdRelmapTerminalEntry;

typedef struct ColdRelmapTerminal {
	ClusterColdTypedV1 *typed;
	ClusterColdPlanV1 *plan;
	const ColdRelmapInput *original;
	ClusterRelmapRecoveryPins *pins;
	const struct ClusterRecoveryStartV1 *start;
	const struct ClusterRecoveryFencePlan *fence, *typed_fence;
	ClusterRecoveryCheckpointOwnerV1 owner;
	ClusterWalWriterToken writer;
	uint8 operation[16];
	uint64 install_generation, system_identifier;
	pid_t pid;
	uint32 count, participants, replay_count;
	bool failed, sealed;
	uint8 digest[PG_SHA256_DIGEST_LENGTH];
	ClusterWalSourceRef sources[CLUSTER_COLD_MAX_PARTICIPANTS];
	ClusterColdParticipantV1 cuts[CLUSTER_COLD_MAX_PARTICIPANTS];
	ClusterControlRootSnapshot roots[CLUSTER_COLD_MAX_PARTICIPANTS];
	ClusterWalRecoveryCheckpointV1 checkpoints[CLUSTER_COLD_MAX_PARTICIPANTS];
	const RfSideOnlinePlanV1 *sides[CLUSTER_COLD_MAX_PARTICIPANTS];
	ColdRelmapTerminalEntry entries[FLEXIBLE_ARRAY_MEMBER];
} ColdRelmapTerminal;

static Size
relmap_terminal_bytes(uint32 count)
{
	if (count != 0 && (SIZE_MAX - offsetof(ColdRelmapTerminal, entries)) / count < sizeof(ColdRelmapTerminalEntry))
		return SIZE_MAX;
	return offsetof(ColdRelmapTerminal, entries) + (Size)count * sizeof(ColdRelmapTerminalEntry);
}

/* Process-local complete-batch summary, never a persistent/wire identity or
 * qualification. Hash saved value fields and canonical staged bytes, excluding
 * pointers, descriptors and locks. Each page describes this same ordered batch. */
static bool
relmap_terminal_digest(ColdRelmapTerminal *receipt)
{
	pg_cryptohash_ctx *ctx = pg_cryptohash_create(PG_SHA256);
	bool ok;
	if (ctx == NULL) return false;
	ok = pg_cryptohash_init(ctx) >= 0
		&& pg_cryptohash_update(ctx, (const uint8 *)&receipt->count, sizeof(receipt->count)) >= 0;
	for (uint32 p = 0; p < receipt->participants && ok; ++p)
		ok = pg_cryptohash_update(ctx, (const uint8 *)&receipt->sources[p], sizeof(receipt->sources[p])) >= 0
			&& pg_cryptohash_update(ctx, (const uint8 *)&receipt->roots[p], sizeof(receipt->roots[p])) >= 0
			&& pg_cryptohash_update(ctx, (const uint8 *)&receipt->checkpoints[p], sizeof(receipt->checkpoints[p])) >= 0;
	for (uint32 i = 0; i < receipt->count && ok; ++i) {
		const ColdRelmapTerminalEntry *entry = &receipt->entries[i];
		const ClusterColdRelmapInputV1 *in = &entry->input.input;
		unsigned char encoded[CLUSTER_RELMAP_FILE_SIZE_V2];
		bool managed = in->frame.info == XLOG_RELMAP_UPDATE_V2;
		Size len = managed ? sizeof(encoded) : CLUSTER_RELMAP_V2_FILE_SIZE;
		ok = (managed ? cluster_relmap_file_encode_v2(&in->file_identity, &in->staged, encoded, len)
					  : cluster_relmap_v2_encode(&in->staged, encoded, len) == CLUSTER_RELMAP_V2_VALID)
			&& pg_cryptohash_update(ctx, (const uint8 *)&in->participant, sizeof(in->participant)) >= 0
			&& pg_cryptohash_update(ctx, (const uint8 *)&in->cut, sizeof(in->cut)) >= 0
			&& pg_cryptohash_update(ctx, (const uint8 *)&in->source, sizeof(in->source)) >= 0
			&& pg_cryptohash_update(ctx, (const uint8 *)&in->frame, sizeof(in->frame)) >= 0
			&& pg_cryptohash_update(ctx, encoded, len) >= 0
			&& (entry->input.cut == RELMAP_CUT_INVALID
				|| (pg_cryptohash_update(ctx, (const uint8 *)&entry->input.cut, sizeof(entry->input.cut)) >= 0
					&& pg_cryptohash_update(ctx, (const uint8 *)&entry->input.settled, sizeof(entry->input.settled)) >= 0))
			&& pg_cryptohash_update(ctx, (const uint8 *)&entry->native.terminal,
				sizeof(entry->native.terminal)) >= 0;
	}
	ok = ok && pg_cryptohash_final(ctx, receipt->digest, sizeof(receipt->digest)) >= 0;
	pg_cryptohash_free(ctx);
	return ok;
}

static void
relmap_terminal_release(void *value)
{
	ColdRelmapTerminal *receipt = value;
	ClusterColdPlanV1 *plan = receipt->plan;
	Size bytes = relmap_terminal_bytes(receipt->count);
	for (uint32 i = 0; i < receipt->count; ++i)
		cluster_clog_native_recovery_base_release_v1(&receipt->entries[i].native.held);
	cold_free(receipt);
	cold_plan_release(plan, bytes);
}

/* The original replay owner moves NULL to this exact fence after scope leave;
 * Start requires the completed transfer. No other fence is a valid successor.
 * Value identity only. No old cold-scope provider, terminal reader, CLOG I/O
 * or expired role permission is used by the Start path. */
static bool
relmap_terminal_inputs(const ColdRelmapTerminal *receipt)
{
	const ClusterColdTypedV1 *typed = receipt->typed;
	const ClusterColdPlanV1 *plan = receipt->plan;
	if (receipt->pid != getpid() || typed->refusal != CLUSTER_COLD_OK
		|| typed->plan != plan || !plan_valid(plan)
		|| (typed->tx_fence != receipt->typed_fence && typed->tx_fence != receipt->fence) || plan->phase != COLD_PHASE_SEALED
		|| plan->relmap_terminal != receipt || !plan->relmap_terminal_attempted
		|| plan->relmap_inputs != receipt->original || plan->relmap_count != receipt->count
		|| plan->relmap_recovery != receipt->pins
		|| typed->participant_count != receipt->participants
		|| plan->participant_count != receipt->participants
		|| typed->replay_count != receipt->replay_count
		|| typed->system_identifier != receipt->system_identifier)
		return false;
	for (uint32 p = 0; p < receipt->participants; ++p) {
		ClusterControlRootSnapshot root;
		ClusterWalRecoveryCheckpointV1 checkpoint;
		if (!cluster_cold_typed_checkpoint_v1(typed, p, &root, &checkpoint)
			|| memcmp(&root, &receipt->roots[p], sizeof(root)) != 0
			|| memcmp(&checkpoint, &receipt->checkpoints[p], sizeof(checkpoint)) != 0
			|| memcmp(&typed->sources[p], &receipt->sources[p], sizeof(receipt->sources[p])) != 0
			|| !cold_relmap_cut_equal(&typed->participants[p], &receipt->cuts[p])
			|| typed->side_plans[p] != receipt->sides[p])
			return false;
	}
	for (uint32 i = 0; i < receipt->count; ++i) {
		const ColdRelmapInput *entry = &receipt->entries[i].input;
		if (memcmp(&receipt->original[i], entry, sizeof(*entry)) != 0
			|| !relmap_entry_pin(plan, entry, true)
			|| !relmap_side_matches(typed, &entry->input, NULL))
			return false;
	}
	return true;
}

static bool
relmap_terminal_start(ColdRelmapTerminal *receipt,
	const struct ClusterRecoveryStartV1 *start, ClusterRecoveryCheckpointOwnerV1 *owner)
{
	ClusterWalWriterToken writer;
	uint8 operation[16];
	uint64 generation;
	if (MyBackendType != B_STARTUP || RecoveryInProgress() || CritSectionCount != 0
		|| !ClusterColdRecoveryRelmapCurrent(start)
		|| ClusterColdRecoveryTxInputs(start) != receipt->typed
		|| receipt->typed->tx_fence != receipt->fence
		|| !ClusterColdRecoveryTxCheckpointOwnerV1(start, owner)
		|| owner->owner_pid != MyProcPid || owner->owner_boot == 0
		|| owner->start_generation == 0 || owner->start_serial == 0
		|| !relmap_terminal_inputs(receipt)
		|| !ClusterStartupInstalledRecoveryWriterV1(&writer, operation, &generation)
		|| generation == 0 || owner->install_generation != generation
		|| memcmp(&owner->writer, &writer, sizeof(writer)) != 0
		|| memcmp(owner->operation_uuid, operation, sizeof(operation)) != 0)
		return false;
	/* The installed writer exists only after native DONE. Bind it once via
	 * this original Start; capture never borrows that later role permission.
	 * Start serial may advance under the same original generation; Current
	 * and CheckpointOwner retain responsibility for that current serial. */
	if (receipt->start == NULL) {
		receipt->start = start;
		receipt->owner = *owner;
		receipt->writer = writer;
		memcpy(receipt->operation, operation, sizeof(operation));
		receipt->install_generation = generation;
	}
	return receipt->start == start && receipt->owner.owner_pid == owner->owner_pid
		&& receipt->owner.owner_boot == owner->owner_boot
		&& receipt->owner.start_generation == owner->start_generation
		&& receipt->install_generation == generation
		&& memcmp(&receipt->writer, &writer, sizeof(writer)) == 0
		&& memcmp(receipt->operation, operation, sizeof(operation)) == 0;
}

/* Keep the foreign guard snapshot or the founder's original grant stamp
 * on the stack until the native reader has transferred its descriptor. */
typedef struct RelmapTerminalWitness {
	const ClusterRecoverySerialGuard *guard;
	ClusterRecoverySerialGuard serial;
	uint64 id;
} RelmapTerminalWitness;

static bool
relmap_terminal_witness(ColdRelmapTerminal *receipt, struct ClusterRecoveryFencePlan *fence,
	const ClusterColdRelmapInputV1 *input, RelmapTerminalWitness *out)
{
	ClusterThreadRecoveryAuthorityV1 authority;
	if (input->source.claim.identity.origin_node_id == cluster_node_id) {
		if (input->participant != receipt->typed->own_participant || input->frame.info != XLOG_RELMAP_UPDATE_V2)
			return false;
		out->id = cluster_cold_founder_terminal_current_v1(receipt->typed, fence);
		out->guard = NULL;
	} else {
		if (!cluster_cold_typed_terminal_authority_v1(receipt->typed, fence, input->participant, &authority)
			|| !authority.serial_guard)
			return false;
		out->guard = authority.serial_guard;
		out->serial = *out->guard;
		out->id = out->serial.lock_request.request_id;
	}
	return out->id != 0;
}

static bool
relmap_witness_held(const RelmapTerminalWitness *w, const ColdRelmapTerminal *receipt,
	const ClusterColdRelmapInputV1 *input)
{
	if (w->guard)
		return input->source.claim.identity.origin_node_id != cluster_node_id
			&& w->guard->held && !w->guard->release_uncertain
			&& !memcmp(w->guard, &w->serial, sizeof(w->serial));
	return w->id != 0 && relmap_input_bound(receipt->typed, input)
		&& input->participant == receipt->typed->own_participant
		&& !receipt->typed->source_drained[input->participant]
		&& input->source.claim.identity.origin_node_id == cluster_node_id
		&& input->source.claim.identity.origin_thread_id == cluster_node_id + 1
		&& cluster_recovery_merge_founder_serial_v1(receipt->fence, input->cut.thread_id) == w->id;
}

typedef struct ColdRelmapTerminalEpisode {
	ColdRelmapTerminal *receipt;
	uint32 entry;
	RelmapTerminalWitness witness;
} ColdRelmapTerminalEpisode;

static bool
relmap_episode_permitted(void *arg, int origin)
{
	ColdRelmapTerminalEpisode *episode = arg;
	ColdRelmapTerminal *receipt = episode->receipt;
	const ClusterColdPlanV1 *plan = receipt->plan;
	return receipt->pid == getpid() && MyBackendType == B_STARTUP && RecoveryInProgress()
		&& CritSectionCount == 0 && !receipt->sealed && receipt->failed
		&& receipt->typed->refusal == CLUSTER_COLD_OK && receipt->typed->plan == plan
		&& plan->phase == COLD_PHASE_SEALED && plan->relmap_terminal == receipt
		&& plan->relmap_terminal_attempted && episode->entry < receipt->count
		&& plan->relmap_inputs == receipt->original && plan->relmap_count == receipt->count
		&& receipt->entries[episode->entry].input.input.source.claim.identity.origin_node_id == origin
		&& relmap_witness_held(&episode->witness, receipt, &receipt->entries[episode->entry].input.input);
}

static bool
relmap_episode_current(void *arg, const ClusterWalInputV1 *selected)
{
	ColdRelmapTerminalEpisode *episode = arg;
	ColdRelmapTerminal *receipt = episode->receipt;
	const ClusterColdRelmapInputV1 *input = &receipt->entries[episode->entry].input.input;
	RelmapTerminalWitness current = {0};
	uint32 p = input->participant;
	if (!relmap_episode_permitted(arg, input->source.claim.identity.origin_node_id)
		|| !relmap_terminal_inputs(receipt) || !relmap_current(receipt->typed, (struct ClusterRecoveryFencePlan *)receipt->fence, input)
		|| !relmap_terminal_witness(receipt, (struct ClusterRecoveryFencePlan *)receipt->fence, input, &current)
		|| current.guard != episode->witness.guard || current.id != episode->witness.id
		|| !relmap_witness_held(&episode->witness, receipt, input)
		|| !rf_side_online_plan_recovery_single_source_v1(receipt->sides[p], &input->source)
		|| !rf_side_online_plan_replay_start_matches_v1(receipt->sides[p],
			input->source.claim.identity.origin_thread_id, input->source.claim.identity.origin_owner_incarnation,
			input->source.claim.database_incarnation, input->cut.native_redo))
		return false;
	return selected == NULL || (selected->kind == CLUSTER_WAL_INPUT_CHECKPOINT
		&& memcmp(&selected->source, &input->source, sizeof(input->source)) == 0
		&& memcmp(&selected->checkpoint, &receipt->roots[p], sizeof(selected->checkpoint)) == 0
		&& selected->checkpoint_start == receipt->checkpoints[p].checkpoint_start
		&& selected->native_redo == input->cut.native_redo
		&& memcmp(&selected->native_checkpoint, &receipt->checkpoints[p].checkpoint, sizeof(CheckPoint)) == 0
		&& memcmp(selected->native_window, receipt->checkpoints[p].native_window,
			CLUSTER_RELMAP_CHECKPOINT_WINDOW_SIZE) == 0);
}

static bool
relmap_episode_visit(void *arg, ClusterUndoRecoveryCheckpointVisitorV1 visitor, void *visitor_arg)
{
	ColdRelmapTerminalEpisode *episode = arg;
	ColdRelmapTerminal *receipt = episode->receipt;
	struct ClusterRecoveryFencePlan *fence = (struct ClusterRecoveryFencePlan *)receipt->fence;
	return relmap_episode_current(arg, NULL)
		&& (episode->witness.guard
			? cluster_cold_typed_terminal_visit_v1(receipt->typed, fence,
				receipt->entries[episode->entry].input.input.participant, visitor, visitor_arg)
			: cluster_cold_founder_terminal_visit_v1(receipt->typed, fence, visitor, visitor_arg))
		&& relmap_episode_current(arg, NULL);
}

typedef struct RelmapFinishProof {
	ColdRelmapTerminal *receipt;
	const ColdRelmapTerminalEntry *entry;
	RelmapTerminalWitness witness;
} RelmapFinishProof;

/* Each row owns its original descriptor. This check uses fstat and the
 * existing mutation observation only, including under RelationMappingLock. */
static bool
relmap_terminal_fds_current(const ColdRelmapTerminal *receipt)
{
	for (uint32 i = 0; i < receipt->count; ++i)
		if (!cluster_clog_native_terminal_current_v1(receipt->entries[i].native.held))
			return false;
	return true;
}

/* Under the mapping lock use only the original in-process witnesses and
 * held descriptors. Physical source selection belongs before the grant. */
static bool
relmap_finish_bound(const RelmapFinishProof *proof)
{
	const ColdRelmapTerminal *receipt = proof->receipt;
	const ColdRelmapTerminalEntry *entry = proof->entry;
	const ClusterColdRelmapInputV1 *input = &entry->input.input;
	return receipt->pid == getpid() && receipt->typed->plan == receipt->plan
		&& receipt->plan->relmap_terminal == receipt && receipt->failed && !receipt->sealed
		&& relmap_witness_held(&proof->witness, receipt, input)
		&& entry->native.scope_serial == proof->witness.id
		&& receipt->plan->relmap_disk_checked && receipt->plan->relmap_failed
		&& receipt->typed->refusal == CLUSTER_COLD_OK && receipt->pins == receipt->plan->relmap_recovery
		&& receipt->pins != NULL && relmap_entry_pin(receipt->plan, &entry->input, true)
		&& entry->native.terminal.top_full_xid == input->staged.pending_owner.top_full_xid
		&& !memcmp(&entry->native.selected.source, &input->source, sizeof(input->source));
}

static bool
relmap_finish_current(void *arg)
{
	const RelmapFinishProof *proof = arg;

	return relmap_finish_bound(proof) && cluster_clog_native_terminal_current_v1(proof->entry->native.held);
}

/* A modifying row may have waited for MappingLock after the whole-batch
 * preflight. Use the same held set at the installer's mutation boundaries,
 * even for rows whose pair was already settled. */
static bool
relmap_finish_write_current(void *arg)
{
	const RelmapFinishProof *proof = arg;

	return relmap_finish_bound(proof) && relmap_terminal_fds_current(proof->receipt);
}

static bool
relmap_finish_proof(RelmapFinishProof *proof, struct ClusterRecoveryFencePlan *fence)
{
	return relmap_terminal_witness(proof->receipt, fence, &proof->entry->input.input, &proof->witness)
		&& relmap_finish_current(proof);
}

static bool
relmap_settle_cuts(ColdRelmapTerminal *receipt, struct ClusterRecoveryFencePlan *fence)
{
	if (!receipt->plan->relmap_disk_required)
		return true;
	/* Original Startup publishes its cohort endpoint receipt only after
	 * counted replay and the durability barrier. Its separate drain witness
	 * exists only for a nonempty foreign replay interval. */
	if (!cluster_cold_typed_xid_sources_ready_v1(receipt->typed))
		return false;
	for (uint32 p = 0; p < receipt->replay_count; ++p) {
		const ClusterColdParticipantV1 *cut = &receipt->cuts[p];
		bool needs_drain = p != receipt->typed->own_participant && cut->native_redo < cut->tail_end;

		if (cut->native_redo == InvalidXLogRecPtr || cut->native_redo > cut->tail_end
			|| receipt->typed->source_drained[p] != needs_drain)
			return false;
	}
	if (!receipt->plan->relmap_disk_checked || !relmap_disk_inventory(receipt->typed, fence, false))
		return false;
	/* No overwrite until every held terminal, physical pair and source in
	 * the batch has been checked. In particular a late polarity conflict
	 * cannot leave a valid prefix installed. */
	for (uint32 i = 0; i < receipt->count; ++i) {
		ColdRelmapTerminalEntry *entry = &receipt->entries[i];
		ClusterRelmapDiskCut cut = entry->input.cut;
		RelmapFinishProof proof = {receipt, entry};
		if (!relmap_finish_proof(&proof, fence))
			return false;
		if (cut != RELMAP_CUT_STAGE_STAGE && !cluster_relmap_recovery_cut_permits(cut, entry->native.terminal.status))
			ereport(PANIC, (errmsg("recovered relation mapping files contradict the transaction outcome")));
	}
	for (uint32 i = 0; i < receipt->count; ++i) {
		ColdRelmapTerminalEntry *entry = &receipt->entries[i];
		const ClusterColdRelmapInputV1 *input = &entry->input.input;
		ClusterRelmapDiskCut target = entry->native.terminal.status == TRANSACTION_STATUS_COMMITTED
			? RELMAP_CUT_NEW_NEW : RELMAP_CUT_OLD_OLD;
		RelmapFinishProof proof = {receipt, entry};
		bool acquired, ok;
		if (entry->input.cut == RELMAP_CUT_STAGE_STAGE)
			continue;
		if (!relmap_finish_proof(&proof, fence) || !relmap_terminal_inputs(receipt)
			|| !relmap_mapping_enter(LW_EXCLUSIVE, false, &acquired))
			return false;
		PG_TRY();
		{
			ok = relmap_input_bound(receipt->typed, input)
				&& cold_relmap_write_sources_current(receipt->typed, fence)
				&& cluster_relmap_recovery_finish_cut(&input->file_identity, &input->staged,
					entry->input.cut, &entry->native.terminal,
					entry->input.cut == target ? relmap_finish_current : relmap_finish_write_current, &proof);
		}
		PG_CATCH();
		{
			HOLD_INTERRUPTS();
			LWLockRelease(RelationMappingLock);
			PG_RE_THROW();
		}
		PG_END_TRY();
		LWLockRelease(RelationMappingLock);
		if (!ok || !relmap_current(receipt->typed, fence, input) || !relmap_finish_current(&proof))
			return false;
		entry->input.settled = target;
		receipt->plan->relmap_inputs[i].settled = entry->input.settled;
	}
	for (uint32 i = 0; i < receipt->count; ++i)
		if (!relmap_entry_recheck(&receipt->entries[i].input, false))
			return false;
	return cold_relmap_registry_current(receipt->typed, fence);
}

static bool
relmap_terminal_capture(ClusterColdTypedV1 *typed,
	struct ClusterRecoveryFencePlan *fence, bool pending_only)
{
	ClusterColdPlanV1 *plan;
	ColdRelmapTerminal *receipt;
	ClusterRelmapRecoveryHandle *volatile handle = NULL;
	uint32 count;
	bool held = false;
	volatile bool ok = false;

	if (typed == NULL || fence == NULL || !plan_valid(typed->plan))
		return false;
	plan = typed->plan;
	if (plan->relmap_terminal_attempted)
		return false;
	count = relmap_replay_count(typed, pending_only);
	/* Lock the attempt before any provider/allocation; partial capture never
	 * becomes an empty successful batch and cannot be retried. */
	plan->relmap_terminal_attempted = true;
	if (count == UINT32_MAX || (pending_only && count == 0)
		|| typed->participant_count > CLUSTER_COLD_MAX_PARTICIPANTS
		|| (typed->tx_fence != NULL && typed->tx_fence != fence)
		|| MyBackendType != B_STARTUP || !RecoveryInProgress() || CritSectionCount != 0) {
		plan->relmap_failed = true;
		return false;
	}
	ForEachLWLockHeldByMe(relmap_recheck_held_lock, &held);
	if (held) { plan->relmap_failed = true; return false; }
	/* Declarations are unique namespaces; reject an inconsistent saved batch
	 * in full before its first native reader. */
	for (uint32 i = 0; i < count; ++i)
		for (uint32 j = 0; j < i; ++j) {
			const ClusterRelmapV2Namespace *a = &plan->relmap_inputs[i].input.staged.identity;
			const ClusterRelmapV2Namespace *b = &plan->relmap_inputs[j].input.staged.identity;
			if (a->system_identifier == b->system_identifier
				&& a->database_incarnation == b->database_incarnation
				&& a->dbid == b->dbid && a->shared == b->shared) {
				plan->relmap_failed = true; return false;
			}
		}
	receipt = cold_plan_scratch(plan, relmap_terminal_bytes(count), NULL);
	if (receipt == NULL) { plan->relmap_failed = true; return false; }
	receipt->plan = plan; receipt->typed = typed; receipt->pid = getpid();
	receipt->fence = fence; receipt->typed_fence = typed->tx_fence;
	receipt->count = count; receipt->participants = typed->participant_count;
	receipt->replay_count = typed->replay_count;
	receipt->system_identifier = typed->system_identifier;
	receipt->original = plan->relmap_inputs; receipt->pins = plan->relmap_recovery;
	receipt->failed = true;
	plan->relmap_terminal = receipt;
	plan->relmap_terminal_bytes = relmap_terminal_bytes(count);
	plan->relmap_terminal_release = relmap_terminal_release;
	for (uint32 p = 0; p < receipt->participants; ++p) {
		receipt->sources[p] = typed->sources[p];
		receipt->cuts[p] = typed->participants[p];
		receipt->sides[p] = typed->side_plans[p];
	}
	for (uint32 i = 0; i < count; ++i)
		receipt->entries[i].input = plan->relmap_inputs[i];
	PG_TRY();
	{
		ok = true;
		for (uint32 p = 0; p < receipt->participants && ok; ++p)
			ok = cluster_cold_typed_checkpoint_v1(typed, p, &receipt->roots[p], &receipt->checkpoints[p]);
		ok = ok && relmap_ready(typed, fence, pending_only);
		plan->relmap_failed = true;
		ok = ok && relmap_terminal_inputs(receipt);
		for (uint32 i = 0; i < count && ok; ++i) {
			ColdRelmapTerminalEntry *entry = &receipt->entries[i];
			const ClusterColdRelmapInputV1 *input = &entry->input.input;
			ClusterRelmapV2View view = {0};
			ClusterRelmapRecoveryTerminalV1 terminal;
			ColdRelmapTerminalEpisode episode = {0};
			ClusterRelmapTerminalEpisodeV1 adapter = {0};
			episode.receipt = receipt; episode.entry = i;
			if (!relmap_terminal_witness(receipt, fence, input, &episode.witness)) {
				ok = false; break;
			}
			adapter.arg = &episode; adapter.current = relmap_episode_current;
			adapter.permitted = relmap_episode_permitted; adapter.visit = relmap_episode_visit;
			adapter.side = typed->side_plans[input->participant];
			if (input->frame.info == XLOG_RELMAP_UPDATE_V2)
				adapter.managed_update = input;
			adapter.serial = episode.witness.id;
			view.committed = view.pending_committed = input->staged.committed;
			view.committed_generation = view.pending_committed_generation = input->staged.committed_generation;
			view.pending = input->staged.pending;
			view.pending_generation = input->staged.pending_generation;
			view.pending_owner = input->staged.pending_owner;
			view.pending_complete = view.has_pending = true;
			ok = relmap_terminal_inputs(receipt)
				&& relmap_current(typed, fence, input)
				&& cluster_relmap_recovery_prepare_episode_v1(&input->staged.identity, &view, &adapter,
					(ClusterRelmapRecoveryHandle **)&handle)
				&& cluster_relmap_recovery_terminal_read(handle, &input->staged.identity, &view, &terminal)
				&& terminal.top_full_xid == input->staged.pending_owner.top_full_xid
				&& (terminal.status == TRANSACTION_STATUS_COMMITTED || terminal.status == TRANSACTION_STATUS_ABORTED)
				&& cluster_relmap_recovery_terminal_detach_v1(handle, &entry->native);
			cluster_relmap_recovery_handle_release_v1((ClusterRelmapRecoveryHandle **)&handle);
			ok = ok && memcmp(&entry->native.selected.source, &input->source, sizeof(input->source)) == 0
				&& memcmp(&entry->native.selected.checkpoint, &receipt->roots[input->participant],
					sizeof(entry->native.selected.checkpoint)) == 0
				&& entry->native.selected.checkpoint_start == receipt->checkpoints[input->participant].checkpoint_start
				&& memcmp(&entry->native.selected.native_checkpoint,
					&receipt->checkpoints[input->participant].checkpoint, sizeof(CheckPoint)) == 0
				&& memcmp(entry->native.selected.native_window,
					receipt->checkpoints[input->participant].native_window, CLUSTER_RELMAP_CHECKPOINT_WINDOW_SIZE) == 0
				&& entry->native.selected.native_redo == input->cut.native_redo
				&& entry->native.selected.checkpoint.validated_tail_lsn_exclusive == input->cut.tail_end
				&& relmap_current(typed, fence, input) && relmap_terminal_inputs(receipt);
		}
		ok = ok && relmap_settle_cuts(receipt, fence) && relmap_terminal_digest(receipt);
		ok = ok && relmap_terminal_fds_current(receipt) && relmap_terminal_inputs(receipt);
		if (ok) {
			receipt->sealed = true; receipt->failed = false;
			plan->relmap_failed = false;
		}
	}
	PG_CATCH();
	{
		plan->relmap_failed = true;
		cluster_relmap_recovery_handle_release_v1((ClusterRelmapRecoveryHandle **)&handle);
		PG_RE_THROW();
	}
	PG_END_TRY();
	return ok;
}

typedef enum RelmapTerminalOutput {
	RELMAP_TERMINAL_WHOLE,
	RELMAP_TERMINAL_SEGMENT,
	RELMAP_TERMINAL_SEGMENT_WITH_FILES,
	RELMAP_TERMINAL_DEBT_PAGE
} RelmapTerminalOutput;

/* Called after the original Start, complete replay inputs, pins and native
 * descriptors have been rechecked. Reject a mixed/incomplete batch even if
 * every entry on the requested page happens to be managed. */
static bool
relmap_terminal_debt_page(const ColdRelmapTerminal *receipt, uint32 offset,
	ClusterColdRelmapDebtPageV2 *out)
{
	const ClusterColdPlanV1 *plan = receipt->plan;
	if (!plan->relmap_disk_required || !plan->relmap_disk_checked || !receipt->pins
		|| receipt->pins->count != receipt->count)
		return false;
	for (uint32 i = 0; i < receipt->count; ++i) {
		const ColdRelmapTerminalEntry *entry = &receipt->entries[i];
		const ClusterColdRelmapInputV1 *in = &entry->input.input;
		const ClusterRelmapRecoveryTerminalV1 *terminal = &entry->native.terminal;
		if (in->frame.info != XLOG_RELMAP_UPDATE_V2 || in->file_identity.kind != CLUSTER_RECOVERY_FILE_RELMAP_V2
			|| in->staged.pending_owner.wal_end != in->frame.end_rec_ptr
			|| terminal->source_cut != in->cut.tail_end)
			return false;
		if (entry->input.cut == RELMAP_CUT_STAGE_STAGE) {
			if (entry->input.settled != RELMAP_CUT_INVALID) return false;
		} else if (entry->input.cut == RELMAP_CUT_INVALID
			|| entry->input.settled != (terminal->status == TRANSACTION_STATUS_COMMITTED
				? RELMAP_CUT_NEW_NEW : RELMAP_CUT_OLD_OLD))
			return false;
	}
	out->count = Min(receipt->count - offset, CLUSTER_COLD_RELMAP_MAX_INPUTS);
	out->total_count = receipt->count;
	out->offset = offset;
	memcpy(out->digest, receipt->digest, sizeof(out->digest));
	for (uint32 i = 0; i < out->count; ++i) {
		const ColdRelmapTerminalEntry *entry = &receipt->entries[offset + i];
		const ClusterColdRelmapInputV1 *in = &entry->input.input;
		ClusterColdRelmapDebtInputV2 *row = &out->entries[i];
		row->file = in->file_identity;
		row->source = in->source;
		row->cut = in->cut;
		row->frame = in->frame;
		row->identity = in->staged.identity;
		row->pending_generation = in->staged.pending_generation;
		row->pending_owner = in->staged.pending_owner;
		row->before = entry->input.cut;
		row->after = row->before == RELMAP_CUT_STAGE_STAGE ? row->before : entry->input.settled;
		row->terminal = entry->native.terminal;
	}
	return true;
}

static bool
relmap_terminal_recheck(const struct ClusterRecoveryStartV1 *start,
	void *output, bool pending_only, uint32 offset, RelmapTerminalOutput mode)
{
	ClusterColdRelmapTerminalPageV2 *page = mode == RELMAP_TERMINAL_SEGMENT_WITH_FILES ? output : NULL;
	ClusterColdRelmapTerminalCheckV1 *out = output; /* first member of a V2 page */
	Size bytes = mode == RELMAP_TERMINAL_DEBT_PAGE ? sizeof(ClusterColdRelmapDebtPageV2)
		: (page ? sizeof(*page) : sizeof(*out));
	const ClusterColdTypedV1 *typed;
	ColdRelmapTerminal *volatile receipt = NULL;
	ClusterRecoveryCheckpointOwnerV1 owner = {0};
	uint32 count;
	volatile bool ok = false;
	bool held = false;

	if (output == NULL || start == NULL
		|| !cluster_recovery_plan_output_distinct_v1(start, output, bytes))
		return false;
	memset(output, 0, bytes);
	/* Locate only borrowed identity before touching output. Both initial
	 * providers are inside TRY: their ERROR still closes the original Start. */
	PG_TRY();
	{
		do {
			if (!ClusterColdRecoveryRelmapCurrent(start))
				break;
			typed = ClusterColdRecoveryTxInputs(start);
			if (typed == NULL || !plan_valid(typed->plan))
				break;
			receipt = typed->plan->relmap_terminal;
			if (receipt == NULL || receipt->failed || !receipt->sealed || typed->plan->relmap_failed)
				break;
			/* A pending-only capture must never open the older mixed-plan gate.
			 * Count the same complete receipts before latching this recheck;
			 * empty pending components have no terminal qualification. */
			count = relmap_replay_count(typed, pending_only);
			receipt->failed = true; typed->plan->relmap_failed = true;
			if (count == UINT32_MAX || count != receipt->count || (pending_only && count == 0)
				|| (mode == RELMAP_TERMINAL_WHOLE && count > CLUSTER_COLD_RELMAP_MAX_INPUTS)
				|| (count == 0 ? offset != 0 : offset >= count))
				break;
			ForEachLWLockHeldByMe(relmap_recheck_held_lock, &held);
			if (held || MyBackendType != B_STARTUP || RecoveryInProgress() || CritSectionCount != 0)
				break;
			ok = relmap_terminal_start(receipt, start, &owner) && relmap_terminal_fds_current(receipt)
				&& relmap_terminal_start(receipt, start, &owner) && relmap_terminal_fds_current(receipt);
			if (!ok) break;
			if (mode == RELMAP_TERMINAL_DEBT_PAGE) {
				ok = relmap_terminal_debt_page(receipt, offset, output);
				if (!ok) break;
			} else {
				for (uint32 i = 0; i < Min(receipt->count - offset, CLUSTER_COLD_RELMAP_MAX_INPUTS); ++i) {
					const ColdRelmapTerminalEntry *entry = &receipt->entries[offset + i];
					out->entries[i].participant = entry->input.input.participant;
					out->entries[i].identity = entry->input.input.staged.identity;
					out->entries[i].generation = entry->input.input.staged.pending_generation;
					out->entries[i].top_full_xid = entry->native.terminal.top_full_xid;
					out->entries[i].status = entry->native.terminal.status;
					out->entries[i].staged = entry->input.input.staged;
					if (page && entry->input.input.frame.info == XLOG_RELMAP_UPDATE_V2)
						page->files[i] = entry->input.input.file_identity;
				}
				out->count = Min(receipt->count - offset, CLUSTER_COLD_RELMAP_MAX_INPUTS);
				out->total_count = receipt->count;
				out->offset = offset;
				memcpy(out->digest, receipt->digest, sizeof(out->digest));
			}
			receipt->failed = false; typed->plan->relmap_failed = false;
		} while (false);
	}
	PG_CATCH();
	{
		ClusterColdRecoveryRelmapFail(start);
		/* No entered provider may leave a previous local result usable. */
		if (receipt != NULL) { receipt->failed = true; receipt->plan->relmap_failed = true; }
		memset(output, 0, bytes);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (!ok) {
		memset(output, 0, bytes);
		ClusterColdRecoveryRelmapFail(start);
	}
	return ok;
}

bool
cluster_cold_relmap_terminal_capture_v1(ClusterColdTypedV1 *typed,
	struct ClusterRecoveryFencePlan *fence)
{
	return relmap_terminal_capture(typed, fence, false);
}

bool
cluster_cold_relmap_pending_terminal_capture_v1(ClusterColdTypedV1 *typed,
	struct ClusterRecoveryFencePlan *fence)
{
	return relmap_terminal_capture(typed, fence, true);
}

bool
cluster_cold_relmap_terminal_recheck_v1(const struct ClusterRecoveryStartV1 *start,
	ClusterColdRelmapTerminalCheckV1 *out)
{
	return relmap_terminal_recheck(start, out, false, 0, RELMAP_TERMINAL_WHOLE);
}

bool
cluster_cold_relmap_pending_terminal_recheck_v1(const struct ClusterRecoveryStartV1 *start,
	ClusterColdRelmapTerminalCheckV1 *out)
{
	return relmap_terminal_recheck(start, out, true, 0, RELMAP_TERMINAL_WHOLE);
}

bool
cluster_cold_relmap_terminal_recheck_segment_v1(const struct ClusterRecoveryStartV1 *start,
	uint32 offset, ClusterColdRelmapTerminalCheckV1 *out)
{
	return relmap_terminal_recheck(start, out, false, offset, RELMAP_TERMINAL_SEGMENT);
}

bool
cluster_cold_relmap_pending_terminal_recheck_segment_v1(const struct ClusterRecoveryStartV1 *start,
	uint32 offset, ClusterColdRelmapTerminalCheckV1 *out)
{
	return relmap_terminal_recheck(start, out, true, offset, RELMAP_TERMINAL_SEGMENT);
}

bool
cluster_cold_relmap_pending_terminal_recheck_segment_v2(const struct ClusterRecoveryStartV1 *start,
	uint32 offset, ClusterColdRelmapTerminalPageV2 *out)
{
	return relmap_terminal_recheck(start, out, true, offset, RELMAP_TERMINAL_SEGMENT_WITH_FILES);
}

bool
cluster_cold_relmap_pending_debt_page_v2(const struct ClusterRecoveryStartV1 *start,
	uint32 offset, ClusterColdRelmapDebtPageV2 *out)
{
	return relmap_terminal_recheck(start, out, true, offset, RELMAP_TERMINAL_DEBT_PAGE);
}

#endif

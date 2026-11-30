/* PGRAC: full ROOT-selected input census; never replay or PI retirement.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "postgres.h"

#ifdef USE_PGRAC_CLUSTER

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "access/xlogreader.h"
#include "access/xlogrecovery.h"
#include "cluster/cluster_cold_recovery.h"
#include "cluster/cluster_cf_enqueue.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_grd.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_ir.h"
#include "cluster/cluster_qvotec.h"
#include "cluster/cluster_recovery_plan.h"
#include "cluster/cluster_recovery_tt_record.h"
#include "cluster/cluster_relmap_retention_census.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_side_online_plan.h"
#include "cluster/cluster_startup_phase.h"
#include "cluster/cluster_wal_inputs.h"
#include "cluster/cluster_wal_retention.h"
#include "cluster/cluster_wal_thread.h"
#include "cluster/cluster_wal_writer.h"
#include "cluster/cluster_wal_cut.h"
#include "cluster/storage/cluster_shared_fs.h"
#include "common/cryptohash.h"
#include "miscadmin.h"
#include "portability/instr_time.h"
#include "postmaster/bgwriter.h"
#include "postmaster/interrupt.h"
#include "postmaster/startup.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "utils/wait_event.h"
#include "utils/resowner.h"

#include "cluster_control_root_private.h"
#include "cluster_recovery_anchor_private.h"
#include "cluster_wal_inputs_job_payload_private.h"
#include "cluster_wal_cut_job_private.h"

typedef enum WalInputsPurpose {
	WAL_INPUTS_ONLINE,
	WAL_INPUTS_COLD_REPLAY,
	WAL_INPUTS_TX_CLOSURE,
	WAL_INPUTS_CTRC_CENSUS
} WalInputsPurpose;

typedef struct ClusterRecoveryTxIoScopeV1 {
	const struct ClusterRecoveryStartV1 *start;
	const ClusterColdTypedV1 *inputs;
	const ClusterColdTopTxCensusEntryV1 *subject;
	uint64 generation, serial;
	ClusterColdTopTxCensusEntryV1 version;
	ClusterControlRootFileToken root;
	ClusterRecoverySerialGuard ir;
	bool ir_ready;
	bool ir_revoked;
} ClusterRecoveryTxIoScopeV1;

#include "cluster/cluster_recovery_debt_internal.h"

typedef struct ClusterRecoveryCtrcReplayOwnerV1 {
	ClusterRecoverySerialRequest request;
	ClusterRecoverySerialGuard ir;
} ClusterRecoveryCtrcReplayOwnerV1;

/* Original full source plan, captured before this scope performs I/O.
 * Only cold census allocates it, in the same creation context as its scope.
 * Mutable scan progress and TX results keep their original separate owners.
 * The bounded native replay owners share its lifetime, not its identity. */
typedef struct ClusterRecoveryCtrcSourcePlanV1 {
	const ClusterRecoveryDebtProjectionV2 *debt_projection;
	uint32 participant_count, replay_count;
	ClusterColdParticipantV1 participants[CLUSTER_COLD_MAX_PARTICIPANTS];
	ClusterWalSourceRef sources[CLUSTER_COLD_MAX_PARTICIPANTS];
	ClusterRecoveryCtrcReplayOwnerV1 replay[CLUSTER_COLD_MAX_PARTICIPANTS];
	uint16 order[CLUSTER_COLD_MAX_PARTICIPANTS];
	bool set_started, set_prepared, set_ready, set_revoked;
} ClusterRecoveryCtrcSourcePlanV1;

typedef struct ClusterRecoveryCtrcIoScopeV1 {
	const struct ClusterRecoveryStartV1 *start;
	const ClusterColdTypedV1 *inputs;
	ClusterRecoveryCtrcSourcePlanV1 *source_plan;
	const ClusterColdCtrcWorkV1 *work;
	uint64 work_generation;
	ClusterRecoveryCheckpointOwnerV1 owner;
	ClusterControlRootFileToken root;
	int namespace_fd;
	bool namespace_verified;
	char namespace_path[MAXPGPATH];
	struct stat namespace_identity;
	bool serial_prepared;
	bool serial_replay;
	uint32 serial_subject;
	ClusterRecoverySerialRequest serial_request;
} ClusterRecoveryCtrcIoScopeV1;

struct ClusterWalInputsV1 {
	uint64 system_identifier;
	uint8 storage_uuid[16];
	ClusterControlRootFileToken token;
	ClusterWalReadPinV1 *pin;
	ClusterWalReadPinOwnerV1 borrowed_owner; /* original Start owns its WALR */
	uint64 generation; /* scope incarnation, independent of continuous WALR */
	ResourceOwner owner;
	pid_t pid;
	bool stale;
	bool suspended;
	/* Immutable copy of the original Startup plan budget in this read scope. */
	bool prepare_deadline_set;
	uint64 prepare_deadline_ns;
	WalInputsPurpose purpose;
	ClusterRecoveryTxIoScopeV1 tx;
	ClusterRecoveryCtrcIoScopeV1 ctrc;
	/* Local dependent custody, never another IR/WALR or recovery owner. The
	 * fixed destructor is installed only by the dormant prepare below. */
	ClusterRelmapRetentionCensus *relmap_census;
	void (*relmap_census_destroy)(ClusterRelmapRetentionCensus *);
	bool relmap_census_attempted;
	uint16 thread_count;
	uint16 threads[CLUSTER_WAL_RETENTION_MAX_THREADS];
	uint32 count;
	ClusterWalInputV1 items[CLUSTER_WAL_INPUTS_MAX];
	/* Job-local minimum sampled after its directory cut, not a Flush promise. */
	ClusterWalWriterToken local_writer;
	XLogRecPtr local_minimum;
	uint32 local_index;
	ClusterWalWriterFlushV1 local_cut;
	ClusterWalCutV1 *remote[CLUSTER_WAL_INPUTS_MAX];
	ClusterWalInputsJobV1 *job; /* Cleanup backlink, never input authority. */
};

StaticAssertDecl(sizeof(ClusterWalInputsV1)
				 <= CLUSTER_WAL_INPUT_JOB_SCOPE_BYTES,
				 "WAL input scope exceeds its payload envelope");

/* Only two consumer classes are valid for either original Aux role. Keep
 * allocation witnesses outside borrowed scopes before dereferencing them. */
static ClusterWalInputsV1 *inputs_job_scopes[CLUSTER_WAL_INPUT_JOB_COUNT / 2];
StaticAssertDecl(2 * sizeof(inputs_job_scopes)
				 <= sizeof(((ClusterWalInputsJobControlBudgetV1 *)0)->scope_locators),
				 "WAL input scope locators exceed their control charge");

bool
cluster_wal_inputs_scope_job_binding_v1(ClusterWalInputsJobV1 *job)
{
	ClusterWalInputsV1 *scope = job->inputs;
	ClusterRecoveryTxIoScopeV1 tx;
	ClusterRecoveryCtrcIoScopeV1 ctrc;

	if (scope == NULL) {
		for (unsigned i = 0; i < lengthof(inputs_job_scopes); ++i)
			if (inputs_job_scopes[i] != NULL && inputs_job_scopes[i]->job == job)
				return false;
		return true;
	}
	if (job->consumer >= CLUSTER_WAL_INPUT_JOB_COUNT
		|| inputs_job_scopes[job->consumer / 2] != scope)
		return false;
	memset(&tx, 0, sizeof(tx));
	memset(&ctrc, 0, sizeof(ctrc));
	ctrc.namespace_fd = -1;
	if (scope->job != job || scope->owner != job->owner || scope->pid != job->owner_pid
		|| scope->purpose != WAL_INPUTS_ONLINE
		|| scope->thread_count > CLUSTER_WAL_RETENTION_MAX_THREADS || scope->count > CLUSTER_WAL_INPUTS_MAX
		|| memcmp(&scope->tx, &tx, sizeof(tx)) != 0 || memcmp(&scope->ctrc, &ctrc, sizeof(ctrc)) != 0)
		return false;
	for (unsigned i = 0; i < lengthof(scope->remote); ++i)
		if (scope->remote[i] != NULL && (i >= scope->count
			|| !cluster_wal_cut_context_binding_v1(scope->remote[i], job->context,
				job->owner, job->owner_pid, &scope->items[i].source)))
			return false;
	if ((job->state == WAL_INPUT_JOB_STATE_BUILDING || job->state == WAL_INPUT_JOB_STATE_USABLE
		 || job->state == WAL_INPUT_JOB_STATE_SUSPENDED
		 || job->pin != NULL) && scope->pin != job->pin)
		return false;
	if (job->state == WAL_INPUT_JOB_STATE_SUSPENDED && (!scope->suspended || scope->stale))
		return false;
	return job->state != WAL_INPUT_JOB_STATE_DONE || (scope->stale && scope->suspended && scope->pin == NULL);
}

bool
cluster_wal_inputs_scope_job_suspended_v1(ClusterWalInputsJobV1 *job)
{
	return cluster_wal_inputs_scope_job_binding_v1(job) && job->inputs != NULL
		&& job->inputs->suspended && !job->inputs->stale;
}

ClusterWalInputsV1 *
cluster_wal_inputs_scope_job_allocate_v1(ClusterWalInputsJobV1 *job)
{
	MemoryContext context = cluster_wal_inputs_job_context_v1(job);
	ClusterWalInputsV1 *scope;

	if (context == NULL || job->state != WAL_INPUT_JOB_STATE_NEW || job->pin != NULL
		|| job->inputs != NULL || inputs_job_scopes[job->consumer / 2] != NULL)
		return NULL;
	scope = MemoryContextAllocZero(context, sizeof(*scope));
	scope->ctrc.namespace_fd = -1;
	scope->pid = job->owner_pid;
	scope->owner = job->owner;
	scope->purpose = WAL_INPUTS_ONLINE;
	scope->job = job;
	inputs_job_scopes[job->consumer / 2] = scope;
	return scope;
}

ClusterWalReadPinV1 **
cluster_wal_inputs_scope_job_pin_slot_v1(ClusterWalInputsJobV1 *job)
{
	if (cluster_wal_inputs_job_context_v1(job) == NULL || job->state != WAL_INPUT_JOB_STATE_BUILDING
		|| job->inputs == NULL || !cluster_wal_inputs_scope_job_binding_v1(job))
		return NULL;
	return &job->inputs->pin;
}

bool
cluster_wal_inputs_scope_job_revoke_v1(ClusterWalInputsJobV1 *job)
{
	if (!cluster_wal_inputs_scope_job_binding_v1(job))
		return false;
	if (job->inputs != NULL) {
		for (unsigned i = 0; i < lengthof(job->inputs->remote); ++i)
			if (job->inputs->remote[i] != NULL
				&& !cluster_wal_cut_cancel_in_context_v1(job->inputs->remote[i], job->context,
					job->owner, job->owner_pid, &job->inputs->items[i].source))
				return false;
		job->inputs->stale = true;
	}
	return true;
}

bool
cluster_wal_inputs_scope_job_drained_v1(ClusterWalInputsJobV1 *job)
{
	if (!cluster_wal_inputs_scope_job_binding_v1(job) || job->pin != NULL
		|| job->cf.state == CF_JOB_RECEIPT_RETIRING || (job->flags & WAL_INPUT_JOB_FLAG_REVOKED) == 0)
		return false;
	if (job->inputs != NULL) {
		for (unsigned i = 0; i < lengthof(job->inputs->remote); ++i)
			if (job->inputs->remote[i] != NULL
				&& !cluster_wal_cut_release_in_context_v1(&job->inputs->remote[i], job->context,
					job->owner, job->owner_pid, &job->inputs->items[i].source))
				return false;
		job->inputs->pin = NULL;
		job->inputs->stale = job->inputs->suspended = true;
	}
	return true;
}

bool
cluster_wal_inputs_scope_job_forget_v1(ClusterWalInputsJobV1 *job)
{
	if (!cluster_wal_inputs_scope_job_binding_v1(job) || job->state != WAL_INPUT_JOB_STATE_DONE
		|| job->pin != NULL || job->cf.state == CF_JOB_RECEIPT_RETIRING)
		return false;
	if (job->inputs != NULL) {
		inputs_job_scopes[job->consumer / 2] = NULL;
		job->inputs->job = NULL;
		job->inputs = NULL;
	}
	return true;
}

/* A locator, not another owner or a grant. Keep the native incarnation outside
 * borrowed allocations so stale/forged views are rejected before dereference. */
static ClusterRecoveryTxRetentionV1 active_tx_retention;
/* A separate purpose locator; borrowing this never makes census a C0 scope. */
static ClusterRecoveryTxRetentionV1 active_ctrc_retention;
static uint64 inputs_scope_generation;

/* Scope retirement clears this locator before freeing either allocation.
 * The captured scope incarnation excludes a same-address replacement. This is
 * an allocation-lifetime check only; actual authority still requires current
 * native holders. It may be used when proof loss requires debt revocation. */
static bool
inputs_ctrc_replays_scope_same(const ClusterRecoveryTxRetentionV1 *original)
{
	return original->scope != NULL && original->scope == active_ctrc_retention.scope
		&& original->scope_generation == active_ctrc_retention.scope_generation
		&& original->serial == active_ctrc_retention.serial
		&& memcmp(&original->input_owner, &active_ctrc_retention.input_owner,
			sizeof(original->input_owner)) == 0;
}

static void inputs_ctrc_replays_release(ClusterWalInputsV1 *inputs);

typedef struct WalInputsWork {
	ControlRootImage root;
	ControlFileData common;
	ClusterWalOriginInputs origin;
	ClusterWalTerminalImage terminal;
	bool cf_attempted;
} WalInputsWork;

/* This I/O job uses native CF/WALR waits, whose CONTROL dispatch runs in
 * other processes. It must never execute inside LMON/LMS dispatch itself. */
static bool
inputs_io_role(bool cold)
{
	if (cold)
		return MyBackendType == B_STARTUP && RecoveryInProgress();
	return MyBackendType == B_BG_WORKER || MyBackendType == B_BG_WRITER
		   || MyBackendType == B_CHECKPOINTER;
}

static bool
inputs_owned(const ClusterWalInputsV1 *inputs)
{
	return inputs != NULL && inputs->pid == getpid() && CurrentResourceOwner != NULL
		   && inputs->owner == CurrentResourceOwner;
}

static bool
inputs_scope_role(const ClusterWalInputsV1 *inputs)
{
	const ClusterColdTypedV1 *typed;
	uint64 generation, serial;
	/* Only the frozen job publication path may make this storage usable. */
	if (inputs->job != NULL)
		return cluster_wal_inputs_job_scope_matches_v1(inputs->job, inputs, false);
	if (inputs->purpose == WAL_INPUTS_CTRC_CENSUS) {
		ClusterRecoveryCheckpointOwnerV1 owner;

		/* WorkCurrent locates the original pointer before dereferencing it.
		 * Snapshot the publication version too: the allocator may reuse it. */
		if (MyBackendType != B_STARTUP || RecoveryInProgress()
			|| !ClusterColdRecoveryCtrcWorkCurrent(inputs->ctrc.start, inputs->ctrc.work)
			|| inputs->ctrc.work->generation != inputs->ctrc.work_generation
			|| !ClusterColdRecoveryTxCheckpointOwnerV1(inputs->ctrc.start, &owner)
			|| memcmp(&owner, &inputs->ctrc.owner, sizeof(owner)) != 0)
			return false;
		typed = ClusterColdRecoveryTxInputs(inputs->ctrc.start);
		return typed != NULL && typed == inputs->ctrc.inputs && typed->census_root_captured
			&& memcmp(&typed->census_root, &inputs->ctrc.root, sizeof(inputs->ctrc.root)) == 0
			&& inputs->ctrc.source_plan != NULL
			&& typed->participant_count == inputs->ctrc.source_plan->participant_count
			&& typed->replay_count == inputs->ctrc.source_plan->replay_count
			&& memcmp(typed->participants, inputs->ctrc.source_plan->participants,
				(Size)typed->participant_count * sizeof(typed->participants[0])) == 0
			&& memcmp(typed->sources, inputs->ctrc.source_plan->sources,
				(Size)typed->participant_count * sizeof(typed->sources[0])) == 0;
	}
	if (inputs->purpose != WAL_INPUTS_TX_CLOSURE)
		return inputs_io_role(inputs->purpose == WAL_INPUTS_COLD_REPLAY);
	if (MyBackendType != B_STARTUP || RecoveryInProgress()
		|| !ClusterColdRecoveryTxSubjectCurrent(inputs->tx.start, inputs->tx.subject,
			&generation, &serial)
		|| generation != inputs->tx.generation || serial != inputs->tx.serial)
		return false;
	typed = ClusterColdRecoveryTxInputs(inputs->tx.start);
	return typed != NULL && typed == inputs->tx.inputs && typed->census_root_captured
		&& memcmp(&typed->census_root, &inputs->tx.root, sizeof(inputs->tx.root)) == 0
		&& memcmp(inputs->tx.subject, &inputs->tx.version, sizeof(inputs->tx.version)) == 0;
}

static int
inputs_prepare_budget(const ClusterWalInputsV1 *inputs, int ceiling)
{
	struct timespec now;
	uint64 ns;
	if (!inputs->prepare_deadline_set)
		return ceiling;
	if (inputs->prepare_deadline_ns == 0)
		return 0;
	if (clock_gettime(CLOCK_MONOTONIC, &now) != 0 || now.tv_sec < 0 || now.tv_nsec < 0
		|| now.tv_nsec >= NS_PER_S || (uint64)now.tv_sec > (UINT64_MAX - NS_PER_S) / NS_PER_S)
		return 0;
	ns = (uint64)now.tv_sec * NS_PER_S + (uint64)now.tv_nsec;
	return ns < inputs->prepare_deadline_ns
			   ? (int)Min((uint64)ceiling, (inputs->prepare_deadline_ns - ns) / NS_PER_MS)
			   : 0;
}
static bool
inputs_prepare_current(const ClusterWalInputsV1 *inputs)
{
	return !inputs->prepare_deadline_set || inputs->prepare_deadline_ns == 0
		   || inputs_prepare_budget(inputs, 1) > 0;
}

static bool
inputs_pin_covers(ClusterWalInputsV1 *inputs, uint16 thread)
{
	if (inputs->purpose == WAL_INPUTS_TX_CLOSURE || inputs->purpose == WAL_INPUTS_CTRC_CENSUS) {
		const struct ClusterRecoveryStartV1 *start = inputs->purpose == WAL_INPUTS_TX_CLOSURE
			? inputs->tx.start : inputs->ctrc.start;
		ClusterWalReadPinOwnerV1 current = ClusterColdRecoveryTxInputOwnerV1(start);

		return inputs->pin == NULL && current.recovery_pin != NULL
			&& memcmp(&current, &inputs->borrowed_owner, sizeof(current)) == 0
			&& cluster_wal_read_pin_owner_covers_v1(&inputs->borrowed_owner, thread);
	}
	return cluster_wal_read_pin_covers_v1(inputs->pin, thread);
}

static bool
inputs_current(ClusterWalInputsV1 *inputs)
{
	return cluster_enabled && cluster_shared_config && inputs_owned(inputs)
		   && inputs_scope_role(inputs) && !inputs->stale && inputs_prepare_current(inputs)
		   && inputs->thread_count > 0 && !inputs->suspended
		   && inputs->thread_count <= CLUSTER_WAL_RETENTION_MAX_THREADS
		   && inputs_pin_covers(inputs, inputs->threads[0]);
}

/* Private selection/claim proof, never a public accessor's current test.
 * Before publication the original pin protects I/O, not partial input use. */
static bool
inputs_build_current(ClusterWalInputsV1 *inputs)
{
	if (inputs->job == NULL)
		return inputs_current(inputs);
	return cluster_enabled && cluster_shared_config && inputs_owned(inputs)
		&& cluster_wal_inputs_job_scope_matches_v1(inputs->job, inputs, true)
		&& !inputs->stale && !inputs->suspended && inputs->thread_count > 0
		&& inputs->thread_count <= CLUSTER_WAL_RETENTION_MAX_THREADS
		&& cluster_wal_read_pin_covers_v1(inputs->pin, inputs->threads[0]);
}

static ClusterControlRootResult
inputs_revalidate(ClusterWalInputsV1 *inputs)
{
	return inputs != NULL && inputs->job != NULL
		? cluster_wal_inputs_job_revalidate_v1(inputs->job) : cluster_wal_inputs_revalidate_v1(inputs);
}

static bool
inputs_source_selected(const ClusterWalSourceRef *source, const ClusterWalSourceRef *selected)
{
	return cluster_wal_claim_v2_ref_valid(&source->claim)
		   && cluster_control_root_identity_equal(&source->claim.identity,
												  &selected->claim.identity)
		   && source->claim.database_incarnation == selected->claim.database_incarnation
		   && source->claim.max_config_generation <= selected->claim.max_config_generation
		   && memcmp(source->claim.claim_sha256, selected->claim.claim_sha256, 32) == 0
		   && source->timeline == selected->timeline;
}

bool
cluster_wal_inputs_recovered_prefix_v1(ClusterWalInputsV1 *inputs,
									   const ClusterWalSourceRef *source, XLogRecPtr *out_end)
{
	const uint32 required
		= CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID
		  | CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID
		  | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID
		  | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_LAST_RECORD_VALID;

	if (out_end != NULL)
		*out_end = InvalidXLogRecPtr;
	if (out_end == NULL || source == NULL || !inputs_current(inputs) || (inputs->purpose != WAL_INPUTS_ONLINE)
		|| source->claim.identity.origin_owner_incarnation == 0)
		return false;
	for (uint32 i = 0; i < inputs->count; i++) {
		const ClusterWalInputV1 *item = &inputs->items[i];
		const ClusterControlRootSnapshot *root = &item->checkpoint;

		if (item->kind != CLUSTER_WAL_INPUT_CHECKPOINT
			|| !inputs_source_selected(source, &item->source))
			continue;
		/* CLOSED certifies DATA, not executor exit. Only the original recovery
		 * terminal combines the isolated writer with fully durable replay. */
		if (root->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
			|| (root->root_flags & required) != required || root->checkpoint_tli != source->timeline
			|| root->tail_tli != source->timeline || root->recovered_tli != source->timeline
			|| root->checkpoint_lower_lsn == InvalidXLogRecPtr
			|| root->validated_tail_lsn_exclusive <= root->checkpoint_lower_lsn
			|| root->recovered_through_lsn_exclusive != root->validated_tail_lsn_exclusive
			|| root->tail_last_record_lsn < root->checkpoint_lower_lsn
			|| root->tail_last_record_lsn >= root->validated_tail_lsn_exclusive
			|| root->recovered_last_record_lsn != root->tail_last_record_lsn
			|| root->recovered_last_record_crc32c != root->tail_last_record_crc32c)
			return false;
		*out_end = root->recovered_through_lsn_exclusive;
		return true;
	}
	return false;
}

bool
cluster_wal_inputs_recovered_owner_v1(ClusterWalInputsV1 *inputs, int32 node,
									  ClusterWalSourceRef *out)
{
	const ClusterWalInputV1 *current = NULL;
	bool seen[CLUSTER_WAL_INPUTS_MAX] = { false };
	uint32 count = 0;
	XLogRecPtr end;
	const uint32 closed_flags
		= CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID
		  | CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (out == NULL || !inputs_current(inputs) || (inputs->purpose != WAL_INPUTS_ONLINE) || node < 0
		|| node >= CLUSTER_CONTROL_ROOT_RECORD_COUNT)
		return false;
	for (uint32 i = 0; i < inputs->count; i++) {
		const ClusterWalInputV1 *item = &inputs->items[i];
		if (item->source.claim.identity.origin_node_id != node)
			continue;
		if (item->kind == CLUSTER_WAL_INPUT_INITIALIZER_TERMINAL) {
			/* The original selected terminal reader already qualified durable
			 * isolation/closure. It cannot stand in for an installed writer. */
			if (item->current || item->terminal.checkpoint_records != 0
				|| item->terminal.unsupported_records != 0)
				return false;
			continue;
		}
		if (item->kind != CLUSTER_WAL_INPUT_CHECKPOINT)
			return false;
		count++;
		if (item->current) {
			if (current != NULL)
				return false;
			current = item;
		}
	}
	if (current == NULL || !cluster_wal_inputs_recovered_prefix_v1(inputs, &current->source, &end))
		return false;
	for (uint32 i = 0; i < inputs->count; i++) {
		const ClusterWalInputV1 *item = &inputs->items[i];
		const ClusterControlRootSnapshot *root = &item->checkpoint;
		uint64 offset;
		if (item->source.claim.identity.origin_node_id != node
			|| item->kind != CLUSTER_WAL_INPUT_CHECKPOINT)
			continue;
		if (item->source.claim.identity.root_lineage_seq == 0
			|| item->source.claim.identity.root_lineage_seq
				   > current->source.claim.identity.root_lineage_seq)
			return false;
		offset = current->source.claim.identity.root_lineage_seq
				 - item->source.claim.identity.root_lineage_seq;
		if (offset >= count || seen[offset])
			return false;
		seen[offset] = true;
		if (item == current)
			continue;
		/* A selected successor exists for every retained predecessor. Native
		 * INSTALL retained this chain only after the original exit/recovery
		 * proof. CLOSED without that successor is deliberately insufficient. */
		if (root->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED) {
			if (root->checkpoint_source_kind != CLUSTER_CONTROL_ROOT_CHECKPOINT_NATIVE_V1
				|| (root->root_flags & closed_flags) != closed_flags
				|| root->tail_tli != item->source.timeline
				|| root->checkpoint_lower_lsn == InvalidXLogRecPtr
				|| root->tail_last_record_lsn != item->checkpoint_start
				|| root->tail_last_record_lsn < root->checkpoint_lower_lsn
				|| root->tail_last_record_lsn >= root->validated_tail_lsn_exclusive)
				return false;
		} else if (!cluster_wal_inputs_recovered_prefix_v1(inputs, &item->source, &end))
			return false;
	}
	*out = current->source;
	return true;
}

bool
cluster_wal_inputs_local_predecessor_retired_v1(ClusterWalInputsV1 *inputs,
												const ClusterWalSourceRef *predecessor,
												const ClusterWalSourceRef *writer)
{
	const ClusterWalInputV1 *current = NULL, *old = NULL;
	ClusterQvotecPriorExitObservation exit;
	uint64 lineage, lower;
	bool exit_observed = false;

	if (!inputs_current(inputs) || (inputs->purpose != WAL_INPUTS_ONLINE) || predecessor == NULL || writer == NULL
		|| writer->claim.identity.origin_node_id != cluster_node_id
		|| writer->claim.identity.origin_owner_incarnation == 0
		|| writer->claim.identity.origin_owner_incarnation != cluster_qvotec_get_self_incarnation()
		|| predecessor->claim.identity.origin_node_id != cluster_node_id
		|| predecessor->claim.identity.origin_owner_incarnation == 0
		|| predecessor->claim.identity.origin_owner_incarnation
			   == writer->claim.identity.origin_owner_incarnation
		|| inputs_revalidate(inputs) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return false;
	for (uint32 i = 0; i < inputs->count; i++) {
		const ClusterWalInputV1 *item = &inputs->items[i];
		if (item->current && inputs_source_selected(writer, &item->source))
			current = item;
		if (!item->current && inputs_source_selected(predecessor, &item->source))
			old = item;
	}
	if (current == NULL || old == NULL || current->kind != CLUSTER_WAL_INPUT_CHECKPOINT
		|| current->checkpoint.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
		return false;
	/* This alternative was constructed only by the original selected
	 * initializer-terminal consumer, which validates durable isolation and
	 * closure. A terminal is never inferred from an absent checkpoint. */
	if (old->kind == CLUSTER_WAL_INPUT_INITIALIZER_TERMINAL)
		return old->terminal.checkpoint_records == 0 && old->terminal.unsupported_records == 0;
	lineage = current->source.claim.identity.root_lineage_seq;
	lower = old->source.claim.identity.root_lineage_seq;
	if (lower == 0 || lower >= lineage || lineage - lower > inputs->count)
		return false;
	/* The original creation input was never an admitted writer and therefore
	 * has no prior-exit vote. Its actual INITIALIZED INSTALL publishes a
	 * separate, epoch-bound qualification; bind it to the immutable restart
	 * source and the complete selected inputs. CLOSED/lineage alone cannot
	 * establish this alternative, and CLEAN INSTALL never qualifies here. */
	if (lower == 1 && lineage == 2 && old->kind == CLUSTER_WAL_INPUT_CHECKPOINT
		&& old->checkpoint.lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
		&& old->checkpoint.checkpoint_source_kind == CLUSTER_CONTROL_ROOT_CHECKPOINT_NATIVE_V1) {
		ClusterWalSourceRef restart;
		uint64 epoch = cluster_epoch_get_current();

		if (cluster_wal_thread_initialized_writer_matches(writer, epoch)
			&& cluster_wal_thread_restart_v2_ref(&restart)
			&& memcmp(&restart, predecessor, sizeof(restart)) == 0)
			return inputs_current(inputs) && cluster_epoch_get_current() == epoch;
	}
	/* Native INSTALL atomically selects the successor and retains the full
	 * CLOSED predecessor union after consuming the original clean exit.
	 * Anchor that chain at the actual prior-exit witness for this boot; no
	 * numeric boot comparison or unselected archival file is a proof. */
	while (lineage > lower) {
		const ClusterWalInputV1 *parent = NULL;
		lineage--;
		for (uint32 i = 0; i < inputs->count; i++) {
			const ClusterWalInputV1 *item = &inputs->items[i];
			if (item->current || item->kind != CLUSTER_WAL_INPUT_CHECKPOINT
				|| item->source.claim.identity.origin_node_id != cluster_node_id
				|| item->source.claim.identity.root_lineage_seq != lineage)
				continue;
			if (parent != NULL)
				return false;
			parent = item;
		}
		if (parent == NULL || parent->checkpoint.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
			|| parent->checkpoint.checkpoint_source_kind
				   != CLUSTER_CONTROL_ROOT_CHECKPOINT_NATIVE_V1
			|| (lineage == lower && parent != old))
			return false;
		if (!exit_observed) {
			if (!cluster_qvotec_prior_exit_observe(
					cluster_node_id, parent->source.claim.identity.origin_owner_incarnation,
					writer->claim.identity.origin_owner_incarnation, &exit))
				return false;
			exit_observed = true;
		}
	}
	return exit_observed && inputs_current(inputs);
}
static void
inputs_unlock(WalInputsWork *work)
{
	if (work->cf_attempted) {
		ClusterCfReleaseResult released = cluster_cf_unlock_confirmed(ShareLock);
		if (released != CLUSTER_CF_RELEASE_CONFIRMED && released != CLUSTER_CF_RELEASE_NOT_HELD)
			elog(FATAL, "could not release WAL input CF read owner");
		work->cf_attempted = false;
	}
}

static void
inputs_namespace_close(ClusterWalInputsV1 *inputs)
{
	int fd = inputs->ctrc.namespace_fd;

	inputs->ctrc.namespace_fd = -1;
	inputs->ctrc.namespace_verified = false;
	if (fd >= 0 && close(fd) != 0)
		elog(FATAL, "could not close CTRC input namespace owner");
}

/* Revoked Start/scope/proofs do not prevent exact native cleanup. Do not
 * drop the pin or borrowed proof owner before IR release is confirmed. */
static void
inputs_tx_serial_release(ClusterWalInputsV1 *inputs)
{
	inputs_ctrc_replays_release(inputs);
	if (!inputs->tx.ir.held && !inputs->tx.ir.release_uncertain)
		return;
	inputs->tx.ir_ready = false;
	inputs->tx.ir_revoked = true;
	if (cluster_recovery_serial_release(&inputs->tx.ir) != CLUSTER_RECOVERY_SERIAL_RELEASE_CONFIRMED)
		elog(FATAL, "could not release TX_CLOSURE recovery serial owner");
}

void
cluster_wal_inputs_release_v1(ClusterWalInputsV1 **inputs)
{
	if (inputs == NULL || *inputs == NULL)
		return;
	if (!inputs_owned(*inputs))
		elog(ERROR, "WAL input scope belongs to another resource owner");
	if ((*inputs)->job != NULL)
		elog(ERROR, "WAL input job scope requires its original job cleanup");
	/* The cursor borrows this scope's namespace fd and complete holder set.
	 * Retire its local ROOT/directories before ANY original protection. */
	if ((*inputs)->relmap_census != NULL) {
		if ((*inputs)->relmap_census_destroy == NULL)
			elog(FATAL, "WAL input census has no local custody destructor");
		(*inputs)->relmap_census_destroy((*inputs)->relmap_census);
		(*inputs)->relmap_census = NULL;
		(*inputs)->relmap_census_destroy = NULL;
	}
	inputs_tx_serial_release(*inputs);
	inputs_namespace_close(*inputs);
	for (uint32 i = 0; i < CLUSTER_WAL_INPUTS_MAX; i++)
		cluster_wal_cut_release_v1(&(*inputs)->remote[i]);
	if ((*inputs)->pin != NULL
		&& cluster_wal_read_pin_release_v1(&(*inputs)->pin) != CLUSTER_WALR_RELEASE_CONFIRMED)
		elog(FATAL, "could not release WAL input retention owner");
	if (active_tx_retention.scope == *inputs)
		memset(&active_tx_retention, 0, sizeof(active_tx_retention));
	if (active_ctrc_retention.scope == *inputs)
		memset(&active_ctrc_retention, 0, sizeof(active_ctrc_retention));
	if ((*inputs)->ctrc.source_plan != NULL)
		pfree((*inputs)->ctrc.source_plan);
	explicit_bzero(*inputs, sizeof(**inputs));
	pfree(*inputs);
	*inputs = NULL;
}

/* Preserve only this invocation's input identity across its own failed CF
 * request. These local snapshots grant neither retention nor ROOT authority.
 * Initial selection and the scratch checkpoint have no pin to borrow.
 * Author: SqlRush <sqlrush@gmail.com> */
typedef struct WalInputsCfWait {
	PGPROC *proc;
	Latch *latch;
	ResourceOwner owner;
	int pid;
	uint64 epoch, generation, boot;
	bool recovery, first, pin_current;
	uint64 system_identifier;
	uint8 storage_uuid[16];
	ClusterControlRootFileToken token;
	ClusterWalReadPinV1 *pin;
	ClusterWalReadPinOwnerV1 pin_owner;
	WalInputsPurpose purpose;
	ClusterRecoveryTxIoScopeV1 tx;
	ClusterRecoveryCtrcIoScopeV1 ctrc;
	uint16 thread_count;
	uint16 threads[CLUSTER_WAL_RETENTION_MAX_THREADS];
} WalInputsCfWait;

static void
inputs_cf_wait_capture(WalInputsCfWait *original, ClusterWalInputsV1 *inputs, bool first)
{
	memset(original, 0, sizeof(*original));
	original->proc = MyProc;
	original->latch = MyLatch;
	original->owner = CurrentResourceOwner;
	original->pid = MyProcPid;
	original->epoch = cluster_epoch_get_current();
	original->generation = cluster_grd_redeclare_generation();
	original->boot = cluster_qvotec_get_self_incarnation();
	original->recovery = RecoveryInProgress();
	original->first = first;
	original->system_identifier = inputs->system_identifier;
	memcpy(original->storage_uuid, inputs->storage_uuid, sizeof(original->storage_uuid));
	original->token = inputs->token;
	original->pin = inputs->pin;
	original->purpose = inputs->purpose;
	original->tx = inputs->tx;
	original->ctrc = inputs->ctrc;
	original->thread_count = inputs->thread_count;
	if (inputs->thread_count <= CLUSTER_WAL_RETENTION_MAX_THREADS)
		memcpy(original->threads, inputs->threads,
			   (Size)inputs->thread_count * sizeof(inputs->threads[0]));
	if (CritSectionCount == 0 && !LWLockHeldByMe(ControlFileLock)) {
		if (inputs->purpose == WAL_INPUTS_TX_CLOSURE || inputs->purpose == WAL_INPUTS_CTRC_CENSUS) {
			/* Borrow the same original Start WALR through the CF wait.  No
			 * read-pin replacement, acquisition or retirement is permitted. */
			original->pin_owner = inputs->borrowed_owner;
			original->pin_current = original->pin_owner.recovery_pin != NULL
				&& cluster_wal_read_pin_owner_current_v1(&original->pin_owner);
		} else if (inputs->pin != NULL)
			original->pin_current = cluster_wal_read_pin_owner_v1(inputs->pin, &original->pin_owner);
	}
}

static bool
inputs_cf_wait_current(const WalInputsCfWait *original, ClusterWalInputsV1 *inputs)
{
	if (original->proc == NULL || original->latch == NULL || original->owner == NULL
		|| MyProc != original->proc || MyLatch != original->latch || MyProcPid != original->pid
		|| CurrentResourceOwner != original->owner || !AmStartupProcess()
		|| MyBackendType != B_STARTUP || !cluster_enabled || !cluster_shared_config
		|| !cluster_controlfile_shared_authority || CritSectionCount != 0
		|| LWLockHeldByMe(ControlFileLock) || ShutdownRequestPending || original->epoch == 0
		|| original->generation == 0 || original->boot == 0
		|| cluster_epoch_get_current() != original->epoch
		|| cluster_grd_redeclare_generation() != original->generation
		|| cluster_qvotec_get_self_incarnation() != original->boot
		|| RecoveryInProgress() != original->recovery
		|| !cluster_recovery_transport_components_current()
		|| inputs->system_identifier != original->system_identifier
		|| memcmp(inputs->storage_uuid, original->storage_uuid, sizeof(original->storage_uuid)) != 0
		|| memcmp(&inputs->token, &original->token, sizeof(original->token)) != 0
		|| inputs->pin != original->pin || inputs->purpose != original->purpose
		|| original->purpose == WAL_INPUTS_ONLINE || inputs->stale || inputs->suspended
		|| inputs->thread_count != original->thread_count
		|| original->thread_count > CLUSTER_WAL_RETENTION_MAX_THREADS
		|| memcmp(inputs->threads, original->threads,
				  (Size)original->thread_count * sizeof(inputs->threads[0]))
			   != 0
		|| memcmp(&inputs->tx, &original->tx, sizeof(original->tx)) != 0
		|| memcmp(&inputs->ctrc, &original->ctrc, sizeof(original->ctrc)) != 0
		|| !inputs_owned(inputs) || !inputs_scope_role(inputs))
		return false;
	if (original->purpose == WAL_INPUTS_TX_CLOSURE || original->purpose == WAL_INPUTS_CTRC_CENSUS) {
		const struct ClusterRecoveryStartV1 *start = original->purpose == WAL_INPUTS_TX_CLOSURE
			? original->tx.start : original->ctrc.start;
		ClusterWalReadPinOwnerV1 current = ClusterColdRecoveryTxInputOwnerV1(start);

		return original->pin == NULL && original->pin_current
			&& original->pin_owner.pin == NULL && original->pin_owner.recovery_pin != NULL
			&& memcmp(&current, &original->pin_owner, sizeof(current)) == 0
			&& memcmp(&inputs->borrowed_owner, &original->pin_owner, sizeof(current)) == 0
			&& cluster_wal_read_pin_owner_current_v1(&original->pin_owner)
			&& (original->first ? original->thread_count == 0 : inputs_current(inputs));
	}
	if (original->pin != NULL)
		return !original->first && original->pin_current && original->pin_owner.pin == original->pin
			   && cluster_wal_read_pin_owner_current_v1(&original->pin_owner)
			   && inputs_current(inputs);
	return original->thread_count == 0
		   && (original->first || original->purpose == WAL_INPUTS_COLD_REPLAY);
}

static void
inputs_cf_wait(const WalInputsCfWait *original, ClusterWalInputsV1 *inputs,
			   const ClusterCfAttemptObservation *attempt)
{
	ClusterCfRetirementSnapshot retiring;
	bool empty = attempt->owner_state_at_return == CLUSTER_LOCK_OWNER_EMPTY;
	bool empty_waited = false;
	const char *reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";

	if (!inputs_cf_wait_current(original, inputs) || cluster_cf_held(ExclusiveLock))
		goto refuse;
	reason = "CF_WAIT_IDENTITY_OR_COMPLETION";
	if (!empty
		&& (!cluster_cf_retirement_snapshot(ShareLock, NULL, &retiring)
			|| retiring.cookie != attempt->control_owner_id
			|| retiring.registry.message.key.holder.request_id != attempt->request_id
			|| retiring.registry.message.key.holder.cluster_epoch != attempt->request_epoch))
		goto refuse;
	for (;;) {
		ClusterCfRetirementSnapshot current;
		bool held;
		int wait_ms = inputs_prepare_budget(inputs, 20);

		HandleStartupProcInterrupts();
		CHECK_FOR_INTERRUPTS();
		reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";
		if (!inputs_cf_wait_current(original, inputs))
			goto refuse;
		reason = "ORIGINAL_PLAN_DEADLINE";
		if (wait_ms <= 0)
			goto refuse;
		ResetLatch(MyLatch);
		held = cluster_cf_held(ShareLock);
		if (!held && !cluster_cf_held(ExclusiveLock)) {
			if (!empty && cluster_cf_release_completed(ShareLock, retiring.cookie))
				return;
			if (empty) {
				if (empty_waited)
					return;
				empty_waited = true;
				(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, wait_ms,
								WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
				continue;
			}
		}
		reason = "CF_WAIT_IDENTITY_OR_COMPLETION";
		if (empty || !held || cluster_cf_held(ExclusiveLock)
			|| !cluster_cf_retirement_snapshot(ShareLock, NULL, &current)
			|| current.cookie != retiring.cookie
			|| current.registry.handle.slot != retiring.registry.handle.slot
			|| current.registry.handle.generation != retiring.registry.handle.generation
			|| memcmp(&current.registry.owner, &retiring.registry.owner,
					  sizeof(current.registry.owner))
				   != 0
			|| memcmp(&current.registry.message.key, &retiring.registry.message.key,
					  sizeof(current.registry.message.key))
				   != 0)
			goto refuse;
		cluster_lock_owners_service_poll();
		cluster_cf_retirement_poll();
		if (cluster_cf_held(ShareLock)) {
			wait_ms = inputs_prepare_budget(inputs, 20);
			reason = "ORIGINAL_PLAN_DEADLINE";
			if (wait_ms <= 0)
				goto refuse;
			(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, wait_ms,
							WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
		}
	}
refuse:
	ereport(FATAL, (errcode(ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED),
					errmsg("WAL input selection cannot continue its control-file wait"),
					errdetail("PGRAC_FAMILY=STARTUP_CONTROL consumer=wal_inputs reason=%s "
							  "cookie=" UINT64_FORMAT " request=" UINT64_FORMAT,
							  reason, attempt->control_owner_id, attempt->request_id)));
}

static ClusterControlRootResult
inputs_root(ClusterWalInputsV1 *inputs, WalInputsWork *work, bool first)
{
	ClusterControlRootFileToken token;
	ClusterControlRootResult result;
	WalInputsCfWait original;
	bool startup = MyBackendType == B_STARTUP && inputs->purpose != WAL_INPUTS_ONLINE;
	bool waited = false;

	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (startup)
		inputs_cf_wait_capture(&original, inputs, first);
	for (;;) {
		ClusterCfAttemptObservation attempt;
		uint64 before = startup ? cluster_cf_attempt_sequence() : 0;

		if (!inputs_prepare_current(inputs))
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		work->cf_attempted = true;
		if (inputs->prepare_deadline_set
				? cluster_cf_lock_deadline_v1(ShareLock, inputs->prepare_deadline_ns)
				: cluster_cf_lock(ShareLock))
			break;
		if (!startup || !cluster_cf_last_attempt_since(before, &attempt)
			|| !cluster_cf_attempt_wait_slice(&attempt) || attempt.mode != ShareLock)
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		/* The failed request is already abandoned. Only its original
		 * registry owner may finish cleanup; do not re-release it as a hold. */
		work->cf_attempted = false;
		inputs_cf_wait(&original, inputs, &attempt);
		waited = true;
	}
	if (waited
		&& (!inputs_cf_wait_current(&original, inputs)
			|| !cluster_cf_held_is_clusterwide(ShareLock)))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!first && inputs->purpose == WAL_INPUTS_CTRC_CENSUS && inputs->ctrc.source_plan
		&& inputs->ctrc.source_plan->debt_projection)
		result = cluster_control_debt_read_inputs_locked_v2(inputs->ctrc.source_plan->debt_projection,
			inputs->storage_uuid, inputs->system_identifier, &work->root, &work->common, &token);
	else
		result = cluster_control_root_read_wal_inputs_locked(inputs->storage_uuid,
			inputs->system_identifier, &work->root, &work->common, &token);
	if (!inputs_prepare_current(inputs))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (work->root.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| work->root.header.v2.database_state < CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
		|| work->root.header.v2.database_state > CLUSTER_CONTROL_ROOT_DATABASE_CLOSED)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	if (first)
		inputs->token = token;
	else if (memcmp(&inputs->token, &token, sizeof(token)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
inputs_checkpoint(ClusterWalInputsV1 *inputs, const WalInputsWork *work,
				  const ClusterWalHistoryRecord *record, bool current)
{
	ClusterWalInputV1 *item;
	ClusterRecoveryAnchorRefV2 anchor = { 0 };
	ControlFileData native;
	ClusterControlRootResult result;

	if (!inputs_prepare_current(inputs))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (inputs->count >= CLUSTER_WAL_INPUTS_MAX)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	item = &inputs->items[inputs->count];
	item->kind = CLUSTER_WAL_INPUT_CHECKPOINT;
	item->current = current;
	item->checkpoint = record->snapshot;
	item->source.claim.identity = record->snapshot.identity;
	item->source.claim.database_incarnation = work->root.header.v2.database_incarnation;
	item->source.claim.max_config_generation = work->root.header.v2.config_generation;
	memcpy(item->source.claim.claim_sha256, record->refs.claim_sha256, 32);
	item->source.timeline = record->snapshot.checkpoint_tli;
	anchor.identity = record->snapshot.identity;
	anchor.database_incarnation = item->source.claim.database_incarnation;
	anchor.max_config_generation = item->source.claim.max_config_generation;
	anchor.anchor_generation = record->refs.anchor_generation;
	memcpy(anchor.anchor_sha256, record->refs.anchor_sha256, 32);
	memcpy(anchor.claim_sha256, record->refs.claim_sha256, 32);
	result = cluster_recovery_anchor_v3_read_native_window_locked(&anchor, &work->common, &native,
																  item->native_window);
	if (!inputs_prepare_current(inputs))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		result = cluster_recovery_anchor_v2_thread_state(&anchor, &record->snapshot, &native);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	item->checkpoint_start = native.checkPoint;
	item->native_redo = native.checkPointCopy.redo;
	memcpy(&item->native_checkpoint, &native.checkPointCopy, sizeof(item->native_checkpoint));
	inputs->count++;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
inputs_terminal(ClusterWalInputsV1 *inputs, WalInputsWork *work, uint32 node, uint32 index)
{
	ClusterWalInputV1 *item;
	uint8 bytes[CLUSTER_WAL_CLAIM_V2_BYTES];
	pg_cryptohash_ctx *hash;
	ClusterControlRootResult result;
	bool hashed;

	if (!inputs_prepare_current(inputs))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (inputs->count >= CLUSTER_WAL_INPUTS_MAX)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	result = cluster_wal_terminal_read_locked(&work->root, node, index, &work->terminal);
	if (!inputs_prepare_current(inputs))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	item = &inputs->items[inputs->count];
	item->kind = CLUSTER_WAL_INPUT_INITIALIZER_TERMINAL;
	item->source.claim.identity = work->terminal.initialization.claim.identity;
	item->source.claim.database_incarnation = work->root.header.v2.database_incarnation;
	item->source.claim.max_config_generation = work->root.header.v2.config_generation;
	item->source.timeline = work->terminal.initialization.timeline;
	result = cluster_wal_claim_v2_encode(&work->terminal.initialization.claim, bytes);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	hash = pg_cryptohash_create(PG_SHA256);
	if (hash == NULL)
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	hashed = pg_cryptohash_init(hash) >= 0 && pg_cryptohash_update(hash, bytes, sizeof(bytes)) >= 0
			 && pg_cryptohash_final(hash, item->source.claim.claim_sha256, 32) >= 0;
	pg_cryptohash_free(hash);
	if (!hashed)
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	item->first_segment = work->terminal.initialization.first_segment_lsn;
	item->terminal = work->terminal.observation;
	inputs->count++;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
inputs_collect(ClusterWalInputsV1 *inputs, WalInputsWork *work)
{
	ClusterControlRootResult result;

	for (uint32 node = 0; node < CLUSTER_CONTROL_ROOT_RECORD_COUNT; node++) {
		if (!work->root.present[node])
			continue;
		if (!inputs_prepare_current(inputs))
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		if (!inputs_pin_covers(inputs, node + 1))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		result = cluster_wal_origin_inputs_read_locked(&work->root, node, &work->origin);
		if (!inputs_prepare_current(inputs))
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (work->origin.has_pending)
			return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		if (work->origin.history.count + work->origin.history.terminal_count + 1
			> CLUSTER_WAL_INPUTS_MAX - inputs->count)
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		for (uint32 i = 0; i < work->origin.history.count; i++) {
			result = inputs_checkpoint(inputs, work, &work->origin.history.records[i], false);
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				return result;
		}
		for (uint32 i = 0; i < work->origin.history.terminal_count; i++) {
			result = inputs_terminal(inputs, work, node, i);
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				return result;
		}
		result = inputs_checkpoint(inputs, work, &work->origin.current, true);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	return inputs_build_current(inputs) ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
								  : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}

/* A TX-closure scope starts from the original census ROOT, but the original
 * source may be archived into history by INSTALL before the scope is opened.
 * Re-select each original source from the post-INSTALL current/history cut by
 * its immutable claim and physical cut.  This accepts that one legal ROOT
 * transition, while refusing a missing, duplicated, or substituted source. */
static ClusterControlRootResult
inputs_tx_reselect_original(const ClusterWalInputsV1 *inputs,
							const ClusterColdTypedV1 *typed)
{
	if (inputs == NULL || typed == NULL || typed->participant_count == 0
		|| typed->participant_count > CLUSTER_COLD_MAX_PARTICIPANTS
		|| typed->replay_count > typed->participant_count)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;

	for (uint32 p = 0; p < typed->participant_count; p++) {
		const ClusterColdParticipantV1 *participant = &typed->participants[p];
		const ClusterWalSourceRef *source = &typed->sources[p];
		XLogRecPtr expected_redo = participant->native_redo;
		uint32 matches = 0;

		if (source->claim.identity.origin_thread_id != participant->thread_id
			|| source->claim.identity.origin_owner_incarnation != participant->owner_incarnation
			|| source->timeline != participant->timeline)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		if (p >= typed->replay_count) {
			const ClusterColdXidProgressV1 *history = &typed->history_xid[p];

			if (!history->begun || history->failed
				|| history->source.thread_id != participant->thread_id
				|| history->source.owner_incarnation != participant->owner_incarnation
				|| history->source.timeline != participant->timeline)
				return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			expected_redo = history->source.native_redo;
		}
		if (XLogRecPtrIsInvalid(participant->physical_lower)
			|| XLogRecPtrIsInvalid(participant->tail_end)
			|| XLogRecPtrIsInvalid(expected_redo)
			|| expected_redo < participant->physical_lower
			|| expected_redo > participant->tail_end)
		{
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}

		for (uint32 i = 0; i < inputs->count; i++) {
			const ClusterWalInputV1 *item = &inputs->items[i];

			if (item->kind != CLUSTER_WAL_INPUT_CHECKPOINT
				|| !inputs_source_selected(source, &item->source)
				|| !cluster_control_root_identity_equal(&item->checkpoint.identity,
													&source->claim.identity)
				|| item->source.timeline != participant->timeline
				|| item->checkpoint.checkpoint_lower_lsn != participant->physical_lower
				|| item->checkpoint.validated_tail_lsn_exclusive != participant->tail_end
				|| item->native_redo != expected_redo)
				continue;
			if (++matches > 1)
				return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}
		if (matches != 1)
		{
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* Claim paths are immutable within the held WALR set. Their physical I/O
 * must not extend the cluster-wide CF interval; the caller rechecks the
 * complete ROOT after this scan before publishing any assembled input. */
static ClusterControlRootResult
inputs_claims(ClusterWalInputsV1 *inputs)
{
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	for (uint32 i = 0; i < inputs->count; i++) {
		ClusterWalThreadClaimV2 claim;
		ClusterControlRootResult result;
		if (!inputs_build_current(inputs))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		result = cluster_wal_claim_v2_read(cluster_wal_threads_dir, &inputs->items[i].source.claim,
										   &claim);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	return inputs_build_current(inputs) ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
								  : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}

typedef struct WalInputsVisit {
	ClusterWalInputsV1 *inputs;
	ClusterWalRecordVisitor visitor;
	void *arg;
	uint64 records;
} WalInputsVisit;

static bool
inputs_visit_record(struct XLogReaderState *reader, void *arg)
{
	WalInputsVisit *visit = arg;
	if (!inputs_current(visit->inputs) || cluster_cf_held(ShareLock)
		|| cluster_cf_held(ExclusiveLock))
		return false;
	if (MyBackendType == B_CHECKPOINTER && (visit->records++ % 64) == 0)
		AbsorbSyncRequests();
	if (visit->visitor != NULL && !visit->visitor(reader, visit->arg))
		return false;
	return inputs_current(visit->inputs) && !cluster_cf_held(ShareLock)
		   && !cluster_cf_held(ExclusiveLock);
}

/* Terminal codec admits PARAMETER_CHANGE/FPW only. Compare logical fields,
 * not native structure padding or just the final LSN. A later checkpoint or
 * any newly observed side effect invalidates this selected terminal. */
static bool
inputs_terminal_same(const ClusterWalStartupObservation *a, const ClusterWalStartupObservation *b)
{
	return a->tail.complete_end == b->tail.complete_end
		   && a->tail.last_record_start == b->tail.last_record_start
		   && a->tail.last_record_crc == b->tail.last_record_crc
		   && a->tail.records == b->tail.records
		   && a->tail.database_incarnation == b->tail.database_incarnation
		   && a->checkpoint_records == 0 && b->checkpoint_records == 0
		   && a->unsupported_records == 0 && b->unsupported_records == 0
		   && a->fpw_records == b->fpw_records && a->parameter_records == b->parameter_records
		   && a->fpw_disabled == b->fpw_disabled && a->max_connections == b->max_connections
		   && a->max_worker_processes == b->max_worker_processes
		   && a->max_wal_senders == b->max_wal_senders
		   && a->max_prepared_xacts == b->max_prepared_xacts
		   && a->max_locks_per_xact == b->max_locks_per_xact;
}

ClusterControlRootResult
cluster_wal_inputs_visit_retained_v1(ClusterWalInputsV1 *inputs, uint32 index,
									 ClusterWalRecordVisitor visitor, void *arg,
									 ClusterWalTailObservation *out)
{
	ClusterWalTailObservation observed = { 0 };
	WalInputsVisit visit = { inputs, visitor, arg };
	ClusterControlRootResult result;
	const ClusterWalInputV1 *item;

	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	memset(out, 0, sizeof(*out));
	if (!inputs_current(inputs) || index >= inputs->count)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	item = &inputs->items[index];
	/* An OPEN source belongs to the live writer's fixed-cut reader. Merely
	 * choosing the retained visitor must not poison this still-held scope. */
	if (item->kind == CLUSTER_WAL_INPUT_CHECKPOINT
		&& item->checkpoint.lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	PG_TRY();
	{
		result = inputs_revalidate(inputs);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			if (item->kind == CLUSTER_WAL_INPUT_CHECKPOINT)
				result = cluster_wal_retained_visit_v1(
					cluster_wal_threads_dir, &item->source, wal_segment_size, &item->checkpoint,
					item->checkpoint_start, inputs_visit_record, &visit, &observed);
			else if (item->kind == CLUSTER_WAL_INPUT_INITIALIZER_TERMINAL) {
				ClusterWalStartupObservation startup;
				result = cluster_wal_startup_visit_v1(cluster_wal_threads_dir, &item->source,
													  wal_segment_size, item->first_segment,
													  inputs_visit_record, &visit, &startup);
				if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
					if (!inputs_terminal_same(&startup, &item->terminal))
						result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
					else
						observed = startup.tail;
				}
			} else
				result = CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_revalidate(inputs);
	}
	PG_CATCH();
	{
		inputs->stale = true;
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = observed;
	else
		inputs->stale = true;
	return result;
}

static ClusterControlRootResult
inputs_live_sample(ClusterWalInputsV1 *inputs, uint32 index, ClusterWalWriterFlushV1 *out)
{
	const ClusterWalInputV1 *item = &inputs->items[index];
	ClusterWalWriterToken current;
	ClusterWalWriterSampleV1 sample;
	ClusterControlRootResult result;

	result = cluster_wal_writer_begin(item->source.timeline, &current);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (inputs->local_cut.complete_end != InvalidXLogRecPtr) {
		if (inputs->local_index != index
			|| memcmp(&current, &inputs->local_cut.writer, sizeof(current)) != 0)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		result = cluster_wal_writer_check(&inputs->local_cut.writer);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			*out = inputs->local_cut;
		return result;
	}
	/* ROOT's later configuration ceiling may cover this same immutable
	 * native claim. The original writer token itself remains byte-exact. */
	if (!cluster_control_root_identity_equal(&current.ref.claim.identity,
											 &item->source.claim.identity)
		|| current.ref.claim.database_incarnation != item->source.claim.database_incarnation
		|| current.ref.claim.max_config_generation == 0
		|| current.ref.claim.max_config_generation > item->source.claim.max_config_generation
		|| memcmp(current.ref.claim.claim_sha256, item->source.claim.claim_sha256, 32) != 0
		|| current.ref.timeline != item->source.timeline || current.startup_first_lsn != 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (inputs->local_minimum == InvalidXLogRecPtr) {
		XLogRecPtr minimum = GetXLogInsertEndRecPtr();
		result = cluster_wal_writer_check(&current);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (minimum <= item->checkpoint_start
			|| minimum < item->checkpoint.validated_tail_lsn_exclusive)
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		inputs->local_writer = current;
		inputs->local_minimum = minimum;
		inputs->local_index = index;
	} else if (inputs->local_index != index
			   || memcmp(&current, &inputs->local_writer, sizeof(current)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	sample.writer = inputs->local_writer;
	sample.reserved_end = inputs->local_minimum;
	result = cluster_wal_writer_flush_sample_v1(&sample, out);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(&out->writer, &inputs->local_writer, sizeof(out->writer)) != 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (out->complete_end == InvalidXLogRecPtr || out->flushed_end < out->complete_end)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (out->complete_end != inputs->local_minimum)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	inputs->local_cut = *out;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_wal_inputs_prepare_live_local_v1(ClusterWalInputsV1 *inputs, uint32 index,
										 XLogRecPtr *out_complete_end)
{
	ClusterWalWriterFlushV1 native;
	const ClusterWalInputV1 *item;
	ClusterControlRootResult result;

	if (out_complete_end == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	*out_complete_end = InvalidXLogRecPtr;
	if (!inputs_current(inputs) || (inputs->purpose != WAL_INPUTS_ONLINE) || index >= inputs->count || CritSectionCount != 0
		|| ShutdownRequestPending || RecoveryInProgress())
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_EXISTING_OTHER
		&& !cluster_semantic_activation_recovered_open_current())
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	item = &inputs->items[index];
	if (!item->current || item->kind != CLUSTER_WAL_INPUT_CHECKPOINT
		|| item->checkpoint.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	PG_TRY();
	{
		result = inputs_revalidate(inputs);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			if (item->source.claim.identity.origin_node_id != cluster_node_id)
				result = CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
			else
				result = inputs_live_sample(inputs, index, &native);
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = cluster_wal_writer_check(&native.writer);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_revalidate(inputs);
	}
	PG_CATCH();
	{
		inputs->stale = true;
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out_complete_end = native.complete_end;
	else if (result != CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
		inputs->stale = true;
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_visit_live_local_v1(ClusterWalInputsV1 *inputs, uint32 index,
									   ClusterWalRecordVisitor visitor, void *arg,
									   ClusterWalTailObservation *out)
{
	ClusterWalTailObservation observed = { 0 };
	WalInputsVisit visit = { inputs, visitor, arg };
	ClusterControlRootResult result;
	const ClusterWalInputV1 *item;
	XLogRecPtr end;

	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	memset(out, 0, sizeof(*out));
	result = cluster_wal_inputs_prepare_live_local_v1(inputs, index, &end);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	item = &inputs->items[index];
	PG_TRY();
	{
		result = cluster_wal_flushed_prefix_visit(
			cluster_wal_threads_dir, &item->source, wal_segment_size,
			item->checkpoint.checkpoint_lower_lsn, inputs->local_minimum, end,
			inputs->local_cut.flushed_end, item->checkpoint_start,
			item->checkpoint.checkpoint_record_crc32c, inputs_visit_record, &visit, &observed);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = cluster_wal_writer_check(&inputs->local_cut.writer);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_revalidate(inputs);
	}
	PG_CATCH();
	{
		inputs->stale = true;
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = observed;
	else
		inputs->stale = true;
	return result;
}

/* Only the original installed recovery writer may supply a local OPEN cut
 * to its own CTRC census. This does not admit Startup to the online APIs or
 * qualify any other OPEN input, even one on this same node. */
static bool
inputs_ctrc_local_open(const ClusterWalInputsV1 *inputs, uint32 index)
{
	const ClusterWalInputV1 *item = &inputs->items[index];
	const ClusterWalWriterToken *writer = &inputs->ctrc.owner.writer;

	return inputs->purpose == WAL_INPUTS_CTRC_CENSUS && item->current
		&& item->kind == CLUSTER_WAL_INPUT_CHECKPOINT
		&& item->checkpoint.lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
		&& item->source.claim.identity.origin_node_id == cluster_node_id
		&& cluster_wal_claim_v2_ref_valid(&writer->ref.claim)
		&& inputs_source_selected(&writer->ref, &item->source)
		&& writer->epoch != 0 && IsValidWalSegSize(wal_segment_size)
		&& writer->startup_first_lsn != InvalidXLogRecPtr
		&& writer->startup_first_lsn % wal_segment_size == 0
		&& item->checkpoint_start >= writer->startup_first_lsn;
}

static ClusterControlRootResult
inputs_ctrc_local_cut(ClusterWalInputsV1 *inputs, uint32 index, ClusterWalWriterFlushV1 *out)
{
	const ClusterWalInputV1 *item = &inputs->items[index];
	const ClusterWalWriterToken *writer = &inputs->ctrc.owner.writer;
	ClusterControlRootResult result;
	ClusterWalWriterFlushV1 native = { 0 };
	XLogRecPtr reserved;
	TimeLineID timeline;

	memset(out, 0, sizeof(*out));
	if (!inputs_current(inputs) || !inputs_ctrc_local_open(inputs, index)
		|| CritSectionCount != 0 || ShutdownRequestPending
		|| cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = inputs_revalidate(inputs);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = cluster_wal_writer_check(writer);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	reserved = GetXLogInsertEndRecPtr();
	result = cluster_wal_writer_check(writer);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (reserved == InvalidXLogRecPtr || reserved == UINT64_MAX
		|| reserved <= item->checkpoint_start
		|| reserved < item->checkpoint.validated_tail_lsn_exclusive)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (inputs->local_minimum == InvalidXLogRecPtr) {
		/* Sample once, after this scope's complete ROOT/input selection.
		 * Native flush completes all reservations through this exact end. */
		inputs->local_writer = *writer;
		inputs->local_minimum = reserved;
		inputs->local_index = index;
	} else if (inputs->local_index != index
		|| memcmp(&inputs->local_writer, writer, sizeof(*writer)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (reserved < inputs->local_minimum)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (inputs->local_cut.complete_end != InvalidXLogRecPtr
		&& (inputs->local_cut.complete_end != inputs->local_minimum
			|| inputs->local_cut.flushed_end < inputs->local_minimum
			|| memcmp(&inputs->local_cut.writer, writer, sizeof(*writer)) != 0))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;

	native.writer = *writer;
	native.complete_end = inputs->local_minimum;
	native.flushed_end = GetFlushRecPtr(&timeline);
	if (timeline != writer->ref.timeline)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (native.flushed_end < native.complete_end) {
		/* Original Startup I/O only, without CF/content/critical locks.
		 * Requalify before the native device call; never adopt a new writer. */
		result = inputs_revalidate(inputs);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = cluster_wal_writer_check(writer);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		XLogFlush(native.complete_end);
		native.flushed_end = GetFlushRecPtr(&timeline);
	}
	result = cluster_wal_writer_check(writer);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		result = inputs_revalidate(inputs);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (timeline != writer->ref.timeline)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (native.flushed_end < native.complete_end)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	if (inputs->local_cut.complete_end == InvalidXLogRecPtr)
		inputs->local_cut = native;
	*out = inputs->local_cut;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
inputs_ctrc_local_visit(ClusterWalInputsV1 *inputs, uint32 index,
	ClusterWalRecordVisitor visitor, void *arg, ClusterWalTailObservation *out)
{
	const ClusterWalInputV1 *item = &inputs->items[index];
	ClusterWalWriterFlushV1 native;
	ClusterWalTailObservation observed = { 0 };
	WalInputsVisit visit = { inputs, visitor, arg };
	ClusterControlRootResult result;

	memset(out, 0, sizeof(*out));
	result = inputs_ctrc_local_cut(inputs, index, &native);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		result = cluster_wal_flushed_prefix_visit(cluster_wal_threads_dir, &item->source,
			wal_segment_size, item->checkpoint.checkpoint_lower_lsn, inputs->local_minimum,
			native.complete_end, native.flushed_end, item->checkpoint_start,
			item->checkpoint.checkpoint_record_crc32c, inputs_visit_record, &visit, &observed);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		result = cluster_wal_writer_check(&native.writer);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		result = inputs_revalidate(inputs);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = observed;
	return result;
}

static ClusterControlRootResult
inputs_remote_sample(ClusterWalInputsV1 *inputs, uint32 index, ClusterWalWriterFlushV1 *out)
{
	const ClusterWalInputV1 *item = &inputs->items[index];
	ClusterControlRootResult result;
	ClusterWalSourceRef selected;
	MemoryContext context = NULL;
	if (inputs->job != NULL) {
		if (index >= inputs->count || item->source.claim.identity.origin_node_id == cluster_node_id
			|| !cluster_wal_inputs_job_scope_matches_v1(inputs->job, inputs, false))
			return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
		context = cluster_wal_inputs_job_context_v1(inputs->job);
		if (context == NULL)
			return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	}
	if (inputs->remote[index] == NULL) {
		result = context != NULL
			? cluster_wal_cut_begin_in_context_v1(&item->source, context, &inputs->remote[index])
			: cluster_wal_cut_begin_v1(&item->source, &inputs->remote[index]);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	result = cluster_wal_cut_poll_v1(inputs->remote[index], out);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	selected = out->writer.ref;
	if (selected.claim.max_config_generation == 0
		|| selected.claim.max_config_generation > item->source.claim.max_config_generation)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	selected.claim.max_config_generation = item->source.claim.max_config_generation;
	if (memcmp(&selected, &item->source, sizeof(selected)) != 0
		|| out->writer.startup_first_lsn != 0 || out->writer.epoch == 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (out->complete_end <= item->checkpoint_start
		|| out->complete_end < item->checkpoint.validated_tail_lsn_exclusive
		|| out->flushed_end < out->complete_end)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_wal_inputs_prepare_live_v1(ClusterWalInputsV1 *inputs, uint32 index,
								   XLogRecPtr *out_complete_end)
{
	const ClusterWalInputV1 *item;
	ClusterWalWriterFlushV1 native;
	ClusterControlRootResult result;
	if (out_complete_end == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	*out_complete_end = 0;
	if (!inputs_current(inputs) || (inputs->purpose != WAL_INPUTS_ONLINE) || index >= inputs->count || CritSectionCount != 0
		|| ShutdownRequestPending || RecoveryInProgress())
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	item = &inputs->items[index];
	if (!item->current || item->kind != CLUSTER_WAL_INPUT_CHECKPOINT
		|| item->checkpoint.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (item->source.claim.identity.origin_node_id == cluster_node_id)
		return cluster_wal_inputs_prepare_live_local_v1(inputs, index, out_complete_end);
	PG_TRY();
	{
		result = inputs_revalidate(inputs);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_remote_sample(inputs, index, &native);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_revalidate(inputs);
	}
	PG_CATCH();
	{
		inputs->stale = true;
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out_complete_end = native.complete_end;
	else if (result != CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
		inputs->stale = true;
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_visit_live_v1(ClusterWalInputsV1 *inputs, uint32 index,
								 ClusterWalRecordVisitor visitor, void *arg,
								 ClusterWalTailObservation *out)
{
	ClusterWalTailObservation observed = { 0 };
	ClusterWalWriterFlushV1 native, after;
	WalInputsVisit visit = { inputs, visitor, arg };
	ClusterControlRootResult result;
	const ClusterWalInputV1 *item;
	XLogRecPtr end;
	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	memset(out, 0, sizeof(*out));
	if (inputs_current(inputs) && index < inputs->count
		&& inputs->items[index].source.claim.identity.origin_node_id == cluster_node_id)
		return cluster_wal_inputs_visit_live_local_v1(inputs, index, visitor, arg, out);
	result = cluster_wal_inputs_prepare_live_v1(inputs, index, &end);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	item = &inputs->items[index];
	PG_TRY();
	{
		result = inputs_remote_sample(inputs, index, &native);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && native.complete_end != end)
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = cluster_wal_flushed_prefix_visit(
				cluster_wal_threads_dir, &item->source, wal_segment_size,
				item->checkpoint.checkpoint_lower_lsn, end, end, native.flushed_end,
				item->checkpoint_start, item->checkpoint.checkpoint_record_crc32c,
				inputs_visit_record, &visit, &observed);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_remote_sample(inputs, index, &after);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			&& memcmp(&native, &after, sizeof(native)) != 0)
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_revalidate(inputs);
	}
	PG_CATCH();
	{
		inputs->stale = true;
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = observed;
	else
		inputs->stale = true;
	return result;
}

typedef struct WalContributionWork {
	ClusterThreadRecoveryFabricPlanV1 *plan;
	ClusterWalCensusVisitorV1 census;
	ClusterWalCensusSourceVisitorV1 source_census;
	void *census_arg;
	RfContributorStreamCutV1 cuts[CLUSTER_WAL_INPUTS_MAX];
	ClusterWalSourceRef sources[CLUSTER_WAL_INPUTS_MAX];
	uint32 indices[CLUSTER_WAL_INPUTS_MAX];
	uint32 count;
	uint16 participant;
	uint64 records;
	RfPageProofDetailV1 detail;
} WalContributionWork;

static ClusterControlRootResult
inputs_contribution_cuts(ClusterWalInputsV1 *inputs, WalContributionWork *work)
{
	ClusterControlRootResult result = inputs_revalidate(inputs);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work->count = inputs->count;
	/* Check the entire set before callbacks or local flush. Only the exact
	 * original CTRC owner's installed writer has a private local cut; all
	 * other OPEN sources retain the original WAIT polarity. */
	if ((inputs->purpose != WAL_INPUTS_ONLINE)) {
		for (uint32 i = 0; i < work->count; i++) {
			const ClusterWalInputV1 *item = &inputs->items[i];
			if (item->kind == CLUSTER_WAL_INPUT_CHECKPOINT) {
				uint32 lifecycle = item->checkpoint.lifecycle;
				if (lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN) {
					if (!inputs_ctrc_local_open(inputs, i))
						return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
					continue;
				}
				if (lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
					&& lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
					&& lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE)
					return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
			} else if (item->kind != CLUSTER_WAL_INPUT_INITIALIZER_TERMINAL)
				return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
		}
	}
	for (uint32 i = 0; i < work->count; i++) {
		const ClusterWalInputV1 *item = &inputs->items[i];
		RfContributorStreamCutV1 cut = { 0 };
		uint32 at = i;
		cut.failed_thread = item->source.claim.identity.origin_thread_id;
		cut.origin_owner_incarnation = item->source.claim.identity.origin_owner_incarnation;
		cut.timeline_id = item->source.timeline;
		cut.flags = RF_CONTRIBUTOR_CUT_COMPLETE;
		if (cut.origin_owner_incarnation == 0)
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		if (item->kind == CLUSTER_WAL_INPUT_CHECKPOINT) {
			cut.scan_begin_inclusive = item->checkpoint.checkpoint_lower_lsn;
			cut.scan_end_exclusive = item->checkpoint.validated_tail_lsn_exclusive;
			if (item->checkpoint.lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN) {
				if (inputs->purpose == WAL_INPUTS_CTRC_CENSUS) {
					ClusterWalWriterFlushV1 native;
					result = inputs_ctrc_local_cut(inputs, i, &native);
					if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
						cut.scan_end_exclusive = native.complete_end;
				} else
					result = cluster_wal_inputs_prepare_live_v1(inputs, i, &cut.scan_end_exclusive);
				if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
					return result;
			}
		} else if (item->kind == CLUSTER_WAL_INPUT_INITIALIZER_TERMINAL) {
			cut.scan_begin_inclusive = item->first_segment + SizeOfXLogLongPHD;
			cut.scan_end_exclusive = item->terminal.tail.complete_end;
			if (item->terminal.tail.records == 0) {
				cut.flags |= RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY;
				cut.scan_end_exclusive = cut.scan_begin_inclusive;
			}
		} else
			return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
		/* History and checkpoint-less terminal lists can interleave writer
		 * incarnations. Keep every input, in the graph's full-source order. */
		while (at > 0 && rf_contributor_cut_precedes_v1(&cut, &work->cuts[at - 1])) {
			work->cuts[at] = work->cuts[at - 1];
			work->sources[at] = work->sources[at - 1];
			work->indices[at] = work->indices[at - 1];
			at--;
		}
		work->cuts[at] = cut;
		work->sources[at] = item->source;
		work->indices[at] = i;
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static bool
inputs_contribution_record(XLogReaderState *reader, void *arg)
{
	WalContributionWork *work = arg;
	if ((work->records % 64) == 0) {
		CHECK_FOR_INTERRUPTS();
		if (ShutdownRequestPending) {
			work->detail = RF_PAGE_PROOF_DETAIL_CANCELLED;
			return false;
		}
	}
	if (work->records == UINT64_MAX) {
		work->detail = RF_PAGE_PROOF_DETAIL_CAPACITY;
		return false;
	}
	work->detail = work->census != NULL
					   ? work->census(reader, &work->sources[work->participant],
									  &work->cuts[work->participant], work->census_arg)
					   : cluster_thread_recovery_fabric_plan_feed_record_v1(work->plan, reader,
																			work->participant);
	if (work->detail != RF_PAGE_PROOF_DETAIL_OK)
		return false;
	work->records++;
	return true;
}

static ClusterControlRootResult
inputs_contribution_build(ClusterWalInputsV1 *inputs, bool space_active, WalContributionWork *work)
{
	ClusterThreadRecoveryFabricPlanRequestV1 request = { 0 };
	ClusterControlRootResult result = inputs_contribution_cuts(inputs, work);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	for (uint32 i = 0; i < work->count; i++) {
		const ClusterWalSourceRef *source = &work->sources[i];
		if (!cluster_wal_claim_v2_ref_valid(&source->claim)
			|| source->claim.identity.system_identifier != inputs->system_identifier
			|| memcmp(source->claim.identity.storage_uuid, inputs->storage_uuid, 16) != 0
			|| source->claim.database_incarnation == 0
			|| source->claim.database_incarnation != work->sources[0].claim.database_incarnation) {
			work->detail = RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		}
	}
	request.system_identifier = inputs->system_identifier;
	memcpy(request.storage_uuid, inputs->storage_uuid, 16);
	request.physical_cuts = work->cuts;
	request.sources = work->sources;
	request.participant_count = work->count;
	request.retention_binding_cookie = (uint64)(uintptr_t)inputs;
	request.space_active = space_active;
	request.purpose = RF_SIDE_PLAN_PI_CONTRIBUTIONS;
	/* NULL redo_starts deliberately keeps every retained contribution.
	 * This graph cannot authorize replay; native recovery has a different
	 * owner and must select its same-anchor actual redo start. */
	if (work->census == NULL) {
		work->detail = cluster_thread_recovery_fabric_plan_create_v1(&request, &work->plan);
		if (work->detail != RF_PAGE_PROOF_DETAIL_OK)
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		if (!cluster_thread_recovery_fabric_bind_database_v1(
				work->plan, work->sources[0].claim.database_incarnation)) {
			work->detail = RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		}
	}
	for (uint32 i = 0; i < work->count; i++) {
		uint32 index = work->indices[i];
		const ClusterWalInputV1 *item = &inputs->items[index];
		ClusterWalTailObservation observed;
		uint64 previous = work->records;
		bool empty = (work->cuts[i].flags & RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY) != 0;
		work->participant = i;
		if (work->source_census != NULL) {
			work->detail
				= work->source_census(&work->sources[i], &work->cuts[i], NULL, work->census_arg);
			if (work->detail != RF_PAGE_PROOF_DETAIL_OK)
				return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		}
		if (item->kind == CLUSTER_WAL_INPUT_CHECKPOINT
			&& item->checkpoint.lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN) {
			if (inputs->purpose == WAL_INPUTS_CTRC_CENSUS)
				result = inputs_ctrc_local_visit(inputs, index, inputs_contribution_record,
					work, &observed);
			else
				result = cluster_wal_inputs_visit_live_v1(inputs, index, inputs_contribution_record,
					work, &observed);
		} else
			result = cluster_wal_inputs_visit_retained_v1(inputs, index, inputs_contribution_record,
														  work, &observed);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (observed.records != work->records - previous
			|| (empty ? observed.records != 0 || observed.complete_end != 0
					  : observed.records == 0
							|| observed.complete_end != work->cuts[i].scan_end_exclusive)
			|| (observed.records != 0
				&& observed.database_incarnation != work->sources[i].claim.database_incarnation)) {
			work->detail = RF_PAGE_PROOF_DETAIL_SOURCE_GAP;
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		}
		if (work->source_census != NULL) {
			work->detail = work->source_census(&work->sources[i], &work->cuts[i], &observed,
											   work->census_arg);
			if (work->detail != RF_PAGE_PROOF_DETAIL_OK)
				return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		}
	}
	result = inputs_revalidate(inputs);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (work->census == NULL) {
		work->detail = cluster_thread_recovery_fabric_plan_seal_v1(work->plan);
		if (work->detail != RF_PAGE_PROOF_DETAIL_OK)
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	}
	result = inputs_revalidate(inputs);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& inputs->local_cut.complete_end != InvalidXLogRecPtr)
		result = cluster_wal_writer_check(&inputs->local_cut.writer);
	for (uint32 i = 0; i < inputs->count && result == CLUSTER_CONTROL_ROOT_OK_PRIMARY; i++) {
		if (inputs->remote[i] != NULL) {
			ClusterWalWriterFlushV1 current;
			result = inputs_remote_sample(inputs, i, &current);
		}
	}
	return result;
}

static ClusterControlRootResult
inputs_scan_contributions(ClusterWalInputsV1 *inputs, bool space_active,
						  ClusterWalCensusVisitorV1 census,
						  ClusterWalCensusSourceVisitorV1 source_census, bool cold,
						  void *census_arg, ClusterThreadRecoveryFabricPlanV1 **out_plan,
						  uint64 *out_record_count, RfPageProofDetailV1 *out_detail)
{
	WalContributionWork *work;
	ClusterControlRootResult result;
	if (out_plan == NULL || out_record_count == NULL || out_detail == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	*out_plan = NULL;
	*out_record_count = 0;
	*out_detail = RF_PAGE_PROOF_DETAIL_OK;
	if (!inputs_current(inputs) || (inputs->purpose != WAL_INPUTS_ONLINE) != cold || CritSectionCount != 0
		|| ShutdownRequestPending || (cold && (census == NULL || source_census == NULL)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	work = palloc0(sizeof(*work));
	work->census = census;
	work->source_census = source_census;
	work->census_arg = census_arg;
	PG_TRY();
	{
		result = inputs_contribution_build(inputs, space_active, work);
	}
	PG_CATCH();
	{
		cluster_thread_recovery_fabric_plan_destroy_v1(&work->plan);
		pfree(work);
		inputs->stale = true;
		PG_RE_THROW();
	}
	PG_END_TRY();
	*out_detail = work->detail;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		*out_plan = work->plan;
		*out_record_count = work->records;
	} else {
		cluster_thread_recovery_fabric_plan_destroy_v1(&work->plan);
		if (result != CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
			inputs->stale = true;
	}
	pfree(work);
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_contributions_v1(ClusterWalInputsV1 *inputs, bool space_active,
									ClusterThreadRecoveryFabricPlanV1 **out_plan,
									uint64 *out_record_count, RfPageProofDetailV1 *out_detail)
{
	return inputs_scan_contributions(inputs, space_active, NULL, NULL, false, NULL, out_plan,
									 out_record_count, out_detail);
}

ClusterControlRootResult
cluster_wal_inputs_census_v1(ClusterWalInputsV1 *inputs, ClusterWalCensusVisitorV1 visitor,
							 void *arg, uint64 *out_record_count, RfPageProofDetailV1 *out_detail)
{
	ClusterThreadRecoveryFabricPlanV1 *unused = NULL;
	if (visitor == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	return inputs_scan_contributions(inputs, true, visitor, NULL, false, arg, &unused,
									 out_record_count, out_detail);
}

ClusterControlRootResult
cluster_wal_inputs_census_sources_v1(ClusterWalInputsV1 *inputs, ClusterWalCensusVisitorV1 visitor,
				   ClusterWalCensusSourceVisitorV1 source_visitor, void *arg,
				   uint64 *out_record_count, RfPageProofDetailV1 *out_detail)
{
	ClusterThreadRecoveryFabricPlanV1 *unused = NULL;
	if (visitor == NULL || source_visitor == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	return inputs_scan_contributions(inputs, true, visitor, source_visitor, false, arg, &unused,
									 out_record_count, out_detail);
}

ClusterControlRootResult
cluster_wal_inputs_cold_census_v1(ClusterWalInputsV1 *inputs, ClusterWalCensusVisitorV1 visitor,
								  ClusterWalCensusSourceVisitorV1 source_visitor, void *arg,
								  uint64 *out_record_count, RfPageProofDetailV1 *out_detail)
{
	ClusterThreadRecoveryFabricPlanV1 *unused = NULL;
	return inputs_scan_contributions(inputs, true, visitor, source_visitor, true, arg, &unused,
									 out_record_count, out_detail);
}

/* One original ROOT phase, with the same CF owner and job-owned receipt. */
static ClusterControlRootResult
inputs_job_root_phase(ClusterWalInputsV1 *inputs, WalInputsWork *work, bool first, bool collect)
{
	ClusterWalInputsJobV1 *job = inputs->job;
	ClusterControlRootResult result;
	ClusterCfJobResultV1 released;
	ClusterCfAttemptObservation attempt;
	uint64 before;

	result = cluster_wal_inputs_job_cf_prepare_v1(job, &before);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	PG_TRY();
	{
		result = inputs_root(inputs, work, first);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && first) {
			for (uint32 node = 0; node < CLUSTER_CONTROL_ROOT_RECORD_COUNT; ++node)
				if (work->root.present[node])
					inputs->threads[inputs->thread_count++] = node + 1;
			if (inputs->thread_count == 0)
				result = CLUSTER_CONTROL_ROOT_ABSENT;
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && collect)
			result = inputs_collect(inputs, work);
	}
	PG_CATCH();
	{
		/* Bind the original acquiring/retiring request before the job can
		 * outlive work reset. INVALID is a contradiction, never no debt. */
		if (work->cf_attempted
			&& cluster_wal_inputs_job_cf_release_v1(job, before) == CF_JOB_INVALID)
			elog(FATAL, "invalid original WAL input CF owner after begin error");
		work->cf_attempted = false;
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (!work->cf_attempted)
		return result;
	released = cluster_wal_inputs_job_cf_release_v1(job, before);
	work->cf_attempted = false;
	if (released == CF_JOB_INVALID)
		elog(FATAL, "invalid original WAL input CF owner after begin phase");
	if (result == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE
		&& cluster_cf_last_attempt_since(before, &attempt) && cluster_cf_attempt_wait_slice(&attempt))
		result = CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	if (released == CF_JOB_PENDING)
		return result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			? CLUSTER_CONTROL_ROOT_RECONFIG_WAIT : result;
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_job_begin_v1(ClusterWalInputsJobV1 *job, const uint8 storage_uuid[16],
	uint64 system_identifier, ClusterWalInputsV1 **usable)
{
	ClusterControlRootResult result;
	ClusterWalInputsV1 *inputs;
	WalInputsWork *volatile work = NULL;
	ClusterWalPinResult pinned;

	if (usable == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	*usable = NULL;
	if (storage_uuid == NULL || system_identifier == 0 || system_identifier != GetSystemIdentifier()
		|| !cluster_enabled || !cluster_shared_config || !cluster_controlfile_shared_authority
		|| CritSectionCount != 0)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result = cluster_wal_inputs_job_begin_ready_v1(job);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	PG_TRY();
	{
		if (!cluster_wal_inputs_job_scope_create_v1(job))
			elog(ERROR, "could not allocate original WAL input job scope");
		inputs = job->inputs;
		inputs->system_identifier = system_identifier;
		memcpy(inputs->storage_uuid, storage_uuid, 16);
		work = palloc0(sizeof(*work)); /* Original scratch, outside job context. */
		result = inputs_job_root_phase(inputs, work, true, false);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			pinned = cluster_wal_read_pin_acquire_job_v1(inputs->threads, inputs->thread_count,
				job, &inputs->pin);
			if (pinned != CLUSTER_WAL_PIN_OK)
				result = pinned == CLUSTER_WAL_PIN_RELEASE_UNCERTAIN
					? CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN : CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_job_root_phase(inputs, work, false, true);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_claims(inputs);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_job_root_phase(inputs, work, false, false);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && !inputs_build_current(inputs))
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	PG_CATCH();
	{
		if (!cluster_wal_inputs_job_begin_outcome_v1(job, UINT32_MAX, true))
			elog(FATAL, "invalid original WAL input job after begin error");
		if (work != NULL)
			pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(work);
	if (!cluster_wal_inputs_job_begin_outcome_v1(job, result, false))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*usable = job->inputs;
	return result;
}

static ClusterControlRootResult
inputs_begin(const uint8 storage_uuid[16], uint64 system_identifier, WalInputsPurpose purpose,
			 const struct ClusterRecoveryStartV1 *start,
			 const ClusterColdTopTxCensusEntryV1 *subject, const ClusterColdCtrcWorkV1 *ctrc_work,
			 ClusterWalInputsV1 **out, const uint64 *deadline)
{
	ClusterWalInputsV1 *inputs;
	WalInputsWork *work;
	ClusterControlRootResult result;
	ClusterWalPinResult pinned;
	const ClusterColdTypedV1 *typed = NULL;
	uint64 generation = 0, serial = 0;
	ClusterRecoveryCheckpointOwnerV1 ctrc_owner;
	ClusterWalReadPinOwnerV1 borrowed_owner = {0};

	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	*out = NULL;
	if (storage_uuid == NULL || system_identifier == 0 || !cluster_enabled || !cluster_shared_config
		|| !cluster_controlfile_shared_authority || CritSectionCount != 0
		|| CurrentResourceOwner == NULL || system_identifier != GetSystemIdentifier()
		|| (purpose != WAL_INPUTS_TX_CLOSURE && purpose != WAL_INPUTS_CTRC_CENSUS
			&& !inputs_io_role(purpose == WAL_INPUTS_COLD_REPLAY)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (purpose == WAL_INPUTS_CTRC_CENSUS) {
		if (MyBackendType != B_STARTUP || RecoveryInProgress()
			|| !ClusterColdRecoveryCtrcWorkCurrent(start, ctrc_work)
			|| (typed = ClusterColdRecoveryTxInputs(start)) == NULL
			|| !typed->census_root_captured
			|| typed->participant_count == 0
			|| typed->participant_count > CLUSTER_COLD_MAX_PARTICIPANTS
			|| typed->replay_count > typed->participant_count
			|| !ClusterColdRecoveryTxCheckpointOwnerV1(start, &ctrc_owner))
			return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	}
	if (purpose == WAL_INPUTS_TX_CLOSURE) {
		if (!ClusterColdRecoveryTxSubjectCurrent(start, subject, &generation, &serial)
			|| generation == 0 || serial == 0
			|| (typed = ClusterColdRecoveryTxInputs(start)) == NULL
			|| !typed->census_root_captured)
			return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	}
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (purpose == WAL_INPUTS_TX_CLOSURE || purpose == WAL_INPUTS_CTRC_CENSUS) {
		/* Preserve original single-scope exclusivity even though we no longer
		 * allocate a read pin. Never fall back to a replacement grant. */
		if (active_tx_retention.scope != NULL || active_ctrc_retention.scope != NULL
			|| inputs_scope_generation == UINT64_MAX)
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		borrowed_owner = ClusterColdRecoveryTxInputOwnerV1(start);
		if (borrowed_owner.recovery_pin == NULL
			|| !cluster_wal_read_pin_owner_current_v1(&borrowed_owner))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	inputs = palloc0(sizeof(*inputs));
	inputs->ctrc.namespace_fd = -1;
	inputs->pid = getpid();
	inputs->owner = CurrentResourceOwner;
	inputs->purpose = purpose;
	inputs->prepare_deadline_set = deadline != NULL;
	inputs->prepare_deadline_ns = deadline != NULL ? *deadline : 0;
	inputs->borrowed_owner = borrowed_owner;
	if (borrowed_owner.recovery_pin != NULL)
		inputs->generation = ++inputs_scope_generation;
	if (purpose == WAL_INPUTS_CTRC_CENSUS) {
		inputs->ctrc.start = start;
		inputs->ctrc.inputs = typed;
		inputs->ctrc.work = ctrc_work;
		inputs->ctrc.work_generation = ctrc_work->generation;
		inputs->ctrc.owner = ctrc_owner;
		inputs->ctrc.root = typed->census_root;
		inputs->ctrc.source_plan = palloc0(sizeof(*inputs->ctrc.source_plan));
		inputs->ctrc.source_plan->participant_count = typed->participant_count;
		inputs->ctrc.source_plan->replay_count = typed->replay_count;
		memcpy(inputs->ctrc.source_plan->participants, typed->participants,
			(Size)typed->participant_count * sizeof(typed->participants[0]));
		memcpy(inputs->ctrc.source_plan->sources, typed->sources,
			(Size)typed->participant_count * sizeof(typed->sources[0]));
		/* Bind the physical directory name/object before the original ROOT
		 * selection. Lazy opening must not adopt a later configuration or a
		 * replacement directory containing a copy of the same ROOT bytes.
		 * An unavailable namespace does not change existing WAL-only scope
		 * semantics; its separate physical accessor remains unavailable. */
		if (cluster_shared_data_dir == NULL
			|| strlcpy(inputs->ctrc.namespace_path, cluster_shared_data_dir,
				   sizeof(inputs->ctrc.namespace_path)) >= sizeof(inputs->ctrc.namespace_path)
			|| lstat(inputs->ctrc.namespace_path, &inputs->ctrc.namespace_identity) != 0)
			inputs->ctrc.namespace_path[0] = '\0';
	}
	if (purpose == WAL_INPUTS_TX_CLOSURE) {
		inputs->tx.start = start;
		inputs->tx.inputs = typed;
		inputs->tx.subject = subject;
		inputs->tx.generation = generation;
		inputs->tx.serial = serial;
		memcpy(&inputs->tx.version, subject, sizeof(*subject));
		inputs->tx.root = typed->census_root;
	}
	inputs->system_identifier = system_identifier;
	memcpy(inputs->storage_uuid, storage_uuid, 16);
	work = palloc0(sizeof(*work));
	PG_TRY();
	{
		result = inputs_root(inputs, work, true);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			for (uint32 node = 0; node < CLUSTER_CONTROL_ROOT_RECORD_COUNT; node++)
				if (work->root.present[node])
					inputs->threads[inputs->thread_count++] = node + 1;
			if (inputs->thread_count == 0)
				result = CLUSTER_CONTROL_ROOT_ABSENT;
		}
		inputs_unlock(work);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			if (purpose == WAL_INPUTS_TX_CLOSURE || purpose == WAL_INPUTS_CTRC_CENSUS) {
				for (uint16 i = 0; i < inputs->thread_count; i++)
					if (!inputs_pin_covers(inputs, inputs->threads[i])) {
						result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
						break;
					}
			} else {
				pinned = deadline != NULL
							 ? cluster_wal_read_pin_acquire_deadline_v1(
								   inputs->threads, inputs->thread_count, &inputs->pin, *deadline)
							 : cluster_wal_read_pin_acquire_v1(inputs->threads, inputs->thread_count,
															   &inputs->pin);
				if (pinned != CLUSTER_WAL_PIN_OK)
					result = pinned == CLUSTER_WAL_PIN_RELEASE_UNCERTAIN
							 ? CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN
							 : CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
			}
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_root(inputs, work, false);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_collect(inputs, work);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			&& (purpose == WAL_INPUTS_TX_CLOSURE || purpose == WAL_INPUTS_CTRC_CENSUS))
			result = inputs_tx_reselect_original(inputs, typed);
		inputs_unlock(work);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_claims(inputs);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_root(inputs, work, false);
		inputs_unlock(work);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && !inputs_current(inputs))
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	PG_CATCH();
	{
		inputs_unlock(work);
		cluster_wal_inputs_release_v1(&inputs);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(work);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		cluster_wal_inputs_release_v1(&inputs);
	else
		*out = inputs;
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_begin_v1(const uint8 storage_uuid[16], uint64 system_identifier,
							ClusterWalInputsV1 **out)
{
	return inputs_begin(storage_uuid, system_identifier, WAL_INPUTS_ONLINE, NULL, NULL, NULL, out,
						NULL);
}

ClusterControlRootResult
cluster_wal_inputs_cold_begin_v1(const uint8 storage_uuid[16], uint64 system_identifier,
								 ClusterWalInputsV1 **out)
{
	return inputs_begin(storage_uuid, system_identifier, WAL_INPUTS_COLD_REPLAY, NULL, NULL, NULL,
						out, NULL);
}

ClusterControlRootResult
cluster_wal_inputs_cold_begin_deadline_v1(const uint8 storage_uuid[16], uint64 system_identifier,
										  ClusterWalInputsV1 **out, uint64 deadline_ns)
{
	if (MyBackendType != B_STARTUP)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	return inputs_begin(storage_uuid, system_identifier, WAL_INPUTS_COLD_REPLAY, NULL, NULL, NULL,
						out, &deadline_ns);
}


ClusterControlRootResult
cluster_wal_inputs_begin_tx_closure_v1(const struct ClusterRecoveryStartV1 *start,
	const struct ClusterColdTopTxCensusEntryV1 *subject, ClusterWalInputsV1 **out)
{
	const ClusterColdTypedV1 *typed;
	ClusterControlRootResult result;
	ClusterWalReadPinOwnerV1 owner;
	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	*out = NULL;
	typed = ClusterColdRecoveryTxInputs(start);
	if (typed == NULL || typed->participant_count == 0)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result = inputs_begin(typed->sources[0].claim.identity.storage_uuid, typed->system_identifier,
						  WAL_INPUTS_TX_CLOSURE, start, subject, NULL, out, NULL);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	owner = (*out)->borrowed_owner;
	if (!cluster_wal_read_pin_owner_current_v1(&owner)) {
		cluster_wal_inputs_release_v1(out);
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	/* Original Start custody supplies the single live scope's retention.
	 * Publishing this locator supplies no IR: ir_ready is still false. */
	memset(&active_tx_retention, 0, sizeof(active_tx_retention));
	active_tx_retention.scope = *out;
	active_tx_retention.scope_generation = (*out)->generation;
	active_tx_retention.serial = &(*out)->tx.ir;
	active_tx_retention.input_owner = owner;
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_begin_ctrc_census_v1(const struct ClusterRecoveryStartV1 *start,
	const struct ClusterColdCtrcWorkV1 *work, ClusterWalInputsV1 **out)
{
	const ClusterColdTypedV1 *typed;
	ClusterControlRootResult result;
	ClusterWalReadPinOwnerV1 owner;

	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	*out = NULL;
	if (!ClusterColdRecoveryCtrcWorkCurrent(start, work)
		|| (typed = ClusterColdRecoveryTxInputs(start)) == NULL || typed->participant_count == 0)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result = inputs_begin(typed->sources[0].claim.identity.storage_uuid, typed->system_identifier,
						  WAL_INPUTS_CTRC_CENSUS, start, NULL, work, out, NULL);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	owner = (*out)->borrowed_owner;
	if (!cluster_wal_read_pin_owner_current_v1(&owner)) {
		cluster_wal_inputs_release_v1(out);
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	/* The original retained WALR permits one live scope. Keep its locator
	 * outside borrowed allocations; this supplies neither a prepared IR nor
	 * any right to use the separate C0-only source API. */
	memset(&active_ctrc_retention, 0, sizeof(active_ctrc_retention));
	active_ctrc_retention.scope = *out;
	active_ctrc_retention.scope_generation = (*out)->generation;
	active_ctrc_retention.serial = &(*out)->tx.ir;
	active_ctrc_retention.input_owner = owner;
	return result;
}

static bool
inputs_namespace_directory(const struct stat *st)
{
	return S_ISDIR(st->st_mode) && st->st_uid == geteuid()
		&& (st->st_mode & (S_IWGRP | S_IWOTH)) == 0;
}

/* Directory contents/timestamps belong to the complete namespace census.
 * This owner checks the selected name, object and access policy only. */
static bool
inputs_namespace_same(const struct stat *a, const struct stat *b)
{
	return inputs_namespace_directory(a) && inputs_namespace_directory(b)
		&& a->st_dev == b->st_dev && a->st_ino == b->st_ino
		&& a->st_mode == b->st_mode && a->st_uid == b->st_uid && a->st_gid == b->st_gid;
}

static bool
inputs_namespace_current(const ClusterWalInputsV1 *inputs)
{
	struct stat name, held;
	const ClusterRecoveryCtrcIoScopeV1 *scope = &inputs->ctrc;

	return scope->namespace_fd >= 0 && cluster_shared_data_dir != NULL
		&& strcmp(cluster_shared_data_dir, scope->namespace_path) == 0
		&& fstat(scope->namespace_fd, &held) == 0
		&& lstat(scope->namespace_path, &name) == 0
		&& inputs_namespace_same(&scope->namespace_identity, &held)
		&& inputs_namespace_same(&held, &name);
}

ClusterControlRootResult
cluster_wal_inputs_ctrc_namespace_v1(ClusterWalInputsV1 *inputs, int *root_fd)
{
	ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	ClusterRecoveryCtrcIoScopeV1 *scope;

	if (root_fd == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	*root_fd = -1;
	if (CritSectionCount != 0 || cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (!inputs_current(inputs) || inputs->purpose != WAL_INPUTS_CTRC_CENSUS)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	scope = &inputs->ctrc;
	if (scope->namespace_fd < 0) {
#if defined(O_NOFOLLOW) && defined(O_DIRECTORY) && defined(O_CLOEXEC)
		struct stat named, held;
		int fd;

		if (cluster_shared_data_dir == NULL || scope->namespace_path[0] != '/'
			|| strcmp(cluster_shared_data_dir, scope->namespace_path) != 0
			|| lstat(scope->namespace_path, &named) != 0
			|| !inputs_namespace_same(&scope->namespace_identity, &named)) {
			inputs->stale = true;
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}
		fd = open(scope->namespace_path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
		if (fd < 0) {
			inputs->stale = true;
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		}
		/* Publish cleanup ownership before any backend call can ERROR. */
		scope->namespace_fd = fd;
		if (fstat(fd, &held) != 0 || !inputs_namespace_same(&named, &held)) {
			inputs->stale = true;
			inputs_namespace_close(inputs);
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}
#else
		inputs->stale = true;
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
#endif
	}
	PG_TRY();
	{
		if (!inputs_namespace_current(inputs)) {
			inputs->stale = true;
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		} else if (!scope->namespace_verified) {
			result = inputs_revalidate(inputs);
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
				&& (!inputs_current(inputs) || !inputs_namespace_current(inputs))) {
				inputs->stale = true;
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			}
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				scope->namespace_verified = true;
		}
	}
	PG_CATCH();
	{
		inputs->stale = true;
		inputs_namespace_close(inputs);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*root_fd = scope->namespace_fd;
	return result;
}

/* Reject aliasing before clearing a failed read's output. */
static bool
inputs_overlap(const void *a, Size a_size, const void *b, Size b_size)
{
	uintptr_t left = (uintptr_t)a, right = (uintptr_t)b;

	return a != NULL && b != NULL
		   && (left <= right ? right - left < a_size : left - right < b_size);
}

bool
cluster_wal_inputs_tx_abort_current_v1(ClusterWalInputsV1 *inputs,
	const ClusterRecoveryTTAbortV1 *record)
{
	ClusterRecoveryTTAbortDerivationV1 candidate;

	return inputs_current(inputs) && inputs->purpose == WAL_INPUTS_TX_CLOSURE
		&& cluster_recovery_tt_abort_valid_v1(record)
		&& ClusterColdRecoveryTxC0Candidate(inputs->tx.start, inputs->tx.subject, &candidate)
		&& memcmp(record, &candidate.record, sizeof(*record)) == 0;
}

/* Keep the two original purposes distinct even when both indexes are zero.
 * Native IR callbacks may only validate the purpose prepared on this scope. */
static bool
inputs_ctrc_serial_current(ClusterWalInputsV1 *inputs, uint32 index,
	const ClusterRecoverySerialRequest *request, bool replay)
{
	return replay
		? ClusterColdRecoveryCtrcReplayRequestCurrent(inputs->ctrc.start,
			inputs->ctrc.work, index, inputs, request)
		: ClusterColdRecoveryCtrcSerialRequestCurrent(inputs->ctrc.start,
			inputs->ctrc.work, index, inputs, request);
}

/* Reconstruct only original request inputs, never a held guard. The old RR
 * token is retained verbatim; current COMPLETE/history comes solely from this
 * scope's actual full ROOT selection, original source cut and WALR owner. */
static bool
inputs_tx_complete_request(ClusterWalInputsV1 *inputs, const ClusterColdTypedV1 *typed,
	ClusterRecoverySerialRequest request, ClusterRecoverySerialRequest *out,
	const ClusterWalInputV1 **out_selected)
{
	const ClusterWalSourceRef *source = NULL;
	const ClusterWalInputV1 *selected = NULL;
	const uint32 required = CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID
		| CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID | CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID
		| CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID
		| CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_LAST_RECORD_VALID;

	if (request.mode != CLUSTER_RECOVERY_SERIAL_TX_CLOSURE || request.tx_closure_scope != NULL)
		return false;
	if (inputs_tx_reselect_original(inputs, typed) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return false;
	for (uint32 p = 0; p < typed->replay_count; p++) {
		if (memcmp(&request.duty, &typed->sources[p].claim.identity, sizeof(request.duty)) != 0)
			continue;
		if (source != NULL)
			return false;
		source = &typed->sources[p];
	}
	if (source == NULL)
		return false;
	for (uint32 i = 0; i < inputs->count; i++) {
		const ClusterWalInputV1 *item = &inputs->items[i];
		if (item->kind != CLUSTER_WAL_INPUT_CHECKPOINT || !inputs_source_selected(source, &item->source))
			continue;
		if (selected != NULL)
			return false;
		selected = item;
	}
	if (selected == NULL
		|| memcmp(&selected->checkpoint.identity, &request.duty, sizeof(request.duty)) != 0
		|| selected->checkpoint.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
		|| (selected->checkpoint.root_flags & required) != required
		|| selected->checkpoint.checkpoint_tli != source->timeline
		|| selected->checkpoint.tail_tli != source->timeline
		|| selected->checkpoint.recovered_tli != source->timeline
		|| selected->checkpoint.validated_tail_lsn_exclusive <= selected->checkpoint.checkpoint_lower_lsn
		|| selected->checkpoint.recovered_through_lsn_exclusive != selected->checkpoint.validated_tail_lsn_exclusive
		|| selected->checkpoint.recovered_last_record_lsn != selected->checkpoint.tail_last_record_lsn
		|| selected->checkpoint.recovered_last_record_crc32c != selected->checkpoint.tail_last_record_crc32c)
		return false;
	request.tx_closure_scope = inputs;
	*out = request;
	if (out_selected != NULL)
		*out_selected = selected;
	return true;
}

static bool
inputs_tx_subject_request(ClusterWalInputsV1 *inputs, ClusterRecoverySerialRequest *out,
	const ClusterWalInputV1 **out_selected)
{
	ClusterRecoverySerialRequest request;
	const ClusterColdTypedV1 *typed;

	if (!inputs_current(inputs) || inputs->tx.ir_revoked)
		return false;
	if (inputs->purpose == WAL_INPUTS_CTRC_CENSUS) {
		if (!inputs->ctrc.serial_prepared
			|| !inputs_ctrc_serial_current(inputs, inputs->ctrc.serial_subject,
				&inputs->ctrc.serial_request, inputs->ctrc.serial_replay))
			return false;
		request = inputs->ctrc.serial_request;
		request.tx_closure_scope = NULL;
		typed = inputs->ctrc.inputs;
	} else {
		if (inputs->purpose != WAL_INPUTS_TX_CLOSURE
			|| !ClusterColdRecoveryTxSerialRequest(inputs->tx.start, inputs->tx.subject, &request))
			return false;
		typed = inputs->tx.inputs;
	}
	return inputs_tx_complete_request(inputs, typed, request, out, out_selected);
}

/* Native IR callbacks validate only the fixed original inputs here. They
 * must not recurse into holder revalidation or require an already-ready set. */
static bool
inputs_ctrc_replays_request(ClusterWalInputsV1 *inputs, uint32 index,
	ClusterRecoverySerialRequest *out, const ClusterWalInputV1 **out_selected)
{
	ClusterRecoveryCtrcSourcePlanV1 *plan;
	ClusterRecoverySerialRequest request;

	if (!inputs_current(inputs) || inputs->purpose != WAL_INPUTS_CTRC_CENSUS
		|| inputs->tx.ir_revoked)
		return false;
	plan = inputs->ctrc.source_plan;
	if (plan == NULL || !plan->set_prepared || plan->set_revoked
		|| index >= plan->replay_count)
		return false;
	request = plan->replay[index].request;
	if (!ClusterColdRecoveryCtrcReplayRequestCurrent(inputs->ctrc.start,
			inputs->ctrc.work, index, inputs, &request))
		return false;
	request.tx_closure_scope = NULL;
	return inputs_tx_complete_request(inputs, inputs->ctrc.inputs, request, out, out_selected);
}

static bool
inputs_ctrc_replays_serial_request(ClusterWalInputsV1 *inputs,
	const ClusterRecoverySerialRequest *request, ClusterRecoverySerialRequest *out)
{
	ClusterRecoveryCtrcSourcePlanV1 *plan = inputs->ctrc.source_plan;
	uint32 index = CLUSTER_COLD_MAX_PARTICIPANTS;

	if (plan == NULL || !plan->set_prepared || plan->set_revoked)
		return false;
	for (uint32 i = 0; i < plan->replay_count; i++) {
		if (memcmp(&request->duty, &plan->replay[i].request.duty, sizeof(request->duty)) != 0)
			continue;
		if (index != CLUSTER_COLD_MAX_PARTICIPANTS)
			return false;
		index = i;
	}
	return index != CLUSTER_COLD_MAX_PARTICIPANTS
		&& inputs_ctrc_replays_request(inputs, index, out, NULL);
}

static bool
inputs_tx_serial_request(ClusterWalInputsV1 *inputs, ClusterRecoverySerialRequest *out)
{
	return inputs_tx_subject_request(inputs, out, NULL);
}

bool
cluster_wal_inputs_tx_serial_current_v1(ClusterWalInputsV1 *inputs,
	const ClusterRecoverySerialRequest *request)
{
	ClusterRecoverySerialRequest original;

	return request != NULL && inputs_owned(inputs)
		&& (inputs->purpose == WAL_INPUTS_CTRC_CENSUS && inputs->ctrc.source_plan != NULL
			&& inputs->ctrc.source_plan->set_started
			? inputs_ctrc_replays_serial_request(inputs, request, &original)
			: inputs_tx_serial_request(inputs, &original))
		&& request->mode == original.mode && request->tx_closure_scope == inputs
		&& memcmp(&request->duty, &original.duty, sizeof(original.duty)) == 0
		&& memcmp(&request->expected_root_token, &original.expected_root_token, sizeof(original.expected_root_token)) == 0
		&& memcmp(&request->pending, &original.pending, sizeof(original.pending)) == 0
		&& request->formation == original.formation
		&& request->fence_need_set == original.fence_need_set
		&& request->fence_admission_set == original.fence_admission_set
		&& request->acquire_timeout_ms == original.acquire_timeout_ms
		&& request->release_timeout_ms == original.release_timeout_ms;
}

ClusterControlRootResult
cluster_wal_inputs_tx_serial_validate_v1(ClusterWalInputsV1 *inputs,
	const ClusterRecoverySerialRequest *request)
{
	ClusterControlRootResult result;

	if (!cluster_wal_inputs_tx_serial_current_v1(inputs, request))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = inputs_revalidate(inputs);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& !cluster_wal_inputs_tx_serial_current_v1(inputs, request))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return result;
}

bool
cluster_wal_inputs_tx_abort_authorized_v1(ClusterWalInputsV1 *inputs,
	const ClusterRecoveryTTAbortV1 *record)
{
	if (!inputs_owned(inputs) || inputs->purpose != WAL_INPUTS_TX_CLOSURE
		|| !inputs->tx.ir_ready || inputs->tx.ir_revoked)
		return false;
	if (!cluster_wal_inputs_tx_abort_current_v1(inputs, record)
		|| cluster_recovery_serial_tx_revalidate(&inputs->tx.ir) != CLUSTER_RECOVERY_SERIAL_CURRENT) {
		inputs->tx.ir_revoked = true;
		inputs->tx.ir_ready = false;
		return false;
	}
	return true;
}

ClusterControlRootResult
cluster_wal_inputs_tx_abort_acquire_v1(ClusterWalInputsV1 *inputs,
	const ClusterRecoveryTTAbortV1 *record)
{
	ClusterRecoverySerialRequest request;
	ClusterRecoverySerialAcquireResult acquired;
	ClusterControlRootResult result;

	if (CritSectionCount != 0 || cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!cluster_wal_inputs_tx_abort_current_v1(inputs, record)
		|| !inputs_tx_serial_request(inputs, &request))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (inputs->tx.ir.release_uncertain)
		return CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
	if (!inputs->tx.ir.held) {
		acquired = cluster_recovery_serial_acquire(&request, &inputs->tx.ir);
		if (acquired != CLUSTER_RECOVERY_SERIAL_GRANTED) {
			if (inputs->tx.ir.held || inputs->tx.ir.release_uncertain) {
				inputs->tx.ir_revoked = true;
				return CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
			}
			if (acquired == CLUSTER_RECOVERY_SERIAL_BUSY || acquired == CLUSTER_RECOVERY_SERIAL_RETRY)
				return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
			inputs->tx.ir_revoked = true;
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}
	}
	/* A full ROOT compare after the actual grant must precede all target I/O.
	 * CF contention retains the same holder for a cancellable local wait. */
	result = cluster_wal_inputs_tx_serial_validate_v1(inputs, &request);
	if (result == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| cluster_recovery_serial_tx_revalidate(&inputs->tx.ir) != CLUSTER_RECOVERY_SERIAL_CURRENT
		|| !cluster_wal_inputs_tx_abort_current_v1(inputs, record)) {
		inputs->tx.ir_revoked = true;
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	inputs->tx.ir_ready = true;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static bool
inputs_ctrc_authorized(ClusterWalInputsV1 *inputs, uint32 subject_index, bool replay)
{
	if (!inputs_owned(inputs) || inputs->purpose != WAL_INPUTS_CTRC_CENSUS
		|| !inputs->ctrc.serial_prepared || inputs->ctrc.serial_subject != subject_index
		|| inputs->ctrc.serial_replay != replay
		|| !inputs->tx.ir_ready || inputs->tx.ir_revoked)
		return false;
	if (!inputs_current(inputs)
		|| cluster_recovery_serial_tx_revalidate(&inputs->tx.ir) != CLUSTER_RECOVERY_SERIAL_CURRENT
		|| !cluster_wal_inputs_tx_serial_current_v1(inputs, &inputs->ctrc.serial_request)) {
		inputs->tx.ir_revoked = true;
		inputs->tx.ir_ready = false;
		return false;
	}
	return true;
}

static ClusterControlRootResult
inputs_ctrc_acquire(ClusterWalInputsV1 *inputs, uint32 subject_index,
	const ClusterRecoverySerialRequest *provisional, bool replay)
{
	ClusterRecoverySerialRequest request;
	ClusterControlRootResult result;

	if (CritSectionCount != 0 || cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (provisional == NULL || !inputs_current(inputs)
		|| inputs->purpose != WAL_INPUTS_CTRC_CENSUS || inputs->tx.ir_revoked
		|| inputs->ctrc.source_plan->set_started)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	memcpy(&request, provisional, sizeof(request));
	if (request.mode != CLUSTER_RECOVERY_SERIAL_TX_CLOSURE || request.tx_closure_scope != NULL)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	request.tx_closure_scope = inputs;
	if (!inputs_ctrc_serial_current(inputs, subject_index, &request, replay))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (inputs->ctrc.serial_prepared) {
		if (inputs->ctrc.serial_replay != replay || inputs->ctrc.serial_subject != subject_index
			|| !cluster_wal_inputs_tx_serial_current_v1(inputs, &request))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	} else {
		inputs->ctrc.serial_replay = replay;
		inputs->ctrc.serial_subject = subject_index;
		inputs->ctrc.serial_request = request;
		inputs->ctrc.serial_prepared = true;
	}
	if (inputs->tx.ir.release_uncertain)
		return CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
	/* Select the exact original COMPLETE/history input before entering the
	 * native IR acquisition boundary, just as the original C0 path does. */
	if (!cluster_wal_inputs_tx_serial_current_v1(inputs, &request)) {
		inputs->tx.ir_revoked = true;
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	PG_TRY();
	{
		do {
			if (!inputs->tx.ir.held) {
				ClusterRecoverySerialAcquireResult acquired
					= cluster_recovery_serial_acquire(&request, &inputs->tx.ir);
				if (acquired != CLUSTER_RECOVERY_SERIAL_GRANTED) {
					if (inputs->tx.ir.held || inputs->tx.ir.release_uncertain) {
						inputs->tx.ir_revoked = true;
						result = CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
					} else if (acquired == CLUSTER_RECOVERY_SERIAL_BUSY
						|| acquired == CLUSTER_RECOVERY_SERIAL_RETRY)
						result = CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
					else {
						inputs->tx.ir_revoked = true;
						result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
					}
					break;
				}
			}
			result = cluster_wal_inputs_tx_serial_validate_v1(inputs, &request);
			if (result == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE) {
				result = CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
				break;
			}
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
				|| cluster_recovery_serial_tx_revalidate(&inputs->tx.ir) != CLUSTER_RECOVERY_SERIAL_CURRENT
				|| !cluster_wal_inputs_tx_serial_current_v1(inputs, &request)) {
				inputs->tx.ir_revoked = true;
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
				break;
			}
			inputs->tx.ir_ready = true;
		} while (0);
	}
	PG_CATCH();
	{
		inputs->tx.ir_ready = false;
		inputs->tx.ir_revoked = true;
		PG_RE_THROW();
	}
	PG_END_TRY();
	return result;
}

static ClusterControlRootResult
inputs_ctrc_release(ClusterWalInputsV1 *inputs, uint32 subject_index, bool replay)
{
	bool revoked;

	if (CritSectionCount != 0 || cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!inputs_owned(inputs) || inputs->purpose != WAL_INPUTS_CTRC_CENSUS
		|| !inputs->ctrc.serial_prepared || inputs->ctrc.serial_subject != subject_index
		|| inputs->ctrc.serial_replay != replay)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	/* Cleanup must not depend on still-current proofs. Retain every byte of
	 * the request/guard and its WALR scope if original release is uncertain. */
	revoked = inputs->tx.ir_revoked;
	inputs_tx_serial_release(inputs);
	memset(&inputs->tx.ir, 0, sizeof(inputs->tx.ir));
	inputs->tx.ir_ready = false;
	inputs->tx.ir_revoked = revoked;
	inputs->ctrc.serial_prepared = false;
	inputs->ctrc.serial_replay = false;
	memset(&inputs->ctrc.serial_request, 0, sizeof(inputs->ctrc.serial_request));
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

bool
cluster_wal_inputs_ctrc_authorized_v1(ClusterWalInputsV1 *inputs, uint32 subject_index)
{
	return inputs_ctrc_authorized(inputs, subject_index, false);
}

bool
cluster_wal_inputs_ctrc_replay_authorized_v1(ClusterWalInputsV1 *inputs, uint32 source_index)
{
	return inputs_ctrc_authorized(inputs, source_index, true);
}

ClusterControlRootResult
cluster_wal_inputs_ctrc_acquire_v1(ClusterWalInputsV1 *inputs, uint32 subject_index,
	const ClusterRecoverySerialRequest *provisional)
{
	return inputs_ctrc_acquire(inputs, subject_index, provisional, false);
}

ClusterControlRootResult
cluster_wal_inputs_ctrc_replay_acquire_v1(ClusterWalInputsV1 *inputs, uint32 source_index,
	const ClusterRecoverySerialRequest *provisional)
{
	return inputs_ctrc_acquire(inputs, source_index, provisional, true);
}

ClusterControlRootResult
cluster_wal_inputs_ctrc_release_v1(ClusterWalInputsV1 *inputs, uint32 subject_index)
{
	return inputs_ctrc_release(inputs, subject_index, false);
}

ClusterControlRootResult
cluster_wal_inputs_ctrc_replay_release_v1(ClusterWalInputsV1 *inputs, uint32 source_index)
{
	return inputs_ctrc_release(inputs, source_index, true);
}

/* Prepare every original source before taking the first IR. Keep original
 * source indexes, but acquire by thread so concurrent recoverers cannot take
 * these same origins in opposite orders. Never resample a started set. */
static bool
inputs_ctrc_replays_prepare(ClusterWalInputsV1 *inputs,
	const ClusterRecoveryTxRetentionV1 *lifetime)
{
	ClusterRecoveryCtrcSourcePlanV1 *plan = inputs->ctrc.source_plan;

	plan->set_started = true;
	if (plan->replay_count == 0 || plan->replay_count > plan->participant_count
		|| plan->participant_count > CLUSTER_COLD_MAX_PARTICIPANTS)
		return false;
	for (uint32 i = 0; i < plan->replay_count; i++) {
		ClusterRecoverySerialRequest request
			= ClusterColdRecoveryCtrcReplayRequest(inputs->ctrc.start, inputs->ctrc.work, i);
		uint32 at = i;

		/* Full observation may retire this very scope on refusal or ERROR.
		 * Do not touch inputs/plan again before checking its outside locator. */
		if (!inputs_ctrc_replays_scope_same(lifetime)
			|| !inputs_current(inputs) || request.mode != CLUSTER_RECOVERY_SERIAL_TX_CLOSURE
			|| request.tx_closure_scope != NULL)
			return false;
		request.tx_closure_scope = inputs;
		if (!ClusterColdRecoveryCtrcReplayRequestCurrent(inputs->ctrc.start,
				inputs->ctrc.work, i, inputs, &request))
			return false;
		request.tx_closure_scope = NULL;
		if (!inputs_tx_complete_request(inputs, inputs->ctrc.inputs, request,
				&plan->replay[i].request, NULL))
			return false;
		while (at > 0
			&& plan->replay[plan->order[at - 1]].request.duty.origin_thread_id
				> request.duty.origin_thread_id) {
			plan->order[at] = plan->order[at - 1];
			at--;
		}
		if (at > 0 && plan->replay[plan->order[at - 1]].request.duty.origin_thread_id
				== request.duty.origin_thread_id)
			return false;
		plan->order[at] = i;
	}
	plan->set_prepared = true;
	return true;
}

/* Check the entire prepared vector before the first or any later grant. */
static bool
inputs_ctrc_replays_requests_current(ClusterWalInputsV1 *inputs)
{
	ClusterRecoveryCtrcSourcePlanV1 *plan = inputs->ctrc.source_plan;

	if (!inputs_current(inputs) || plan == NULL || !plan->set_prepared
		|| plan->set_revoked || inputs->tx.ir_revoked)
		return false;
	for (uint32 i = 0; i < plan->replay_count; i++) {
		ClusterRecoverySerialRequest request;

		if (!inputs_ctrc_replays_request(inputs, i, &request, NULL)
			|| memcmp(&request, &plan->replay[i].request, sizeof(request)) != 0)
			return false;
	}
	return inputs_current(inputs);
}

/* Native revalidation looks up a request by duty. The source vector also
 * binds the guard at each index to the original request at that index. */
static bool
inputs_replay_guard_matches(const ClusterRecoveryCtrcReplayOwnerV1 *owner)
{
	const ClusterRecoverySerialGuard *guard = &owner->ir;
	const ClusterRecoverySerialRequest *request = &owner->request;

	return guard->held && !guard->release_uncertain && guard->lock_request.request_id != 0
		&& guard->mode == request->mode && guard->tx_closure_scope == request->tx_closure_scope
		&& guard->formation == request->formation && guard->fence_need_set == request->fence_need_set
		&& guard->fence_admission_set == request->fence_admission_set
		&& guard->release_timeout_ms == request->release_timeout_ms
		&& cluster_control_root_identity_equal(&guard->duty, &request->duty)
		&& memcmp(&guard->pending, &request->pending, sizeof(guard->pending)) == 0
		&& memcmp(&guard->root_read_token, &request->expected_root_token,
			sizeof(guard->root_read_token)) == 0;
}

/* All actual holders and original sources are required together. The native
 * IR callback above checks request inputs only, so this cannot recurse. */
static bool
inputs_ctrc_replays_current(ClusterWalInputsV1 *inputs)
{
	ClusterRecoveryCtrcSourcePlanV1 *plan = inputs->ctrc.source_plan;

	if (!inputs_ctrc_replays_requests_current(inputs))
		return false;
	for (uint32 i = 0; i < plan->replay_count; i++) {
		if (cluster_recovery_serial_tx_revalidate(&plan->replay[i].ir)
				!= CLUSTER_RECOVERY_SERIAL_CURRENT)
			return false;
	}
	if (!inputs_current(inputs))
		return false;
	for (uint32 i = 0; i < plan->replay_count; i++) {
		if (!inputs_replay_guard_matches(&plan->replay[i]))
			return false;
	}
	return true;
}

bool
cluster_wal_inputs_ctrc_replays_authorized_v1(ClusterWalInputsV1 *inputs)
{
	ClusterRecoveryCtrcSourcePlanV1 *plan;

	if (inputs == NULL || inputs != active_ctrc_retention.scope
		|| !inputs_owned(inputs) || inputs->purpose != WAL_INPUTS_CTRC_CENSUS)
		return false;
	plan = inputs->ctrc.source_plan;
	if (plan == NULL || !plan->set_ready || plan->set_revoked)
		return false;
	if (!inputs_ctrc_replays_current(inputs)) {
		plan->set_ready = false;
		plan->set_revoked = true;
		return false;
	}
	return true;
}

/* A BUSY/RETRY leaves earlier grants on this same prepared set. No rollback,
 * new overall deadline or partially usable source view is introduced. */
static ClusterControlRootResult
inputs_ctrc_replays_grant(ClusterWalInputsV1 *inputs)
{
	ClusterRecoveryCtrcSourcePlanV1 *plan = inputs->ctrc.source_plan;
	ClusterControlRootResult result;

	if (!inputs_ctrc_replays_requests_current(inputs))
		goto stale;
	for (uint32 at = 0; at < plan->replay_count; at++) {
		ClusterRecoveryCtrcReplayOwnerV1 *owner = &plan->replay[plan->order[at]];
		ClusterRecoverySerialAcquireResult acquired;

		if (owner->ir.release_uncertain) {
			plan->set_revoked = true;
			return CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
		}
		if (owner->ir.held) {
			if (cluster_recovery_serial_tx_revalidate(&owner->ir)
					!= CLUSTER_RECOVERY_SERIAL_CURRENT || !inputs_replay_guard_matches(owner))
				goto stale;
			continue;
		}
		acquired = cluster_recovery_serial_acquire(&owner->request, &owner->ir);
		if (acquired == CLUSTER_RECOVERY_SERIAL_GRANTED) {
			if (!inputs_replay_guard_matches(owner))
				goto stale;
			continue;
		}
		if (owner->ir.held || owner->ir.release_uncertain) {
			plan->set_revoked = true;
			return CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
		}
		if (acquired == CLUSTER_RECOVERY_SERIAL_BUSY || acquired == CLUSTER_RECOVERY_SERIAL_RETRY)
			return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		goto stale;
	}
	result = inputs_revalidate(inputs);
	if (result == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY || !inputs_ctrc_replays_current(inputs))
		goto stale;
	plan->set_ready = true;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;

stale:
	plan->set_revoked = true;
	return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}

ClusterControlRootResult
cluster_wal_inputs_ctrc_replays_acquire_v1(ClusterWalInputsV1 *inputs)
{
	ClusterRecoveryCtrcSourcePlanV1 *plan;
	ClusterRecoveryTxRetentionV1 lifetime;
	ClusterControlRootResult result;

	if (CritSectionCount != 0 || cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (inputs == NULL || inputs != active_ctrc_retention.scope
		|| !inputs_owned(inputs) || inputs->purpose != WAL_INPUTS_CTRC_CENSUS
		|| inputs->ctrc.source_plan == NULL || inputs->ctrc.serial_prepared
		|| inputs->tx.ir.held || inputs->tx.ir.release_uncertain || inputs->tx.ir_revoked)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	plan = inputs->ctrc.source_plan;
	memcpy(&lifetime, &active_ctrc_retention, sizeof(lifetime));
	if (plan->set_revoked)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!inputs_current(inputs)) {
		plan->set_ready = false;
		plan->set_revoked = true;
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	plan->set_ready = false;
	PG_TRY();
	{
		if (!plan->set_started)
			(void)inputs_ctrc_replays_prepare(inputs, &lifetime);
		if (!inputs_ctrc_replays_scope_same(&lifetime))
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		else if (!plan->set_prepared) {
			plan->set_revoked = true;
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		} else
			result = inputs_ctrc_replays_grant(inputs);
	}
	PG_CATCH();
	{
		if (inputs_ctrc_replays_scope_same(&lifetime)) {
			plan->set_ready = false;
			plan->set_revoked = true;
		}
		PG_RE_THROW();
	}
	PG_END_TRY();
	return result;
}

/* Exact reverse release does not depend on still-current Start/ROOT/proofs.
 * On uncertainty leave every remaining native guard and WALR debt intact. */
static void
inputs_ctrc_replays_release(ClusterWalInputsV1 *inputs)
{
	ClusterRecoveryCtrcSourcePlanV1 *plan = inputs->ctrc.source_plan;

	if (plan == NULL || !plan->set_started)
		return;
	plan->set_ready = false;
	plan->set_revoked = true;
	/* Preparation cannot grant any IR, including when its callback throws. */
	if (!plan->set_prepared)
		return;
	for (uint32 at = plan->replay_count; at > 0; at--) {
		uint32 i = plan->order[at - 1];
		ClusterRecoverySerialGuard *ir = &plan->replay[i].ir;

		if (!ir->held && !ir->release_uncertain)
			continue;
		if (cluster_recovery_serial_release(ir) != CLUSTER_RECOVERY_SERIAL_RELEASE_CONFIRMED)
			ereport(FATAL, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				errmsg("could not release CTRC replay recovery serial owner"),
				errhint("Confirm recovery-owner cleanup before restarting this instance.")));
	}
}

ClusterControlRootResult
cluster_wal_inputs_ctrc_replays_release_v1(ClusterWalInputsV1 *inputs)
{
	if (CritSectionCount != 0 || cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (inputs == NULL || inputs != active_ctrc_retention.scope
		|| !inputs_owned(inputs) || inputs->purpose != WAL_INPUTS_CTRC_CENSUS
		|| inputs->ctrc.source_plan == NULL || !inputs->ctrc.source_plan->set_started)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	inputs_ctrc_replays_release(inputs);
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static bool
inputs_tx_retention_locator(const ClusterRecoveryTxRetentionV1 *view)
{
	return view->scope != NULL && view->scope == active_tx_retention.scope
		&& view->scope_generation == active_tx_retention.scope_generation
		&& view->serial == active_tx_retention.serial
		&& memcmp(&view->input_owner, &active_tx_retention.input_owner,
			sizeof(view->input_owner)) == 0
		&& cluster_wal_read_pin_owner_current_v1(&view->input_owner);
}

bool
cluster_wal_inputs_tx_retention_current_v1(const ClusterRecoveryTxRetentionV1 *view)
{
	ClusterRecoveryTxRetentionV1 original;
	ClusterRecoveryTTAbortDerivationV1 candidate;
	ClusterWalInputsV1 *inputs;

	if (view == NULL)
		return false;
	original = *view;
	/* Do not dereference caller-supplied scope/serial pointers until both
	 * the original locator and native allocation incarnation have matched. */
	if (!inputs_tx_retention_locator(&original))
		return false;
	inputs = original.scope;
	if (!inputs_owned(inputs) || inputs->purpose != WAL_INPUTS_TX_CLOSURE
		|| memcmp(&inputs->borrowed_owner, &original.input_owner, sizeof(inputs->borrowed_owner)) != 0
		|| original.serial != &inputs->tx.ir
		|| !ClusterColdRecoveryTxC0Candidate(inputs->tx.start, inputs->tx.subject, &candidate)
		|| !cluster_wal_inputs_tx_abort_authorized_v1(inputs, &candidate.record))
		return false;
	return inputs_tx_retention_locator(&original);
}

ClusterRecoveryTxRetentionV1
cluster_wal_inputs_tx_retention_v1(ClusterWalInputsV1 *inputs,
	const ClusterRecoveryTTAbortV1 *record)
{
	ClusterRecoveryTxRetentionV1 view, empty = {0};
	ClusterRecoveryTTAbortV1 original;

	/* No caller output pointer can alias an opaque owner. Freeze the exact
	 * supplied candidate before callbacks; all later checks use that value. */
	if (inputs == NULL || inputs != active_tx_retention.scope || record == NULL)
		return empty;
	view = active_tx_retention;
	if (!inputs_tx_retention_locator(&view))
		return empty;
	original = *record;
	if (!cluster_wal_inputs_tx_abort_current_v1(inputs, &original)
		|| !cluster_wal_inputs_tx_abort_authorized_v1(inputs, &original)
		|| !cluster_wal_inputs_tx_retention_current_v1(&view)
		|| memcmp(record, &original, sizeof(original)) != 0)
		return empty;
	return view;
}

/* All outputs below are private stack values. Native incarnation and locator
 * checks precede any borrowed scope/IR access; the original request producer
 * alone chooses this subject from the full selected current/history union. */
static bool
inputs_tx_subject_authority(const ClusterRecoveryTxRetentionV1 *view,
	ClusterRecoverySubjectAuthorityV1 *out)
{
	ClusterRecoverySerialRequest request;
	const ClusterWalInputV1 *selected;

	if (!cluster_wal_inputs_tx_retention_current_v1(view)
		|| !inputs_tx_subject_request(view->scope, &request, &selected))
		return false;
	memset(out, 0, sizeof(*out));
	memcpy(&out->retention, view, sizeof(*view));
	memcpy(&out->root, &view->scope->token, sizeof(out->root));
	memcpy(&out->selected, selected, sizeof(*selected));
	memcpy(&out->replay_token, &request.expected_root_token, sizeof(out->replay_token));
	/* These are exact retained inputs, not a new claim or a current RR token.
	 * Do not replace either root identity with the installed writer's epoch. */
	return cluster_wal_inputs_tx_retention_current_v1(view);
}

ClusterRecoverySubjectAuthorityV1
cluster_wal_inputs_tx_subject_v1(const ClusterRecoveryTxRetentionV1 *view)
{
	ClusterRecoverySubjectAuthorityV1 authority, empty = {0};
	ClusterRecoveryTxRetentionV1 original;

	if (view == NULL)
		return empty;
	memcpy(&original, view, sizeof(original));
	if (!inputs_tx_subject_authority(&original, &authority)
		|| memcmp(view, &original, sizeof(original)) != 0)
		return empty;
	return authority;
}

bool
cluster_wal_inputs_tx_subject_current_v1(const ClusterRecoverySubjectAuthorityV1 *authority)
{
	ClusterRecoverySubjectAuthorityV1 original, expected;

	if (authority == NULL)
		return false;
	memcpy(&original, authority, sizeof(original));
	return inputs_tx_subject_authority(&original.retention, &expected)
		&& memcmp(&original, &expected, sizeof(original)) == 0
		&& memcmp(authority, &original, sizeof(original)) == 0;
}

bool
cluster_wal_inputs_tx_subject_covers_window_v1(
	const ClusterRecoverySubjectAuthorityV1 *authority, uint16 thread,
	XLogRecPtr lower, XLogRecPtr upper)
{
	ClusterRecoverySubjectAuthorityV1 original;

	if (authority == NULL || thread == 0 || lower == InvalidXLogRecPtr || upper <= lower)
		return false;
	memcpy(&original, authority, sizeof(original));
	return cluster_wal_inputs_tx_subject_current_v1(&original)
		&& thread == original.selected.source.claim.identity.origin_thread_id
		&& lower >= original.selected.checkpoint.checkpoint_lower_lsn
		&& upper <= original.selected.checkpoint.validated_tail_lsn_exclusive
		&& memcmp(authority, &original, sizeof(original)) == 0;
}

static bool
inputs_ctrc_retention_locator_current(const ClusterRecoveryTxRetentionV1 *view)
{
	return view->scope != NULL && view->scope == active_ctrc_retention.scope
		&& view->scope_generation == active_ctrc_retention.scope_generation
		&& view->serial == active_ctrc_retention.serial
		&& memcmp(&view->input_owner, &active_ctrc_retention.input_owner,
			sizeof(view->input_owner)) == 0
		&& cluster_wal_read_pin_owner_current_v1(&view->input_owner);
}

/* Locate the native owner before touching a borrowed scope or serial. This
 * purpose keeps the same original COMPLETE/history selector and no-I/O Start
 * callback as actual IR authorization. Never recreate an RR retention pin. */
static bool
inputs_ctrc_subject_authority(ClusterWalInputsV1 *inputs, uint32 subject_index,
	ClusterRecoveryCtrcSubjectAuthorityV1 *out)
{
	ClusterRecoveryCtrcSubjectAuthorityV1 authority = {0};
	ClusterRecoverySerialRequest request;
	const ClusterWalInputV1 *selected;

	if (inputs == NULL || inputs != active_ctrc_retention.scope)
		return false;
	memcpy(&authority.source.retention, &active_ctrc_retention,
		sizeof(authority.source.retention));
	if (!inputs_ctrc_retention_locator_current(&authority.source.retention)
		|| !cluster_wal_inputs_ctrc_authorized_v1(inputs, subject_index)
		|| !inputs_tx_subject_request(inputs, &request, &selected))
		return false;
	authority.ir_request_id = inputs->tx.ir.lock_request.request_id;
	if (authority.ir_request_id == 0)
		return false;
	authority.work_generation = inputs->ctrc.work_generation;
	authority.subject_index = subject_index;
	memcpy(&authority.source.root, &inputs->token, sizeof(authority.source.root));
	memcpy(&authority.source.selected, selected, sizeof(authority.source.selected));
	memcpy(&authority.source.replay_token, &request.expected_root_token,
		sizeof(authority.source.replay_token));
	if (!inputs_ctrc_retention_locator_current(&authority.source.retention)
		|| !cluster_wal_inputs_ctrc_authorized_v1(inputs, subject_index)
		|| authority.ir_request_id != inputs->tx.ir.lock_request.request_id
		|| authority.work_generation != inputs->ctrc.work_generation)
		return false;
	memcpy(out, &authority, sizeof(authority));
	return true;
}

ClusterRecoveryCtrcSubjectAuthorityV1
cluster_wal_inputs_ctrc_subject_v1(ClusterWalInputsV1 *inputs, uint32 subject_index)
{
	ClusterRecoveryCtrcSubjectAuthorityV1 authority = {0};
	ClusterRecoveryCtrcSubjectAuthorityV1 empty = {0};

	if (!inputs_ctrc_subject_authority(inputs, subject_index, &authority))
		return empty;
	return authority;
}

bool
cluster_wal_inputs_ctrc_subject_current_v1(const ClusterRecoveryCtrcSubjectAuthorityV1 *authority)
{
	ClusterRecoveryCtrcSubjectAuthorityV1 original, current;

	if (authority == NULL)
		return false;
	memcpy(&original, authority, sizeof(original));
	return inputs_ctrc_retention_locator_current(&original.source.retention)
		&& inputs_ctrc_subject_authority(original.source.retention.scope,
			original.subject_index, &current)
		&& memcmp(&original, &current, sizeof(original)) == 0
		&& memcmp(authority, &original, sizeof(original)) == 0;
}

bool
cluster_wal_inputs_ctrc_subject_covers_window_v1(
	const ClusterRecoveryCtrcSubjectAuthorityV1 *authority, uint16 thread,
	XLogRecPtr lower, XLogRecPtr upper)
{
	ClusterRecoveryCtrcSubjectAuthorityV1 original;

	if (authority == NULL)
		return false;
	memcpy(&original, authority, sizeof(original));
	return lower != InvalidXLogRecPtr && upper > lower
		&& cluster_wal_inputs_ctrc_subject_current_v1(&original)
		&& thread == original.source.selected.source.claim.identity.origin_thread_id
		&& lower >= original.source.selected.checkpoint.checkpoint_lower_lsn
		&& upper <= original.source.selected.checkpoint.validated_tail_lsn_exclusive
		&& memcmp(authority, &original, sizeof(original)) == 0;
}

/* Replay-origin views use their own discriminator and original index.
 * They cannot be consumed as a TT subject or an all-source held set. */
static bool
inputs_ctrc_replay_authority(ClusterWalInputsV1 *inputs, uint32 source_index,
	ClusterRecoveryCtrcReplayAuthorityV1 *out)
{
	ClusterRecoveryCtrcReplayAuthorityV1 authority = {0};
	ClusterRecoverySerialRequest request;
	const ClusterWalInputV1 *selected;

	if (inputs == NULL || inputs != active_ctrc_retention.scope)
		return false;
	memcpy(&authority.source.retention, &active_ctrc_retention,
		sizeof(authority.source.retention));
	if (!inputs_ctrc_retention_locator_current(&authority.source.retention)
		|| !cluster_wal_inputs_ctrc_replay_authorized_v1(inputs, source_index)
		|| !inputs_tx_subject_request(inputs, &request, &selected))
		return false;
	authority.ir_request_id = inputs->tx.ir.lock_request.request_id;
	if (authority.ir_request_id == 0)
		return false;
	authority.work_generation = inputs->ctrc.work_generation;
	authority.source_index = source_index;
	memcpy(&authority.source.root, &inputs->token, sizeof(authority.source.root));
	memcpy(&authority.source.selected, selected, sizeof(authority.source.selected));
	memcpy(&authority.source.replay_token, &request.expected_root_token,
		sizeof(authority.source.replay_token));
	if (!inputs_ctrc_retention_locator_current(&authority.source.retention)
		|| !cluster_wal_inputs_ctrc_replay_authorized_v1(inputs, source_index)
		|| authority.ir_request_id != inputs->tx.ir.lock_request.request_id
		|| authority.work_generation != inputs->ctrc.work_generation)
		return false;
	memcpy(out, &authority, sizeof(authority));
	return true;
}

ClusterRecoveryCtrcReplayAuthorityV1
cluster_wal_inputs_ctrc_replay_source_v1(ClusterWalInputsV1 *inputs, uint32 source_index)
{
	ClusterRecoveryCtrcReplayAuthorityV1 authority = {0};
	ClusterRecoveryCtrcReplayAuthorityV1 empty = {0};

	if (!inputs_ctrc_replay_authority(inputs, source_index, &authority))
		return empty;
	return authority;
}

bool
cluster_wal_inputs_ctrc_replay_source_current_v1(const ClusterRecoveryCtrcReplayAuthorityV1 *authority)
{
	ClusterRecoveryCtrcReplayAuthorityV1 original, current;

	if (authority == NULL)
		return false;
	memcpy(&original, authority, sizeof(original));
	return inputs_ctrc_retention_locator_current(&original.source.retention)
		&& inputs_ctrc_replay_authority(original.source.retention.scope,
			original.source_index, &current)
		&& memcmp(&original, &current, sizeof(original)) == 0
		&& memcmp(authority, &original, sizeof(original)) == 0;
}

bool
cluster_wal_inputs_ctrc_replay_source_covers_window_v1(
	const ClusterRecoveryCtrcReplayAuthorityV1 *authority, uint16 thread,
	XLogRecPtr lower, XLogRecPtr upper)
{
	ClusterRecoveryCtrcReplayAuthorityV1 original;

	if (authority == NULL)
		return false;
	memcpy(&original, authority, sizeof(original));
	return lower != InvalidXLogRecPtr && upper > lower
		&& cluster_wal_inputs_ctrc_replay_source_current_v1(&original)
		&& thread == original.source.selected.source.claim.identity.origin_thread_id
		&& lower >= original.source.selected.checkpoint.checkpoint_lower_lsn
		&& upper <= original.source.selected.checkpoint.validated_tail_lsn_exclusive
		&& memcmp(authority, &original, sizeof(original)) == 0;
}

/* Check the native incarnation before touching any borrowed scope. Unlike
 * the single-holder view this purpose exposes no internal IR address. */
static bool
inputs_ctrc_replays_locator_current(const ClusterRecoveryCtrcReplaySetSourceV1 *source)
{
	return source->scope != NULL && source->scope == active_ctrc_retention.scope
		&& source->scope_generation == active_ctrc_retention.scope_generation
		&& memcmp(&source->input_owner, &active_ctrc_retention.input_owner,
			sizeof(source->input_owner)) == 0
		&& cluster_wal_read_pin_owner_current_v1(&source->input_owner);
}

/* Issue sealed source observations in their original coordinate system.
 * First authenticate both effective tokens in full. An unrelated later
 * change can never be hidden by the historical projection. */
static bool
inputs_debt_observation(ClusterWalInputsV1 *inputs, uint32 origin,
	ClusterControlRootFileToken *file, ClusterControlRootReadToken *record)
{
	const ClusterRecoveryDebtProjectionV2 *p = inputs->ctrc.source_plan->debt_projection;
	ClusterControlRootReadToken expected;

	if (p == NULL)
		return true;
	if (origin >= p->count || memcmp(file, &p->after, sizeof(*file)) != 0)
		return false;
	expected = p->records[origin].request;
	expected.file_txn_seq = p->after.file_txn_seq;
	if (memcmp(record, &expected, sizeof(expected)) != 0)
		return false;
	*file = p->before;
	*record = p->records[origin].request;
	return true;
}

static bool
inputs_ctrc_replays_source(ClusterWalInputsV1 *inputs, uint32 index,
	ClusterRecoveryCtrcReplaySetSourceV1 *out)
{
	ClusterRecoveryCtrcReplaySetSourceV1 source = {0};
	ClusterRecoverySerialRequest request;
	const ClusterWalInputV1 *selected;

	if (inputs == NULL || inputs != active_ctrc_retention.scope)
		return false;
	source.scope = inputs;
	source.scope_generation = inputs->generation;
	memcpy(&source.input_owner, &active_ctrc_retention.input_owner, sizeof(source.input_owner));
	if (!inputs_ctrc_replays_locator_current(&source)
		|| !cluster_wal_inputs_ctrc_replays_authorized_v1(inputs)
		|| !inputs_ctrc_replays_request(inputs, index, &request, &selected))
		return false;
	source.ir_request_id = inputs->ctrc.source_plan->replay[index].ir.lock_request.request_id;
	if (source.ir_request_id == 0)
		return false;
	source.work_generation = inputs->ctrc.work_generation;
	source.source_index = index;
	source.replay_count = inputs->ctrc.source_plan->replay_count;
	memcpy(&source.root, &inputs->token, sizeof(source.root));
	memcpy(&source.selected, selected, sizeof(source.selected));
	memcpy(&source.replay_token, &request.expected_root_token, sizeof(source.replay_token));
	if (!inputs_debt_observation(inputs, index, &source.root, &source.replay_token)
		|| !inputs_ctrc_replays_locator_current(&source)
		|| !cluster_wal_inputs_ctrc_replays_authorized_v1(inputs)
		|| source.ir_request_id != inputs->ctrc.source_plan->replay[index].ir.lock_request.request_id
		|| source.work_generation != inputs->ctrc.work_generation)
		return false;
	memcpy(out, &source, sizeof(source));
	return true;
}

ClusterRecoveryCtrcReplaySetSourceV1
cluster_wal_inputs_ctrc_replays_source_v1(ClusterWalInputsV1 *inputs, uint32 source_index)
{
	ClusterRecoveryCtrcReplaySetSourceV1 source = {0};
	ClusterRecoveryCtrcReplaySetSourceV1 empty = {0};

	if (!inputs_ctrc_replays_source(inputs, source_index, &source))
		return empty;
	return source;
}

/* Explicit generation binding keeps the COMPLETE replay IR owner separate
 * from the retained source it protects. No relmap view supplies authority. */
static bool
inputs_ctrc_generation(ClusterWalInputsV1 *inputs, uint32 index,
	ClusterRecoveryCtrcReplaySetSourceV1 *out)
{
	ClusterRecoveryCtrcReplaySetSourceV1 source, owner, confirmed;
	const ClusterWalInputV1 *item;
	uint32 replay_index = CLUSTER_COLD_MAX_PARTICIPANTS;

	if (inputs == NULL || inputs != active_ctrc_retention.scope
		|| !cluster_wal_inputs_ctrc_replays_authorized_v1(inputs)
		|| inputs->count == 0 || inputs->count > CLUSTER_WAL_INPUTS_MAX || index >= inputs->count)
		return false;
	item = &inputs->items[index];
	for (uint32 i = 0; i < inputs->ctrc.source_plan->replay_count; i++) {
		if (inputs->ctrc.source_plan->sources[i].claim.identity.origin_thread_id
			!= item->source.claim.identity.origin_thread_id)
			continue;
		if (replay_index != CLUSTER_COLD_MAX_PARTICIPANTS)
			return false;
		replay_index = i;
	}
	if (replay_index == CLUSTER_COLD_MAX_PARTICIPANTS
		|| !inputs_ctrc_replays_source(inputs, replay_index, &owner))
		return false;
	memcpy(&source, &owner, sizeof(source));
	source.generation_index = index;
	source.generation_count = inputs->count;
	memcpy(&source.generation, item, sizeof(source.generation));
	source.generation_flags = RF_CONTRIBUTOR_CUT_COMPLETE;
	if (item->kind == CLUSTER_WAL_INPUT_CHECKPOINT) {
		source.generation_begin = item->checkpoint.checkpoint_lower_lsn;
		source.generation_end = item->checkpoint.validated_tail_lsn_exclusive;
		if (item->checkpoint.lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN) {
			/* The original physical census, not this local matcher, fixes and
			 * flushes this exact end. Never sample or adopt a later reservation. */
			if (!inputs_ctrc_local_open(inputs, index) || inputs->local_index != index
				|| inputs->local_minimum == InvalidXLogRecPtr
				|| inputs->local_cut.complete_end != inputs->local_minimum
				|| inputs->local_cut.flushed_end < inputs->local_minimum
				|| memcmp(&inputs->local_cut.writer, &inputs->ctrc.owner.writer,
					sizeof(inputs->local_cut.writer)) != 0
				|| cluster_wal_writer_check(&inputs->local_cut.writer) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				return false;
			source.generation_end = inputs->local_cut.complete_end;
		} else if (item->checkpoint.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
			&& item->checkpoint.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
			&& item->checkpoint.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE)
			return false;
		if (item->source.timeline == 0 || item->checkpoint.checkpoint_tli != item->source.timeline
			|| item->checkpoint.tail_tli != item->source.timeline
			|| source.generation_begin == InvalidXLogRecPtr
			|| source.generation_end <= source.generation_begin)
			return false;
	} else if (item->kind == CLUSTER_WAL_INPUT_INITIALIZER_TERMINAL) {
		if (item->source.timeline == 0 || item->first_segment > UINT64_MAX - SizeOfXLogLongPHD)
			return false;
		source.generation_begin = item->first_segment + SizeOfXLogLongPHD;
		source.generation_end = item->terminal.tail.complete_end;
		if (item->terminal.tail.records == 0) {
			source.generation_flags |= RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY;
			source.generation_end = source.generation_begin;
		} else if (source.generation_end <= source.generation_begin)
			return false;
	} else
		return false;
	if (!inputs_ctrc_replays_locator_current(&source)
		|| !inputs_ctrc_replays_source(inputs, replay_index, &confirmed)
		|| memcmp(&owner, &confirmed, sizeof(owner)) != 0
		|| source.generation_count != inputs->count
		|| memcmp(&source.generation, &inputs->items[index], sizeof(source.generation)) != 0)
		return false;
	memcpy(out, &source, sizeof(source));
	return true;
}

ClusterRecoveryCtrcReplaySetSourceV1
cluster_wal_inputs_ctrc_generation_v1(ClusterWalInputsV1 *inputs, uint32 input_index)
{
	ClusterRecoveryCtrcReplaySetSourceV1 source = {0}, empty = {0};

	if (!inputs_ctrc_generation(inputs, input_index, &source))
		return empty;
	return source;
}

bool
cluster_wal_inputs_ctrc_replays_source_current_v1(const ClusterRecoveryCtrcReplaySetSourceV1 *source)
{
	ClusterRecoveryCtrcReplaySetSourceV1 original, expected;

	if (source == NULL)
		return false;
	memcpy(&original, source, sizeof(original));
	return inputs_ctrc_replays_locator_current(&original)
		&& (original.generation_count != 0
			? inputs_ctrc_generation(original.scope, original.generation_index, &expected)
			: inputs_ctrc_replays_source(original.scope, original.source_index, &expected))
		&& memcmp(&original, &expected, sizeof(original)) == 0
		&& memcmp(source, &original, sizeof(original)) == 0;
}

bool
cluster_wal_inputs_ctrc_replays_source_covers_window_v1(
	const ClusterRecoveryCtrcReplaySetSourceV1 *source, uint16 thread,
	XLogRecPtr lower, XLogRecPtr upper)
{
	ClusterRecoveryCtrcReplaySetSourceV1 original;

	if (source == NULL)
		return false;
	memcpy(&original, source, sizeof(original));
	return lower != InvalidXLogRecPtr && upper > lower
		&& cluster_wal_inputs_ctrc_replays_source_current_v1(&original)
		&& (original.generation_count != 0
			? (thread == original.generation.source.claim.identity.origin_thread_id
				&& lower >= original.generation_begin && upper <= original.generation_end
				&& !(original.generation_flags & RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY))
			: (thread == original.selected.source.claim.identity.origin_thread_id
				&& lower >= original.selected.checkpoint.checkpoint_lower_lsn
				&& upper <= original.selected.checkpoint.validated_tail_lsn_exclusive))
		&& memcmp(source, &original, sizeof(original)) == 0;
}

bool
cluster_wal_inputs_ctrc_writer_retained_v1(
	const ClusterRecoveryCtrcReplaySetSourceV1 *source, const ClusterWalWriterToken *writer)
{
	ClusterRecoveryCtrcReplaySetSourceV1 original;
	ClusterWalWriterToken fixed;
	uint16 thread;

	if (source == NULL || writer == NULL || CritSectionCount != 0 || ShutdownRequestPending)
		return false;
	memcpy(&original, source, sizeof(original));
	memcpy(&fixed, writer, sizeof(fixed));
	if (!cluster_wal_claim_v2_ref_valid(&fixed.ref.claim) || fixed.epoch == 0
		|| fixed.ref.timeline == 0 || fixed.startup_first_lsn == InvalidXLogRecPtr
		|| !inputs_ctrc_replays_locator_current(&original)
		|| cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock)
		|| !cluster_wal_inputs_ctrc_replays_source_current_v1(&original)
		|| !inputs_ctrc_replays_locator_current(&original))
		return false;
	/* Only after locating the original incarnation may its captured owner be
	 * read. The original source/holder callback may have retired the scope. */
	if (memcmp(&fixed, &original.scope->ctrc.owner.writer, sizeof(fixed)) != 0)
		return false;
	thread = fixed.ref.claim.identity.origin_thread_id;
	return cluster_wal_read_pin_owner_covers_v1(&original.input_owner, thread)
		&& cluster_wal_inputs_ctrc_replays_source_current_v1(&original)
		&& inputs_ctrc_replays_locator_current(&original)
		&& cluster_wal_read_pin_owner_covers_v1(&original.input_owner, thread)
		&& memcmp(source, &original, sizeof(original)) == 0
		&& memcmp(writer, &fixed, sizeof(fixed)) == 0;
}

/* The fixed relmap participant borrows the ORIGINAL episode owner, without
 * retyping a CTRC/PAGE source value or issuing another native IR request. */
static bool
inputs_relmap_locator_current(const ClusterRecoveryRelmapSourceV1 *source)
{
	return source->scope != NULL && source->scope == active_ctrc_retention.scope
		&& source->scope_generation == active_ctrc_retention.scope_generation
		&& memcmp(&source->input_owner, &active_ctrc_retention.input_owner,
			sizeof(source->input_owner)) == 0
		&& cluster_wal_read_pin_owner_current_v1(&source->input_owner);
}

uint32
cluster_wal_inputs_relmap_count_v1(ClusterWalInputsV1 *inputs)
{
	if (inputs == NULL || inputs != active_ctrc_retention.scope
		|| !cluster_wal_read_pin_owner_current_v1(&active_ctrc_retention.input_owner)
		|| !cluster_wal_inputs_ctrc_replays_authorized_v1(inputs)
		|| !ClusterColdRecoveryRelmapCurrent(inputs->ctrc.start))
		return 0;
	return inputs->count;
}

static bool
inputs_relmap_source(ClusterWalInputsV1 *inputs, uint32 index,
	ClusterRecoveryRelmapSourceV1 *out)
{
	ClusterRecoveryRelmapSourceV1 source = {0};
	ClusterRecoverySerialRequest request;
	const ClusterWalInputV1 *replay;
	ClusterRecoveryCtrcSourcePlanV1 *plan;
	uint32 replay_index = CLUSTER_COLD_MAX_PARTICIPANTS;

	if (cluster_wal_inputs_relmap_count_v1(inputs) == 0 || index >= inputs->count)
		return false;
	plan = inputs->ctrc.source_plan;
	/* Every selected history/current generation remains distinct. Its native
	 * read custody uses this origin's simultaneously held replay request,
	 * never a fabricated per-generation scope or native CLOG lifetime proof.
	 * This grants no
	 * permission to mutate that history or the installed OPEN generation. */
	for (uint32 i = 0; i < plan->replay_count; i++) {
		if (plan->sources[i].claim.identity.origin_thread_id
			!= inputs->items[index].source.claim.identity.origin_thread_id)
			continue;
		if (replay_index != CLUSTER_COLD_MAX_PARTICIPANTS)
			return false;
		replay_index = i;
	}
	if (replay_index == CLUSTER_COLD_MAX_PARTICIPANTS
		|| !inputs_ctrc_replays_request(inputs, replay_index, &request, &replay))
		return false;
	source.scope = inputs;
	source.scope_generation = inputs->generation;
	memcpy(&source.input_owner, &active_ctrc_retention.input_owner, sizeof(source.input_owner));
	source.work_generation = inputs->ctrc.work_generation;
	source.ir_request_id = plan->replay[replay_index].ir.lock_request.request_id;
	if (source.ir_request_id == 0)
		return false;
	source.input_index = index;
	source.input_count = inputs->count;
	source.replay_index = replay_index;
	source.replay_count = plan->replay_count;
	memcpy(&source.root, &inputs->token, sizeof(source.root));
	memcpy(&source.selected, &inputs->items[index], sizeof(source.selected));
	memcpy(&source.replay, replay, sizeof(source.replay));
	memcpy(&source.replay_token, &request.expected_root_token, sizeof(source.replay_token));
	if (!inputs_debt_observation(inputs, replay_index, &source.root, &source.replay_token)
		|| !inputs_relmap_locator_current(&source)
		|| cluster_wal_inputs_relmap_count_v1(inputs) != source.input_count
		|| inputs->ctrc.work_generation != source.work_generation
		|| plan->replay[replay_index].ir.lock_request.request_id != source.ir_request_id)
		return false;
	memcpy(out, &source, sizeof(source));
	return true;
}

ClusterRecoveryRelmapSourceV1
cluster_wal_inputs_relmap_source_v1(ClusterWalInputsV1 *inputs, uint32 input_index)
{
	ClusterRecoveryRelmapSourceV1 source = {0}, empty = {0};

	if (!inputs_relmap_source(inputs, input_index, &source))
		return empty;
	return source;
}

bool
cluster_wal_inputs_relmap_source_current_v1(const ClusterRecoveryRelmapSourceV1 *source)
{
	ClusterRecoveryRelmapSourceV1 original, expected;

	if (source == NULL)
		return false;
	memcpy(&original, source, sizeof(original));
	return inputs_relmap_locator_current(&original)
		&& inputs_relmap_source(original.scope, original.input_index, &expected)
		&& memcmp(&original, &expected, sizeof(original)) == 0
		&& memcmp(source, &original, sizeof(original)) == 0;
}

void
cluster_wal_inputs_relmap_source_fail_v1(const ClusterRecoveryRelmapSourceV1 *source)
{
	/* Failure grants no access. The exact outside locator/pin incarnation is
	 * sufficient to revoke its original Start even after native/owner drift. */
	if (source != NULL && source->scope != NULL
		&& source->scope == active_ctrc_retention.scope
		&& source->scope_generation == active_ctrc_retention.scope_generation
		&& memcmp(&source->input_owner, &active_ctrc_retention.input_owner,
			sizeof(source->input_owner)) == 0)
		ClusterColdRecoveryRelmapFail(source->scope->ctrc.start);
}

/* One local dependent of the ORIGINAL simultaneous all-source scope. A
 * failed/ERROR attempt is never retried and never releases its protections.
 * DRAINED remains provisional input, not joint completion or native authority.
 * Author: SqlRush <sqlrush@gmail.com> */
bool
cluster_wal_inputs_relmap_census_prepare_v1(ClusterWalInputsV1 *inputs,
	size_t root_budget, size_t memory_budget, size_t payload_budget,
	const ClusterRelmapRetentionCensus **out)
{
	ClusterRecoveryTxRetentionV1 original;
	ClusterRecoveryRelmapSourceV1 source;
	ClusterRelmapRetentionCensus *volatile fresh = NULL;
	volatile bool accepted = false;

	/* Locate before dereferencing a caller scope; refuse known borrowed
	 * output aliases before touching either the output or the one-shot latch. */
	if (inputs == NULL || inputs != active_ctrc_retention.scope || out == NULL
		|| inputs_overlap(out, sizeof(*out), inputs, sizeof(*inputs))
		|| inputs_overlap(out, sizeof(*out), inputs->ctrc.source_plan,
			sizeof(*inputs->ctrc.source_plan))
		|| inputs_overlap(out, sizeof(*out), inputs->ctrc.inputs, sizeof(*inputs->ctrc.inputs))
		|| inputs_overlap(out, sizeof(*out), inputs->ctrc.work, sizeof(*inputs->ctrc.work))
		|| *out != NULL || MyBackendType != B_STARTUP || CritSectionCount != 0
		|| !inputs_owned(inputs) || inputs->purpose != WAL_INPUTS_CTRC_CENSUS
		|| inputs->relmap_census_attempted
		|| cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return false;
	original = active_ctrc_retention;
	/* The first original current read can ERROR before a source is returned.
	 * Capture its original locator and latch before that read, not after I/O. */
	inputs->relmap_census_attempted = true;
	PG_TRY();
	{
		source = cluster_wal_inputs_relmap_source_v1(inputs, 0);
		if (source.scope != NULL
			&& cluster_relmap_retention_census_execute_native_episode(&source,
				root_budget, memory_budget, payload_budget,
				(ClusterRelmapRetentionCensus **)&fresh)
			&& fresh != NULL && cluster_wal_inputs_relmap_source_current_v1(&source)) {
			inputs->relmap_census = fresh;
			inputs->relmap_census_destroy = cluster_relmap_retention_census_destroy;
			*out = fresh;
			fresh = NULL;
			accepted = true;
		}
	}
	PG_FINALLY();
	{
		if (!accepted) {
			cluster_relmap_retention_census_destroy(fresh);
			if (inputs_ctrc_replays_scope_same(&original))
				ClusterColdRecoveryRelmapFail(original.scope->ctrc.start);
		}
	}
	PG_END_TRY();
	return accepted;
}

bool
cluster_wal_inputs_relmap_source_revalidate_v1(const ClusterRecoveryRelmapSourceV1 *source)
{
	ClusterRecoveryRelmapSourceV1 original;
	bool ok;
	if (source == NULL || CritSectionCount != 0
		|| cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return false;
	memcpy(&original, source, sizeof(original));
	PG_TRY();
	{
		ok = cluster_wal_inputs_relmap_source_current_v1(&original)
			&& cluster_wal_inputs_revalidate_v1(original.scope) == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			&& cluster_wal_inputs_relmap_source_current_v1(&original)
			&& memcmp(source, &original, sizeof(original)) == 0;
	}
	PG_CATCH();
	{
		cluster_wal_inputs_relmap_source_fail_v1(&original);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (!ok)
		cluster_wal_inputs_relmap_source_fail_v1(&original);
	return ok;
}

/* Resolve only an original generation's immutable SIDE plan. Census order
 * and replay-origin order are distinct; neither is a typed participant index.
 * This supplies carrier correspondence, never native era/lifetime or COMPLETE. */
static const RfSideOnlinePlanV1 *
inputs_relmap_terminal_plan(const ClusterRecoveryRelmapSourceV1 *source)
{
	const ClusterColdTypedV1 *typed;
	const ClusterColdParticipantV1 *participant;
	const RfSideOnlinePlanV1 *plan;
	RfContributorStreamCutV1 cut = {0};
	uint32 found = CLUSTER_COLD_MAX_PARTICIPANTS;

	if (!cluster_wal_inputs_relmap_source_current_v1(source))
		return NULL;
	typed = ClusterColdRecoveryTxInputs(source->scope->ctrc.start);
	if (typed == NULL || typed != source->scope->ctrc.inputs
		|| typed->participant_count == 0 || typed->participant_count > CLUSTER_COLD_MAX_PARTICIPANTS
		|| source->selected.kind != CLUSTER_WAL_INPUT_CHECKPOINT)
		return NULL;
	for (uint32 i = 0; i < typed->participant_count; i++) {
		if (memcmp(&typed->sources[i], &source->selected.source, sizeof(typed->sources[i])) != 0)
			continue;
		if (found != CLUSTER_COLD_MAX_PARTICIPANTS)
			return NULL;
		found = i;
	}
	if (found == CLUSTER_COLD_MAX_PARTICIPANTS || typed->side_capture_detail[found] != 0
		|| (plan = typed->side_plans[found]) == NULL)
		return NULL;
	participant = &typed->participants[found];
	if (participant->thread_id != source->selected.source.claim.identity.origin_thread_id
		|| participant->owner_incarnation != source->selected.source.claim.identity.origin_owner_incarnation
		|| participant->timeline != source->selected.source.timeline
		|| participant->physical_lower != source->selected.checkpoint.checkpoint_lower_lsn
		|| participant->tail_end != source->selected.checkpoint.validated_tail_lsn_exclusive)
		return NULL;
	cut.failed_thread = participant->thread_id;
	cut.timeline_id = participant->timeline;
	cut.origin_owner_incarnation = participant->owner_incarnation;
	cut.scan_begin_inclusive = participant->physical_lower;
	cut.scan_end_exclusive = participant->tail_end;
	cut.flags = RF_CONTRIBUTOR_CUT_COMPLETE
		| (cut.scan_begin_inclusive == cut.scan_end_exclusive ? RF_CONTRIBUTOR_CUT_EXPLICIT_EMPTY : 0);
	return rf_side_online_plan_participant_count_v1(plan) == 1
		&& rf_side_online_plan_recovery_source_matches_v1(plan, typed->system_identifier,
			source->selected.source.claim.identity.storage_uuid, &cut)
		&& rf_side_online_plan_replay_start_matches_v1(plan, participant->thread_id,
			participant->owner_incarnation, source->selected.source.claim.database_incarnation,
			participant->native_redo)
		&& rf_side_online_plan_recovery_sources_match_v1(plan, typed->sources, typed->participant_count)
		&& cluster_wal_inputs_relmap_source_current_v1(source) ? plan : NULL;
}

/* The founder's native callback is not cold durable apply. Only its complete
 * original source[0] may use that receipt; even another generation from the
 * same node must retain its original cold execution route. */
static bool
inputs_relmap_clog_consumed(const ClusterRecoveryRelmapSourceV1 *source,
	const RfSideOnlinePlanV1 *plan, const XLogReaderState *reader)
{
	const ClusterColdTypedV1 *typed = source->scope->ctrc.inputs;

	if (typed->own_participant != 0 || typed->replay_count == 0
		|| typed->replay_count > typed->participant_count)
		return false;
	if (memcmp(&typed->sources[0], &source->selected.source, sizeof(typed->sources[0])) != 0)
		return rf_side_online_plan_clog_applied_v1(plan, &source->selected.source, reader);
	return cluster_node_id >= 0 && cluster_node_id <= SCN_MAX_VALID_NODE_ID
		&& source->selected.source.claim.identity.origin_node_id == cluster_node_id
		&& source->selected.source.claim.identity.origin_thread_id == cluster_node_id + 1
		&& rf_side_online_plan_clog_native_consumed_v1(plan, &source->selected.source, reader);
}

/* One read-only observation under the original all-IR/WALR lifetime. A caller
 * precondition refuses without poisoning an unrelated/stale value; after entry,
 * any missing plan/carrier or ERROR revokes the whole original episode. */
static uint32
inputs_relmap_side_observe(const ClusterRecoveryRelmapSourceV1 *source,
	const XLogReaderState *reader, bool match, bool clog, bool applied, bool consumed)
{
	ClusterRecoveryRelmapSourceV1 original;
	const RfSideOnlinePlanV1 *plan;
	uint32 count = UINT32_MAX;
	bool ok = false, entered = false;

	if (source == NULL || CritSectionCount != 0
		|| cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return UINT32_MAX;
	memcpy(&original, source, sizeof(original));
	PG_TRY();
	{
		/* Native owner checks can raise ERROR too. Keep ordinary false a
		 * precondition refusal, but retain sticky failure on every ERROR. */
		entered = cluster_wal_inputs_relmap_source_current_v1(&original);
		plan = entered ? inputs_relmap_terminal_plan(&original) : NULL;
		if (plan != NULL) {
			count = clog ? rf_side_online_plan_native_clog_count_v1(plan, &original.selected.source)
				: rf_side_online_plan_native_terminal_count_v1(plan, &original.selected.source);
			ok = count != UINT32_MAX
				&& (!match || (clog
					? (consumed ? inputs_relmap_clog_consumed(&original, plan, reader) : (applied
						? rf_side_online_plan_clog_applied_v1(plan, &original.selected.source, reader)
						: rf_side_online_plan_clog_matches_v1(plan, &original.selected.source, reader)))
					: rf_side_online_plan_terminal_matches_v1(plan, &original.selected.source, reader)))
				&& inputs_relmap_terminal_plan(&original) == plan
				&& memcmp(source, &original, sizeof(original)) == 0;
		}
	}
	PG_CATCH();
	{
		cluster_wal_inputs_relmap_source_fail_v1(&original);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (!entered)
		return UINT32_MAX;
	if (!ok) {
		cluster_wal_inputs_relmap_source_fail_v1(&original);
		return UINT32_MAX;
	}
	return count;
}

uint32
cluster_wal_inputs_relmap_terminal_count_v1(const ClusterRecoveryRelmapSourceV1 *source)
{
	return inputs_relmap_side_observe(source, NULL, false, false, false, false);
}

bool
cluster_wal_inputs_relmap_terminal_matches_v1(const ClusterRecoveryRelmapSourceV1 *source,
	const XLogReaderState *reader)
{
	return inputs_relmap_side_observe(source, reader, true, false, false, false) != UINT32_MAX;
}

/* Exact CLOG carriers in the same original sealed physical SIDE plan. These
 * observations grant no page-generation lifetime or completion authority. */
uint32
cluster_wal_inputs_relmap_clog_count_v1(const ClusterRecoveryRelmapSourceV1 *source)
{
	return inputs_relmap_side_observe(source, NULL, false, true, false, false);
}

bool
cluster_wal_inputs_relmap_clog_matches_v1(const ClusterRecoveryRelmapSourceV1 *source,
	const XLogReaderState *reader)
{
	return inputs_relmap_side_observe(source, reader, true, true, false, false) != UINT32_MAX;
}

/* Historical execution input from the same original sealed plan, still
 * bracketed by the full source/current/plan checks. This adds no native I/O
 * or authority for a page's present generation or continuous lifetime. */
bool
cluster_wal_inputs_relmap_clog_applied_v1(const ClusterRecoveryRelmapSourceV1 *source,
	const XLogReaderState *reader)
{
	return inputs_relmap_side_observe(source, reader, true, true, true, false) != UINT32_MAX;
}

bool
cluster_wal_inputs_relmap_clog_consumed_v1(const ClusterRecoveryRelmapSourceV1 *source,
	const XLogReaderState *reader)
{
	return inputs_relmap_side_observe(source, reader, true, true, false, true) != UINT32_MAX;
}

typedef struct RelmapNativeInputRead {
	ClusterRecoveryRelmapNativeInputV1 value;
	bool checkpoint_seen;
} RelmapNativeInputRead;

static bool
inputs_relmap_native_record(XLogReaderState *reader, void *arg)
{
	RelmapNativeInputRead *read = arg;
	const ClusterWalInputV1 *item = &read->value.source.selected;
	uint8 info;

	if (reader->ReadRecPtr != item->checkpoint_start)
		return true;
	info = XLogRecGetInfo(reader) & ~XLR_INFO_MASK;
	if (read->checkpoint_seen || XLogRecGetRmid(reader) != RM_XLOG_ID
		|| (info != XLOG_CHECKPOINT_ONLINE && info != XLOG_CHECKPOINT_SHUTDOWN)
		|| XLogRecGetDataLen(reader) != sizeof(CheckPoint)
		|| memcmp(XLogRecGetData(reader), &item->native_checkpoint, sizeof(CheckPoint)) != 0
		|| reader->EndRecPtr <= reader->ReadRecPtr)
		return false;
	read->checkpoint_seen = true;
	read->value.checkpoint_end = reader->EndRecPtr;
	return true;
}

ClusterRecoveryRelmapNativeInputV1
cluster_wal_inputs_relmap_native_v1(ClusterWalInputsV1 *inputs, uint32 input_index)
{
	RelmapNativeInputRead read = {0};
	ClusterRecoveryRelmapNativeInputV1 empty = {0};
	const struct ClusterRecoveryStartV1 *start;
	const ClusterWalInputV1 *item;
	bool ok = false;

	/* Refuse caller lock/critical ownership before entering the observation;
	 * a precondition error must not poison the original episode or its pins. */
	if (CritSectionCount != 0 || cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return empty;
	read.value.source = cluster_wal_inputs_relmap_source_v1(inputs, input_index);
	if (!cluster_wal_inputs_relmap_source_current_v1(&read.value.source))
		return empty;
	start = inputs->ctrc.start;
	item = &read.value.source.selected;
	PG_TRY();
	{
		ok = item->kind == CLUSTER_WAL_INPUT_CHECKPOINT
			&& cluster_wal_inputs_visit_retained_v1(inputs, input_index,
				inputs_relmap_native_record, &read, &read.value.tail)
				== CLUSTER_CONTROL_ROOT_OK_PRIMARY
			&& read.checkpoint_seen
			&& read.value.checkpoint_end <= read.value.tail.complete_end
			&& cluster_relmap_checkpoint_window_decode_v2(item->native_window,
				&item->native_checkpoint, item->checkpoint_start, read.value.checkpoint_end,
				&item->source.claim.identity, item->source.claim.database_incarnation,
				&read.value.window, &read.value.post_flush_issued)
			&& cluster_wal_inputs_relmap_source_current_v1(&read.value.source)
			&& cluster_wal_inputs_revalidate_v1(inputs) == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			&& cluster_wal_inputs_relmap_source_current_v1(&read.value.source);
	}
	PG_CATCH();
	{
		ClusterColdRecoveryRelmapFail(start);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (!ok) {
		ClusterColdRecoveryRelmapFail(start);
		return empty;
	}
	return read.value;
}

bool
cluster_wal_inputs_tx_abort_path_v1(ClusterWalInputsV1 *inputs,
	const ClusterRecoveryTTAbortV1 *record, char *out, size_t out_size)
{
	char path[MAXPGPATH];

	/* Do not clear output that aliases the retained subject or this scope. */
	if (out == NULL || out_size == 0
		|| inputs_overlap(out, out_size, record, sizeof(*record))
		|| inputs_overlap(out, out_size, inputs, sizeof(*inputs))
		|| (inputs_owned(inputs) && inputs->purpose == WAL_INPUTS_TX_CLOSURE
			&& (inputs_overlap(out, out_size, inputs->tx.subject, sizeof(*inputs->tx.subject))
				|| inputs_overlap(out, out_size, inputs->tx.inputs, sizeof(*inputs->tx.inputs)))))
		return false;
	out[0] = '\0';
	if (!cluster_wal_inputs_tx_abort_current_v1(inputs, record))
		return false;
	if (cluster_shared_fs_undo_path_resolve(record->exact.instance, record->exact.segment_id,
			path, sizeof(path)) != 0
		|| !cluster_wal_inputs_tx_abort_current_v1(inputs, record)
		|| strlen(path) >= out_size)
		return false;
	memcpy(out, path, strlen(path) + 1);
	return true;
}

/* CF is already held on the exact whole ROOT. This scratch selection owns
 * no WALR locks; retention belongs to the caller's original execution pin. */
static ClusterControlRootResult
inputs_cold_checkpoint_select(ClusterWalInputsV1 *scratch, WalInputsWork *work,
							  const ClusterControlRootSnapshot *expected, bool readback)
{
	const ClusterWalHistoryRecord *selected = NULL;
	uint32 node = expected->identity.origin_node_id;
	ClusterControlRootResult result;

	if (!work->root.present[node])
		return CLUSTER_CONTROL_ROOT_ABSENT;
	result = cluster_wal_origin_inputs_read_locked(&work->root, node, &work->origin);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (work->origin.has_pending)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	for (uint32 i = 0; i <= work->origin.history.count; i++) {
		const ClusterWalHistoryRecord *record = i == work->origin.history.count
												   ? &work->origin.current
												   : &work->origin.history.records[i];
		if (!cluster_control_root_identity_equal(&record->snapshot.identity, &expected->identity))
			continue;
		if (selected != NULL
			|| (readback ? (!cluster_wal_retention_root_source_equal_v1(&record->snapshot, expected)
							|| (record->snapshot.lifecycle != expected->lifecycle
								&& !(expected->lifecycle
										 == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
									 && record->snapshot.lifecycle
											== CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE)))
						 : memcmp(&record->snapshot, expected, sizeof(*expected)) != 0))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		selected = record;
	}
	if (selected == NULL)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return inputs_checkpoint(scratch, work, selected, selected == &work->origin.current);
}

static ClusterControlRootResult
inputs_cold_checkpoint(const ClusterControlRootSnapshot *expected,
					   const ClusterControlRootFileToken *root_token,
					   ClusterWalRecoveryCheckpointV1 *out, bool readback)
{
	ClusterWalInputsV1 *scratch;
	WalInputsWork *work;
	ClusterControlRootResult result;
	ClusterControlRootSnapshot original;
	ClusterWalInputV1 selected;

	if (inputs_overlap(expected, sizeof(*expected), out, sizeof(*out))
		|| inputs_overlap(root_token, sizeof(*root_token), out, sizeof(*out)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (expected == NULL || root_token == NULL || out == NULL
		|| expected->identity.origin_node_id < 0
		|| expected->identity.origin_node_id >= CLUSTER_MAX_NODES
		|| expected->identity.origin_thread_id != expected->identity.origin_node_id + 1
		|| (expected->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
			&& expected->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
			&& expected->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!cluster_enabled || !cluster_shared_config || !cluster_controlfile_shared_authority
		|| CritSectionCount != 0 || CurrentResourceOwner == NULL || !inputs_io_role(true)
		|| expected->identity.system_identifier != GetSystemIdentifier())
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	original = *expected;
	scratch = palloc0(sizeof(*scratch));
	scratch->pid = getpid();
	scratch->owner = CurrentResourceOwner;
	scratch->purpose = WAL_INPUTS_COLD_REPLAY;
	scratch->system_identifier = original.identity.system_identifier;
	memcpy(scratch->storage_uuid, original.identity.storage_uuid, 16);
	scratch->token = *root_token;
	work = palloc0(sizeof(*work));
	PG_TRY();
	{
		ClusterWalThreadClaimV2 claim;

		result = inputs_root(scratch, work, readback);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_cold_checkpoint_select(scratch, work, &original, readback);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && readback)
			selected = scratch->items[0];
		inputs_unlock(work);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = cluster_wal_claim_v2_read(cluster_wal_threads_dir,
											   &scratch->items[0].source.claim, &claim);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = inputs_root(scratch, work, readback);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && readback) {
			/* Another origin may advance only the file token while CF is
			 * released. Rediscover this same source under the fresh cut,
			 * rather than treating file-token drift as a semantic gap.
			 * The original claim read is usable only for identical bytes. */
			const ClusterWalInputV1 *current = &scratch->items[0];
			scratch->count = 0;
			result = inputs_cold_checkpoint_select(scratch, work, &original, true);
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
				&& (memcmp(&selected.source, &current->source, sizeof(selected.source)) != 0
					|| selected.checkpoint_start != current->checkpoint_start
					|| memcmp(&selected.native_checkpoint, &current->native_checkpoint,
							  sizeof(selected.native_checkpoint))
						   != 0
					|| memcmp(selected.native_window, current->native_window,
							  sizeof(selected.native_window))
						   != 0))
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}
		inputs_unlock(work);
	}
	PG_CATCH();
	{
		inputs_unlock(work);
		pfree(work);
		pfree(scratch);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		out->source = scratch->items[0].source;
		out->checkpoint_start = scratch->items[0].checkpoint_start;
		memcpy(&out->checkpoint, &scratch->items[0].native_checkpoint, sizeof(out->checkpoint));
		memcpy(out->native_window, scratch->items[0].native_window, sizeof(out->native_window));
	}
	pfree(work);
	pfree(scratch);
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_cold_checkpoint_v1(const ClusterControlRootSnapshot *expected,
									  const ClusterControlRootFileToken *root_token,
									  ClusterWalRecoveryCheckpointV1 *out)
{
	return inputs_cold_checkpoint(expected, root_token, out, false);
}

/* Original Startup post-IR readback: refresh only the file cut, then bracket
 * the same claim and native checkpoint with two exact reads. No new pin. */
ClusterControlRootResult
cluster_wal_inputs_cold_checkpoint_readback_v1(const ClusterControlRootSnapshot *expected,
											   const ClusterControlRootFileToken *root_token,
											   ClusterWalRecoveryCheckpointV1 *out)
{
	if (MyBackendType != B_STARTUP || !AmStartupProcess())
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	return inputs_cold_checkpoint(expected, root_token, out, true);
}

ClusterControlRootResult
cluster_wal_inputs_cold_sync_v1(const ClusterControlRootSnapshot *expected,
								const ClusterControlRootFileToken *root_token,
								ClusterWalTailObservation *out)
{
	ClusterWalRecoveryCheckpointV1 selected, confirmed;
	ClusterWalTailObservation observed;
	ClusterControlRootResult result;

	if (inputs_overlap(expected, sizeof(*expected), out, sizeof(*out))
		|| inputs_overlap(root_token, sizeof(*root_token), out, sizeof(*out)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (expected == NULL || root_token == NULL || out == NULL || !enableFsync)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result = cluster_wal_inputs_cold_checkpoint_v1(expected, root_token, &selected);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	/* The checkpoint selector releases CF before returning. Keep all physical
	 * WAL/claim/namespace I/O under the caller's existing execution retention. */
	result
		= cluster_wal_retained_sync_v1(cluster_wal_threads_dir, &selected.source, wal_segment_size,
									   expected, selected.checkpoint_start, &observed);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = cluster_wal_inputs_cold_checkpoint_v1(expected, root_token, &confirmed);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(&selected, &confirmed, sizeof(selected)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	*out = observed;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_wal_inputs_job_revalidate_v1(ClusterWalInputsJobV1 *job)
{
	ClusterWalInputsV1 *inputs;
	WalInputsWork *volatile work = NULL;
	ClusterControlRootResult result;

	result = cluster_wal_inputs_job_revalidate_prepare_v1(job, &inputs);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	PG_TRY();
	{
		if (!inputs_build_current(inputs))
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		else {
			work = palloc0(sizeof(*work));
			result = inputs_job_root_phase(inputs, work, false, false);
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && !inputs_build_current(inputs))
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}
	}
	PG_CATCH();
	{
		if (!cluster_wal_inputs_job_begin_outcome_v1(job, UINT32_MAX, true))
			elog(FATAL, "invalid original WAL input job after revalidation error");
		if (work != NULL)
			pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (work != NULL)
		pfree(work);
	if (!cluster_wal_inputs_job_begin_outcome_v1(job, result, false))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_job_suspend_v1(ClusterWalInputsJobV1 *job)
{
	ClusterWalInputsV1 *inputs;
	ClusterControlRootResult result;

	result = cluster_wal_inputs_job_lifecycle_prepare_v1(job, &inputs, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY || job->state == WAL_INPUT_JOB_STATE_SUSPENDED)
		return result;
	PG_TRY();
	{
		if (!inputs_build_current(inputs))
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		else {
			ClusterWalrReleaseResult released;

			/* Revoke public borrowing before the first original release.
			 * Only a fully confirmed synchronous release is resumable. */
			inputs->suspended = true;
			released = cluster_wal_read_pin_suspend_job_v1(&inputs->pin, job);
			result = released == CLUSTER_WALR_RELEASE_CONFIRMED ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
				: released == CLUSTER_WALR_RELEASE_UNCONFIRMED ? CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
				: CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
		}
	}
	PG_CATCH();
	{
		if (!cluster_wal_inputs_job_begin_outcome_v1(job, UINT32_MAX, true))
			elog(FATAL, "invalid original WAL input job after suspend error");
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		if (!cluster_wal_inputs_job_suspend_finish_v1(job))
			elog(FATAL, "could not confirm original WAL input job suspension");
	} else if (!cluster_wal_inputs_job_begin_outcome_v1(job, result, false))
		elog(FATAL, "invalid original WAL input job after suspension");
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_job_resume_v1(ClusterWalInputsJobV1 *job, ClusterWalInputsV1 **usable)
{
	ClusterWalInputsV1 *inputs;
	WalInputsWork *volatile work = NULL;
	ClusterControlRootResult result;

	if (usable == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	*usable = NULL;
	result = cluster_wal_inputs_job_lifecycle_prepare_v1(job, &inputs, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (job->state == WAL_INPUT_JOB_STATE_USABLE) {
		result = cluster_wal_inputs_job_revalidate_v1(job);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			*usable = inputs;
		return result;
	}
	PG_TRY();
	{
		ClusterWalPinResult pinned;

		pinned = cluster_wal_read_pin_acquire_job_v1(inputs->threads, inputs->thread_count, job, &inputs->pin);
		if (pinned != CLUSTER_WAL_PIN_OK)
			result = pinned == CLUSTER_WAL_PIN_INVALID ? CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT
				: CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		else {
			inputs->suspended = false;
			work = palloc0(sizeof(*work));
			result = inputs_job_root_phase(inputs, work, false, false);
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && !inputs_build_current(inputs))
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}
	}
	PG_CATCH();
	{
		if (!cluster_wal_inputs_job_begin_outcome_v1(job, UINT32_MAX, true))
			elog(FATAL, "invalid original WAL input job after resume error");
		if (work != NULL)
			pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (work != NULL)
		pfree(work);
	if (!cluster_wal_inputs_job_begin_outcome_v1(job, result, false))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*usable = inputs;
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_revalidate_v1(ClusterWalInputsV1 *inputs)
{
	WalInputsWork *work;
	ClusterControlRootResult result;

	if (inputs != NULL && inputs->job != NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!inputs_current(inputs))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work = palloc0(sizeof(*work));
	PG_TRY();
	{
		result = inputs_root(inputs, work, false);
		inputs_unlock(work);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && !inputs_current(inputs))
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	PG_CATCH();
	{
		inputs->stale = true;
		inputs_unlock(work);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(work);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE)
		inputs->stale = true;
	return result;
}

/* The failed business header outlives DONE, without input authority. A
 * detection's own release stays in the same receipt until its exact ACK. */
ClusterControlRootResult
cluster_wal_inputs_job_failed_root_v1(ClusterWalInputsJobV1 *job)
{
	ClusterWalInputsV1 *inputs;
	ClusterControlRootResult result;
	ClusterCfJobResultV1 released = CF_JOB_CONFIRMED;
	WalInputsWork *work;
	uint64 before;

	if (!cluster_wal_inputs_job_detect_next_v1(job, &inputs, &result))
		return result;
	result = cluster_wal_inputs_job_cf_prepare_v1(job, &before);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		job->detect_result = result;
		(void)cluster_wal_inputs_job_detect_next_v1(job, &inputs, &result);
		return result;
	}
	work = palloc0(sizeof(*work));
	PG_TRY();
	{
		ClusterCfAttemptObservation attempt;

		result = inputs_root(inputs, work, false);
		if (result == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE
			&& cluster_cf_last_attempt_since(before, &attempt) && cluster_cf_attempt_wait_slice(&attempt))
			result = CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		job->detect_result = result;
		if (work->cf_attempted)
			released = cluster_wal_inputs_job_cf_release_v1(job, before);
		work->cf_attempted = false;
		if (released == CF_JOB_INVALID)
			elog(FATAL, "invalid original failed PI ROOT detection release");
	}
	PG_CATCH();
	{
		if (work->cf_attempted && cluster_wal_inputs_job_cf_release_v1(job, before) == CF_JOB_INVALID)
			elog(FATAL, "invalid original failed PI ROOT detection after error");
		if (!cluster_wal_inputs_job_owner_revoke_v1(job, WAL_INPUT_JOB_PI_REBUILD, true))
			elog(FATAL, "invalid original failed PI ROOT detection owner");
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(work);
	if (released == CF_JOB_PENDING)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	if (cluster_wal_inputs_job_detect_next_v1(job, &inputs, &result))
		elog(FATAL, "failed PI ROOT detection lost its original verdict");
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_suspend_v1(ClusterWalInputsV1 *inputs)
{
	if (inputs != NULL && inputs->job != NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!inputs_owned(inputs) || !inputs_scope_role(inputs) || inputs->stale)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (inputs->suspended)
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	if (!inputs_current(inputs))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	inputs_tx_serial_release(inputs);
	if (inputs->pin != NULL
		&& cluster_wal_read_pin_release_v1(&inputs->pin) != CLUSTER_WALR_RELEASE_CONFIRMED)
		elog(FATAL, "could not suspend WAL input retention owner");
	inputs->suspended = true;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_wal_inputs_wait_failed_v1(ClusterWalInputsV1 *inputs)
{
	WalInputsWork *work;
	ClusterControlRootResult result;
	if (inputs != NULL && inputs->job != NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!inputs_owned(inputs) || !inputs_scope_role(inputs) || CritSectionCount != 0
		|| !cluster_enabled || !cluster_shared_config)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	/* Failure remains terminal even when the ROOT still matches. No WAL
	 * or plan consumer can use the scope after this call. */
	inputs->stale = true;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	inputs_tx_serial_release(inputs);
	for (uint32 i = 0; i < CLUSTER_WAL_INPUTS_MAX; i++)
		cluster_wal_cut_release_v1(&inputs->remote[i]);
	if (inputs->pin != NULL
		&& cluster_wal_read_pin_release_v1(&inputs->pin) != CLUSTER_WALR_RELEASE_CONFIRMED)
		elog(FATAL, "could not release failed WAL input retention owner");
	inputs->suspended = true;
	work = palloc0(sizeof(*work));
	PG_TRY();
	{
		result = inputs_root(inputs, work, false);
		inputs_unlock(work);
	}
	PG_CATCH();
	{
		inputs_unlock(work);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(work);
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_resume_v1(ClusterWalInputsV1 *inputs)
{
	ClusterWalPinResult pinned;
	ClusterControlRootResult result;
	if (inputs != NULL && inputs->job != NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!inputs_owned(inputs) || !inputs_scope_role(inputs) || inputs->stale)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!inputs->suspended)
		return cluster_wal_inputs_revalidate_v1(inputs);
	if (!cluster_enabled || !cluster_shared_config || cluster_cf_held(ShareLock)
		|| cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	PG_TRY();
	{
		if (inputs->purpose == WAL_INPUTS_TX_CLOSURE || inputs->purpose == WAL_INPUTS_CTRC_CENSUS)
			pinned = inputs_pin_covers(inputs, inputs->threads[0])
				? CLUSTER_WAL_PIN_OK : CLUSTER_WAL_PIN_STALE;
		else
			pinned = cluster_wal_read_pin_acquire_v1(inputs->threads, inputs->thread_count, &inputs->pin);
		if (pinned != CLUSTER_WAL_PIN_OK)
			result = pinned == CLUSTER_WAL_PIN_RELEASE_UNCERTAIN
						 ? CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN
						 : CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		else {
			inputs->suspended = false;
			result = cluster_wal_inputs_revalidate_v1(inputs);
		}
	}
	PG_CATCH();
	{
		inputs->stale = true;
		if (inputs->pin != NULL
			&& cluster_wal_read_pin_release_v1(&inputs->pin) != CLUSTER_WALR_RELEASE_CONFIRMED)
			elog(FATAL, "could not release resumed WAL input retention owner");
		PG_RE_THROW();
	}
	PG_END_TRY();
	/* A refused resume must not turn waiting for CF or a changed ROOT into
	 * another long-lived WALR-S grant. No result can consume the old plan. */
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		if (inputs->pin != NULL
			&& cluster_wal_read_pin_release_v1(&inputs->pin) != CLUSTER_WALR_RELEASE_CONFIRMED)
			elog(FATAL, "could not release refused WAL input retention owner");
		inputs->suspended = true;
	}
	return result;
}

ClusterControlRootResult
cluster_wal_inputs_root_token_v1(ClusterWalInputsV1 *inputs, ClusterControlRootFileToken *out)
{
	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	memset(out, 0, sizeof(*out));
	if (!inputs_current(inputs))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	*out = inputs->token;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

uint32
cluster_wal_inputs_count_v1(ClusterWalInputsV1 *inputs)
{
	return inputs_current(inputs) ? inputs->count : 0;
}

const ClusterWalInputV1 *
cluster_wal_inputs_at_v1(ClusterWalInputsV1 *inputs, uint32 index)
{
	return inputs_current(inputs) && index < inputs->count ? &inputs->items[index] : NULL;
}

bool
cluster_wal_inputs_debt_targets_v2(ClusterWalInputsV1 *inputs, ClusterRecoveryDebtTransferV2 *w)
{
	ClusterRecoveryCtrcSourcePlanV1 *plan;

	if (!ClusterColdRecoveryDebtCollectingV2(w) || inputs != active_ctrc_retention.scope
		|| !inputs || inputs->ctrc.start != w->start || inputs->ctrc.inputs != w->typed
		|| !inputs->ctrc.source_plan || inputs->ctrc.source_plan->debt_projection
		|| inputs->ctrc.serial_prepared || inputs->tx.ir.held
		|| inputs->tx.ir.release_uncertain || !cluster_wal_inputs_ctrc_replays_authorized_v1(inputs)
		|| inputs_tx_reselect_original(inputs, w->typed) != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| memcmp(&inputs->borrowed_owner, &w->pin, sizeof(w->pin)) != 0
		|| memcmp(&inputs->ctrc.root, &w->typed->census_root, sizeof(inputs->ctrc.root)) != 0)
		return false;
	plan = inputs->ctrc.source_plan;
	if (plan->replay_count != w->projection.count)
		return false;
	for (uint32 i = 0; i < plan->replay_count; i++) {
		ClusterRecoveryCtrcReplayOwnerV1 *r = &plan->replay[i];
		if (!inputs_replay_guard_matches(r) || r->ir.lock_request.request_id != w->projection.records[i].ir_request_id)
			return false;
		w->locations[i].request = &r->request.expected_root_token;
		w->locations[i].guard = &r->ir.root_read_token;
	}
	w->file = &inputs->token;
	w->scope_projection = &inputs->ctrc.source_plan->debt_projection;
	return true;
}

#endif

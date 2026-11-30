/*-------------------------------------------------------------------------
 *
 * test_cluster_cold_recovery_startup_boundary.h
 *	  Fixtures for test_cluster_cold_recovery_startup.c: memory contexts,
 *	  ROOT lookup and source selection, fence-plan origins, the pass-1
 *	  visitor scan, the participant census and its cold read scope, A's page
 *	  consumer bracket, DATA observation and the SPACE owner's pass-1 check.
 *
 *	  Included once by test_cluster_cold_recovery_startup.c; defines the
 *	  external symbols cluster_cold_recovery_startup.c links against.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_cold_recovery_startup_boundary.h
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Spec: spec-s9p2-05-instance-and-cluster-recovery.md
 *
 *-------------------------------------------------------------------------
 */
#ifndef TEST_CLUSTER_COLD_RECOVERY_STARTUP_BOUNDARY_H
#define TEST_CLUSTER_COLD_RECOVERY_STARTUP_BOUNDARY_H

#include "miscadmin.h"
#include "access/xlog.h"
#include "cluster/cluster_cf_enqueue.h"
#include "cluster/cluster_reconfig.h"
#include "cluster/cluster_startup_phase.h"
#include "postmaster/startup.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "utils/resowner.h"
#include "cluster/cluster_control_native_files.h"
static bool registry_probe_active, registry_cf_held;

/* This driver-only suite does not run a Startup process. Its original ROOT
 * reader is a leaf; CF waiting is exercised with actual CF/CONTROL in
 * test_cluster_startup_cf_entry. Any accidental wait here must fail loudly. */
BackendType MyBackendType = B_INVALID;
AuxProcType MyAuxProcType = NotAnAuxProcess;
PGPROC *MyProc;
Latch *MyLatch;
int MyProcPid;
ResourceOwner CurrentResourceOwner;
LWLockPadded *MainLWLockArray;
volatile uint32 CritSectionCount;
volatile sig_atomic_t InterruptPending, ShutdownRequestPending;
bool InRecovery, cluster_enabled, cluster_controlfile_shared_authority;

uint64
GetSystemIdentifier(void)
{
	if (!prepare_probe_active)
		abort();
	return 9;
}
uint64
cluster_grd_redeclare_generation(void)
{
	if (!prepare_probe_active)
		abort();
	return 1;
}
uint64
cluster_qvotec_get_self_incarnation(void)
{
	if (!prepare_probe_active && !registry_probe_active && !cluster_shared_config)
		abort();
	return 1;
}
void
HandleStartupProcInterrupts(void)
{
	abort();
}
void
ProcessInterrupts(void)
{
	abort();
}
static bool create_barrier_probe_active;
static LWLock *create_barrier_probe_lock;
static bool test_relmap_write_locked;
bool
LWLockHeldByMeInMode(LWLock *lock, LWLockMode mode)
{
	return test_relmap_write_locked && lock == RelationMappingLock && mode == LW_EXCLUSIVE;
}
bool
LWLockHeldByMe(LWLock *lock pg_attribute_unused())
{
	if (create_barrier_probe_active) return lock == create_barrier_probe_lock;
	abort();
}
void
ResetLatch(Latch *latch pg_attribute_unused())
{
	abort();
}
int
WaitLatch(Latch *latch pg_attribute_unused(), int events pg_attribute_unused(),
		  long timeout pg_attribute_unused(), uint32 event pg_attribute_unused())
{
	abort();
}
int
errdetail(const char *format pg_attribute_unused(), ...)
{
	if (!prepare_probe_active)
		abort();
	return 0;
}
uint64
cluster_cf_attempt_sequence(void)
{
	if (!prepare_probe_active)
		abort();
	return 0;
}
bool
cluster_cf_last_attempt_since(uint64 before pg_attribute_unused(),
							  ClusterCfAttemptObservation *out pg_attribute_unused())
{
	abort();
}
bool
cluster_cf_attempt_wait_slice(const ClusterCfAttemptObservation *attempt pg_attribute_unused())
{
	abort();
}
bool
cluster_cf_held(LOCKMODE mode pg_attribute_unused())
{
	if (!prepare_probe_active && !registry_probe_active && !cluster_shared_config) abort();
	return registry_cf_held;
}
bool
cluster_cf_release_completed(LOCKMODE mode pg_attribute_unused(),
							 uint64 cookie pg_attribute_unused())
{
	abort();
}
bool
cluster_cf_retirement_snapshot(LOCKMODE mode pg_attribute_unused(),
							   const void *caller pg_attribute_unused(),
							   ClusterCfRetirementSnapshot *out pg_attribute_unused())
{
	abort();
}
void
cluster_cf_retirement_poll(void)
{
	abort();
}
void
cluster_lock_owners_service_poll(void)
{
	abort();
}
bool
cluster_reconfig_capture_formation_snapshot_v1(
	uint16 thread pg_attribute_unused(), ClusterFormationSnapshotV1 *out pg_attribute_unused())
{
	if (!prepare_probe_active)
		abort();
	return false; /* No wait in this driver-only source boundary. */
}
bool
cluster_formation_snapshot_matches_v1(
	const ClusterFormationSnapshotV1 *expected pg_attribute_unused(),
	const ClusterFormationSnapshotV1 *observed pg_attribute_unused())
{
	abort();
}
bool
cluster_recovery_transport_components_current(void)
{
	abort();
}

/* Minimal memory-context fixtures: one context, plain heap allocations. */
static MemoryContextData fixture_context;
MemoryContext TopMemoryContext = &fixture_context;
MemoryContext CurrentMemoryContext = &fixture_context;
static int contexts_alive;
/* Only this orchestration boundary is controlled. The writer/runtime suite
 * exercises the actual shared invalidation implementation and lock. */
static bool retention_invalidate_ok;
static unsigned retention_invalidations, retention_root_reads;

bool
cluster_relmap_retention_runtime_recovery_invalidate_v2(void)
{
	UT_ASSERT_EQ(retention_root_reads, 0);
	retention_invalidations++;
	return retention_invalidate_ok;
}

MemoryContext
AllocSetContextCreateInternal(MemoryContext parent, const char *name, Size min_context_size,
							  Size init_block_size, Size max_block_size)
{
	(void)parent;
	(void)name;
	(void)min_context_size;
	(void)init_block_size;
	(void)max_block_size;
	contexts_alive++;
	return &fixture_context;
}

void
MemoryContextDelete(MemoryContext context)
{
	(void)context;
	contexts_alive--;
}

void *
palloc0(Size size)
{
	void *result = calloc(1, size);
	if (prepare_probe_active && size == sizeof(ClusterColdTypedV1) && prepare_probe_typed == NULL)
		prepare_probe_typed = result;
	return result;
}

/* Backend common helpers use the same local allocation boundary. */
void *
palloc(Size size)
{
	return malloc(size);
}

void *
palloc_extended(Size size, int flags)
{
	return (flags & MCXT_ALLOC_ZERO) != 0 ? calloc(1, size) : malloc(size);
}

void *
repalloc_extended(void *pointer, Size size, int flags)
{
	(void)flags;
	return realloc(pointer, size);
}

void
pfree(void *pointer)
{
	free(pointer);
}

#define NROOTS 3
static ClusterControlRootSnapshot roots[NROOTS + 1];
static ClusterControlRootReadToken tokens[NROOTS + 1];
/* Opt in before capture; every later original-source reread sees the same
 * complete claim. The original isolated tests keep their zero default. */
static bool native_side_complete_claims;
static XLogRecPtr native_redo[NROOTS + 1];
static ClusterWalRecoveryCheckpointV1 native_checkpoint[NROOTS + 1];
static uint16 native_window_scan_thread;
static uint32 native_window_scan_history;
static bool native_window_scan_zero;
static ClusterControlRootResult source_result[NROOTS + 1];
static ClusterControlRootResult own_lookup_result;
static bool own_lookup_override;
static ClusterControlRootIdentity own_lookup_identity;
char *cluster_shared_data_dir = "fixture-shared";
static ClusterControlRootResult commit_ts_profile_result[NROOTS];
static unsigned commit_ts_profile_calls[NROOTS], commit_ts_profile_fail_after[NROOTS];

ClusterControlRootResult cluster_control_native_commit_ts_profile_v1(const char *shared_root,
																   uint32 node);

/* Physical I/O remains a fixture here; control-root tests exercise the actual
 * bounded directory reader. Each failure models an observation at this call. */
ClusterControlRootResult
cluster_control_native_commit_ts_profile_v1(const char *shared_root, uint32 node)
{
	if (shared_root == NULL || strcmp(shared_root, cluster_shared_data_dir) != 0 || node >= NROOTS)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	prepare_probe_leaf(PREPARE_PROFILE);
	commit_ts_profile_calls[node]++;
	return commit_ts_profile_calls[node] > commit_ts_profile_fail_after[node]
			   ? commit_ts_profile_result[node]
			   : CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static uint16 fence_count;
static ClusterColdDetailV1 scan_result[NROOTS + 1];
static uint64 data_token;
static uint64 database_incarnation[NROOTS + 1];
static uint32 scan_space_offset;
static bool scan_space_drop;
static bool scan_create_frame; /* decoded metadata seam only, never decoder admission */
static unsigned create_record_fence_error_after;
static bool scan_space;					/* thread 2 extends relation 300 before its page record */
static ClusterWalSourceRef restart_ref; /* this node's bootstrap-validated restart input */
static bool restart_ref_present;
char *cluster_wal_threads_dir = "cold-fixture";
int wal_segment_size = 16777216;
static int pass2_root_reads;
static unsigned pass2_forbidden_reads;
static bool test_post_ir;
static int source_sync_calls;
static uint16 source_sync_order[NROOTS];
static uint16 source_sync_fail_thread;
static int source_sync_fault;
static bool fence_current;
static sigjmp_buf source_sync_exception;
static int tt_base_captures, tt_base_rechecks, tt_base_destroys;
static uint32 tt_base_participants;
static Size tt_base_budget;
static ClusterColdDetailV1 tt_base_capture_result, tt_base_recheck_result;
static bool tt_base_captured;
static int tt_after_captures, tt_after_rechecks, tt_after_resets, tt_after_fault;
static uint32 tt_after_participants;
static bool tt_after_captured;
static ClusterColdDetailV1 tt_after_capture_result, tt_after_recheck_result;
static int tt_inventory_calls, tt_inventory_fault;
static bool tt_inventory_result, tt_inventory_inputs_ready;

bool
cluster_cold_typed_tt_redo_inventory_v1(const ClusterColdTypedV1 *typed)
{
	tt_inventory_calls++;
	tt_inventory_inputs_ready = typed->refusal == CLUSTER_COLD_OK && tt_base_captured
								&& tt_after_captured && tt_after_rechecks == 0
								&& typed->xid_next_after_redo == 0;
	if (tt_inventory_fault == 1)
		tokens[3].file_txn_seq++;
	if (tt_inventory_fault == 2)
		tt_after_recheck_result = CLUSTER_COLD_SOURCE_GAP;
	if (tt_inventory_fault == 3)
		siglongjmp(*PG_exception_stack, 1);
	return tt_inventory_result && tt_inventory_inputs_ready;
}

ClusterColdDetailV1
cluster_cold_tt_after_redo_capture_v1(ClusterColdTypedV1 *typed)
{
	tt_after_captures++;
	tt_after_participants = typed->participant_count;
	tt_after_captured = tt_after_capture_result == CLUSTER_COLD_OK;
	if (tt_after_fault == 1)
		tokens[3].file_txn_seq++;
	if (tt_after_fault == 3)
		siglongjmp(*PG_exception_stack, 1);
	return tt_after_capture_result;
}

ClusterColdDetailV1
cluster_cold_tt_after_redo_recheck_v1(ClusterColdTypedV1 *typed)
{
	(void)typed;
	tt_after_rechecks++;
	if (tt_after_fault == 2)
		tokens[3].file_txn_seq++;
	if (tt_after_fault == 4)
		siglongjmp(*PG_exception_stack, 1);
	return tt_after_recheck_result;
}

void
cluster_cold_tt_after_redo_reset_v1(ClusterColdTypedV1 *typed)
{
	(void)typed;
	if (tt_after_captured)
		tt_after_resets++;
	tt_after_captured = false;
}

ClusterColdDetailV1
cluster_cold_tt_base_capture_v1(ClusterColdTypedV1 *typed, Size budget)
{
	tt_base_captures++;
	tt_base_participants = typed->participant_count;
	tt_base_budget = budget;
	tt_base_captured = tt_base_capture_result == CLUSTER_COLD_OK;
	return tt_base_capture_result;
}

ClusterColdDetailV1
cluster_cold_tt_base_recheck_v1(ClusterColdTypedV1 *typed)
{
	(void)typed;
	tt_base_rechecks++;
	return tt_base_recheck_result;
}

void
cluster_cold_tt_base_destroy_v1(ClusterColdTypedV1 *typed)
{
	cluster_cold_tt_after_redo_reset_v1(typed);
	if (tt_base_captured)
		tt_base_destroys++;
	tt_base_captured = false;
}

bool
cluster_wal_thread_restart_v2_ref(ClusterWalSourceRef *out)
{
	memset(out, 0, sizeof(*out));
	if (!restart_ref_present)
		return false;
	*out = restart_ref;
	return true;
}

/* The ROOT module's identity equality, field by field. */
bool
cluster_control_root_identity_equal(const ClusterControlRootIdentity *left,
									const ClusterControlRootIdentity *right)
{
	return left != NULL && right != NULL && memcmp(left, right, sizeof(*left)) == 0;
}

#ifndef CLUSTER_COLD_NATIVE_DUTY_COMPARE
ClusterRecoveryDutyCompare
cluster_recovery_duty_key_compare(const ClusterRecoveryDutyKey *a, const ClusterRecoveryDutyKey *b)
{
	return memcmp(a, b, sizeof(*a)) == 0 ? CLUSTER_RECOVERY_DUTY_COMPARE_EXACT
										 : CLUSTER_RECOVERY_DUTY_COMPARE_DIFFERENT;
}
#endif

ClusterControlRootResult
cluster_control_root_lookup_owner_by_node_runtime(int32 node, ClusterControlRootIdentity *identity,
												  ClusterControlRootSnapshot *snapshot,
												  ClusterControlRootReadToken *token)
{
	retention_root_reads++;
	if (node < 0 || node >= NROOTS)
		return CLUSTER_CONTROL_ROOT_ABSENT;
	if (node == 0 && own_lookup_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& own_lookup_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return own_lookup_result; /* Failed lookup need not initialize outputs. */
	*snapshot = roots[node + 1];
	*identity = snapshot->identity;
	if (node == 0 && own_lookup_override)
		*identity = own_lookup_identity;
	*token = tokens[node + 1];
	return node == 0 ? own_lookup_result : CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_control_root_lookup_owner_deadline_v1(int32 node, ClusterControlRootIdentity *identity,
											  ClusterControlRootSnapshot *snapshot,
											  ClusterControlRootReadToken *token,
											  uint64 deadline_ns)
{
	/* This whole-driver leaf never waits; the CF-linked suite exercises the
	 * actual bounded ROOT consumer and original plan deadline. */
	UT_ASSERT_EQ(deadline_ns, prepare_probe_active ? prepare_probe_deadline : 0);
	return cluster_control_root_lookup_owner_by_node_runtime(node, identity, snapshot, token);
}

ClusterControlRootResult
cluster_control_root_recovery_source_v1(const ClusterControlRootSnapshot *root,
										const ClusterControlRootReadToken *token,
										ClusterWalSourceRef *source, XLogRecPtr *redo)
{
	uint16 thread = root->identity.origin_thread_id;

	pass2_root_reads++;
	if (cluster_cold_replay_window_active_v1() && !test_post_ir) {
		++pass2_forbidden_reads;
		UT_ASSERT(false); /* Applies to every execution caller in this suite. */
	}
	memset(source, 0, sizeof(*source));
	if (memcmp(token, &tokens[thread], sizeof(*token)) != 0
		|| memcmp(root, &roots[thread], sizeof(*root)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	source->claim.identity = root->identity;
	source->claim.database_incarnation = database_incarnation[thread];
	if (native_side_complete_claims)
		source->claim.max_config_generation = 1;
	memset(source->claim.claim_sha256, thread, sizeof(source->claim.claim_sha256));
	source->timeline = root->checkpoint_tli;
	*redo = native_redo[thread];
	return source_result[thread];
}

ClusterControlRootResult
cluster_control_root_recovery_checkpoint_v1(const ClusterControlRootSnapshot *root,
											const ClusterControlRootReadToken *token,
											ClusterWalRecoveryCheckpointV1 *out)
{
	ClusterControlRootResult result;
	if (prepare_probe_active && !prepare_probe_census_read) {
		++prepare_probe_checkpoints;
		prepare_probe_leaf(prepare_probe_checkpoints <= NROOTS		 ? PREPARE_CHECKPOINT
						   : prepare_probe_checkpoints <= 2 * NROOTS ? PREPARE_BEFORE_SEAL
																	 : PREPARE_AFTER_SEAL);
	}
	*out = native_checkpoint[root->identity.origin_thread_id];
	result
		= cluster_control_root_recovery_source_v1(root, token, &out->source, &out->checkpoint.redo);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		memset(out, 0, sizeof(*out));
	return result;
}

static bool create_barrier_suspended;
static unsigned create_barrier_full_checks, create_barrier_held_checks;
static unsigned create_barrier_error_after;
bool
cluster_recovery_merge_fence_plan_revalidate_nowait(ClusterRecoveryFencePlan *plan)
{
	if (create_record_fence_error_after && --create_record_fence_error_after == 0)
		siglongjmp(*PG_exception_stack, 1);
	/* Real revalidation also requires the pass-2 serial set. Pass 1
	 * may compare exact ROOT inputs, but cannot use execution authority. */
	return !create_barrier_suspended && plan != NULL && fence_current && cluster_cold_replay_window_active_v1();
}

/* H owns the actual pin/IR implementation; this original Startup fixture
 * supplies only the explicit nonserial boundary, without granting old IR. */
bool
cluster_recovery_merge_fence_plan_suspended_held_current_v1(ClusterRecoveryFencePlan *plan, uint64 id)
{
	++create_barrier_held_checks;
	return create_barrier_suspended && plan != NULL && id == 73 && fence_current
		&& cluster_cold_replay_window_active_v1();
}
bool
cluster_recovery_merge_fence_plan_suspended_current_v1(ClusterRecoveryFencePlan *plan, uint64 id)
{
	++create_barrier_full_checks;
	if (create_barrier_error_after && --create_barrier_error_after == 0)
		siglongjmp(*PG_exception_stack, 1);
	return cluster_recovery_merge_fence_plan_suspended_held_current_v1(plan, id);
}
static void source_sync_history_drift(int fault);

ClusterControlRootResult
cluster_control_root_recovery_sync_v1(const ClusterControlRootSnapshot *root,
									  const ClusterControlRootReadToken *token,
									  ClusterWalTailObservation *out)
{
	uint16 thread = root->identity.origin_thread_id;

	UT_ASSERT_EQ(memcmp(root, &roots[thread], sizeof(*root)), 0);
	UT_ASSERT_EQ(memcmp(token, &tokens[thread], sizeof(*token)), 0);
	if (source_sync_calls < NROOTS)
		source_sync_order[source_sync_calls] = thread;
	source_sync_calls++;
	memset(out, 0, sizeof(*out));
	out->complete_end = root->validated_tail_lsn_exclusive;
	out->last_record_start = root->tail_last_record_lsn;
	out->last_record_crc = root->tail_last_record_crc32c;
	out->database_incarnation = database_incarnation[thread];
	if (thread != source_sync_fail_thread)
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	switch (source_sync_fault) {
	case 1:
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	case 2:
		out->complete_end++;
		break;
	case 3:
		out->last_record_start++;
		break;
	case 4:
		out->last_record_crc++;
		break;
	case 5:
		out->database_incarnation++;
		break;
	case 6:
		database_incarnation[1]++;
		break;
	case 7:
		fence_current = false;
		break;
	case 8:
		siglongjmp(source_sync_exception, 1);
	case 9:
		native_checkpoint[1].checkpoint.oldestXid++;
		break;
	case 10:
	case 11:
		source_sync_history_drift(source_sync_fault);
		break;
	default:
		break;
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* The original input destructor alone retires this completed proof owner. */
static unsigned tx_fences_destroyed;
static unsigned tx_fences_released;
static int tx_fence_expected_census_releases;
static int *tx_fence_census_release_observer;
static ClusterColdTypedV1 *tx_fence_cleanup_observer;
static ClusterColdTypedV1 *tx_fence_confirm_cleanup_observer;
static bool tx_fence_confirm_release_ok = true;
bool
cluster_recovery_merge_fence_plan_release_serial(ClusterRecoveryFencePlan *plan)
{
	UT_ASSERT(plan != NULL);
	if (tx_fence_confirm_cleanup_observer != NULL) {
		ClusterColdTypedV1 *typed = tx_fence_confirm_cleanup_observer;
		UT_ASSERT(typed->tx_fence == plan);
		UT_ASSERT(typed->plan != NULL && typed->replay_roots != NULL);
		UT_ASSERT(typed->native_registry != NULL);
		UT_ASSERT_EQ(typed->native_registry->confirm_count, 1);
	}
	if (tx_fence_cleanup_observer != NULL) {
		ClusterColdTypedV1 *typed = tx_fence_cleanup_observer;

		UT_ASSERT(typed->tx_fence == plan);
		UT_ASSERT(typed->inputs == NULL && typed->plan == NULL && typed->replay_roots == NULL);
		UT_ASSERT(!tt_base_captured && !tt_after_captured);
		for (uint32 i = 0; i < CLUSTER_COLD_MAX_PARTICIPANTS; i++)
			UT_ASSERT(typed->side_plans[i] == NULL);
		UT_ASSERT_EQ(*tx_fence_census_release_observer, tx_fence_expected_census_releases);
	}
	tx_fences_released++;
	if (!tx_fence_confirm_release_ok)
		pg_re_throw();
	return true;
}

void
cluster_recovery_merge_fence_plan_destroy(ClusterRecoveryFencePlan **plan)
{
	if (tx_fence_confirm_cleanup_observer != NULL) {
		ClusterColdTypedV1 *typed = tx_fence_confirm_cleanup_observer;
		UT_ASSERT(typed->tx_fence == *plan);
		UT_ASSERT(typed->plan != NULL && typed->replay_roots != NULL);
		UT_ASSERT_EQ(typed->native_registry->confirm_count, 1);
	}
	if (tx_fence_census_release_observer != NULL)
		UT_ASSERT_EQ(*tx_fence_census_release_observer, tx_fence_expected_census_releases);
	if (*plan != NULL) tx_fences_destroyed++;
	*plan = NULL;
}

uint16
cluster_recovery_merge_fence_plan_origin_count(const ClusterRecoveryFencePlan *plan)
{
	(void)plan;
	return fence_count;
}

bool
cluster_recovery_merge_fence_plan_deadline_v1(const ClusterRecoveryFencePlan *plan,
											  uint64 *deadline_ns)
{
	(void)plan;
	*deadline_ns = prepare_probe_active ? prepare_probe_deadline : 0;
	return true;
}

bool
cluster_recovery_merge_fence_plan_origin(const ClusterRecoveryFencePlan *plan, uint16 index,
										 uint16 *origin_thread,
										 struct ClusterControlRootSnapshot *root,
										 struct ClusterControlRootReadToken *token)
{
	uint16 thread = (uint16)(index + 2); /* own thread is 1 */

	(void)plan;
	if (index >= fence_count || thread > NROOTS)
		return false;
	*origin_thread = thread;
	*root = roots[thread];
	*token = tokens[thread];
	return true;
}

static int census_releases;
/* SIDE storage is a lifecycle boundary here; original decoder/payload
 * ownership is tested separately. No mutation authority is manufactured. */
struct RfSideOnlinePlanV1 {
	RfContributorStreamCutV1 cut;
	ClusterWalSourceRef sources[CLUSTER_COLD_MAX_PARTICIPANTS];
	uint32 source_count;
	XLogRecPtr redo;
	uint32 captured;
	bool bound;
	bool sealed;
	uint32 operation_count;
	RfSideOnlineOperationV1 operations[4];
};
static RfSideOnlinePlanV1 side_fixture[CLUSTER_COLD_MAX_PARTICIPANTS];
static int side_creates, side_seals, side_destroys, side_fault;
static Size side_budget_total;
static const ClusterColdRelmapInputV1 *scan_relmap_input;
static bool scan_relmap_require_early_binding;
static bool startup_relmap_real_side;
static RfSideOnlinePlanV1 *startup_relmap_real_plan;
static RfPageProofDetailV1 startup_relmap_feed(RfSideOnlinePlanV1 *side, bool image);

static bool
startup_relmap_is_real(const RfSideOnlinePlanV1 *plan)
{
	return startup_relmap_real_side && startup_relmap_real_plan != NULL
		&& plan == startup_relmap_real_plan;
}

RfPageProofDetailV1
rf_side_online_plan_create_v1(const RfSideOnlinePlanRequestV1 *request, RfSideOnlinePlanV1 **out)
{
	*out = NULL;
	UT_ASSERT_EQ(request->participant_count, 1);
	UT_ASSERT_EQ(request->purpose, RF_SIDE_PLAN_RECOVERY);
	UT_ASSERT_EQ(request->system_identifier, 9);
	UT_ASSERT_EQ(request->storage_uuid[0], 1);
	UT_ASSERT_NOT_NULL(request->redo_starts);
	UT_ASSERT(request->memory_budget > 0
			  && request->memory_budget <= RF_SIDE_ONLINE_PLAN_MAX_BYTES);
	if (startup_relmap_real_side && side_creates == 0) {
		RfPageProofDetailV1 detail = cold_native_side_rf_side_online_plan_create_v1(request, out);
		if (detail == RF_PAGE_PROOF_DETAIL_OK) {
			startup_relmap_real_plan = *out;
			++side_creates;
			side_budget_total += request->memory_budget;
		}
		return detail;
	}
	if (side_fault == 1 && side_creates == 1)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	if (side_fault == 9 && side_creates == NROOTS)
		return RF_PAGE_PROOF_DETAIL_CAPACITY;
	UT_ASSERT(side_creates < CLUSTER_COLD_MAX_PARTICIPANTS);
	*out = &side_fixture[side_creates++];
	(*out)->cut = request->physical_cuts[0];
	(*out)->redo = request->redo_starts[0];
	side_budget_total += request->memory_budget;
	return RF_PAGE_PROOF_DETAIL_OK;
}

bool
rf_side_online_plan_bind_sources_v1(RfSideOnlinePlanV1 *plan, const ClusterWalSourceRef *sources,
									uint32 count)
{
	if (startup_relmap_is_real(plan))
		return cold_native_side_rf_side_online_plan_bind_sources_v1(plan, sources, count);
	UT_ASSERT_EQ(plan->captured, 0);
	UT_ASSERT_EQ(census_releases, 0);
	if (side_fault == 8 && plan == &side_fixture[1])
		return false;
	if (sources == NULL || count == 0 || count > CLUSTER_COLD_MAX_PARTICIPANTS)
		return false;
	memcpy(plan->sources, sources, count * sizeof(*sources));
	plan->source_count = count;
	return true;
}

bool
rf_side_online_plan_bind_database_v1(RfSideOnlinePlanV1 *plan, uint64 database)
{
	if (startup_relmap_is_real(plan))
		return cold_native_side_rf_side_online_plan_bind_database_v1(plan, database);
	UT_ASSERT_EQ(database, 5);
	if (scan_relmap_input != NULL && plan == &side_fixture[scan_relmap_input->participant]
		&& plan->captured == 0) {
		UT_ASSERT_EQ(census_releases, 0);
		if (side_fault == 17) return false;
	} else {
		UT_ASSERT(side_creates >= NROOTS);
		UT_ASSERT_EQ(census_releases, 1);
	}
	if (side_fault == 2 && plan == &side_fixture[1])
		return false;
	if (side_fault == 13 && plan == &side_fixture[NROOTS])
		return false;
	plan->bound = true;
	return true;
}

RfPageProofDetailV1
rf_side_online_plan_seal_v1(RfSideOnlinePlanV1 *plan)
{
	if (startup_relmap_is_real(plan))
		return cold_native_side_rf_side_online_plan_seal_v1(plan);
	UT_ASSERT(plan->bound
			  && plan->captured == (plan->cut.scan_end_exclusive == plan->redo ? 1 : 2));
	if (side_fault == 3 && plan == &side_fixture[1])
		return RF_PAGE_PROOF_DETAIL_SOURCE_GAP;
	if (side_fault == 7 && plan == &side_fixture[0])
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	if (side_fault == 16 && plan == &side_fixture[0])
		return RF_PAGE_PROOF_DETAIL_OPCODE_UNSUPPORTED;
	if (plan == &side_fixture[NROOTS]) {
		if (side_fault == 11)
			return RF_PAGE_PROOF_DETAIL_OPCODE_UNSUPPORTED;
		if (side_fault == 14)
			return RF_PAGE_PROOF_DETAIL_SOURCE_GAP;
	}
	plan->sealed = true;
	side_seals++;
	/* A later source cannot hide drift of the first original ROOT. */
	if (side_fault == 5 && plan == &side_fixture[2])
		tokens[1].file_txn_seq++;
	return RF_PAGE_PROOF_DETAIL_OK;
}

void
rf_side_online_plan_destroy_v1(RfSideOnlinePlanV1 **plan)
{
	if (plan != NULL && startup_relmap_is_real(*plan)) {
		cold_native_side_rf_side_online_plan_destroy_v1(plan);
		startup_relmap_real_plan = NULL;
		++side_destroys;
		return;
	}
	if (plan != NULL && *plan != NULL) {
		side_destroys++;
		*plan = NULL;
	}
}
/* Each participant contributes its native-redo checkpoint record and one
 * page record on page (100, thread). */
static bool scan_foreign[NROOTS + 1];

ClusterColdDetailV1
cluster_cold_scan_root_v1(ClusterColdPlanV1 *plan, uint32 participant,
						  const ClusterControlRootSnapshot *root,
						  const ClusterControlRootReadToken *token, bool space_active, bool foreign,
						  struct RfSideOnlinePlanV1 *side_plan, ClusterColdScanResultV1 *result)
{
	uint16 thread = root->identity.origin_thread_id;
	ClusterColdComponentV1 component;
	ClusterColdRecordV1 record;
	ClusterColdDetailV1 detail;

	(void)token;

	(void)space_active;
	prepare_probe_leaf(PREPARE_SCAN);
	scan_foreign[thread] = foreign;
	memset(result, 0, sizeof(*result));
	if (scan_result[thread] != CLUSTER_COLD_OK) {
		result->failed_read_rec_ptr = 0x1234;
		return scan_result[thread];
	}
	memset(&record, 0, sizeof(record));
	record.read_rec_ptr = root->checkpoint_lower_lsn;
	record.end_rec_ptr = native_redo[thread];
	record.prev_rec_ptr = 0x10;
	if (startup_relmap_is_real(side_plan)) {
		record.rmid = RM_XLOG_ID;
		record.info = XLOG_NOOP;
	}
	detail = cluster_cold_plan_feed_v1(plan, participant, &record);
	if (detail != CLUSTER_COLD_OK)
		return detail;
	if (startup_relmap_is_real(side_plan)
		&& startup_relmap_feed(side_plan, false) != RF_PAGE_PROOF_DETAIL_OK)
		return CLUSTER_COLD_SIDE_OWNER_MISSING;
	if (scan_space && thread == 2) {
		static const char payload[4] = { 'A', 'D', 'V', '1' };
		static const char drop_payload[CLUSTER_SPACE_STRUCTURE_WAL_BYTES] = { 'D' };
		ClusterColdSpaceOpV1 advance;

		memset(&advance, 0, sizeof(advance));
		advance.kind = CLUSTER_COLD_SPACE_ADVANCE;
		advance.locator.spcOid = 1663;
		advance.locator.dbOid = 5;
		advance.locator.relNumber = 300;
		memset(advance.result_incarnation, 7, 16);
		advance.payload = payload;
		advance.payload_length = sizeof(payload);
		if (scan_space_drop) {
			advance.kind = CLUSTER_COLD_SPACE_DROP;
			memset(advance.result_incarnation, 0, 16);
			memset(advance.before_incarnation, 7, 16);
			advance.payload = drop_payload;
			advance.payload_length = sizeof(drop_payload);
		}
		memset(&record, 0, sizeof(record));
		record.read_rec_ptr = native_redo[thread] + scan_space_offset;
		record.end_rec_ptr = record.read_rec_ptr + 0x100;
		record.prev_rec_ptr = root->checkpoint_lower_lsn;
		record.space_count = 1;
		record.space_ops = &advance;
		detail = cluster_cold_plan_feed_v1(plan, participant, &record);
		if (detail != CLUSTER_COLD_OK)
			return detail;
		record.space_count = 0;
		record.space_ops = NULL;
	}
	memset(&component, 0, sizeof(component));
	component.page.system_identifier = 9;
	memset(component.page.storage_uuid, 1, 16);
	component.page.locator.spcOid = 1663;
	component.page.locator.dbOid = 5;
	component.page.locator.relNumber = 100;
	component.page.forknum = MAIN_FORKNUM;
	component.page.blockno = thread;
	component.page_class = RF_PAGE_CLASS_ORDINARY;
	component.before_kind = RF_PAGE_STATE_PRESENT;
	component.result_kind = RF_PAGE_STATE_PRESENT;
	memset(component.before.segment_incarnation, 7, 16);
	component.before.mutation_token = 5;
	memset(component.result.segment_incarnation, 7, 16);
	component.result.mutation_token = 6;
	record.read_rec_ptr
		= native_redo[thread] + (scan_space && thread == 2 ? scan_space_offset + 0x100 : 0);
	record.end_rec_ptr = root->validated_tail_lsn_exclusive;
	record.prev_rec_ptr = scan_space && thread == 2 ? native_redo[thread] + scan_space_offset
													: root->checkpoint_lower_lsn;
	record.component_count = 1;
	record.components = &component;
	if (startup_relmap_real_side)
		record.scn = thread == 2 ? 10 : 30;
	if (scan_create_frame) {
		record.rmid = RM_RELMAP_ID;
		record.info = CLUSTER_RELMAP_CREATE_WAL_INFO_V1;
		record.component_count = 0;
		record.components = NULL;
	}
	if (scan_relmap_input != NULL && scan_relmap_input->participant == participant) {
		if (scan_relmap_require_early_binding && (side_plan == NULL || !side_plan->bound))
			return CLUSTER_COLD_SIDE_OWNER_MISSING;
		record.record_crc = scan_relmap_input->frame.record_crc;
		record.source_xid = scan_relmap_input->frame.source_xid;
		record.rmid = RM_RELMAP_ID;
		record.info = XLOG_RELMAP_UPDATE;
		record.component_count = 0;
		record.components = NULL;
		record.record_flags = CLUSTER_COLD_RECORD_STRUCTURAL | CLUSTER_COLD_RECORD_SIDE_UNOWNED;
		record.relmap_image = &scan_relmap_input->staged.pending;
		record.relmap_dbid = InvalidOid;
		record.relmap_tsid = GLOBALTABLESPACE_OID;
		if (startup_relmap_real_side)
			record.scn = 20;
	}
	detail = cluster_cold_plan_feed_v1(plan, participant, &record);
	result->records = 2;
	if (startup_relmap_is_real(side_plan)) {
		if (detail == CLUSTER_COLD_OK
			&& startup_relmap_feed(side_plan, true) != RF_PAGE_PROOF_DETAIL_OK)
			return CLUSTER_COLD_SIDE_OWNER_MISSING;
	} else if (side_plan != NULL) {
		side_plan->captured = 2;
		if (side_fault == 6 && thread == 1) {
			result->side_capture_detail = RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			result->side_capture_read_rec_ptr = 0x100;
		}
		if (side_fault == 4 && thread == 3)
			tokens[1].file_txn_seq++;
	}
	memcpy(result->native_window, native_checkpoint[thread].native_window, 160);
	if (native_window_scan_thread == thread) {
		if (native_window_scan_zero)
			memset(result->native_window, 0, 160);
		else
			result->native_window[159] ^= 1;
	}
	return detail;
}

/* A's native block consumer: record the bracket and what it can see. */
static char bracket_order[8];
static int bracket_calls;
static bool bracket_saw_step[3];

/* slot: 0 begin, 1 apply, 2 end. */
static void
bracket_note(char kind, int slot, XLogReaderState *record)
{
	ClusterColdRedoBlockV1 decision;

	if (bracket_calls < (int)sizeof(bracket_order) - 1)
		bracket_order[bracket_calls] = kind;
	bracket_saw_step[slot] = cluster_cold_redo_block_decision_v1(record, 1, &decision)
							 && decision.action == CLUSTER_COLD_REDO_APPLY;
	bracket_calls++;
}

void
cluster_page_cold_redo_begin_v1(XLogReaderState *record)
{
	bracket_note('b', 0, record);
}

void
cluster_page_cold_redo_end_v1(XLogReaderState *record)
{
	bracket_note('e', 2, record);
}

bool
cluster_cold_observe_data_v1(void *arg, const RfPageIdentityV1 *page, ClusterColdDataV1 *out)
{
	ClusterColdObserverV1 *observer = (ClusterColdObserverV1 *)arg;

	(void)page;
	observer->pages_observed++;
	memset(out, 0, sizeof(*out));
	out->kind = CLUSTER_COLD_DATA_PRESENT;
	out->flags = CLUSTER_COLD_DATA_FLAG_CONTENT_VERIFIED; /* data checksums on */
	memset(out->version.segment_incarnation, 7, 16);
	out->version.mutation_token = data_token;
	return true;
}

/* The SPACE owner's pass-1 check: what it was given, and its answer. */
static int space_checks;
static ClusterColdObserverV1 space_check_namespace;
static uint32 space_check_count;

bool
cluster_cold_space_check_v1(void *arg, const RelFileLocator *locator,
							const ClusterColdSpaceInputV1 *inputs, uint32 count, uint32 *order)
{
	uint32 i;

	(void)locator;
	(void)inputs;
	space_checks++;
	space_check_namespace = *(ClusterColdObserverV1 *)arg;
	space_check_count = count;
	for (i = 0; i < count; i++)
		order[i] = i;
	return true;
}

bool
cluster_cold_typed_space_check_v1(void *arg, const RelFileLocator *locator,
								  const ClusterColdSpaceInputV1 *inputs, uint32 count, uint32 *order)
{
	ClusterColdTypedV1 *typed = arg;
	return cluster_cold_space_check_v1(&typed->observer, locator, inputs, count, order);
}

/*
 * The participant census and its cold read scope.  By default the census
 * finds exactly the crashed roots the fence plan names, with their cuts;
 * census_history adds history-only generations.  The census selection
 * itself is tested with the I/O module.
 */
#define MAX_HISTORY 3
static int census_scope;
static ClusterControlRootResult census_begin_result;
static ClusterControlRootResult census_revalidate_result;
static ClusterControlRootResult census_token_result;
static ClusterControlRootFileToken census_token;
static int census_token_reads;
static ClusterColdCensusDetailV1 census_select_result;
static ClusterColdCensusDetailV1 census_cover_result;
static uint16 census_bad_thread;
static XLogRecPtr census_redo_skew; /* added to thread 2's census native redo */
static ClusterColdCensusEntryV1 census_history[MAX_HISTORY];
static uint32 census_history_count;
static bool census_history_current;
static int census_begins;
static ClusterWalInputV1 census_inputs[11 + MAX_HISTORY];
static int census_input_fault;
static uint32 census_fault_index;
static unsigned history_checkpoint_reads;
static unsigned history_checkpoint_fault;
static uint8 history_native_window[MAX_HISTORY][160];
static unsigned history_sync_calls, history_sync_fail_at, history_sync_fault;
static uint64 history_sync_incarnations[MAX_HISTORY];
static uint16 history_sync_threads[MAX_HISTORY];

static unsigned serial_input_calls;
static uint16 serial_input_count, serial_input_threads[128];
static bool serial_input_ok;
static unsigned commit_input_calls;
static bool commit_input_ok;

bool
cluster_recovery_merge_fence_plan_acquire_serial_inputs_v1(
	ClusterRecoveryFencePlan *plan, const uint16 *threads, uint16 count)
{
	UT_ASSERT_NOT_NULL(plan);
	UT_ASSERT_EQ(census_begins, census_releases);
	UT_ASSERT(!cluster_cold_replay_window_active_v1());
	serial_input_calls++;
	serial_input_count = count;
	UT_ASSERT(count <= lengthof(serial_input_threads));
	memcpy(serial_input_threads, threads, count * sizeof(*threads));
	return serial_input_ok;
}

bool
cluster_recovery_merge_commit_plan_inputs_v1(ClusterRecoveryFencePlan *plan, const uint16 *threads,
											 uint16 count)
{
	UT_ASSERT_NOT_NULL(plan);
	UT_ASSERT_EQ(serial_input_calls, 1);
	UT_ASSERT_EQ(census_begins, census_releases);
	UT_ASSERT_EQ(count, serial_input_count);
	UT_ASSERT_EQ(memcmp(threads, serial_input_threads, count * sizeof(*threads)), 0);
	UT_ASSERT(!cluster_cold_replay_window_active_v1());
	++commit_input_calls;
	return commit_input_ok;
}

static int history_scans;
static uint32 history_scan_index;

static void
census_refresh_inputs(void)
{
	prepare_probe_census_read = true;
	memset(census_inputs, 0, sizeof(census_inputs));
	for (uint32 i = 1; i <= NROOTS; i++) {
		ClusterWalRecoveryCheckpointV1 selected;
		ClusterWalInputV1 *item = &census_inputs[i];
		cluster_control_root_recovery_checkpoint_v1(&roots[i], &tokens[i], &selected);
		item->kind = CLUSTER_WAL_INPUT_CHECKPOINT;
		item->current = true;
		item->source = selected.source;
		item->checkpoint = roots[i];
		item->checkpoint_start = selected.checkpoint_start;
		item->native_redo = selected.checkpoint.redo;
		item->native_checkpoint = selected.checkpoint;
		memcpy(item->native_window, selected.native_window, 160);
	}
	for (uint32 i = 0; i < census_history_count; i++) {
		const ClusterColdCensusEntryV1 *entry = &census_history[i];
		ClusterWalInputV1 *item = &census_inputs[entry->input_index];
		item->kind = CLUSTER_WAL_INPUT_CHECKPOINT;
		item->current = census_history_current;
		item->source = entry->source;
		item->checkpoint = roots[entry->cut.thread_id];
		if (census_history_current)
			item->checkpoint.lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED;
		item->checkpoint.identity = entry->identity;
		item->checkpoint.checkpoint_lower_lsn = entry->cut.physical_lower;
		item->checkpoint.validated_tail_lsn_exclusive = entry->cut.tail_end;
		item->checkpoint.tail_last_record_lsn = entry->cut.physical_lower;
		item->checkpoint.tail_last_record_crc32c = 0;
		item->checkpoint_start = entry->cut.physical_lower;
		item->native_redo = entry->cut.physical_lower;
		item->native_checkpoint = native_checkpoint[entry->cut.thread_id].checkpoint;
		item->native_checkpoint.redo = item->native_redo;
		memcpy(item->native_window, history_native_window[i], 160);
	}
	{
		ClusterWalInputV1 *item = &census_inputs[census_fault_index];
		switch (census_input_fault) {
		case 2:
			item->kind = CLUSTER_WAL_INPUT_INITIALIZER_TERMINAL;
			break;
		case 3:
			item->native_checkpoint.redo++;
			break;
		case 4:
			item->source.claim.claim_sha256[0]++;
			break;
		case 5:
			item->checkpoint.identity.origin_owner_incarnation++;
			break;
		case 6:
			item->checkpoint_start = InvalidXLogRecPtr;
			break;
		case 7:
			item->native_checkpoint.nextXid = FullTransactionIdFromU64(17);
			break;
		case 8:
			item->native_checkpoint.ThisTimeLineID++;
			break;
		case 9:
			item->checkpoint.checkpoint_lower_lsn++;
			break;
		case 10:
			item->native_window[159] ^= 1;
			break;
		case 11:
			memset(item->native_window, 0, 160);
			break;
		}
	}
	prepare_probe_census_read = false;
}

static void
source_sync_history_drift(int fault)
{
	if (fault == 10)
		census_token.file_txn_seq++;
	else
		census_input_fault = 7;
}

ClusterControlRootResult
cluster_wal_inputs_cold_checkpoint_v1(const ClusterControlRootSnapshot *expected,
									const ClusterControlRootFileToken *root_token,
									ClusterWalRecoveryCheckpointV1 *out)
{
	UT_ASSERT(cluster_cold_replay_window_active_v1());
	UT_ASSERT_EQ(census_begins, census_releases);
	history_checkpoint_reads++;
	pass2_root_reads++;
	if (cluster_cold_replay_window_active_v1() && !test_post_ir) {
		++pass2_forbidden_reads;
		UT_ASSERT(false); /* Applies to every execution caller in this suite. */
	}
	memset(out, 0, sizeof(*out));
	if (memcmp(root_token, &census_token, sizeof(*root_token)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	census_refresh_inputs();
	for (uint32 i = 0; i < lengthof(census_inputs); i++) {
		const ClusterWalInputV1 *item = &census_inputs[i];
		if (item->kind != CLUSTER_WAL_INPUT_CHECKPOINT
			|| (census_input_fault == 1 && census_fault_index == i)
			|| memcmp(&item->checkpoint, expected, sizeof(*expected)) != 0)
			continue;
		if (history_checkpoint_fault == 1)
			fence_current = false;
		if (history_checkpoint_fault == 2)
			siglongjmp(*PG_exception_stack, 1);
		if (history_checkpoint_fault == 3)
			native_checkpoint[1].checkpoint.oldestXid++;
		out->source = item->source;
		out->checkpoint_start = item->checkpoint_start;
		out->checkpoint = item->native_checkpoint;
		memcpy(out->native_window, item->native_window, 160);
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	}
	return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}

ClusterControlRootResult
cluster_wal_inputs_cold_sync_v1(const ClusterControlRootSnapshot *expected,
								const ClusterControlRootFileToken *root_token,
								ClusterWalTailObservation *out)
{
	ClusterWalRecoveryCheckpointV1 selected, confirmed;
	ClusterControlRootResult result;
	unsigned call = history_sync_calls++;

	UT_ASSERT(call < MAX_HISTORY);
	if (call < MAX_HISTORY) {
		history_sync_incarnations[call] = expected->identity.origin_owner_incarnation;
		history_sync_threads[call] = expected->identity.origin_thread_id;
	}
	memset(out, 0, sizeof(*out));
	result = cluster_wal_inputs_cold_checkpoint_v1(expected, root_token, &selected);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (call + 1 == history_sync_fail_at) {
		if (history_sync_fault == 1)
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		if (history_sync_fault == 6)
			census_token.file_txn_seq++;
		if (history_sync_fault == 7)
			census_input_fault = 7;
		if (history_sync_fault == 8)
			fence_current = false;
		if (history_sync_fault == 9)
			siglongjmp(*PG_exception_stack, 1);
	}
	result = cluster_wal_inputs_cold_checkpoint_v1(expected, root_token, &confirmed);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| memcmp(&selected, &confirmed, sizeof(selected)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	out->complete_end = expected->validated_tail_lsn_exclusive;
	out->last_record_start = expected->tail_last_record_lsn;
	out->last_record_crc = expected->tail_last_record_crc32c;
	out->database_incarnation = selected.source.claim.database_incarnation;
	if (call + 1 == history_sync_fail_at) {
		if (history_sync_fault == 2)
			out->complete_end++;
		if (history_sync_fault == 3)
			out->last_record_start++;
		if (history_sync_fault == 4)
			out->last_record_crc++;
		if (history_sync_fault == 5)
			out->database_incarnation++;
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* Physical-only tail fsync leaf: no ROOT selection or token reads. */
ClusterControlRootResult
cluster_wal_tail_sync_sealed_v1(const char *path, const ClusterWalSourceRef *source,
								int segment_size, const ClusterControlRootSnapshot *root,
								XLogRecPtr checkpoint, ClusterWalTailObservation *out)
{
	uint16 thread = root->identity.origin_thread_id;
	unsigned call;
	if (root->identity.origin_owner_incarnation == roots[thread].identity.origin_owner_incarnation)
		return cluster_control_root_recovery_sync_v1(root, &tokens[thread], out);
	call = history_sync_calls++;
	UT_ASSERT(call < MAX_HISTORY);
	if (call < MAX_HISTORY) {
		history_sync_incarnations[call] = root->identity.origin_owner_incarnation;
		history_sync_threads[call] = thread;
	}
	memset(out, 0, sizeof(*out));
	out->complete_end = root->validated_tail_lsn_exclusive;
	out->last_record_start = root->tail_last_record_lsn;
	out->last_record_crc = root->tail_last_record_crc32c;
	out->database_incarnation = source->claim.database_incarnation;
	if (call + 1 == history_sync_fail_at) {
		if (history_sync_fault == 1)
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		if (history_sync_fault == 2)
			out->complete_end++;
		if (history_sync_fault == 3)
			out->last_record_start++;
		if (history_sync_fault == 4)
			out->last_record_crc++;
		if (history_sync_fault == 5)
			out->database_incarnation++;
		if (history_sync_fault == 6)
			census_token.file_txn_seq++;
		if (history_sync_fault == 7)
			census_input_fault = 7;
		if (history_sync_fault == 8)
			fence_current = false;
		if (history_sync_fault == 9)
			siglongjmp(*PG_exception_stack, 1);
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

bool
cluster_recovery_merge_fence_plan_publish_current_v1(ClusterRecoveryFencePlan *plan)
{
	return plan != NULL && fence_current && test_post_ir;
}

ClusterControlRootResult
cluster_wal_inputs_cold_checkpoint_readback_v1(const ClusterControlRootSnapshot *root,
											   const ClusterControlRootFileToken *token,
											   ClusterWalRecoveryCheckpointV1 *out)
{
	uint16 thread = root->identity.origin_thread_id;
	UT_ASSERT(test_post_ir);
	if (root->identity.origin_owner_incarnation == roots[thread].identity.origin_owner_incarnation)
		return cluster_control_root_recovery_checkpoint_v1(root, &tokens[thread], out);
	return cluster_wal_inputs_cold_checkpoint_v1(root, &census_token, out);
}

/* Existing negative assertions about physical ROOT drift move to this
 * explicit post-release phase. Execution-owner failures still refuse in IR. */
static bool
test_sources_readback(ClusterColdTypedV1 *typed)
{
	bool result;
	test_post_ir = true;
	result = cluster_cold_typed_sources_readback_v1(typed,
													(ClusterRecoveryFencePlan *)&fixture_context);
	test_post_ir = false;
	return result;
}

static bool
test_sync_and_readback(ClusterColdTypedV1 *typed)
{
	return cluster_cold_typed_sync_sources_v1(typed, (ClusterRecoveryFencePlan *)&fixture_context)
		   && test_sources_readback(typed);
}

ClusterControlRootResult
cluster_wal_inputs_cold_begin_v1(const uint8 storage_uuid[16], uint64 system_identifier,
								 ClusterWalInputsV1 **out)
{
	census_begins++;
	prepare_probe_leaf(PREPARE_CENSUS);
	UT_ASSERT_EQ(system_identifier, 9);
	UT_ASSERT_EQ(storage_uuid[0], 1);
	census_refresh_inputs();
	*out = census_begin_result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			   ? (ClusterWalInputsV1 *)&census_scope
			   : NULL;
	return census_begin_result;
}

uint32
cluster_wal_inputs_count_v1(ClusterWalInputsV1 *inputs)
{
	UT_ASSERT(inputs == (ClusterWalInputsV1 *)&census_scope);
	return lengthof(census_inputs);
}

const ClusterWalInputV1 *
cluster_wal_inputs_at_v1(ClusterWalInputsV1 *inputs, uint32 index)
{
	UT_ASSERT(inputs == (ClusterWalInputsV1 *)&census_scope);
	return index >= lengthof(census_inputs)
				   || (census_input_fault == 1 && index == census_fault_index)
			   ? NULL
			   : &census_inputs[index];
}

ClusterControlRootResult
cluster_wal_inputs_root_token_v1(ClusterWalInputsV1 *inputs, ClusterControlRootFileToken *out)
{
	UT_ASSERT(inputs == (ClusterWalInputsV1 *)&census_scope);
	census_token_reads++;
	memset(out, 0, sizeof(*out));
	if (census_token_result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = census_token;
	return census_token_result;
}

ClusterControlRootResult
cluster_wal_inputs_revalidate_v1(ClusterWalInputsV1 *inputs)
{
	UT_ASSERT(inputs == (ClusterWalInputsV1 *)&census_scope);
	return census_revalidate_result;
}

void
cluster_wal_inputs_release_v1(ClusterWalInputsV1 **inputs)
{
	UT_ASSERT(*inputs == (ClusterWalInputsV1 *)&census_scope);
	census_releases++;
	*inputs = NULL;
}

ClusterColdCensusDetailV1
cluster_cold_census_select_v1(const ClusterWalInputV1 *const *inputs, uint32 count,
							  ClusterColdCensusEntryV1 *entries, uint32 capacity, uint32 *out_count,
							  uint32 *bad_index)
{
	uint32 n = 0;
	uint16 thread;
	uint32 i;

	(void)inputs;
	(void)count;
	*out_count = 0;
	*bad_index = 3;
	if (census_select_result != CLUSTER_COLD_CENSUS_OK)
		return census_select_result;
	for (thread = 1; thread <= 1 + fence_count && thread <= NROOTS && n < capacity; thread++) {
		ClusterColdCensusEntryV1 *e = &entries[n++];

		memset(e, 0, sizeof(*e));
		e->input_index = thread;
		e->role = CLUSTER_COLD_CENSUS_REPLAY;
		e->identity = roots[thread].identity;
		e->source = census_inputs[thread].source;
		e->cut.thread_id = thread;
		e->cut.timeline = roots[thread].checkpoint_tli;
		e->cut.owner_incarnation = roots[thread].identity.origin_owner_incarnation;
		e->cut.physical_lower = roots[thread].checkpoint_lower_lsn;
		e->cut.native_redo = native_redo[thread] + (thread == 2 ? census_redo_skew : 0);
		e->cut.tail_end = roots[thread].validated_tail_lsn_exclusive;
	}
	for (i = 0; i < census_history_count && n < capacity; i++)
		entries[n++] = census_history[i];
	*out_count = n;
	*bad_index = 0;
	return CLUSTER_COLD_CENSUS_OK;
}

ClusterColdCensusDetailV1
cluster_cold_census_cover_v1(const ClusterColdCensusEntryV1 *entries, uint32 count,
							 const ClusterControlRootSnapshot *crashed, uint32 crashed_count,
							 uint16 *bad_thread)
{
	(void)entries;
	(void)count;
	UT_ASSERT_EQ(crashed_count, (uint32)fence_count + 1);
	UT_ASSERT_EQ(crashed[0].identity.origin_thread_id, 1);
	*bad_thread = census_bad_thread;
	return census_cover_result;
}

/* A history-only generation: one retained record covering its range. */
ClusterColdDetailV1
cluster_cold_scan_input_v1(ClusterColdPlanV1 *plan, uint32 participant, ClusterWalInputsV1 *inputs,
						   uint32 index, bool space_active, bool foreign,
						   RfSideOnlinePlanV1 *side_plan, ClusterColdScanResultV1 *result)
{
	const ClusterColdCensusEntryV1 *entry = NULL;
	ClusterColdRecordV1 record;
	uint32 i;

	UT_ASSERT(inputs == (ClusterWalInputsV1 *)&census_scope);
	UT_ASSERT(!space_active && foreign);
	history_scans++;
	history_scan_index = index;
	memset(result, 0, sizeof(*result));
	for (i = 0; i < census_history_count; i++)
		if (census_history[i].input_index == index)
			entry = &census_history[i];
	UT_ASSERT(entry != NULL);
	memset(&record, 0, sizeof(record));
	record.read_rec_ptr = entry->cut.physical_lower;
	record.end_rec_ptr = entry->cut.tail_end;
	record.prev_rec_ptr = 0x10;
	result->records = 1;
	result->history_xid.source = entry->cut;
	result->history_xid.source.native_redo = record.read_rec_ptr;
	result->history_xid.next_xid
		= U64FromFullTransactionId(census_inputs[index].native_checkpoint.nextXid);
	result->history_xid.expected_records = result->history_xid.records = 1;
	result->history_xid.last_read = record.read_rec_ptr;
	result->history_xid.last_end = record.end_rec_ptr;
	result->history_xid.begun = true;
	memcpy(result->native_window, census_inputs[index].native_window, 160);
	if (native_window_scan_history == index) {
		if (native_window_scan_zero)
			memset(result->native_window, 0, 160);
		else
			result->native_window[159] ^= 1;
	}
	if (side_plan != NULL) {
		UT_ASSERT_EQ(side_plan->cut.failed_thread, entry->cut.thread_id);
		UT_ASSERT_EQ(side_plan->cut.origin_owner_incarnation, entry->cut.owner_incarnation);
		side_plan->captured = 1;
		if (side_fault == 10) {
			result->side_capture_detail = RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			result->side_capture_read_rec_ptr = record.read_rec_ptr;
		}
		if (side_fault == 12)
			return CLUSTER_COLD_CAPACITY;
	}
	return cluster_cold_plan_feed_v1(plan, participant, &record);
}

static void
history_generation(uint16 thread, uint64 incarnation, XLogRecPtr lower, XLogRecPtr tail)
{
	ClusterColdCensusEntryV1 *e = &census_history[census_history_count++];

	memset(e, 0, sizeof(*e));
	e->input_index = 10 + census_history_count;
	e->role = CLUSTER_COLD_CENSUS_HISTORY;
	e->identity = roots[thread].identity;
	e->identity.origin_owner_incarnation = incarnation;
	e->source.claim.identity = e->identity;
	e->source.claim.database_incarnation = 5;
	e->source.timeline = 1;
	e->cut.thread_id = thread;
	e->cut.timeline = 1;
	e->cut.owner_incarnation = incarnation;
	e->cut.physical_lower = lower;
	e->cut.native_redo = tail;
	e->cut.tail_end = tail;
}


/* Exact-record dispatch boundary: real Startup selection and revalidation,
 * with the original SIDE consumer and authority IO represented separately. */
static uint64 control_epoch;
static int control_calls, control_init_calls, control_fault;
static uint32 control_selected;
static bool control_authority_ok, control_borrow_ok, control_cover_ok;
static bool control_native_pair_ok;
static ClusterRecoveryDutyKey control_duty;
static ClusterRecoverySerialGuard control_serial;
static ClusterControlRootSnapshot control_root;
static ClusterControlRootReadToken control_token;
static bool c0_mode, c0_target_borrow, c0_target_current, c0_target_cover;
static int c0_calls, c0_fault;
static ClusterRecoveryDutyKey c0_duty;
static ClusterRecoverySerialGuard c0_serial;
static ClusterControlRootSnapshot c0_root;
static ClusterControlRootReadToken c0_token;

uint64
cluster_epoch_get_current(void)
{
	return control_epoch;
}

bool
cluster_recovery_merge_fence_plan_authority(ClusterRecoveryFencePlan *plan, uint16 thread,
											ClusterThreadRecoveryAuthorityV1 *out)
{
	memset(out, 0, sizeof(*out));
	if (c0_mode && thread == 3) {
		if (!c0_target_borrow || !cluster_recovery_merge_fence_plan_revalidate_nowait(plan))
			return false;
		out->duty = &c0_duty;
		out->root_snapshot = &c0_root;
		out->root_token = &c0_token;
		out->serial_guard = &c0_serial;
		return true;
	}
	if (!control_borrow_ok || !cluster_recovery_merge_fence_plan_revalidate_nowait(plan)
		|| thread != 2)
		return false;
	out->duty = &control_duty;
	out->root_snapshot = &control_root;
	out->root_token = &control_token;
	out->serial_guard = &control_serial;
	return true;
}

ClusterThreadRecoveryAuthorityResultV1
cluster_thread_recovery_authority_revalidate_nowait_v1(
	const ClusterThreadRecoveryAuthorityV1 *authority)
{
	if (c0_mode && authority != NULL && authority->duty == &c0_duty)
		return c0_target_current && authority->root_snapshot == &c0_root
					   && authority->root_token == &c0_token
					   && authority->serial_guard == &c0_serial
					   && c0_serial.mode == CLUSTER_RECOVERY_SERIAL_COLD_FORMED
				   ? CLUSTER_THREAD_AUTHORITY_OK
				   : CLUSTER_THREAD_AUTHORITY_ROOT_STALE;
	return control_authority_ok && authority != NULL && authority->duty == &control_duty
				   && authority->root_snapshot == &control_root
				   && authority->root_token == &control_token
				   && authority->serial_guard == &control_serial
				   && control_serial.mode == CLUSTER_RECOVERY_SERIAL_COLD_FORMED
			   ? CLUSTER_THREAD_AUTHORITY_OK
			   : CLUSTER_THREAD_AUTHORITY_ROOT_STALE;
}

bool
cluster_thread_recovery_authority_covers_window_v1(
	const ClusterThreadRecoveryAuthorityV1 *authority, uint16 thread, XLogRecPtr lower,
	XLogRecPtr upper)
{
	if (c0_mode && authority->duty == &c0_duty)
		return c0_target_cover && thread == 3 && lower == 0x100 && upper == 0x2000;
	return control_cover_ok && authority->duty == &control_duty && thread == 2 && lower == 0x100
		   && upper == 0x2000;
}

bool
rf_side_online_plan_source_matches_v1(const RfSideOnlinePlanV1 *plan, uint64 system,
									  const uint8 uuid[16], const RfContributorStreamCutV1 *cut)
{
	const uint8 expected[16] = { 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1 };
	return plan != NULL && plan->sealed && plan->bound && system == 9
		   && memcmp(uuid, expected, 16) == 0 && memcmp(cut, &plan->cut, sizeof(*cut)) == 0;
}

bool
rf_side_online_plan_replay_start_matches_v1(const RfSideOnlinePlanV1 *plan, uint32 thread,
											uint64 incarnation, uint64 database, XLogRecPtr redo)
{
	return plan != NULL && plan->sealed && database == 5 && plan->cut.failed_thread == thread
		   && plan->cut.origin_owner_incarnation == incarnation && plan->redo == redo;
}

uint32
rf_side_online_plan_operation_count_v1(const RfSideOnlinePlanV1 *plan)
{
	return plan != NULL && plan->sealed ? plan->operation_count : 0;
}

bool
rf_side_online_plan_operation_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
								 RfSideOnlineOperationV1 *out)
{
	if (plan == NULL || !plan->sealed || index >= plan->operation_count)
		return false;
	*out = plan->operations[index];
	return true;
}

/* Captured-plan and IO boundaries only. The real C0 planner and the real
 * held-FD execution owner have independent tests. */
bool
rf_side_online_plan_recovery_abort_sources_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
											  ClusterWalSourceRef *writer,
											  ClusterWalSourceRef *target)
{
	if (!c0_mode || plan == NULL || !plan->sealed || !plan->bound || index >= plan->operation_count
		|| plan->source_count < 2
		|| plan->operations[index].kind != RF_SIDE_ONLINE_OPERATION_RECOVERY_TT_ABORT
		|| plan->operations[index].recovery_target_source >= plan->source_count)
		return false;
	for (uint32 p = 0; p < plan->source_count; p++) {
		if (plan->sources[p].claim.identity.origin_thread_id == plan->cut.failed_thread
			&& plan->sources[p].claim.identity.origin_owner_incarnation
				   == plan->cut.origin_owner_incarnation) {
			*writer = plan->sources[p];
			*target = plan->sources[plan->operations[index].recovery_target_source];
			return true;
		}
	}
	return false;
}

bool
cluster_undo_recovery_abort_replay_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
									  const RfPageOnlineRecordIdentityV1 *identity,
									  const ClusterThreadRecoveryAuthorityV1 *writer,
									  const ClusterThreadRecoveryAuthorityV1 *target)
{
	c0_calls++;
	UT_ASSERT(plan == &side_fixture[1]);
	UT_ASSERT_EQ(index, 1);
	UT_ASSERT_EQ(memcmp(identity, &plan->operations[index].identity, sizeof(*identity)), 0);
	UT_ASSERT(writer->duty == &control_duty);
	UT_ASSERT(target->duty
			  == (plan->operations[index].recovery_target_source == 1 ? &control_duty : &c0_duty));
	UT_ASSERT_EQ(cluster_thread_recovery_authority_revalidate_nowait_v1(writer),
				 CLUSTER_THREAD_AUTHORITY_OK);
	UT_ASSERT_EQ(cluster_thread_recovery_authority_revalidate_nowait_v1(target),
				 CLUSTER_THREAD_AUTHORITY_OK);
	UT_ASSERT(cluster_cold_replay_window_active_v1());
	if (c0_fault == 1)
		return false;
	if (c0_fault == 2)
		siglongjmp(*PG_exception_stack, 1);
	if (c0_fault == 3)
		control_epoch++;
	if (c0_fault == 4)
		c0_target_current = false;
	if (c0_fault == 5)
		tokens[3].file_txn_seq++;
	if (c0_fault == 6)
		control_authority_ok = false;
	if (c0_fault == 7)
		fence_current = false;
	return true;
}

bool
cluster_undo_recovery_abort_replay_native_v1(const RfSideOnlinePlanV1 *plan,
	uint32 index, const RfPageOnlineRecordIdentityV1 *identity,
	const ClusterControlRootSnapshot *writer_root, const ClusterControlRootReadToken *writer_token,
	const ClusterThreadRecoveryAuthorityV1 *target)
{
	c0_calls++;
	UT_ASSERT(plan == &side_fixture[0]);
	UT_ASSERT_EQ(index, 0);
	UT_ASSERT_EQ(memcmp(identity, &plan->operations[index].identity, sizeof(*identity)), 0);
	UT_ASSERT_EQ(memcmp(writer_root, &roots[1], sizeof(*writer_root)), 0);
	UT_ASSERT_EQ(memcmp(writer_token, &tokens[1], sizeof(*writer_token)), 0);
	UT_ASSERT(target->duty == &c0_duty);
	UT_ASSERT_EQ(cluster_thread_recovery_authority_revalidate_nowait_v1(target),
		CLUSTER_THREAD_AUTHORITY_OK);
	UT_ASSERT(cluster_cold_replay_window_active_v1());
	if (c0_fault == 1)
		return false;
	if (c0_fault == 2)
		siglongjmp(*PG_exception_stack, 1);
	if (c0_fault == 3)
		restart_ref.claim.claim_sha256[0] ^= 1;
	if (c0_fault == 4)
		c0_target_current = false;
	return true;
}

bool
rf_side_online_plan_native_creation_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
									   ClusterSpaceStructureChange *creation)
{
	/*
	 * Decoder boundary only: actual native/typed payload pairing also has
	 * the original real SIDE plan regression.
	 */
	if (!control_native_pair_ok || plan != &side_fixture[1] || index != 0
		|| plan->operations[index].source_xid != plan->operations[2].source_xid
		|| plan->operations[index].identity.record.end_rec_ptr
			   > plan->operations[2].identity.record.read_rec_ptr)
		return false;
	memset(creation, 0, sizeof(*creation));
	creation->identity.action = CLUSTER_SPACE_WAL_CREATE;
	creation->identity.result.key = plan->operations[2].space_key;
	return true;
}

bool
rf_side_online_production_owner_init_v1(RfSideOnlineProductionOwnerV1 *owner, void *arg,
										RfSideOnlineFreshAuthorityV1 check, uint32 epoch,
										bool retained)
{
	control_init_calls++;
	UT_ASSERT_EQ(epoch, 7);
	UT_ASSERT(retained);
	memset(owner, 0, sizeof(*owner));
	owner->authority_arg = arg;
	owner->revalidate_authority = check;
	return control_fault != 6;
}

bool
rf_side_online_production_bind_undo_v1(RfSideOnlineProductionOwnerV1 *owner,
									   const ClusterThreadRecoveryAuthorityV1 *authority)
{
	UT_ASSERT(owner->authority_arg == authority);
	owner->undo_authority = authority;
	return control_fault != 7;
}

RfPageProofDetailV1
rf_side_online_production_apply_record_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
										  const RfPageOnlineRecordIdentityV1 *identity,
										  RfSideOnlineProductionOwnerV1 *owner)
{
	control_calls++;
	control_selected = index;
	UT_ASSERT(plan == &side_fixture[1]);
	UT_ASSERT_EQ(index, 1);
	UT_ASSERT_EQ(memcmp(identity, &plan->operations[index].identity, sizeof(*identity)), 0);
	UT_ASSERT(owner->undo_authority != NULL);
	UT_ASSERT(owner->revalidate_authority(owner->authority_arg));
	/* Preserve the real record-local owner's whole-source callback contract. */
	for (uint32 i = 0; i < plan->operation_count; i++) {
		const RfSideOnlineOperationV1 *op = &plan->operations[i];
		if (!op->history_only
			&& (op->kind == RF_SIDE_ONLINE_OPERATION_SPACE
				|| op->kind == RF_SIDE_ONLINE_OPERATION_NATIVE_STRUCTURE)) {
			if (owner->preflight_space == NULL || owner->apply_space == NULL)
				return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
			if (!owner->preflight_space(owner->space_arg, op))
				return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			/* Record selection must not execute SPACE early. */
		}
	}
	if (control_fault == 1)
		return RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	if (control_fault == 2)
		tokens[3].file_txn_seq++;
	if (control_fault == 3)
		control_authority_ok = false;
	if (control_fault == 4)
		control_epoch++;
	if (control_fault == 5)
		siglongjmp(source_sync_exception, 1);
	return RF_PAGE_PROOF_DETAIL_OK;
}

static void
fixture(void)
{
	uint16 thread;

	own_lookup_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	own_lookup_override = false;
	memset(&own_lookup_identity, 0, sizeof(own_lookup_identity));
	retention_invalidate_ok = true;
	retention_invalidations = retention_root_reads = 0;
	serial_input_calls = serial_input_count = 0;
	serial_input_ok = true;
	commit_input_calls = 0;
	commit_input_ok = true;
	memset(serial_input_threads, 0, sizeof(serial_input_threads));
	tt_base_captures = tt_base_rechecks = tt_base_destroys = 0;
	tt_base_participants = 0;
	tt_base_budget = 0;
	tt_base_capture_result = tt_base_recheck_result = CLUSTER_COLD_OK;
	tt_base_captured = false;
	tt_after_captures = tt_after_rechecks = tt_after_resets = tt_after_fault = 0;
	tt_after_participants = 0;
	tt_after_captured = false;
	tt_after_capture_result = tt_after_recheck_result = CLUSTER_COLD_OK;
	tt_inventory_calls = tt_inventory_fault = 0;
	tt_inventory_result = true;
	tt_inventory_inputs_ready = false;
	c0_mode = false;
	memset(side_fixture, 0, sizeof(side_fixture));
	side_creates = side_seals = side_destroys = side_fault = 0;
	side_budget_total = 0;
	scan_relmap_input = NULL;
	scan_relmap_require_early_binding = false;
	startup_relmap_real_side = false;
	startup_relmap_real_plan = NULL;

	memset(roots, 0, sizeof(roots));
	memset(tokens, 0, sizeof(tokens));
	memset(native_checkpoint, 0, sizeof(native_checkpoint));
	memset(history_native_window, 0, sizeof(history_native_window));
	native_window_scan_thread = 0;
	native_window_scan_history = 0;
	native_window_scan_zero = false;
	memset(commit_ts_profile_result, 0, sizeof(commit_ts_profile_result));
	memset(commit_ts_profile_calls, 0, sizeof(commit_ts_profile_calls));
	memset(commit_ts_profile_fail_after, 0, sizeof(commit_ts_profile_fail_after));
	for (thread = 1; thread <= NROOTS; thread++) {
		ClusterControlRootIdentity *id = &roots[thread].identity;
		ClusterWalThreadClaim claim;

		id->system_identifier = 9;
		memset(id->storage_uuid, 1, 16);
		id->authority_uuid[6] = 0x40;
		id->authority_uuid[8] = 0x80;
		id->origin_thread_id = thread;
		id->origin_node_id = thread - 1;
		id->thread_claim_created_at = 42;
		id->origin_owner_incarnation = 10 + thread;
		id->root_lineage_seq = 3;
		cluster_wal_thread_claim_fill(&claim, thread, thread - 1, 42);
		id->thread_claim_crc32c = claim.crc;
		roots[thread].lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED;
		roots[thread].root_flags
			= CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID
			  | CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID;
		roots[thread].checkpoint_tli = roots[thread].tail_tli = 1;
		roots[thread].checkpoint_lower_lsn = 0x100;
		roots[thread].validated_tail_lsn_exclusive = 0x2000;
		/* The scan fixture's final page record starts at native_redo and
		 * has the zero CRC of its fully zero-initialized record header. */
		roots[thread].root_flags |= CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID;
		roots[thread].tail_last_record_lsn = 0x800;
		roots[thread].tail_last_record_crc32c = 0;
		native_redo[thread] = 0x800;
		native_checkpoint[thread].checkpoint_start = 0x900;
		native_checkpoint[thread].checkpoint.ThisTimeLineID = 1;
		native_checkpoint[thread].checkpoint.nextXid
			= FullTransactionIdFromU64(UINT64CONST(0x100000100) + thread);
		source_result[thread] = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
		scan_result[thread] = CLUSTER_COLD_OK;
		database_incarnation[thread] = 5;
		tokens[thread].origin_thread_id = thread;
		tokens[thread].file_txn_seq = 77;
	}
	memset(&restart_ref, 0, sizeof(restart_ref));
	restart_ref.claim.identity = roots[1].identity;
	memset(restart_ref.claim.claim_sha256, 1, sizeof(restart_ref.claim.claim_sha256));
	restart_ref.timeline = 1;
	restart_ref_present = true;
	source_sync_calls = source_sync_fail_thread = source_sync_fault = 0;
	test_post_ir = false;
	memset(source_sync_order, 0, sizeof(source_sync_order));
	fence_current = true;
	scan_space_offset = 0;
	scan_space_drop = false;
	cluster_cold_replay_window_leave_v1();
	fence_count = 2;
	data_token = 5;
	contexts_alive = 0;
	census_begin_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	census_revalidate_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	census_token_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	memset(&census_token, 0, sizeof(census_token));
	census_token.system_identifier = 9;
	census_token.file_txn_seq = 5;
	census_token_reads = 0;
	census_select_result = CLUSTER_COLD_CENSUS_OK;
	census_cover_result = CLUSTER_COLD_CENSUS_OK;
	census_bad_thread = 0;
	census_redo_skew = 0;
	census_history_count = 0;
	census_history_current = false;
	census_input_fault = 0;
	history_checkpoint_reads = history_checkpoint_fault = 0;
	history_sync_calls = history_sync_fail_at = history_sync_fault = 0;
	memset(history_sync_incarnations, 0, sizeof(history_sync_incarnations));
	memset(history_sync_threads, 0, sizeof(history_sync_threads));
	census_fault_index = 11;
	census_begins = census_releases = history_scans = 0;
	history_scan_index = 0;
}

static ClusterColdTypedV1 *
prepare(XLogRecPtr own_redo)
{
	retention_root_reads = 0; /* Count input reads in this attempt. */
	return cluster_cold_typed_prepare_v1((struct ClusterRecoveryFencePlan *)&fixture_context, 1,
										 own_redo);
}


/* Deadline wrappers check forwarding only. Actual CF waits live in the
 * companion CF/CONTROL suite, not this orchestration boundary. */
ClusterControlRootResult
cluster_control_root_recovery_checkpoint_deadline_v1(const ClusterControlRootSnapshot *root,
													 const ClusterControlRootReadToken *token,
													 ClusterWalRecoveryCheckpointV1 *out,
													 uint64 deadline_ns)
{
	UT_ASSERT(prepare_probe_active);
	UT_ASSERT_EQ(deadline_ns, prepare_probe_deadline);
	return cluster_control_root_recovery_checkpoint_v1(root, token, out);
}
ClusterControlRootResult
cluster_wal_inputs_cold_begin_deadline_v1(const uint8 storage_uuid[16], uint64 system_identifier,
										  ClusterWalInputsV1 **out, uint64 deadline_ns)
{
	UT_ASSERT(prepare_probe_active);
	UT_ASSERT_EQ(deadline_ns, prepare_probe_deadline);
	return cluster_wal_inputs_cold_begin_v1(storage_uuid, system_identifier, out);
}
ClusterColdDetailV1
cluster_cold_scan_root_deadline_v1(ClusterColdPlanV1 *plan, uint32 participant,
								   const ClusterControlRootSnapshot *root,
								   const ClusterControlRootReadToken *token, bool space_active,
								   bool foreign, struct RfSideOnlinePlanV1 *side_plan,
								   ClusterColdScanResultV1 *result, uint64 deadline_ns)
{
	UT_ASSERT(prepare_probe_active);
	UT_ASSERT_EQ(deadline_ns, prepare_probe_deadline);
	return cluster_cold_scan_root_v1(plan, participant, root, token, space_active, foreign,
									 side_plan, result);
}

#include "test_cluster_cold_registry_boundary.h"

/* Controlled H boundary here; exact physical ROOT delta is exercised by the
 * original control/registry fixture and actual merge producer tests. */
bool
cluster_recovery_merge_fence_plan_suspended_confirm_current_v1(
	ClusterRecoveryFencePlan *plan, uint64 episode_id,
	const struct ClusterColdTypedV1 *typed,
	const struct ClusterControlRelmapRecoveryCreateV2 *confirmation)
{
	return typed != NULL && confirmation != NULL
		&& cluster_recovery_merge_fence_plan_suspended_current_v1(plan, episode_id);
}

#endif /* TEST_CLUSTER_COLD_RECOVERY_STARTUP_BOUNDARY_H */

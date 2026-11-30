/*-------------------------------------------------------------------------
 *
 * test_cluster_recovery_merge_seal_boundary.h
 *	  Boundary of the merge module's cold preflight and completion tests
 *	  (test_cluster_recovery_merge_seal.c, ..._complete.c): a four-instance
 *	  cluster whose control roots, external fence, recovery plan, WAL stream
 *	  checks and completion handoff are fixtures.  The root publishers model
 *	  the failed-writer input transitions (OPEN -> RECOVERY_REQUIRED, then
 *	  the validated tail) and the recovery completion on the fixture roots;
 *	  every other backend service the module links against aborts.
 *
 *	  Included once by each test, after the product source.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_recovery_merge_seal_boundary.h
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Spec: spec-s9p2-05-instance-and-cluster-recovery.md
 *
 *-------------------------------------------------------------------------
 */
#ifndef TEST_CLUSTER_RECOVERY_MERGE_SEAL_BOUNDARY_H
#define TEST_CLUSTER_RECOVERY_MERGE_SEAL_BOUNDARY_H

#include "cluster/cluster_cf_enqueue.h"
#include "cluster/cluster_reconfig.h"
#include "cluster/cluster_startup_phase.h"

#define NODES 4
#define SEAL_FLAGS                                                                                 \
	(CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID)
#define TAIL_FLAGS                                                                                 \
	(CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID       \
	 | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID)

#include "test_cluster_recovery_claim_ref.inc"

/* ---- configuration the module reads ---- */
bool cluster_merged_recovery = true;
bool cluster_shared_config = true;
bool cluster_trace_control_config = false;
volatile uint32 CritSectionCount;
bool fullPageWrites = true;
char *cluster_wal_threads_dir = "/fixture/wal";
char *cluster_shared_data_dir = "/fixture/data";
int cluster_shared_storage_backend = CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS;
int cluster_external_fence_acquire_timeout_ms = 5000;
int cluster_recovery_merge_wait_timeout = 10000;
int cluster_cssd_heartbeat_interval_ms = 1000;
int cluster_cssd_dead_deadband_factor = 3;
int cluster_node_id = 0;
int wal_segment_size = 16 * 1024 * 1024;
int MyProcPid = 4242;
char *DataDir = "/fixture/local";
static uint32 wait_event_sink;
uint32 *my_wait_event_info = &wait_event_sink;

/* These metadata-only fixtures do not acquire a disk merge claim. */
ResourceOwner CurrentResourceOwner;
static uint64 fence_owner_boot;
static bool suspended_cf_exclusive;
static unsigned suspended_locked_reads;
uint64 cluster_qvotec_get_self_incarnation(void) { return fence_owner_boot; }
uint64 cluster_cf_owner_cookie(LOCKMODE mode pg_attribute_unused()) { return 0; }


/* These metadata-only TUs never model a pending CF owner. The actual
 * projection continuation is linked to CF/owner/CONTROL in Startup tests. */
bool cluster_enabled = true;
bool cluster_controlfile_shared_authority = true;
bool InRecovery;
volatile sig_atomic_t ShutdownRequestPending;
BackendType MyBackendType = B_INVALID;
AuxProcType MyAuxProcType = NotAnAuxProcess;
PGPROC *MyProc;
LWLockPadded *MainLWLockArray;
bool
LWLockHeldByMe(LWLock *lock)
{
	(void)lock;
	return false;
}
bool
cluster_cf_last_attempt_since(uint64 before, ClusterCfAttemptObservation *out)
{
	(void)before;
	(void)out;
	return false;
}
bool
cluster_cf_acquire_pending(LOCKMODE mode pg_attribute_unused())
{
	return false;
}
bool
cluster_cf_attempt_wait_slice(const ClusterCfAttemptObservation *attempt)
{
	UT_ASSERT_EQ(attempt->sequence, 0);
	return false;
}
bool
cluster_cf_retirement_snapshot(LOCKMODE mode, const void *caller, ClusterCfRetirementSnapshot *out)
{
	(void)mode;
	(void)caller;
	(void)out;
	abort();
}
bool
cluster_cf_release_completed(LOCKMODE mode, uint64 cookie)
{
	(void)mode;
	(void)cookie;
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
cluster_recovery_transport_components_current(void)
{
	return true;
}

/* ---- fixture state ---- */
static ClusterRecoveryPlan census;
static ClusterRecoveryWorkerPool pool;
static bool pool_present;
static ClusterControlRootSnapshot roots[NODES + 1];
static ClusterControlRootReadToken tokens[NODES + 1];
/* Opt-in completion fixture: later origins advance the whole ROOT file. */
static bool continuous_root_file_version;
static ClusterControlRootReadToken retained_root_tokens[NODES + 1];
static uint16 handoff_changed_record, handoff_moving_file, handoff_adopt_refused;
static XLogRecPtr redo[NODES + 1];
static XLogRecPtr tail_end[NODES + 1];
static ClusterControlRootResult open_result[NODES + 1];
static ClusterControlRootResult tail_result[NODES + 1];
static bool fence_current[NODES + 1];
static int open_calls[NODES + 1];
static int tail_calls[NODES + 1];
static int source_calls[NODES + 1];
static int revalidate_calls[NODES + 1];
static int formations_built, formations_destroyed;
static int online_formations_built, cold_formations_built, online_needs_built, cold_needs_built;
static void (*cold_wait_hook)(void);
static unsigned cold_input_waits;
static ClusterFormationSnapshotV1 cold_cohort;
static bool cold_cf_held;
static unsigned cold_cf_reads, cold_origin_reads, cold_cf_releases;
static int cold_bad_origin;
static bool cold_pending_initializer;
static bool cold_metadata_error;
static ClusterCfReleaseResult cold_release_result;
/* This metadata-only fixture always grants CF immediately. The actual
 * timeout/retirement consumer is exercised by test_cluster_startup_cf_entry. */
uint64
cluster_cf_attempt_sequence(void)
{
	return 0;
}
uint64
cluster_epoch_get_current(void)
{
	return cold_cohort.local_epoch;
}
uint64
cluster_grd_redeclare_generation(void)
{
	return 1;
}
/* Faults: flags missing from a read-back root; a generation another
 * founder recovers while this one seals thread `tid`. */
static uint32 readback_cleared[NODES + 1];
static uint16 recover_on_open[NODES + 1];
static char events[2048];

/* Opaque fence objects: one byte per thread, identified by address. */
static char formation_obj[NODES + 1];
static char needs_obj[NODES + 1];
static char admissions_obj[NODES + 1];
static char pin_obj;
static bool deadline_serial_leaf;
static int deadline_formation_budget[NODES + 1];
static int deadline_admission_budget[NODES + 1];
static int deadline_ir_budget, deadline_ir_release_budget;
static void (*suspended_ir_grant_hook)(void);
static const ClusterRecoverySerialGuardSet *suspended_read_watch;

/* ---- ereport capture ---- */
static jmp_buf fatal_jump;
static bool fatal_armed;
static int last_elevel;
static int last_sqlstate;
sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;
static char last_message[512];
static char last_detail[1024];
static char last_plan_log_detail[1024];
static char cold_fence_log[1024];
static unsigned cold_fence_logs;

static void event(const char *fmt, ...) pg_attribute_printf(1, 2);

static void
event(const char *fmt, ...)
{
	size_t used = strlen(events);
	va_list args;

	va_start(args, fmt);
	vsnprintf(events + used, sizeof(events) - used, fmt, args);
	va_end(args);
}

static void
test_ereport_begin(int elevel)
{
	last_elevel = elevel;
	if (elevel == LOG)
		last_plan_log_detail[0] = '\0';
	if (elevel >= ERROR) {
		last_sqlstate = 0;
		last_message[0] = '\0';
		last_detail[0] = '\0';
	}
}

static void
test_ereport_end(void)
{
	if (last_elevel < ERROR)
		return;
	event("FATAL;");
	pg_re_throw();
}

void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	if (!fatal_armed)
		abort();
	fatal_armed = false;
	longjmp(fatal_jump, 1);
}

int
errcode(int sqlerrcode)
{
	if (last_elevel >= ERROR)
		last_sqlstate = sqlerrcode;
	return 0;
}

int
errcode_for_file_access(void)
{
	return 0;
}

int
errmsg(const char *fmt, ...)
{
	va_list args;

	if (last_elevel == LOG && strstr(fmt, "PGRAC_FAMILY=COLD_FENCE") != NULL) {
		va_start(args, fmt);
		vsnprintf(cold_fence_log, sizeof(cold_fence_log), fmt, args);
		va_end(args);
		cold_fence_logs++;
	}
	if (last_elevel < ERROR)
		return 0;
	va_start(args, fmt);
	vsnprintf(last_message, sizeof(last_message), fmt, args);
	va_end(args);
	return 0;
}

int
errdetail(const char *fmt, ...)
{
	va_list args;

	if (last_elevel < ERROR && last_elevel != LOG)
		return 0;
	va_start(args, fmt);
	if (last_elevel == LOG)
		vsnprintf(last_plan_log_detail, sizeof(last_plan_log_detail), fmt, args);
	else
		vsnprintf(last_detail, sizeof(last_detail), fmt, args);
	va_end(args);
	return 0;
}

int
errhint(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

/* ---- memory and strings ---- */
/* The episode's derived links must outlive a per-record caller context. */
static char plan_memory_context;
static unsigned confirm_context_allocations;
MemoryContext
GetMemoryChunkContext(void *pointer)
{
	UT_ASSERT(pointer != NULL);
	return (MemoryContext)&plan_memory_context;
}

void *
MemoryContextAllocZero(MemoryContext context, Size size)
{
	UT_ASSERT(context == (MemoryContext)&plan_memory_context);
	confirm_context_allocations++;
	return calloc(1, size);
}

void *palloc(Size size)
{
	void *p = malloc(size);
	if (p == NULL) abort();
	return p;
}

void *
palloc0(Size size)
{
	void *p = calloc(1, size);

	if (p == NULL)
		abort();
	return p;
}

void
pfree(void *pointer)
{
	free(pointer);
}

void
initStringInfo(StringInfo str)
{
	str->maxlen = 4096;
	str->data = palloc0(str->maxlen);
	str->len = 0;
	str->cursor = 0;
}

void
appendStringInfo(StringInfo str, const char *fmt, ...)
{
	va_list args;
	int n;

	va_start(args, fmt);
	n = vsnprintf(str->data + str->len, str->maxlen - str->len, fmt, args);
	va_end(args);
	if (n < 0 || n >= str->maxlen - str->len)
		abort();
	str->len += n;
}

/* ---- recovery plan, stream checks, shared root membership ---- */
volatile sig_atomic_t InterruptPending;
void ProcessInterrupts(void) { abort(); }

bool cluster_wal_thread_restart_v2_ref(ClusterWalSourceRef *out)
{
	memset(out, 0, sizeof(*out));
	out->claim.identity = roots[1].identity;
	return true;
}
bool cluster_reconfig_capture_formation_snapshot_v1(uint16 tid, ClusterFormationSnapshotV1 *out)
{ UT_ASSERT_EQ(tid, 1); *out = cold_cohort; return true; }
bool cluster_formation_snapshot_matches_v1(const ClusterFormationSnapshotV1 *a,
	const ClusterFormationSnapshotV1 *b)
{ return memcmp(a, b, sizeof(*a)) == 0; }
ClusterFormationWitnessResult cluster_authority_startup_refresh_recovery(int timeout_ms)
{ UT_ASSERT(!cold_cf_held); UT_ASSERT(timeout_ms > 0); return CLUSTER_FORMATION_WITNESS_READY; }
bool cluster_cf_lock(LOCKMODE mode)
{ UT_ASSERT_EQ(mode, ShareLock); UT_ASSERT(!cold_cf_held); cold_cf_held = true; return true; }
bool
cluster_cf_lock_deadline_v1(LOCKMODE mode, uint64 deadline_ns pg_attribute_unused())
{
	return cluster_cf_lock(mode);
}
bool cluster_cf_held(LOCKMODE mode)
{ return mode == ExclusiveLock ? suspended_cf_exclusive : mode == ShareLock && cold_cf_held; }
bool cluster_cf_held_is_clusterwide(LOCKMODE mode)
{ return cluster_cf_held(mode); }
ClusterCfReleaseResult cluster_cf_unlock_confirmed(LOCKMODE mode)
{
	UT_ASSERT_EQ(mode, ShareLock); UT_ASSERT(cold_cf_held);
	cold_cf_releases++;
	if (cold_release_result == CLUSTER_CF_RELEASE_CONFIRMED) cold_cf_held = false;
	return cold_release_result;
}
ClusterControlRootResult cluster_control_root_read_wal_inputs_locked(const uint8 uuid[16],
	uint64 system_id, ControlRootImage *out, ControlFileData *common,
	ClusterControlRootFileToken *file_token)
{
	UT_ASSERT(cold_cf_held); UT_ASSERT_EQ(system_id, 9); UT_ASSERT_EQ(uuid[0], 1);
	cold_cf_reads++;
	memset(out, 0, sizeof(*out)); memset(common, 0, sizeof(*common));
	memset(file_token, 0, sizeof(*file_token));
	out->header.format_version = 3;
	for (unsigned n = 0; n < NODES; n++) {
		out->present[n] = true; out->records[n] = roots[n + 1];
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
ClusterControlRootResult cluster_wal_origin_inputs_read_locked(const ControlRootImage *root,
	uint32 node, ClusterWalOriginInputs *out)
{
	UT_ASSERT(cold_cf_held); UT_ASSERT(node < NODES); cold_origin_reads++;
	memset(out, 0, sizeof(*out));
	if (cold_metadata_error)
		ereport(ERROR, (errcode(ERRCODE_IO_ERROR), errmsg("fixture selected input read error")));
	if ((int)node == cold_bad_origin) return CLUSTER_CONTROL_ROOT_BAD_BODY_CRC;
	out->current.snapshot = root->records[node];
	out->has_pending = cold_pending_initializer;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

#ifndef TEST_RECOVERY_PLAN_PUBLISHED
static bool plan_snapshot_available = true;

bool
cluster_recovery_plan_snapshot(ClusterRecoveryPlan *out)
{
	if (!plan_snapshot_available)
		return false;
	*out = census;
	return true;
}

/* Non-composition tests supply a fixed census at this owner boundary. The
 * publication composition test executes the actual producer instead. */
void
cluster_recovery_plan_generate(uint32 dbstate, bool recovery_needed)
{
	UT_ASSERT_EQ(dbstate, census.dbstate_at_startup);
	UT_ASSERT_EQ(recovery_needed, census.local_recovery_needed);
}
#endif

bool
cluster_recovery_worker_pool_snapshot(ClusterRecoveryWorkerPool *out)
{
	if (pool_present)
		*out = pool;
	return pool_present;
}

/* Like the product check: a stream without a validated tail is unreadable. */
ClusterRecoveryStreamVerdict
cluster_recovery_worker_revalidate(uint16 thread_id)
{
	UT_ASSERT(thread_id > 1 && thread_id <= NODES);
	revalidate_calls[thread_id]++;
	return cluster_recovery_worker_root_anchor_valid(&roots[thread_id])
			   ? CLUSTER_RECOVERY_STREAM_OK
			   : CLUSTER_RECOVERY_STREAM_UNREADABLE;
}

bool
cluster_shared_fs_sentinel_has_participant(int node_id)
{
	return node_id >= 0 && node_id < NODES;
}

uint16
cluster_wal_thread_id(void)
{
	return 1;
}

uint64
GetSystemIdentifier(void)
{
	return 9;
}

/* ---- control roots ---- */
/* Actual profile-aware encoding/comparison, not a permissive identity double. */
#include "test_cluster_recovery_duty_compare.inc"

ClusterControlRootResult
cluster_control_root_lookup_owner_by_node_runtime(int32 old_node_id,
												  ClusterControlRootIdentity *out_identity,
												  ClusterControlRootSnapshot *out_snapshot,
												  ClusterControlRootReadToken *out_token)
{
	UT_ASSERT(old_node_id >= 1 && old_node_id < NODES);
	*out_snapshot = roots[old_node_id + 1];
	*out_identity = out_snapshot->identity;
	*out_token = tokens[old_node_id + 1];
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
suspended_original_canonical_gate(void)
{
	bool auxiliary = false;

#include "test_cluster_merge_barrier_cf_gate.inc"
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_control_root_v3_read_thread_locked(const ClusterControlRootIdentity *self,
	ControlRootImage *root, ControlFileData *native, ClusterControlRootFileToken *file)
{
	uint16 tid = self->origin_thread_id;

	UT_ASSERT(suspended_cf_exclusive);
	UT_ASSERT(suspended_read_watch != NULL && suspended_read_watch->count == 0);
	UT_ASSERT_EQ(memcmp(self, &roots[tid].identity, sizeof(*self)), 0);
	suspended_locked_reads++;
	memset(root, 0, sizeof(*root));
	memset(native, 0, sizeof(*native));
	memset(file, 0, sizeof(*file));
	root->records[tid - 1] = roots[tid];
	root->present[tid - 1] = true;
	root->record_crc32c[tid - 1] = tokens[tid].record_crc32c;
	root->header.file_txn_seq = tokens[tid].file_txn_seq;
	native->checkPointCopy.redo = redo[tid];
#ifdef TEST_MERGE_DEADLINE
	if (deadline_source_hook != NULL)
		deadline_source_hook();
#endif
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_control_root_read_canonical(uint16 origin_thread_id,
									const ClusterControlRootIdentity *expected_identity,
									ClusterControlRootReadMode mode,
									ClusterControlRootSnapshot *out_snapshot,
									ClusterControlRootReadToken *out_token)
{
	if (suspended_original_canonical_gate() != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	UT_ASSERT(origin_thread_id > 1 && origin_thread_id <= NODES);
	UT_ASSERT_EQ(mode, CLUSTER_CONTROL_ROOT_READ_STRONG);
	UT_ASSERT_EQ(
		memcmp(expected_identity, &roots[origin_thread_id].identity, sizeof(*expected_identity)),
		0);
	event("read:%u;", (unsigned)origin_thread_id);
	*out_snapshot = roots[origin_thread_id];
	out_snapshot->root_flags &= ~readback_cleared[origin_thread_id];
	*out_token = tokens[origin_thread_id];
	if (origin_thread_id == handoff_changed_record)
		out_snapshot->root_publish_seq++;
	if (origin_thread_id == handoff_moving_file)
		out_token->file_txn_seq++;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* Budget propagation is exercised with actual ROOT/CF in the Startup test.
 * These legacy tests keep their original metadata and deadline boundaries. */
ClusterControlRootResult
cluster_control_root_lookup_owner_deadline_v1(int32 node, ClusterControlRootIdentity *identity,
											  ClusterControlRootSnapshot *snapshot,
											  ClusterControlRootReadToken *token,
											  uint64 deadline_ns pg_attribute_unused())
{
	return cluster_control_root_lookup_owner_by_node_runtime(node, identity, snapshot, token);
}
ClusterControlRootResult
cluster_control_root_v3_read_canonical_deadline_v1(uint16 thread,
												   const ClusterControlRootIdentity *expected,
												   ClusterControlRootSnapshot *snapshot,
												   ClusterControlRootReadToken *token,
												   uint64 deadline_ns pg_attribute_unused())
{
	if (suspended_read_watch != NULL)
		UT_ASSERT_EQ(suspended_read_watch->count, 0);
	return cluster_control_root_read_canonical(thread, expected, CLUSTER_CONTROL_ROOT_READ_STRONG,
											   snapshot, token);
}

/* The source proof needs a sealed, tail-validated generation. */
ClusterControlRootResult
cluster_control_root_recovery_source_v1(const ClusterControlRootSnapshot *expected,
										const ClusterControlRootReadToken *token,
										ClusterWalSourceRef *out, XLogRecPtr *native_redo)
{
	uint16 tid = expected->identity.origin_thread_id;

	if (suspended_original_canonical_gate() != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	UT_ASSERT(tid > 1 && tid <= NODES);
#ifdef TEST_MERGE_DEADLINE
	if (deadline_source_hook != NULL)
		deadline_source_hook();
#endif
	source_calls[tid]++;
	memset(out, 0, sizeof(*out));
	*native_redo = InvalidXLogRecPtr;
	if (expected->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
		|| (expected->root_flags & CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID) == 0
		|| memcmp(expected, &roots[tid], sizeof(*expected)) != 0
		|| memcmp(token, &tokens[tid], sizeof(*token)) != 0)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	out->claim.identity = expected->identity;
	out->timeline = expected->checkpoint_tli;
	*native_redo = redo[tid];
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
ClusterControlRootResult
cluster_control_root_recovery_source_deadline_v1(const ClusterControlRootSnapshot *expected,
												 const ClusterControlRootReadToken *token,
												 ClusterWalSourceRef *out, XLogRecPtr *native_redo,
												 uint64 deadline_ns pg_attribute_unused())
{
	return cluster_control_root_recovery_source_v1(expected, token, out, native_redo);
}

static uint16
fence_thread(const void *object, const char *base)
{
	ptrdiff_t index = (const char *)object - base;

	UT_ASSERT(index > 1 && index <= NODES);
	return (uint16)index;
}

/* A publisher sees exactly the origin's admitted evidence and the root it
 * expects (compare-and-swap on the full read token). */
static uint16
seal_request_check(const ClusterRecoverySerialRequest *request)
{
	uint16 tid = request->duty.origin_thread_id;

	UT_ASSERT(tid > 1 && tid <= NODES);
	UT_ASSERT_EQ(request->mode, CLUSTER_RECOVERY_SERIAL_INPUT_SEAL);
	UT_ASSERT_EQ(memcmp(&request->duty, &roots[tid].identity, sizeof(request->duty)), 0);
	UT_ASSERT(request->formation == (void *)&formation_obj[tid]);
	UT_ASSERT(request->fence_need_set == (void *)&needs_obj[tid]);
	UT_ASSERT(request->fence_admission_set == (void *)&admissions_obj[tid]);
	UT_ASSERT(request->acquire_timeout_ms >= 1 && request->acquire_timeout_ms <= 600000);
	UT_ASSERT(request->release_timeout_ms >= 1 && request->release_timeout_ms <= 600000);
	return tid;
}

static void
root_publish(uint16 tid)
{
	roots[tid].root_publish_seq++;
	tokens[tid].root_publish_seq = roots[tid].root_publish_seq;
	tokens[tid].lifecycle = roots[tid].lifecycle;
	tokens[tid].root_flags = roots[tid].root_flags;
	if (continuous_root_file_version) {
		for (uint16 i = 2; i <= NODES; i++)
			tokens[i].file_txn_seq++;
	} else
		tokens[tid].file_txn_seq++;
}

ClusterControlRootResult
cluster_control_root_v3_failure_open_publish(const ClusterRecoverySerialRequest *request,
											 ClusterControlRootSnapshot *out,
											 ClusterControlRootReadToken *out_token)
{
	uint16 tid = seal_request_check(request);

	open_calls[tid]++;
	event("open:%u;", (unsigned)tid);
	memset(out, 0, sizeof(*out));
	memset(out_token, 0, sizeof(*out_token));
	if (open_result[tid] != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return open_result[tid];
	if (memcmp(&request->expected_root_token, &tokens[tid], sizeof(tokens[tid])) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	if (roots[tid].lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (recover_on_open[tid] != 0) {
		uint16 other = recover_on_open[tid];

		roots[other].lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE;
		root_publish(other);
	}
	roots[tid].lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED;
	roots[tid].root_flags
		= (roots[tid].root_flags & CLUSTER_CONTROL_ROOT_FLAG_FPW_WAS_OFF) | SEAL_FLAGS;
	roots[tid].tail_tli = 0;
	roots[tid].validated_tail_lsn_exclusive = 0;
	root_publish(tid);
	*out = roots[tid];
	*out_token = tokens[tid];
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_control_root_v3_failure_tail_publish(const ClusterRecoverySerialRequest *request,
											 ClusterControlRootSnapshot *out,
											 ClusterControlRootReadToken *out_token)
{
	uint16 tid = seal_request_check(request);

	tail_calls[tid]++;
	event("tail:%u;", (unsigned)tid);
	memset(out, 0, sizeof(*out));
	memset(out_token, 0, sizeof(*out_token));
	if (tail_result[tid] != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return tail_result[tid];
	if (memcmp(&request->expected_root_token, &tokens[tid], sizeof(tokens[tid])) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	if (roots[tid].lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
		|| (roots[tid].root_flags & ~CLUSTER_CONTROL_ROOT_FLAG_FPW_WAS_OFF) != SEAL_FLAGS)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	roots[tid].root_flags |= TAIL_FLAGS;
	roots[tid].tail_tli = roots[tid].checkpoint_tli;
	roots[tid].validated_tail_lsn_exclusive = tail_end[tid];
	root_publish(tid);
	*out = roots[tid];
	*out_token = tokens[tid];
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* Physical metadata leaves for the explicit cold caller. No pending CF is
 * modeled here; the Startup fixture links that path to actual CF/owner. */
ClusterControlRootResult
cluster_control_root_v3_failure_open_deadline_v1(const ClusterRecoverySerialRequest *request,
												 ClusterControlRootSnapshot *out,
												 ClusterControlRootReadToken *token,
												 uint64 deadline_ns)
{
	(void)deadline_ns;
	return cluster_control_root_v3_failure_open_publish(request, out, token);
}
ClusterControlRootResult
cluster_control_root_v3_failure_tail_deadline_v1(const ClusterRecoverySerialRequest *request,
												 ClusterControlRootSnapshot *out,
												 ClusterControlRootReadToken *token,
												 uint64 deadline_ns)
{
	(void)deadline_ns;
	return cluster_control_root_v3_failure_tail_publish(request, out, token);
}

/* ---- external write exclusion ---- */
static PgracExternalFenceNeedSetResult cold_need_result = PGRAC_EXTERNAL_FENCE_NEED_SET_OK;
static const char *cold_need_predicate = "NONE";

const char *
cluster_external_fence_need_set_last_predicate(void)
{
	return cold_need_predicate;
}

ClusterFormationWitnessResult
cluster_formation_witness_build_wait(uint16 origin_thread, bool opening_new_duty,
									 int timeout_ms pg_attribute_unused(),
									 ClusterFormationWitnessV1 **out)
{
	UT_ASSERT(origin_thread > 1 && origin_thread <= NODES);
	UT_ASSERT(!opening_new_duty);
	online_formations_built++;
	formations_built++;
	event("formation:%u;", (unsigned)origin_thread);
	*out = (ClusterFormationWitnessV1 *)&formation_obj[origin_thread];
	return CLUSTER_FORMATION_WITNESS_READY;
}

ClusterFormationWitnessResult
cluster_formation_witness_build_recovery_control_wait(uint16 origin_thread,
													int timeout_ms pg_attribute_unused(),
													ClusterFormationWitnessV1 **out)
{
	UT_ASSERT(cluster_shared_config);
	deadline_formation_budget[origin_thread] = timeout_ms;
	UT_ASSERT(origin_thread > 1 && origin_thread <= NODES);
	cold_formations_built++;
	formations_built++;
	event("formation:%u;", (unsigned)origin_thread);
	*out = (ClusterFormationWitnessV1 *)&formation_obj[origin_thread];
	return CLUSTER_FORMATION_WITNESS_READY;
}

void
cluster_formation_witness_destroy(ClusterFormationWitnessV1 **witness)
{
	if (*witness != NULL)
		formations_destroyed++;
	*witness = NULL;
}

ClusterFormationWitnessResult
cluster_formation_witness_revalidate_nowait(const ClusterFormationWitnessV1 *witness)
{
	return fence_current[fence_thread(witness, formation_obj)] ? CLUSTER_FORMATION_WITNESS_READY
															   : CLUSTER_FORMATION_WITNESS_UNSTABLE;
}

PgracExternalFenceNeedSetResult
cluster_external_fence_need_set_build(const ClusterRecoveryDutyKey *duty,
									  const ClusterFormationWitnessV1 *formation,
									  PgracExternalFenceNeedSetV1 **out)
{
	uint16 tid = fence_thread(formation, formation_obj);

	UT_ASSERT_EQ(duty->origin_thread_id, tid);
	online_needs_built++;
	event("needs:%u;", (unsigned)tid);
	*out = (PgracExternalFenceNeedSetV1 *)&needs_obj[tid];
	return PGRAC_EXTERNAL_FENCE_NEED_SET_OK;
}

PgracExternalFenceNeedSetResult
cluster_external_fence_need_set_build_cold(const ClusterRecoveryDutyKey *duty,
										   const ClusterFormationWitnessV1 *formation,
										   PgracExternalFenceNeedSetV1 **out)
{
	uint16 tid = fence_thread(formation, formation_obj);

	UT_ASSERT(cluster_shared_config);
	UT_ASSERT_EQ(duty->origin_thread_id, tid);
	cold_needs_built++;
	event("needs:%u;", (unsigned)tid);
	if (cold_need_result != PGRAC_EXTERNAL_FENCE_NEED_SET_OK)
		return cold_need_result;
	*out = (PgracExternalFenceNeedSetV1 *)&needs_obj[tid];
	return PGRAC_EXTERNAL_FENCE_NEED_SET_OK;
}

void
cluster_external_fence_need_set_release(PgracExternalFenceNeedSetV1 **set)
{
	*set = NULL;
}

bool
cluster_external_fence_need_set_revalidate_nowait(const PgracExternalFenceNeedSetV1 *needs,
												  const ClusterFormationWitnessV1 *formation,
												  PgracExternalFenceDenyReason *reason)
{
	uint16 tid = fence_thread(needs, needs_obj);

	UT_ASSERT_EQ(fence_thread(formation, formation_obj), tid);
	*reason
		= fence_current[tid] ? PGRAC_EXTERNAL_FENCE_DENY_NONE : PGRAC_EXTERNAL_FENCE_DENY_TIMEOUT;
	return fence_current[tid];
}

PgracExternalFenceVerdict
cluster_external_fence_admit_set_wait(const PgracExternalFenceNeedSetV1 *needs,
									  const ClusterFormationWitnessV1 *formation,
									  int timeout_ms pg_attribute_unused(),
									  PgracExternalFenceAdmissionSetV1 **out)
{
	uint16 tid = fence_thread(needs, needs_obj);

	UT_ASSERT_EQ(fence_thread(formation, formation_obj), tid);
	event("admit:%u;", (unsigned)tid);
	deadline_admission_budget[tid] = timeout_ms;
	*out = (PgracExternalFenceAdmissionSetV1 *)&admissions_obj[tid];
	return PGRAC_EXTERNAL_FENCE_WRITE_EXCLUDED;
}

bool
cluster_external_fence_revalidate_set_nowait(const PgracExternalFenceAdmissionSetV1 *admissions,
											 const PgracExternalFenceNeedSetV1 *needs,
											 const ClusterFormationWitnessV1 *formation,
											 PgracExternalFenceDenyReason *reason)
{
	uint16 tid = fence_thread(admissions, admissions_obj);

	UT_ASSERT_EQ(fence_thread(needs, needs_obj), tid);
	UT_ASSERT_EQ(fence_thread(formation, formation_obj), tid);
	*reason
		= fence_current[tid] ? PGRAC_EXTERNAL_FENCE_DENY_NONE : PGRAC_EXTERNAL_FENCE_DENY_TIMEOUT;
	return fence_current[tid];
}

PgracExternalFenceDenyReason
cluster_external_fence_last_deny_reason(void)
{
	return PGRAC_EXTERNAL_FENCE_DENY_NONE;
}

void
cluster_external_fence_admission_set_release(PgracExternalFenceAdmissionSetV1 **set)
{
	*set = NULL;
}

/* ---- serial set and retention pin, as held after acquisition ---- */
ClusterRecoverySerialRevalidateResult
cluster_recovery_serial_revalidate(ClusterRecoverySerialGuard *guard pg_attribute_unused())
{
	return CLUSTER_RECOVERY_SERIAL_CURRENT;
}

ClusterWalPinResult
cluster_wal_retention_pin_revalidate(ClusterWalRetentionPin *pin)
{
	UT_ASSERT(pin == (void *)&pin_obj);
	return CLUSTER_WAL_PIN_OK;
}

ClusterWalPinResult
cluster_wal_retention_pin_serial_suspended_current_v1(
	ClusterWalRetentionPin *pin, const ClusterRecoverySerialGuardSet *set)
{
	UT_ASSERT(pin == (void *)&pin_obj);
	UT_ASSERT_EQ(set->count, 0);
	for (uint16 i = 0; i < NODES - 1; i++)
		UT_ASSERT(!set->guards[i].held && !set->guards[i].release_uncertain);
	for (uint16 tid = 2; tid <= NODES; tid++)
		if (!fence_current[tid])
			return CLUSTER_WAL_PIN_STALE;
	return CLUSTER_WAL_PIN_OK;
}

static bool confirm_pin_drops_cf;

/* Retention is a service leaf in merge tests. Its actual pin mutation and
 * subsequent serial matching are exercised by test_cluster_wal_retention. */
ClusterWalPinResult
cluster_wal_retention_pin_confirm_delta_v1(ClusterWalRetentionPin *pin,
	const ClusterRecoverySerialGuardSet *set, const struct ClusterColdTypedV1 *typed,
	const ClusterRecoveryFencePlan *plan, uint64 episode,
	const struct ClusterControlRelmapRecoveryCreateV2 *confirmation)
{
	ClusterWalPinResult result = cluster_wal_retention_pin_serial_suspended_current_v1(pin, set);

	if (result != CLUSTER_WAL_PIN_OK)
		return result;
	for (uint16 i = 0; i < plan->origin_count; i++) {
		ClusterControlRootReadToken after;
		if (!cluster_control_relmap_recovery_create_confirmed_root_delta_v2(confirmation,
			typed, plan, episode, recovery_fence_effective_token(plan, i), &after)
			|| memcmp(&after, &tokens[plan->origins[i].origin_thread], sizeof(after)))
			return CLUSTER_WAL_PIN_STALE;
	}
	if (confirm_pin_drops_cf)
		suspended_cf_exclusive = false;
	return CLUSTER_WAL_PIN_OK;
}

#ifndef TEST_MERGE_CONFIRM_DELTA
/* Completion-only suite never creates a confirmation. */
bool
cluster_control_relmap_recovery_create_root_delta_v2(
	const struct ClusterControlRelmapRecoveryCreateV2 *c pg_attribute_unused(),
	const struct ClusterColdTypedV1 *typed pg_attribute_unused(),
	const ClusterRecoveryFencePlan *plan pg_attribute_unused(), uint64 episode pg_attribute_unused(),
	const ClusterControlRootReadToken *before pg_attribute_unused(),
	ClusterControlRootReadToken *after pg_attribute_unused())
{
	return false;
}

bool
cluster_control_relmap_recovery_create_confirmed_root_delta_v2(
	const struct ClusterControlRelmapRecoveryCreateV2 *c,
	const struct ClusterColdTypedV1 *typed, const ClusterRecoveryFencePlan *plan, uint64 episode,
	const ClusterControlRootReadToken *before, ClusterControlRootReadToken *after)
{
	return cluster_control_relmap_recovery_create_root_delta_v2(c, typed, plan, episode, before, after);
}
#endif

/* ---- the completion handoff (cold completion tests) ---- */
static ClusterThreadRecoveryAuthorityResultV1 authority_result[NODES + 1];
static bool patch_refused[NODES + 1];
static ClusterThreadRecoveryRootFinalizeResultV1 finalize_result[NODES + 1];
static ClusterWalPinResult pin_seal_result;
static ClusterRecoverySerialReleaseResult ir_release_result;
static ClusterWalrReleaseResult pin_release_result;
static bool pin_sealed;
static bool retained_pin_current = true;
static bool retained_pin_drop_after_check;

ClusterWalReadPinOwnerV1
cluster_wal_retention_pin_owner_v1(ClusterWalRetentionPin *pin)
{
	ClusterWalReadPinOwnerV1 owner = {0};
	if (pin == (void *)&pin_obj && pin_sealed && retained_pin_current) {
		owner.recovery_pin = pin;
		owner.recovery_generation = 1;
	}
	return owner;
}

ClusterWalReadPinOwnerV1
cluster_wal_retention_pin_handoff_v1(ClusterWalRetentionPin *pin)
{
	return cluster_wal_retention_pin_owner_v1(pin);
}

ClusterControlRootReadToken
cluster_wal_retention_pin_root_read_v1(ClusterWalRetentionPin *pin, uint16 thread_id)
{
	ClusterControlRootReadToken empty = {0};

	UT_ASSERT(pin == (void *)&pin_obj && pin_sealed);
	UT_ASSERT(thread_id > 1 && thread_id <= NODES);
	return retained_pin_current ? retained_root_tokens[thread_id] : empty;
}

ClusterWalPinResult
cluster_wal_retention_pin_adopt_root_readback_v1(
	ClusterWalRetentionPin *pin, const ClusterControlRootSnapshot *expected,
	const ClusterControlRootReadToken *expected_token,
	const ClusterControlRootSnapshot *observed, const ClusterControlRootReadToken *observed_token)
{
	uint16 tid = expected->identity.origin_thread_id;
	ClusterControlRootReadToken whole = retained_root_tokens[tid];

	UT_ASSERT(pin == (void *)&pin_obj && pin_sealed);
	UT_ASSERT(tid > 1 && tid <= NODES);
	whole.file_txn_seq = observed_token->file_txn_seq;
	if (!retained_pin_current || tid == handoff_adopt_refused
		|| memcmp(expected_token, &retained_root_tokens[tid], sizeof(*expected_token)) != 0
		|| memcmp(expected, observed, sizeof(*expected)) != 0
		|| memcmp(&whole, observed_token, sizeof(whole)) != 0)
		return CLUSTER_WAL_PIN_STALE;
	retained_root_tokens[tid] = *observed_token;
	return CLUSTER_WAL_PIN_OK;
}

bool
cluster_wal_read_pin_owner_current_v1(const ClusterWalReadPinOwnerV1 *owner)
{
	bool current = owner != NULL && owner->pin == NULL && owner->generation == 0
		&& owner->recovery_pin == (void *)&pin_obj && owner->recovery_generation == 1
		&& retained_pin_current;
	if (retained_pin_drop_after_check)
		retained_pin_current = false;
	return current;
}

static void
completion_reset(void)
{
	for (uint16 tid = 0; tid <= NODES; tid++) {
		authority_result[tid] = CLUSTER_THREAD_AUTHORITY_OK;
		patch_refused[tid] = false;
		finalize_result[tid] = CLUSTER_THREAD_ROOT_FINALIZE_OK;
	}
	pin_seal_result = CLUSTER_WAL_PIN_OK;
	ir_release_result = CLUSTER_RECOVERY_SERIAL_RELEASE_CONFIRMED;
	pin_release_result = CLUSTER_WALR_RELEASE_CONFIRMED;
	pin_sealed = false;
	retained_pin_current = true;
	retained_pin_drop_after_check = false;
	continuous_root_file_version = false;
	memset(retained_root_tokens, 0, sizeof(retained_root_tokens));
	handoff_changed_record = handoff_moving_file = handoff_adopt_refused = 0;
}

ClusterThreadRecoveryAuthorityResultV1
cluster_thread_recovery_authority_revalidate_nowait_v1(
	const ClusterThreadRecoveryAuthorityV1 *authority)
{
	return authority_result[authority->duty->origin_thread_id];
}

/* As the real builder: only under the held serial guard, only for the
 * root's whole validated cut. */
bool
cluster_thread_recovery_root_complete_patch_build_v1(
	const ClusterThreadRecoveryAuthorityV1 *authority, XLogRecPtr recovered_through,
	ClusterControlRootPatch *out_patch)
{
	uint16 tid = authority->duty->origin_thread_id;

	event("patch:%u;", (unsigned)tid);
	memset(out_patch, 0, sizeof(*out_patch));
	if (patch_refused[tid] || !authority->serial_guard->held
		|| recovered_through != authority->root_snapshot->validated_tail_lsn_exclusive)
		return false;
	out_patch->mask
		= CLUSTER_CONTROL_ROOT_PATCH_LIFECYCLE | CLUSTER_CONTROL_ROOT_PATCH_RECOVERY_PROGRESS;
	out_patch->expected_lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED;
	out_patch->desired.lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE;
	out_patch->desired.recovered_through_lsn_exclusive = recovered_through;
	return true;
}

bool
cluster_wal_retention_pin_sealed_current_v1(ClusterWalRetentionPin *pin)
{
	return pin == (ClusterWalRetentionPin *)&pin_obj && pin_sealed
		   && ir_release_result == CLUSTER_RECOVERY_SERIAL_RELEASE_CONFIRMED;
}

ClusterWalPinResult
cluster_wal_retention_pin_seal_for_root_publish(ClusterWalRetentionPin *pin)
{
	UT_ASSERT(pin == (void *)&pin_obj);
	event("seal-pin;");
	pin_sealed = pin_seal_result == CLUSTER_WAL_PIN_OK;
	return pin_seal_result;
}

ClusterRecoverySerialReleaseResult
cluster_recovery_serial_release_set(ClusterRecoverySerialGuardSet *set)
{
	event("release-ir;");
	if (ir_release_result != CLUSTER_RECOVERY_SERIAL_RELEASE_CONFIRMED) {
		for (uint16 i = 0; i < set->count; i++)
			set->guards[i].release_uncertain = true;
		return ir_release_result;
	}
	memset(set->guards, 0, sizeof(set->guards));
	set->count = 0;
	return ir_release_result;
}

/* Only after confirmed IR release, through the sealed pin. */
ClusterThreadRecoveryRootFinalizeResultV1
cluster_thread_recovery_root_finalize_after_ir_v1(const ClusterThreadRecoveryAuthorityV1 *authority,
												  const ClusterControlRootPatch *patch,
												  ClusterControlRootSnapshot *out_snapshot)
{
	uint16 tid = authority->duty->origin_thread_id;
	ClusterThreadRecoveryRootFinalizeResultV1 result = finalize_result[tid];

	event("finalize:%u;", (unsigned)tid);
	UT_ASSERT(!authority->serial_guard->held && !authority->serial_guard->release_uncertain);
	UT_ASSERT(pin_sealed);
	UT_ASSERT(authority->retention_pin == (void *)&pin_obj);
	UT_ASSERT_EQ(patch->desired.recovered_through_lsn_exclusive,
				 roots[tid].validated_tail_lsn_exclusive);
	memset(out_snapshot, 0, sizeof(*out_snapshot));
	if (result == CLUSTER_THREAD_ROOT_FINALIZE_OK) {
		roots[tid].lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE;
		root_publish(tid);
	}
	if (result == CLUSTER_THREAD_ROOT_FINALIZE_OK
		|| result == CLUSTER_THREAD_ROOT_FINALIZE_ALREADY_COMPLETE) {
		*out_snapshot = roots[tid];
		retained_root_tokens[tid] = tokens[tid];
	}
	return result;
}

ClusterWalrReleaseResult
cluster_wal_retention_pin_release(ClusterWalRetentionPin **pin)
{
	UT_ASSERT(*pin == (void *)&pin_obj);
	event("release-pin;");
	if (pin_release_result == CLUSTER_WALR_RELEASE_CONFIRMED)
		*pin = NULL;
	return pin_release_result;
}

/* ---- linked but never reached by these tests ---- */
#define UNREACHED() abort()

int
scn_recovery_cmp(SCN a pg_attribute_unused(), XLogRecPtr a_lsn pg_attribute_unused(),
				 NodeId a_node pg_attribute_unused(), SCN b pg_attribute_unused(),
				 XLogRecPtr b_lsn pg_attribute_unused(), NodeId b_node pg_attribute_unused())
{
	UNREACHED();
}

ClusterRecoverySerialAcquireResult
cluster_recovery_serial_acquire_set(
	const ClusterRecoverySerialRequest *requests pg_attribute_unused(),
	uint16 count pg_attribute_unused(), int overall_acquire_timeout_ms pg_attribute_unused(),
	ClusterRecoverySerialGuardSet *set pg_attribute_unused(),
	uint16 *failed_index pg_attribute_unused())
{
	if (deadline_serial_leaf) {
		deadline_ir_budget = overall_acquire_timeout_ms;
		deadline_ir_release_budget = requests[0].release_timeout_ms;
		memset(set, 0, sizeof(*set));
		set->count = count;
		set->release_timeout_ms = requests[0].release_timeout_ms;
		for (uint16 i = 0; i < count; i++) {
			static uint64 next_grant;

			UT_ASSERT_EQ(requests[i].acquire_timeout_ms, overall_acquire_timeout_ms);
			set->guards[i].held = true;
			set->guards[i].mode = requests[i].mode;
			set->guards[i].duty = requests[i].duty;
			set->guards[i].root_read_token = requests[i].expected_root_token;
			set->guards[i].formation = requests[i].formation;
			set->guards[i].fence_need_set = requests[i].fence_need_set;
			set->guards[i].fence_admission_set = requests[i].fence_admission_set;
			set->guards[i].lock_request.request_id = ++next_grant;
		}
		*failed_index = CLUSTER_RECOVERY_SERIAL_SET_FAILED_NONE;
		if (suspended_ir_grant_hook != NULL)
			suspended_ir_grant_hook();
		return CLUSTER_RECOVERY_SERIAL_GRANTED;
	}
	UNREACHED();
}

ClusterRecoverySerialAcquireResult
cluster_recovery_serial_acquire_set_deadline_v1(const ClusterRecoverySerialRequest *requests,
												uint16 count, int overall_acquire_timeout_ms,
												ClusterRecoverySerialGuardSet *set,
												uint16 *failed_index,
												uint64 deadline_ns pg_attribute_unused())
{
	return cluster_recovery_serial_acquire_set(requests, count, overall_acquire_timeout_ms, set,
											   failed_index);
}

bool
cluster_thread_recovery_pin_request_build_v1(
	uint16 dead_tid pg_attribute_unused(), const ClusterRecoveryDutyKey *duty pg_attribute_unused(),
	const ClusterControlRootSnapshot *root_snapshot pg_attribute_unused(),
	const ClusterControlRootReadToken *root_token pg_attribute_unused(),
	const ClusterFormationWitnessV1 *formation pg_attribute_unused(),
	const PgracExternalFenceNeedSetV1 *fence_need_set pg_attribute_unused(),
	const PgracExternalFenceAdmissionSetV1 *fence_admission_set pg_attribute_unused(),
	ClusterWalRetentionInterval *interval pg_attribute_unused(),
	ClusterWalRetentionPinThreadRequest *out pg_attribute_unused())
{
	if (deadline_serial_leaf)
		return true;
	UNREACHED();
}

ClusterWalPinResult
cluster_wal_retention_pin_acquire(
	const ClusterWalRetentionPinThreadRequest *requests pg_attribute_unused(),
	uint16 nthreads pg_attribute_unused(), ClusterWalRetentionPin **out_pin pg_attribute_unused())
{
	if (deadline_serial_leaf) {
		*out_pin = (ClusterWalRetentionPin *)&pin_obj;
		return CLUSTER_WAL_PIN_OK;
	}
	UNREACHED();
}

ClusterWalPinResult
cluster_wal_retention_pin_acquire_inputs_v1(
	const ClusterWalRetentionPinThreadRequest *requests pg_attribute_unused(),
	uint16 nthreads pg_attribute_unused(), const uint16 *input_threads pg_attribute_unused(),
	uint16 ninput_threads pg_attribute_unused(), ClusterWalRetentionPin **out_pin pg_attribute_unused())
{
	UNREACHED();
}

ClusterWalPinResult
cluster_wal_retention_pin_acquire_deadline_v1(const ClusterWalRetentionPinThreadRequest *requests,
											  uint16 count, const uint16 *threads, uint16 nthreads,
											  ClusterWalRetentionPin **out,
											  uint64 deadline_ns pg_attribute_unused())
{
	return nthreads ? cluster_wal_retention_pin_acquire_inputs_v1(requests, count, threads,
																  nthreads, out)
					: cluster_wal_retention_pin_acquire(requests, count, out);
}

ClusterWalPinResult
cluster_wal_retention_pin_preflight_deadline_v1(ClusterWalRetentionPin *pin pg_attribute_unused(),
												uint64 deadline_ns pg_attribute_unused())
{
	UNREACHED();
}

ClusterWalPinResult
cluster_wal_retention_pin_bind_one(ClusterWalRetentionPin *pin pg_attribute_unused(),
								   ClusterRecoverySerialGuard *held_serial pg_attribute_unused())
{
	UNREACHED();
}

ClusterWalPinResult
cluster_wal_retention_pin_bind_set(ClusterWalRetentionPin *pin pg_attribute_unused(),
								   ClusterRecoverySerialGuardSet *held_set pg_attribute_unused())
{
	if (deadline_serial_leaf)
		return CLUSTER_WAL_PIN_OK;
	UNREACHED();
}

const ClusterICPeerStateShmem *
cluster_ic_tier1_peer_get(int32 peer_id pg_attribute_unused())
{
	UNREACHED();
}

void
HandleStartupProcInterrupts(void)
{
}

Latch *MyLatch;
void ResetLatch(Latch *latch) { (void)latch; }
int WaitLatch(Latch *latch, int wake_events, long timeout, uint32 wait_event_info)
{
	(void)latch; (void)wait_event_info;
	UT_ASSERT((wake_events & WL_EXIT_ON_PM_DEATH) != 0);
	UT_ASSERT(timeout > 0);
	UT_ASSERT_EQ(formations_built, 0);
	UT_ASSERT(!cold_cf_held);
	cold_input_waits++;
	if (cold_wait_hook != NULL) cold_wait_hook(); else UNREACHED();
	return WL_TIMEOUT;
}

int
BasicOpenFile(const char *fileName pg_attribute_unused(), int fileFlags pg_attribute_unused())
{
	UNREACHED();
}

int
OpenTransientFile(const char *fileName pg_attribute_unused(), int fileFlags pg_attribute_unused())
{
	UNREACHED();
}

int
CloseTransientFile(int fd pg_attribute_unused())
{
	UNREACHED();
}

void
fsync_fname(const char *fname pg_attribute_unused(), bool isdir pg_attribute_unused())
{
	UNREACHED();
}

int
pg_fsync(int fd pg_attribute_unused())
{
	UNREACHED();
}

int
MakePGDirectory(const char *directoryName pg_attribute_unused())
{
	UNREACHED();
}

XLogReaderState *
XLogReaderAllocate(int wal_segment_size_arg pg_attribute_unused(),
				   const char *waldir pg_attribute_unused(),
				   XLogReaderRoutine *routine pg_attribute_unused(),
				   void *private_data pg_attribute_unused())
{
	UNREACHED();
}

void
XLogReaderFree(XLogReaderState *state pg_attribute_unused())
{
	UNREACHED();
}

void
XLogBeginRead(XLogReaderState *state pg_attribute_unused(), XLogRecPtr RecPtr pg_attribute_unused())
{
	UNREACHED();
}

XLogRecPtr
XLogFindNextRecord(XLogReaderState *state pg_attribute_unused(),
				   XLogRecPtr RecPtr pg_attribute_unused())
{
	UNREACHED();
}

XLogRecord *
XLogReadRecord(XLogReaderState *state pg_attribute_unused(), char **errormsg pg_attribute_unused())
{
	UNREACHED();
}

#endif /* TEST_CLUSTER_RECOVERY_MERGE_SEAL_BOUNDARY_H */

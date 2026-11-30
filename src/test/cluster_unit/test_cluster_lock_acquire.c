/*-------------------------------------------------------------------------
 *
 * test_cluster_lock_acquire.c
 *	  Standalone unit tests for spec-2.20 7-step state machine internal
 *	  API(D13;descoped scope per v0.4)。
 *
 *	  T-7step-1..5 — internal API surface verify(no PG hot path
 *	  integration;spec-2.21 wire to lock.c 时 verify integration):
 *	    T-7step-1: 7 individual step API + top-level entry symbol
 *	               linkable + initial counter 0
 *	    T-7step-2: HC1 LMS fail-closed S1 entry — NULL req → INTERNAL;
 *	               cluster_lms_enabled=false → OK_NATIVE skip(legacy
 *	               path signal)
 *	    T-7step-3: S2/S3/S4/S5/S6/S7 NULL req → INTERNAL
 *	    T-7step-4: top-level cluster_lock_acquire_seven_step() NULL req
 *	               → S1 INTERNAL without S7 cleanup(pre-reservation fail)
 *	    T-7step-5: I1 monotonic forward transition contract — top-level
 *	               entry returns OK_NATIVE/PENDING honestly and only
 *	               post-reservation failures may run S7 cleanup
 *
 *	  Stubs:
 *	    - cluster_lms_is_ready / cluster_lms_enabled / cluster_lmd_is_ready
 *	      provide test-controlled state(default ready=true,enabled=true)
 *
 *	  Spec: spec-2.20-7step-state-machine-activation.md(v0.4 descoped)。
 *	  Cross-spec lesson inheritance: L94 / L104 / L107 / L124 (HC4 exact
 *	  predicate)。
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_lock_acquire.c
 *
 * NOTES
 *	  This is a pgrac-original file.  Standalone binary linking
 *	  cluster_lock_acquire.o + cluster_version.o only;all PG backend
 *	  symbols stubbed locally.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "cluster/cluster_advisory.h"
#include "cluster/cluster_cf_enqueue.h"
#include "cluster/cluster_content_trace.h"
#include "cluster/cluster_ges.h" /* GES_REJECT_REASON_* for U6 */
#include "cluster/cluster_lmd.h"
#include "cluster/cluster_lmd_wait_state.h"
#include "cluster/cluster_lock_acquire.h"
#include "cluster/cluster_ko.h"
#include "cluster/cluster_lock_owner.h"
#include "cluster/cluster_control_request.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_native_lock_probe.h" /* spec-5.3 same-lock-group helper */
#include "cluster/cluster_startup_phase.h"
#include "cluster/cluster_wal_retention.h"
#include "miscadmin.h"
#include "catalog/pg_class.h"
#include "access/htup_details.h"
#include "port/atomics.h"
#include "storage/lock.h"
#include "storage/proc.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/memutils.h"
#include "utils/syscache.h"

/* Drop PG's port.h printf override; unit_test.h uses stdlib printf. */
#ifdef vprintf
#undef vprintf
#endif
#ifdef printf
#undef printf
#endif
#ifdef fprintf
#undef fprintf
#endif

#include "unit_test.h"

/* PGRAC: bind the real registry used by the new owner; keep unrelated
 * transport and PG allocation explicit boundaries of this legacy suite.
 * Author: SqlRush <sqlrush@gmail.com> */
bool cluster_shared_config;
BackendType MyBackendType = B_BACKEND;
int cluster_ges_request_timeout_ms = 60000;
MemoryContext TopMemoryContext = (MemoryContext)1;
void *
MemoryContextAllocZero(MemoryContext context pg_attribute_unused(), Size size)
{
	return calloc(1, size);
}
void
pfree(void *ptr)
{
	free(ptr);
}
void
before_shmem_exit(pg_on_exit_callback function pg_attribute_unused(),
				  Datum arg pg_attribute_unused())
{}
void
cluster_lmon_wakeup(void)
{}
static LWLock *control_held_lock;
void *
ShmemInitStruct(const char *name pg_attribute_unused(), Size size, bool *found)
{
	*found = false;
	return calloc(1, size);
}
void
cluster_shmem_register_region(const ClusterShmemRegion *region pg_attribute_unused())
{}
int
LWLockNewTrancheId(void)
{
	return 201;
}
void
LWLockInitialize(LWLock *lock, int id)
{
	lock->tranche = id;
}
void
LWLockRegisterTranche(int id pg_attribute_unused(), const char *name pg_attribute_unused())
{}
bool
LWLockAcquire(LWLock *lock, LWLockMode mode pg_attribute_unused())
{
	Assert(control_held_lock == NULL);
	control_held_lock = lock;
	return true;
}
void
LWLockRelease(LWLock *lock)
{
	Assert(control_held_lock == lock);
	control_held_lock = NULL;
}
bool
cluster_grd_control_acquire_allowed(const ClusterResId *resid pg_attribute_unused(),
									LOCKMODE mode pg_attribute_unused())
{
	return true;
}
bool
cluster_grd_control_recovery_ready(const ClusterResId *resid pg_attribute_unused(),
								   LOCKMODE mode pg_attribute_unused())
{
	return false;
}
bool
cluster_grd_control_rebuild_frozen(uint64 epoch pg_attribute_unused(),
								   uint64 gen pg_attribute_unused())
{
	return false;
}
int
cluster_grd_retire_request_and_drain(const ClusterResId *resid pg_attribute_unused(),
									 const ClusterGrdHolderId *holder pg_attribute_unused(),
									 uint64 previous pg_attribute_unused(),
									 LOCKMODE mode pg_attribute_unused(),
									 ClusterGrdGrantIdentity *granted pg_attribute_unused(),
									 int max pg_attribute_unused())
{
	abort();
}
ClusterGesAcquireResult
cluster_ges_cf_request_poll(ClusterGesAcquireAttempt *attempt pg_attribute_unused(),
							const ClusterResId *resid pg_attribute_unused(),
							uint32 mode pg_attribute_unused(),
							const ClusterGrdHolderId *holder pg_attribute_unused(),
							ClusterGesHwGrant *grant pg_attribute_unused())
{
	abort();
}


/* ============================================================
 * PG runtime + cluster_lms / cluster_lmd / cluster_grd stubs.
 * ============================================================ */

void
elog_start(const char *f pg_attribute_unused(), int l pg_attribute_unused(),
		   const char *fn pg_attribute_unused())
{}

void
elog_finish(int e pg_attribute_unused(), const char *f pg_attribute_unused(), ...)
{}

void
ExceptionalCondition(const char *conditionName pg_attribute_unused(),
					 const char *fileName pg_attribute_unused(),
					 int lineNumber pg_attribute_unused())
{
	abort();
}

/*
 * spec-2.20 D13 stubs — control LMS/LMD ready state for HC1 test paths.
 *
 *	stub_lms_ready_for_test is INDEPENDENTLY controllable from
 *	cluster_lms_enabled GUC — caller-side gate走 cluster_lms_enabled
 *	first, then cluster_lms_is_ready() second (HC1 fail-closed)。
 */
volatile uint32 CritSectionCount;
bool cluster_trace_control_config;

bool cluster_lms_enabled = true;
bool cluster_lmd_enabled = true;
static bool stub_lms_ready_for_test = true;
static bool stub_authority_managed_for_test = false;
static bool stub_serving_ready_for_test = false;
static bool stub_serving_pending_for_test;
static int stub_admission_waits;
static int stub_admission_finish_after;
static bool stub_admission_becomes_ready;
static bool stub_admission_interrupt;
static int stub_reserve_calls;
static uint64 ko_sample_limit = UINT64_MAX;
static int ko_sample_calls;
static int ko_sample_reserve_count;

/* KO ownership is exercised in test_cluster_ko_stop. This suite observes
 * only the original S3 sampling boundary. */
uint64
cluster_ko_peer_fence_request_sample_v3(void)
{
	ko_sample_calls++;
	ko_sample_reserve_count = stub_reserve_calls;
	return ko_sample_limit;
}

bool
cluster_ko_peer_fence_fresh_grant_v3(const ClusterLockAcquireRequest *request pg_attribute_unused())
{
	return false;
}
static const ClusterLockAcquireRequest *stub_admission_request;
static bool stub_recovery_ready_for_test = false;
static int32 stub_master_node = -1;
static uint32 stub_local_release_result = GES_REJECT_REASON_NONE;

bool
cluster_lms_is_ready(void)
{
	return stub_lms_ready_for_test;
}

bool
cluster_authority_readiness_managed(void)
{
	return stub_authority_managed_for_test;
}

bool
cluster_serving_ready_is_current(void)
{
	return stub_serving_ready_for_test;
}

bool
cluster_serving_ready_check(bool *pending, const char **predicate)
{
	if (pending != NULL)
		*pending = stub_serving_pending_for_test;
	if (predicate != NULL)
		*predicate = stub_serving_pending_for_test ? "QUORUM_OBSERVATION_PENDING" : "TEST_LOST";
	return stub_serving_ready_for_test;
}

bool
cluster_recovery_authority_request_allowed(const ClusterResId *resid, LOCKMODE mode,
										   bool startup_process)
{
	return stub_recovery_ready_for_test && startup_process && resid != NULL
		   && ((resid->type == CLUSTER_CF_RESID_TYPE && mode == ShareLock)
			   || (resid->type == CLUSTER_WAL_RETENTION_RESID_TYPE && mode == ExclusiveLock));
}

bool
cluster_lmd_is_ready(void)
{
	return cluster_lmd_enabled;
}

void
cluster_lmd_cancel_wait_edge(void)
{}

/* spec-2.22 D7 — real wait edge mutators (no-op stubs in standalone test). */
void
cluster_lmd_cancel_wait_edge_real(const ClusterLmdVertex *waiter pg_attribute_unused())
{}

bool
cluster_lmd_submit_wait_edge_real(const ClusterLmdVertex *waiter pg_attribute_unused(),
								  const ClusterLmdVertex *blocker pg_attribute_unused(),
								  uint64 request_id pg_attribute_unused())
{
	return true;
}

/*
 * spec-5.8 D1d — per-proc wait-state stubs.  MyProc is NULL in this
 * standalone harness, so the S4/S5 wiring never invokes these;  the symbols
 * (and the PG_TRY error-stack globals the wiring introduces) only need to
 * resolve for the link.
 */
sigjmp_buf *PG_exception_stack = NULL;
ErrorContextCallback *error_context_stack = NULL;

void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	abort();
}

void
FlushErrorState(void)
{}

ClusterGesRedeclareResult
cluster_ges_redeclare_poll(ClusterGesRedeclareAttempt *attempt pg_attribute_unused(),
						   const ClusterResId *resid pg_attribute_unused(),
						   uint32 mode pg_attribute_unused(),
						   const ClusterGrdHolderId *holder pg_attribute_unused())
{
	return CLUSTER_GES_REDECLARE_CONFIRMED;
}

void
cluster_ges_reply_wait_delete(const GesReplyWaitKey *key pg_attribute_unused())
{}

static uint64 trace_wait_seq;
static unsigned trace_sets, trace_clears;
static bool trace_active, trace_throw;
static int trace_expect_send = -1;
static ClusterResId trace_resid;
static ClusterGrdHolderId trace_holder;
static int32 trace_mode, trace_current_mode;
static bool trace_convert;
static uint64 trace_request, trace_epoch, trace_sequence;

/* Diagnostic boundary only; these fixtures never create a queue or grant. */
void
cluster_content_trace_enqueue_wait_set(const ClusterResId *resid,
	const ClusterGrdHolderId *holder, int32 mode, int32 current_mode,
	bool convert, uint64 request, uint64 epoch, uint64 wait_seq)
{
	trace_sets++; trace_active = true; trace_resid = *resid; trace_holder = *holder;
	trace_mode = mode; trace_current_mode = current_mode; trace_convert = convert;
	trace_request = request; trace_epoch = epoch; trace_sequence = wait_seq;
}

void
cluster_content_trace_enqueue_wait_clear(void)
{
	trace_clears++; trace_active = false;
}

static unsigned trace_grants, trace_releases;
static int trace_expect_release = -1;
static ClusterResId trace_grant_resid;
static ClusterGrdHolderId trace_grant_holder;
static int32 trace_grant_mode;
void
cluster_content_trace_enqueue_granted(const ClusterResId *resid,
	const ClusterGrdHolderId *holder, int32 mode)
{
	trace_grants++; trace_grant_resid = *resid; trace_grant_holder = *holder; trace_grant_mode = mode;
}
void
cluster_content_trace_enqueue_releasing(const ClusterResId *resid,
	const ClusterGrdHolderId *holder)
{
	trace_releases++; trace_grant_resid = *resid; trace_grant_holder = *holder;
}

static void
trace_send_boundary(void)
{
	if (trace_expect_send >= 0)
		UT_ASSERT_EQ(trace_active, trace_expect_send != 0);
	if (trace_throw) {
		if (PG_exception_stack == NULL)
			abort();
		siglongjmp(*PG_exception_stack, 1);
	}
}

uint64
cluster_lmd_wait_state_publish(ClusterLmdProcWaitState *ws pg_attribute_unused(),
							   uint8 kind pg_attribute_unused(),
							   uint64 request_id pg_attribute_unused(),
							   uint64 cluster_epoch pg_attribute_unused(),
							   TransactionId xid pg_attribute_unused())
{
	return ++trace_wait_seq;
}

void
cluster_lmd_wait_state_clear(ClusterLmdProcWaitState *ws pg_attribute_unused())
{}

/* spec-5.16 — node-global request_id source (real impl in cluster_ges_reply_wait.o,
 * not linked here).  A monotonic local counter is enough for the standalone test. */
uint64
cluster_ges_reply_wait_next_request_id(void)
{
	static uint64 n = 0;

	return ++n;
}

/* spec-2.17 — sig_atomic_t cancel flag (cluster_signal.o not linked). */
#include <signal.h>
volatile sig_atomic_t cluster_ges_cancel_pending = 0;

/* spec-5.9 D3 — seven-step now consumes a per-proc cancel token (match logic
 * covered by test_cluster_cancel_token).  The fixture installs none, so the
 * seven-step top check sees "no cancel". */
bool
cluster_cancel_token_consume(void)
{
	return false;
}

/* PG-runtime xact stub — advisory locks have no xid. */
#include "access/xact.h"
TransactionId
GetTopTransactionIdIfAny(void)
{
	return InvalidTransactionId;
}

/*
 * spec-2.21 stubs — wire enough cluster_grd / cluster_ges / PG runtime
 * symbols for the standalone link surface.  All bodies return safe
 * defaults so T-7step-1..5 still exercise the API contracts.
 */
#include "cluster/cluster_ges.h"
#include "cluster/cluster_grd.h"

PGPROC *MyProc = NULL;
AuxProcType MyAuxProcType = NotAnAuxProcess;

int cluster_node_id = 0;
bool cluster_local_fast_path_enabled = true;

/* spec-5.5 D7 — cluster.advisory_lock_enabled gate GUC (default on).  The real
 * backend gets this from cluster_guc.o; the standalone fixture stubs it so the
 * inline cluster_lock_should_globalize() advisory branch is exercised. */
bool cluster_advisory_lock_enabled = true;

/* spec-6.14 D7 — cluster.shared_catalog gate GUC (default off).  The inline
 * cluster_lock_should_globalize() catalog branch reads it; default off keeps
 * the existing HC23/HC24/HC27 behaviour for all other tests. */
bool cluster_shared_catalog = false;

/* S3 forensics step 1 stubs — the timeout-source detail setter/reset live in
 * cluster_ges.o (not linked standalone); the seven-step reset and the S3
 * native-probe set-point are inert no-ops here. */
void
cluster_ges_timeout_detail_set(ClusterGesTimeoutSrc src pg_attribute_unused(),
							   int32 master_node pg_attribute_unused(),
							   long elapsed_ms pg_attribute_unused(),
							   int attempts pg_attribute_unused(),
							   int conflict_holders pg_attribute_unused(),
							   int timeout_ms pg_attribute_unused())
{}
void
cluster_ges_timeout_detail_reset(void)
{}

/* spec-5.5 D8 — UL counter stubs:  cluster_lock_release() bumps the session-
 * release counter, but this fixture links neither the advisory shmem region nor
 * cluster_advisory.o.  The real counter behaviour is covered by
 * test_cluster_advisory; here they are inert no-ops. */
void
cluster_advisory_counter_inc(ClusterAdvisoryCounter which pg_attribute_unused())
{}
uint64
cluster_advisory_counter_read(ClusterAdvisoryCounter which pg_attribute_unused())
{
	return 0;
}

int64
GetCurrentTimestamp(void)
{
	return 0;
}

/* Controlled enumeration feeds the real owner walker and native PGPROC. */
static uint64 stub_redeclare_epoch = 1;
static uint64 stub_redeclare_generation;
static LOCALLOCK stub_redeclare_locks[2];
static bool stub_redeclare_hash_available;
static int stub_redeclare_lock_count;
static int stub_redeclare_lock_cursor;
typedef enum RedeclareWalkDrift {
	REDECLARE_WALK_STABLE,
	REDECLARE_WALK_EPOCH_CHANGED,
	REDECLARE_WALK_GENERATION_CHANGED,
	REDECLARE_WALK_COUNT_CHANGED
} RedeclareWalkDrift;
static RedeclareWalkDrift stub_redeclare_drift;

uint64
cluster_epoch_get_current(void)
{
	return stub_redeclare_epoch;
}

bool cluster_enabled = false;

/* spec-4.6 D4 stubs — the freeze gate consults the shard phase (NORMAL
 * stub → gate never waits), so the latch / interrupt symbols are
 * link-only here. */
int cluster_grd_remaster_wait_ms = 200;
volatile sig_atomic_t InterruptPending = 0;
struct Latch;
struct Latch *MyLatch = NULL;

ClusterGrdShardPhase
cluster_grd_shard_phase(uint32 shard_id pg_attribute_unused())
{
	return GRD_SHARD_NORMAL;
}

void
cluster_grd_inc_stale_request_drop(void)
{}

int
WaitLatch(struct Latch *latch pg_attribute_unused(), int wakeEvents pg_attribute_unused(),
		  long timeout pg_attribute_unused(), uint32 wait_event_info pg_attribute_unused())
{
	if (stub_admission_request != NULL) {
		UT_ASSERT_EQ(stub_admission_request->request_id, 0);
		stub_admission_waits++;
		if (stub_admission_interrupt)
			InterruptPending = 1;
		else if (stub_admission_waits == stub_admission_finish_after) {
			stub_serving_pending_for_test = false;
			stub_serving_ready_for_test = stub_admission_becomes_ready;
		}
	}
	return 0;
}

void
ResetLatch(struct Latch *latch pg_attribute_unused())
{}

void
ProcessInterrupts(void)
{
	if (stub_admission_interrupt) {
		InterruptPending = 0;
		UT_ASSERT_NOT_NULL(PG_exception_stack);
		siglongjmp(*PG_exception_stack, 1);
	}
}

uint64
cluster_grd_redeclare_generation(void)
{
	return stub_redeclare_generation;
}

/* spec-4.6 L11/L14 stub:  redeclare-skip sticky probe.  Standalone
 * fixture arms nothing; never skip. */
bool
cluster_cr_injection_armed(const char *name pg_attribute_unused(), uint64 *out_param)
{
	if (out_param != NULL)
		*out_param = 0;
	return false;
}

uint32
cluster_ges_send_redeclare_and_wait(const struct ClusterResId *resid pg_attribute_unused(),
									uint32 lockmode pg_attribute_unused(),
									const struct ClusterGrdHolderId *nh pg_attribute_unused(),
									uint64 request_id pg_attribute_unused())
{
	return 0;
}

ClusterGrdEntryResult
cluster_grd_entry_rebind_or_insert_holder(const ClusterResId *resid pg_attribute_unused(),
										  const struct ClusterGrdHolderId *nh pg_attribute_unused(),
										  int32 src pg_attribute_unused(),
										  int lockmode pg_attribute_unused())
{
	return CLUSTER_GRD_ENTRY_OK;
}

uint32
cluster_ges_current_lock_group(const ClusterGrdHolderId *holder pg_attribute_unused())
{
	return 0; /* This fixture has no parallel group; GRD/GES tests cover it. */
}

ClusterGrdEntryResult
cluster_grd_entry_rebind_or_insert_holder_group(const ClusterResId *resid,
												const ClusterGrdHolderId *holder, int32 source,
												int mode, uint32 group pg_attribute_unused())
{
	return cluster_grd_entry_rebind_or_insert_holder(resid, holder, source, mode);
}


HTAB *
GetLockMethodLocalHash(void)
{
	/* The opaque hash token is only passed back to hash_seq_init below. */
	return stub_redeclare_hash_available ? (HTAB *)stub_redeclare_locks : NULL;
}

void
hash_seq_init(HASH_SEQ_STATUS *status pg_attribute_unused(), HTAB *hashp pg_attribute_unused())
{
	stub_redeclare_lock_cursor = 0;
}

void *
hash_seq_search(HASH_SEQ_STATUS *status pg_attribute_unused())
{
	if (stub_redeclare_lock_cursor < stub_redeclare_lock_count)
		return &stub_redeclare_locks[stub_redeclare_lock_cursor++];
	/* Change the observed cut after enumeration, before the real ACK write. */
	if (stub_redeclare_drift == REDECLARE_WALK_EPOCH_CHANGED)
		stub_redeclare_epoch++;
	else if (stub_redeclare_drift == REDECLARE_WALK_GENERATION_CHANGED)
		stub_redeclare_generation++;
	else if (stub_redeclare_drift == REDECLARE_WALK_COUNT_CHANGED)
		pg_atomic_fetch_add_u32(&MyProc->cluster_grd_registered_count, 1);
	stub_redeclare_drift = REDECLARE_WALK_STABLE;
	return NULL;
}

/* spec-2.25 D8 R10 stub audit — SearchSysCache1 / ReleaseSysCache pulled
 * in by cluster_relation_is_persistent_or_unlogged.  Standalone test does
 * not exercise the helper directly;  null-safe stubs satisfy link. */
static HeapTupleData temp_tuple;
static union {
	uint64 alignment;
	char data[MAXALIGN(SizeofHeapTupleHeader) + sizeof(FormData_pg_class)];
} temp_storage;
static Oid temp_oid;

HeapTuple
SearchSysCache1(int cache_id pg_attribute_unused(), Datum key1 pg_attribute_unused())
{
	if (temp_oid != InvalidOid && DatumGetObjectId(key1) == temp_oid) {
		Form_pg_class form;
		memset(&temp_storage, 0, sizeof(temp_storage));
		temp_tuple.t_data = (HeapTupleHeader)temp_storage.data;
		temp_tuple.t_data->t_hoff = MAXALIGN(SizeofHeapTupleHeader);
		form = (Form_pg_class)GETSTRUCT(&temp_tuple);
		form->relpersistence = RELPERSISTENCE_TEMP;
		return &temp_tuple;
	}
	return NULL;
}

void
ReleaseSysCache(HeapTuple tuple pg_attribute_unused())
{}

void
cluster_grd_resid_encode(const LOCKTAG *src pg_attribute_unused(), ClusterResId *dst)
{
	if (dst)
		memset(dst, 0, sizeof(*dst));
}

uint32
cluster_grd_shard_for_resource(const ClusterResId *resid pg_attribute_unused())
{
	return 0;
}

int32
cluster_grd_lookup_master(const ClusterResId *resid pg_attribute_unused())
{
	return stub_master_node;
}

int32
cluster_grd_lookup_master_gen(const ClusterResId *resid pg_attribute_unused(), uint64 *generation)
{
	*generation = 1;
	return stub_master_node;
}

/* spec-4.6a: the S4-reject diagnostic references the CSSD peer-state view;
 * fixture has no CSSD shmem — stub DEAD-free defaults. */
#include "cluster/cluster_cssd.h"
ClusterCssdPeerState
cluster_cssd_get_peer_state(int32 peer_id pg_attribute_unused())
{
	return CLUSTER_CSSD_PEER_ALIVE;
}
const char *
cluster_cssd_peer_state_to_string(ClusterCssdPeerState s pg_attribute_unused())
{
	return "alive";
}

/* spec-4.6a: the same diagnostic is the first ereport in this .o — swallow
 * elog machinery (mirror test_cluster_grd.c pattern). */
bool
errstart(int e pg_attribute_unused(), const char *d pg_attribute_unused())
{
	return false;
}
bool
errstart_cold(int e pg_attribute_unused(), const char *d pg_attribute_unused())
{
	return false;
}
void
errfinish(const char *f pg_attribute_unused(), int l pg_attribute_unused(),
		  const char *fn pg_attribute_unused())
{}
int
errmsg_internal(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}
int
errmsg(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}
int
errcode(int s pg_attribute_unused())
{
	return 0;
}

/* RF-ROOT P6 (L4/L5 diag refs): cluster_grd.o's join-fence/episode accessors
 * and the process-context symbols the fixture does not otherwise stub. */
bool IsUnderPostmaster = false;
int MyProcPid = 0;
#include "test_cluster_startup_interrupt_fixture.h"

bool
cluster_grd_join_remaster_in_progress(void)
{
	return false;
}

uint64
cluster_grd_recovery_episode_epoch_value(void)
{
	return 0;
}

/* spec-4.6 P0 regression harness — test-controlled S3/S4 outcomes.
 *	stub_reserve_result default NOT_READY keeps the legacy tests on the
 *	pre-reservation-fail path;  the S4 default-deny test flips it to OK
 *	so seven_step reaches S4 with a reservation created.
 *	stub_revalidate_calls counts S5 promote entry (revalidate is the
 *	mandatory first step of a real promote) — the default-deny test
 *	asserts it does NOT move when S4 rejects. */
static ClusterGrdEntryResult stub_reserve_result = CLUSTER_GRD_ENTRY_NOT_READY;
static int stub_revalidate_calls = 0;

ClusterGrdEntryResult
cluster_grd_try_reserve(const ClusterResId *resid pg_attribute_unused(),
						const ClusterGrdHolderId *holder pg_attribute_unused(),
						int mode pg_attribute_unused(), int32 self_node_id pg_attribute_unused(),
						bool *fast_path_out, uint64 *gen_snapshot_out)
{
	stub_reserve_calls++;
	if (fast_path_out)
		*fast_path_out = false;
	if (gen_snapshot_out)
		*gen_snapshot_out = 0;
	return stub_reserve_result;
}

static ClusterGrdEntryResult owner_promote_result = CLUSTER_GRD_ENTRY_NOT_FOUND;

ClusterGrdEntryResult
cluster_grd_revalidate_and_promote(const ClusterResId *resid pg_attribute_unused(),
								   const ClusterGrdHolderId *holder pg_attribute_unused(),
								   int32 self_node_id pg_attribute_unused(),
								   uint64 gen_snapshot pg_attribute_unused())
{
	stub_revalidate_calls++;
	return owner_promote_result;
}

ClusterGrdEntryResult
cluster_grd_release_holder_by_id(const ClusterResId *resid pg_attribute_unused(),
								 const ClusterGrdHolderId *holder pg_attribute_unused())
{
	return CLUSTER_GRD_ENTRY_NOT_FOUND;
}

ClusterGrdEntryResult
cluster_grd_cancel_reservation_by_id(const ClusterResId *resid pg_attribute_unused(),
									 const ClusterGrdHolderId *holder pg_attribute_unused())
{
	return CLUSTER_GRD_ENTRY_NOT_FOUND;
}

bool
cluster_lms_native_probe_required(const ClusterResId *resid pg_attribute_unused(),
								  LOCKMODE lockmode pg_attribute_unused())
{
	return false;
}

bool
cluster_lms_native_probe_wait_clear(const ClusterResId *resid pg_attribute_unused(),
									LOCKMODE lockmode pg_attribute_unused(),
									const ClusterGrdHolderId *requester pg_attribute_unused(),
									int timeout_ms pg_attribute_unused())
{
	return true;
}

/* spec-4.6 P0 regression harness — test-controlled GES reject reason
 * (GesRejectReason values; 0 = GRANT). */
static uint32 stub_ges_reject_reason = 0;
static int stub_ges_request_wait_calls;
static int stub_ges_request_nowait_wait_calls;
static int stub_ges_release_timeout_ms;
static uint32 stub_ges_release_wait_event;
static int stub_ges_convert_wait_calls;
static int stub_ges_convert_nowait_wait_calls;
static uint32 stub_convert_nowait_requested_mode;
static uint32 stub_convert_nowait_current_mode;
static uint64 stub_convert_nowait_old_request_id;

/* Remote HW evidence is exercised with real GES/GRD in test_cluster_hw_handoff.
 * This generic-lock fixture must never manufacture that authority. */
uint32
cluster_ges_send_hw_request_and_wait(const ClusterResId *resid pg_attribute_unused(),
									 const ClusterGrdHolderId *holder pg_attribute_unused(),
									 uint64 request_id pg_attribute_unused(),
									 int timeout_ms pg_attribute_unused(),
									 uint32 wait_event pg_attribute_unused(),
									 ClusterGesHwGrant *grant pg_attribute_unused())
{
	abort();
}

bool
cluster_ges_hw_grant_is_current(const ClusterGesHwGrant *grant pg_attribute_unused(),
								const ClusterResId *resid pg_attribute_unused(),
								const ClusterGrdHolderId *holder pg_attribute_unused(),
								uint64 request_id pg_attribute_unused())
{
	abort();
}

void
cluster_ges_hw_grant_abandon(ClusterGesHwGrant *grant pg_attribute_unused())
{
	abort();
}

ClusterGrdEntryResult
cluster_grd_promote_remote_grant_exact(const ClusterResId *resid pg_attribute_unused(),
									   const ClusterGrdHolderId *holder pg_attribute_unused())
{
	abort();
}

uint32
cluster_ges_send_native_request_and_wait(const ClusterResId *resid pg_attribute_unused(),
										 uint32 mode pg_attribute_unused(),
										 const ClusterGrdHolderId *holder pg_attribute_unused(),
										 uint64 request_id pg_attribute_unused(),
										 int timeout_ms pg_attribute_unused(),
										 uint32 wait_event pg_attribute_unused(), bool dontwait,
										 ClusterGesHwGrant *grant pg_attribute_unused())
{
	/* Mapping-only fixture; no retained authority is manufactured here. */
	trace_send_boundary();
	if (dontwait)
		stub_ges_request_nowait_wait_calls++;
	else
		stub_ges_request_wait_calls++;
	return stub_ges_reject_reason;
}

static bool owner_relation_grant_current;

bool
cluster_ges_relation_grant_is_current(const ClusterGesHwGrant *grant pg_attribute_unused(),
									  const ClusterResId *resid pg_attribute_unused(),
									  const ClusterGrdHolderId *holder pg_attribute_unused(),
									  uint64 request_id pg_attribute_unused(),
									  uint32 mode pg_attribute_unused(),
									  bool dontwait pg_attribute_unused())
{
	return owner_relation_grant_current;
}

uint32
cluster_ges_send_cf_request_and_wait(const ClusterResId *resid pg_attribute_unused(),
									 uint32 mode pg_attribute_unused(),
									 const ClusterGrdHolderId *holder pg_attribute_unused(),
									 uint64 request_id pg_attribute_unused(),
									 int timeout_ms pg_attribute_unused(),
									 uint32 wait_event pg_attribute_unused(),
									 ClusterGesHwGrant *grant pg_attribute_unused())
{
	/* Reject mapping only; the actual exchange is in test_cluster_hw_handoff. */
	return stub_ges_reject_reason;
}

bool
cluster_ges_cf_grant_is_current(const ClusterGesHwGrant *grant pg_attribute_unused(),
								const ClusterResId *resid pg_attribute_unused(),
								const ClusterGrdHolderId *holder pg_attribute_unused(),
								uint64 request_id pg_attribute_unused(),
								uint32 mode pg_attribute_unused())
{
	/* Census fixture controls the grant boundary, not its wire proof. */
	return owner_promote_result == CLUSTER_GRD_ENTRY_OK;
}

bool
cluster_ges_retained_grant_check(const ClusterGesHwGrant *grant, const ClusterResId *resid,
								 const ClusterGrdHolderId *holder, uint64 request_id, uint32 mode,
								 bool dontwait, bool *pending)
{
	*pending = false;
	if (resid->type == CLUSTER_CF_RESID_TYPE)
		return cluster_ges_cf_grant_is_current(grant, resid, holder, request_id, mode);
	if (resid->type == CLUSTER_HW_RESID_TYPE)
		return cluster_ges_hw_grant_is_current(grant, resid, holder, request_id);
	return cluster_ges_relation_grant_is_current(grant, resid, holder, request_id, mode, dontwait);
}

ClusterGrdEntryResult
cluster_grd_confirm_local_grant_exact(const ClusterResId *resid pg_attribute_unused(),
									  const ClusterGrdHolderId *holder pg_attribute_unused(),
									  LOCKMODE mode pg_attribute_unused())
{
	return owner_promote_result;
}

ClusterGrdEntryResult
cluster_grd_promote_remote_grant_mode_exact(const ClusterResId *resid pg_attribute_unused(),
											const ClusterGrdHolderId *holder pg_attribute_unused(),
											LOCKMODE mode pg_attribute_unused())
{
	abort();
}

bool
cluster_grd_holder_mode_by_id(const ClusterResId *resid pg_attribute_unused(),
							  const ClusterGrdHolderId *holder pg_attribute_unused(),
							  LOCKMODE *mode pg_attribute_unused())
{
	/* Pending S5 reentry uses real GRD in test_cluster_control_cf_poll. */
	abort();
}

bool
ConditionVariableCancelSleep(void)
{
	abort();
}

uint32
cluster_ges_send_request_and_wait(const struct ClusterResId *resid pg_attribute_unused(),
								  uint32 lockmode pg_attribute_unused(),
								  const struct ClusterGrdHolderId *holder pg_attribute_unused(),
								  uint64 request_id pg_attribute_unused(),
								  int timeout_ms pg_attribute_unused(),
								  uint32 wait_event pg_attribute_unused())
{
	trace_send_boundary();
	stub_ges_request_wait_calls++;
	return stub_ges_reject_reason;
}

/* spec-5.5 D5 — NOWAIT send stub:  shares stub_ges_reject_reason so a test can
 * drive GRANT (NONE) / conflict (LOCK_CONFLICT) / unreachable (TIMEOUT). */
uint32
cluster_ges_send_request_nowait_and_wait(
	const struct ClusterResId *resid pg_attribute_unused(), uint32 lockmode pg_attribute_unused(),
	const struct ClusterGrdHolderId *holder pg_attribute_unused(),
	uint64 request_id pg_attribute_unused(), int timeout_ms pg_attribute_unused(),
	uint32 wait_event pg_attribute_unused())
{
	trace_send_boundary();
	stub_ges_request_nowait_wait_calls++;
	return stub_ges_reject_reason;
}

uint32
cluster_ges_send_convert_nowait_and_wait(
	const struct ClusterResId *resid pg_attribute_unused(), uint32 requested_mode,
	uint32 current_mode, const struct ClusterGrdHolderId *holder pg_attribute_unused(),
	uint64 convert_request_id pg_attribute_unused(), uint64 old_request_id,
	int timeout_ms pg_attribute_unused(), uint32 wait_event pg_attribute_unused())
{
	trace_send_boundary();
	stub_ges_convert_nowait_wait_calls++;
	stub_convert_nowait_requested_mode = requested_mode;
	stub_convert_nowait_current_mode = current_mode;
	stub_convert_nowait_old_request_id = old_request_id;
	return stub_ges_reject_reason;
}

uint32
cluster_ges_send_release_and_wait(const struct ClusterResId *resid pg_attribute_unused(),
								  const struct ClusterGrdHolderId *holder pg_attribute_unused(),
								  uint64 request_id pg_attribute_unused(), int timeout_ms,
								  uint32 wait_event)
{
	if (trace_expect_release >= 0) UT_ASSERT_EQ(trace_releases, trace_expect_release);
	stub_ges_release_timeout_ms = timeout_ms;
	stub_ges_release_wait_event = wait_event;
	return 0;
}

/* spec-5.5 P0 — local-master release drain (no-op in the standalone fixture;
 * the real drain+wake is exercised by cluster_tap t/286). */
uint32
cluster_ges_release_and_drain_local(const struct ClusterResId *resid pg_attribute_unused(),
									const struct ClusterGrdHolderId *holder pg_attribute_unused())
{
	if (trace_expect_release >= 0) UT_ASSERT_EQ(trace_releases, trace_expect_release);
	return stub_local_release_result;
}

/* spec-5.3 — convert send + tm_convert_mode GUC (cluster_lock_acquire.c refs). */
int cluster_tm_convert_mode = 0; /* CLUSTER_TM_CONVERT_MODE_CONVERT */

uint32
cluster_ges_send_convert_and_wait(const struct ClusterResId *resid pg_attribute_unused(),
								  uint32 requested_mode pg_attribute_unused(),
								  uint32 current_mode pg_attribute_unused(),
								  const struct ClusterGrdHolderId *holder pg_attribute_unused(),
								  uint64 convert_request_id pg_attribute_unused(),
								  int timeout_ms pg_attribute_unused())
{
	trace_send_boundary();
	stub_ges_convert_wait_calls++;
	return stub_ges_reject_reason;
}


/* ============================================================
 * Test cases.
 * ============================================================ */

/*
 * T-7step-1: API symbol linkability + initial counter 0.
 */
UT_TEST(test_7step_api_surface_linkable_and_initial_counters_zero)
{
	UT_ASSERT_NOT_NULL((void *)cluster_lock_acquire_s1_entry);
	UT_ASSERT_NOT_NULL((void *)cluster_lock_acquire_s2_identity);
	UT_ASSERT_NOT_NULL((void *)cluster_lock_acquire_s3_partition_reservation);
	UT_ASSERT_NOT_NULL((void *)cluster_lock_acquire_s4_remote_request_wait);
	UT_ASSERT_NOT_NULL((void *)cluster_lock_acquire_s5_promote_holder);
	UT_ASSERT_NOT_NULL((void *)cluster_lock_acquire_s6_release);
	UT_ASSERT_NOT_NULL((void *)cluster_lock_acquire_s7_cleanup);
	UT_ASSERT_NOT_NULL((void *)cluster_lock_acquire_seven_step);

	/*
	 * Initial counters may be 0 OR > 0 across test runs(static init
	 * persistent;not reset between UT_TEST functions in same binary).
	 * Just verify accessor links + returns sensible value.
	 */
	UT_ASSERT_NOT_NULL((void *)cluster_lock_acquire_s1_entry_count);
	UT_ASSERT_NOT_NULL((void *)cluster_lock_acquire_s7_cleanup_count);
}

/*
 * T-7step-2: HC1 LMS fail-closed S1 entry behavior.
 *
 *	- NULL req → INTERNAL
 *	- cluster_lms_enabled=false → OK_NATIVE(legacy path signal)
 *	- cluster_lms_enabled=true + LMS not ready(stub返回 false)→
 *	  FAIL_LMS_UNAVAILABLE(HC4 exact predicate;53R80)
 */
UT_TEST(test_7step_s1_hc1_fail_closed)
{
	ClusterLockAcquireRequest req;
	uint64 pre = cluster_lock_acquire_s1_entry_count();

	/* NULL req → INTERNAL */
	UT_ASSERT_EQ((int)cluster_lock_acquire_s1_entry(NULL), (int)CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT_EQ(cluster_lock_acquire_s1_entry_count(), pre + 1);

	/* enabled=false → OK_NATIVE skip(legacy path)*/
	memset(&req, 0, sizeof(req));
	cluster_lms_enabled = false;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s1_entry(&req), (int)CLUSTER_LOCK_ACQUIRE_OK_NATIVE);

	/* enabled=true + LMS not ready → FAIL_LMS_UNAVAILABLE(HC1)*/
	cluster_lms_enabled = true;
	stub_lms_ready_for_test = false;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s1_entry(&req),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_LMS_UNAVAILABLE);

	/* enabled=true + LMS ready → OK_GRANTED(dispatch to S2)*/
	stub_lms_ready_for_test = true;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s1_entry(&req), (int)CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
}

UT_TEST(test_7step_s1_recovery_allowlist_and_no_native_fallback)
{
	ClusterLockAcquireRequest req;

	memset(&req, 0, sizeof(req));
	stub_authority_managed_for_test = true;
	stub_serving_ready_for_test = false;
	stub_recovery_ready_for_test = true;
	stub_lms_ready_for_test = false;
	cluster_lms_enabled = true;
	MyAuxProcType = StartupProcess;

	req.resid.type = CLUSTER_CF_RESID_TYPE;
	req.lockmode = ShareLock;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s1_entry(&req), (int)CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	req.lockmode = ExclusiveLock;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s1_entry(&req),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_LMS_UNAVAILABLE);

	req.resid.type = CLUSTER_WAL_RETENTION_RESID_TYPE;
	req.lockmode = ExclusiveLock;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s1_entry(&req), (int)CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	req.lockmode = ShareLock;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s1_entry(&req),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_LMS_UNAVAILABLE);

	req.resid.type = CLUSTER_IR_RESID_TYPE;
	req.lockmode = ExclusiveLock;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s1_entry(&req),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_LMS_UNAVAILABLE);
	MyAuxProcType = NotAnAuxProcess;
	req.resid.type = CLUSTER_CF_RESID_TYPE;
	req.lockmode = ShareLock;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s1_entry(&req),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_LMS_UNAVAILABLE);

	/* A managed formed boot has no cluster.lms_enabled=off native escape. */
	cluster_lms_enabled = false;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s1_entry(&req),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_LMS_UNAVAILABLE);

	cluster_lms_enabled = true;
	stub_serving_ready_for_test = true;
	stub_lms_ready_for_test = true;
	req.resid.type = CLUSTER_IR_RESID_TYPE;
	req.lockmode = ExclusiveLock;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s1_entry(&req), (int)CLUSTER_LOCK_ACQUIRE_OK_GRANTED);

	stub_authority_managed_for_test = false;
	stub_serving_ready_for_test = false;
	stub_recovery_ready_for_test = false;
	stub_lms_ready_for_test = true;
	MyAuxProcType = NotAnAuxProcess;
}

/*
 * T-7step-3: S2-S7 NULL req → INTERNAL.
 */
UT_TEST(test_7step_individual_steps_null_req_internal)
{
	UT_ASSERT_EQ((int)cluster_lock_acquire_s2_identity(NULL),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT_EQ((int)cluster_lock_acquire_s3_partition_reservation(NULL),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT_EQ((int)cluster_lock_acquire_s4_remote_request_wait(NULL),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT_EQ((int)cluster_lock_acquire_s5_promote_holder(NULL),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT_EQ((int)cluster_lock_acquire_s6_release(NULL),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT_EQ((int)cluster_lock_acquire_s7_cleanup(NULL),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
}

UT_TEST(test_s6_local_master_unconfirmed_release_fails_closed)
{
	ClusterLockAcquireRequest req;
	int32 saved_master = stub_master_node;
	uint32 saved_release_result = stub_local_release_result;

	memset(&req, 0, sizeof(req));
	stub_master_node = cluster_node_id;
	stub_local_release_result = GES_REJECT_REASON_TIMEOUT;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s6_release(&req),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	stub_master_node = -1;
	stub_local_release_result = GES_REJECT_REASON_NONE;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s6_release(&req),
				 (int)CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	stub_master_node = cluster_node_id + 1;
	req.timeout_ms = 4321;
	req.wait_event = UINT32_C(9876);
	stub_ges_release_timeout_ms = 0;
	stub_ges_release_wait_event = 0;
	UT_ASSERT_EQ((int)cluster_lock_acquire_s6_release(&req), (int)CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT_EQ(stub_ges_release_timeout_ms, 4321);
	UT_ASSERT_EQ(stub_ges_release_wait_event, UINT32_C(9876));
	stub_local_release_result = saved_release_result;
	stub_master_node = saved_master;
}

/*
 * T-7step-4: top-level cluster_lock_acquire_seven_step() NULL req → S1
 * FAIL_INTERNAL without S7 cleanup.  S1/S2 fail before reservation, so
 * top-level must not invoke S7 once S7 is wired to real cancel/release.
 */
UT_TEST(test_7step_top_level_null_req_s7_cleanup_invoked)
{
	uint64 pre_s7 = cluster_lock_acquire_s7_cleanup_count();
	ClusterLockAcquireResult r;

	r = cluster_lock_acquire_seven_step(NULL);
	UT_ASSERT_EQ((int)r, (int)CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT_EQ(cluster_lock_acquire_s7_cleanup_count(), pre_s7);
}

/*
 * T-7step-5: I1 monotonic forward transition — top-level entry with
 * normal req walks S1 → S2 → S3, then returns PENDING per descoped
 * scope.  It must not continue to S5 and pretend an ungranted lock is
 * OK_GRANTED.
 */
UT_TEST(test_7step_top_level_monotonic_forward_no_cleanup_on_success)
{
	ClusterLockAcquireRequest req;
	uint64 pre_s7 = cluster_lock_acquire_s7_cleanup_count();
	ClusterLockAcquireResult r;

	memset(&req, 0, sizeof(req));
	cluster_lms_enabled = true;
	r = cluster_lock_acquire_seven_step(&req);
	/*
	 * spec-2.21 update: stub cluster_grd_try_reserve returns NOT_READY,
	 * which S3 maps to FAIL_GRD_NOT_READY (pre-reservation fail,
	 * no S7 cleanup — F2 invariant).
	 */
	UT_ASSERT_EQ((int)r, (int)CLUSTER_LOCK_ACQUIRE_FAIL_GRD_NOT_READY);
	UT_ASSERT_EQ(cluster_lock_acquire_s7_cleanup_count(), pre_s7);

	cluster_lms_enabled = false;
	r = cluster_lock_acquire_seven_step(&req);
	UT_ASSERT_EQ((int)r, (int)CLUSTER_LOCK_ACQUIRE_OK_NATIVE);
	UT_ASSERT_EQ(cluster_lock_acquire_s7_cleanup_count(), pre_s7);
	cluster_lms_enabled = true;

	/*
	 * spec-5.5 D5 — S4 dontwait now sends a conditional GES REQUEST_NOWAIT
	 * instead of the spec-2.21 blanket FAIL_TIMEOUT short-circuit.  With the
	 * default GES stub returning GRANT (reject_reason 0), S4 reports
	 * NEED_PG_NATIVE_LOCK (the caller takes the PG-native lock — no S7 cleanup).
	 * The conflict (NOT_AVAIL) and unreachable (FAIL_TIMEOUT) mappings are
	 * exercised by test_ul_try_lock_nowait_s4_reject_mapping.
	 */
	req.dontwait = true;
	r = cluster_lock_acquire_s4_remote_request_wait(&req);
	UT_ASSERT_EQ((int)r, (int)CLUSTER_LOCK_ACQUIRE_NEED_PG_NATIVE_LOCK);
	UT_ASSERT_EQ(cluster_lock_acquire_s7_cleanup_count(), pre_s7);
}


/* ============================================================
 * spec-4.6 P0 regression (user review) — S4 master-side rejects must
 *	DEFAULT-DENY at the top-level dispatch.
 *
 *	The race t/250 G5 cannot cover:  the request passed the
 *	requester-side freeze gate and S3 created a reservation, and only
 *	the MASTER's reply says SHARD_FROZEN / stale generation.  The
 *	pre-fix allowlist (TIMEOUT/DEADLOCK/CANCEL/INTERNAL) let the two
 *	spec-4.6 FAIL codes fall through to S5 promote — the caller turned
 *	a master-side REJECT into a locally-granted holder (fail-open).
 *
 *	Asserts, for both new FAIL codes:  top-level returns the original
 *	failure, S7 cleanup runs (reservation cancelled), and S5 promote is
 *	NEVER entered (revalidate call count frozen).  Control leg:  a
 *	GRANT (reject = 0) still routes to NEED_PG_NATIVE_LOCK with no
 *	cleanup.
 * ============================================================ */
UT_TEST(test_7step_s4_master_reject_default_deny)
{
	ClusterLockAcquireRequest req;
	uint64 pre_s7;
	int pre_reval;
	ClusterLockAcquireResult r;

	cluster_lms_enabled = true;
	stub_reserve_result = CLUSTER_GRD_ENTRY_OK; /* S3 succeeds -> S4 reachable */

	/* (a) master says SHARD_FROZEN (GES_REJECT_REASON_SHARD_FROZEN=5). */
	memset(&req, 0, sizeof(req));
	stub_ges_reject_reason = 5;
	pre_s7 = cluster_lock_acquire_s7_cleanup_count();
	pre_reval = stub_revalidate_calls;
	r = cluster_lock_acquire_seven_step(&req);
	UT_ASSERT_EQ((int)r, (int)CLUSTER_LOCK_ACQUIRE_FAIL_SHARD_REMASTERING);
	UT_ASSERT_EQ(cluster_lock_acquire_s7_cleanup_count(), pre_s7 + 1);
	UT_ASSERT_EQ(stub_revalidate_calls, pre_reval); /* S5 never entered */

	/* (b) master says stale epoch (GES_REJECT_REASON_EPOCH_MISMATCH=3). */
	memset(&req, 0, sizeof(req));
	stub_ges_reject_reason = 3;
	pre_s7 = cluster_lock_acquire_s7_cleanup_count();
	pre_reval = stub_revalidate_calls;
	r = cluster_lock_acquire_seven_step(&req);
	UT_ASSERT_EQ((int)r, (int)CLUSTER_LOCK_ACQUIRE_FAIL_STALE_GENERATION);
	UT_ASSERT_EQ(cluster_lock_acquire_s7_cleanup_count(), pre_s7 + 1);
	UT_ASSERT_EQ(stub_revalidate_calls, pre_reval);

	/* (c) control:  GRANT still proceeds, no cleanup. */
	memset(&req, 0, sizeof(req));
	stub_ges_reject_reason = 0;
	pre_s7 = cluster_lock_acquire_s7_cleanup_count();
	r = cluster_lock_acquire_seven_step(&req);
	UT_ASSERT_EQ((int)r, (int)CLUSTER_LOCK_ACQUIRE_NEED_PG_NATIVE_LOCK);
	UT_ASSERT_EQ(cluster_lock_acquire_s7_cleanup_count(), pre_s7);

	/* Restore harness defaults for any later test. */
	stub_reserve_result = CLUSTER_GRD_ENTRY_NOT_READY;
	stub_ges_reject_reason = 0;
}


/* ============================================================
 * spec-2.26 T-7step-N..N+2 — LOCKTAG_TRANSACTION gate + 7-step routing.
 *
 *	T-7step-N    cluster_lock_should_globalize exact mode + node-id gate.
 *	T-7step-N+1  TRANSACTION path enters cluster path under valid
 *	             cluster_node_id (no S7 cleanup invoked on success
 *	             prefix; stub stack reaches FAIL_GRD_NOT_READY same
 *	             as base T-7step regression — verifies entry routing
 *	             reaches S3 reservation site without falling out at
 *	             S1/S2 invariants).
 *	T-7step-N+2  TRANSACTION release path accepts encoded identity.
 * ============================================================ */

UT_TEST(test_7step_transaction_should_globalize_gate)
{
	LOCKTAG tag;
	int saved_node = cluster_node_id;

	memset(&tag, 0, sizeof(tag));
	tag.locktag_field1 = 0x12345;
	tag.locktag_type = LOCKTAG_TRANSACTION;
	tag.locktag_lockmethodid = 1;

	cluster_node_id = 0;
	UT_ASSERT_EQ(cluster_lock_should_globalize(&tag, AccessShareLock, false), false);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&tag, RowShareLock, false), false);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&tag, RowExclusiveLock, false), false);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&tag, ShareUpdateExclusiveLock, false), false);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&tag, ShareLock, false), true);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&tag, ShareRowExclusiveLock, false), false);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&tag, ExclusiveLock, false), true);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&tag, AccessExclusiveLock, false), false);

	cluster_node_id = -1;
	UT_ASSERT_EQ(cluster_lock_should_globalize(&tag, ShareLock, false), false);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&tag, ExclusiveLock, false), false);

	cluster_node_id = CLUSTER_MAX_NODES;
	UT_ASSERT_EQ(cluster_lock_should_globalize(&tag, ShareLock, false), false);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&tag, ExclusiveLock, false), false);

	cluster_node_id = saved_node;
}

UT_TEST(test_7step_transaction_locktag_path_routes_through_cluster)
{
	ClusterLockAcquireRequest req;
	uint64 pre_s7 = cluster_lock_acquire_s7_cleanup_count();
	int saved_node = cluster_node_id;
	ClusterLockAcquireResult r;

	cluster_node_id = 0;
	memset(&req, 0, sizeof(req));
	req.locktag.locktag_field1 = 0x12345; /* xid */
	req.locktag.locktag_type = LOCKTAG_TRANSACTION;
	req.locktag.locktag_lockmethodid = 1;
	req.lockmode = ExclusiveLock; /* HC39 — owner take */
	cluster_lms_enabled = true;

	r = cluster_lock_acquire_seven_step(&req);
	/* Stub stack reaches S3 reservation, which returns NOT_READY (no shmem
	 * GRD entry table in standalone test).  pre-reservation fail — no S7
	 * cleanup (matches base T-7step regression behavior; HC46 自动接入). */
	UT_ASSERT_EQ((int)r, (int)CLUSTER_LOCK_ACQUIRE_FAIL_GRD_NOT_READY);
	UT_ASSERT_EQ(cluster_lock_acquire_s7_cleanup_count(), pre_s7);

	cluster_node_id = saved_node;
}

UT_TEST(test_7step_transaction_locktag_release_path_safe)
{
	ClusterLockReleaseRequest req;
	int saved_node = cluster_node_id;

	cluster_node_id = 0;
	memset(&req, 0, sizeof(req));
	req.locktag.locktag_field1 = 0x12345;
	req.locktag.locktag_type = LOCKTAG_TRANSACTION;
	req.locktag.locktag_lockmethodid = 1;
	req.lockmode = ExclusiveLock;

	/* cluster_lock_release in standalone harness should not crash on
	 * TRANSACTION resid even when stubs return NOT_FOUND for release-by-id. */
	cluster_lock_release(&req);

	cluster_node_id = saved_node;
}


/* ============================================================
 * spec-5.5 U1 — session-scoped advisory cross-node gate (D1 + D7).
 *
 *	The core feature-078 gap:  session-scoped pg_advisory_lock(key)
 *	(sessionLock=true) was short-circuited native by HC11, so two nodes
 *	never blocked each other.  D1 lifts LOCKTAG_ADVISORY ahead of the
 *	HC11 short-circuit, gated by cluster.advisory_lock_enabled (D7).
 *	xact-scoped advisory (sessionLock=false) was already cross-node
 *	(spec-2.21) and must stay so; other session locks stay native.
 * ============================================================ */
UT_TEST(test_ul_session_advisory_globalize_gate)
{
	LOCKTAG adv;
	LOCKTAG rel;
	bool saved = cluster_advisory_lock_enabled;

	memset(&adv, 0, sizeof(adv));
	adv.locktag_field1 = 12345; /* db oid */
	adv.locktag_field2 = 42;	/* advisory key */
	adv.locktag_type = LOCKTAG_ADVISORY;
	adv.locktag_lockmethodid = USER_LOCKMETHOD;

	cluster_advisory_lock_enabled = true;
	/* Core gap fix: session-scoped advisory (sessionLock=true) globalizes. */
	UT_ASSERT_EQ(cluster_lock_should_globalize(&adv, ExclusiveLock, true), true);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&adv, ShareLock, true), true);
	/* xact-scoped advisory (sessionLock=false) still globalizes (spec-2.21). */
	UT_ASSERT_EQ(cluster_lock_should_globalize(&adv, ExclusiveLock, false), true);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&adv, ShareLock, false), true);

	/* GUC off = forensic/test-only unsafe single-node downgrade (Q6/R3):
	 * advisory routes PG-native both session- and xact-scoped. */
	cluster_advisory_lock_enabled = false;
	UT_ASSERT_EQ(cluster_lock_should_globalize(&adv, ExclusiveLock, true), false);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&adv, ExclusiveLock, false), false);

	/* Other session locks stay native regardless of the advisory GUC (R2):
	 * a session-scoped RELATION lock must not globalize. */
	cluster_advisory_lock_enabled = true;
	memset(&rel, 0, sizeof(rel));
	rel.locktag_field1 = 1;
	rel.locktag_field2 = FirstNormalObjectId + 1;
	rel.locktag_type = LOCKTAG_RELATION;
	rel.locktag_lockmethodid = 1;
	UT_ASSERT_EQ(cluster_lock_should_globalize(&rel, AccessExclusiveLock, true), false);

	cluster_advisory_lock_enabled = saved;
}


/* spec-6.14 D7 — under cluster.shared_catalog the catalog OID boundary (HC24/
 * HC27) is removed: catalog DDL and mapped-relation writes globalize, catalog
 * reads stay native; user relation readers participate in the DDL lock.  The SearchSysCache1
 * stub returns NULL, so cluster_relation_is_mapped fails safe to true. */
UT_TEST(test_shared_catalog_relation_gate)
{
	LOCKTAG cat;
	LOCKTAG usr;

	memset(&cat, 0, sizeof(cat));
	cat.locktag_field1 = 1;
	cat.locktag_field2 = 1259; /* pg_class: a catalog OID < FirstNormalObjectId */
	cat.locktag_type = LOCKTAG_RELATION;
	cat.locktag_lockmethodid = 1;

	memset(&usr, 0, sizeof(usr));
	usr.locktag_field1 = 1;
	usr.locktag_field2 = FirstNormalObjectId + 5; /* a user relation */
	usr.locktag_type = LOCKTAG_RELATION;
	usr.locktag_lockmethodid = 1;

	/* OFF mode: catalog stays native at every mode (HC24). */
	cluster_shared_catalog = false;
	UT_ASSERT_EQ(cluster_lock_should_globalize(&cat, AccessShareLock, false), false);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&cat, RowExclusiveLock, false), false);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&cat, AccessExclusiveLock, false), false);

	/* ON mode: catalog reads (< RowExclusive) stay native; RowExclusive
	 * (mapped-rel write) and DDL (>= SUEX) globalize. */
	cluster_shared_catalog = true;
	UT_ASSERT_EQ(cluster_lock_should_globalize(&cat, AccessShareLock, false), false);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&cat, RowShareLock, false), false);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&cat, RowExclusiveLock, false), true);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&cat, ShareUpdateExclusiveLock, false), true);
	UT_ASSERT_EQ(cluster_lock_should_globalize(&cat, AccessExclusiveLock, false), true);

	/* Readers and writers must both conflict with remote DROP/ALTER. */
	UT_ASSERT(cluster_lock_should_globalize(&usr, AccessShareLock, false));
	UT_ASSERT(cluster_lock_should_globalize(&usr, RowShareLock, false));
	UT_ASSERT(cluster_lock_should_globalize(&usr, RowExclusiveLock, false));
	UT_ASSERT_EQ(cluster_lock_should_globalize(&usr, AccessExclusiveLock, false), true);

	temp_oid = usr.locktag_field2;
	UT_ASSERT(!cluster_lock_should_globalize(&usr, AccessShareLock, false));
	UT_ASSERT(!cluster_lock_should_globalize(&usr, AccessExclusiveLock, false));
	temp_oid = InvalidOid;
	cluster_shared_catalog = false;
	UT_ASSERT(!cluster_lock_should_globalize(&usr, AccessShareLock, false));
	UT_ASSERT(!cluster_lock_should_globalize(&usr, RowExclusiveLock, false));
}


/* Schema and role references must hold the same distributed object lock
 * that DROP takes exclusively, including built-in object OIDs. */
UT_TEST(test_shared_object_references_conflict_with_remote_drop)
{
	LOCKTAG object;
	Oid ids[] = { 10, FirstNormalObjectId + 1 };

	for (unsigned i = 0; i < lengthof(ids); i++)
		for (int shared = 0; shared <= 1; shared++)
			for (LOCKMODE mode = AccessShareLock; mode <= AccessExclusiveLock; mode++) {
				SET_LOCKTAG_OBJECT(object, 1, 2615, ids[i], 0);
				cluster_shared_catalog = shared;
				UT_ASSERT_EQ(cluster_lock_should_globalize(&object, mode, false),
							 shared || (i == 1 && mode >= ShareUpdateExclusiveLock));
				SET_LOCKTAG_OBJECT(object, InvalidOid, 1260, ids[i], 0);
				UT_ASSERT_EQ(cluster_lock_should_globalize(&object, mode, false),
							 shared || (i == 1 && mode >= ShareUpdateExclusiveLock));
			}
	cluster_shared_catalog = false;
}

/* ============================================================
 * spec-5.5 U6 — try-lock (NOWAIT) S4 reject mapping (D5).
 *
 *	The requester half of the conditional-grant contract:  a dontwait acquire
 *	sends GES REQUEST_NOWAIT, and the master's verdict maps to a result code.
 *	GRANT -> NEED_PG_NATIVE_LOCK; LOCK_CONFLICT -> NOT_AVAIL (false, not ERROR);
 *	a wire TIMEOUT (unreachable master) stays fail-closed; and a LOCK_CONFLICT
 *	on a BLOCKING request is a protocol violation -> FAIL_INTERNAL (never
 *	NOT_AVAIL).  The master-side "no waiter enqueued" half (T5) is covered by
 *	test_cluster_grd (real grant_conditional); retransmit idempotency (T6) by
 *	the e2e t/286.
 * ============================================================ */
UT_TEST(test_ul_try_lock_nowait_s4_reject_mapping)
{
	ClusterLockAcquireRequest req;
	int saved_node = cluster_node_id;
	int nowait_calls = stub_ges_request_nowait_wait_calls;
	uint32 saved_reject = stub_ges_reject_reason;
	ClusterLockAcquireResult r;

	cluster_node_id = 0;
	memset(&req, 0, sizeof(req));
	req.locktag.locktag_field1 = 12345;
	req.locktag.locktag_field2 = 42;
	req.locktag.locktag_type = LOCKTAG_ADVISORY;
	req.locktag.locktag_lockmethodid = USER_LOCKMETHOD;
	req.lockmode = ExclusiveLock;

	/* dontwait + master GRANT (free) → NEED_PG_NATIVE_LOCK (caller takes PG lock). */
	req.dontwait = true;
	stub_ges_reject_reason = GES_REJECT_REASON_NONE;
	r = cluster_lock_acquire_s4_remote_request_wait(&req);
	UT_ASSERT_EQ((int)r, (int)CLUSTER_LOCK_ACQUIRE_NEED_PG_NATIVE_LOCK);

	/* dontwait + master REJECT LOCK_CONFLICT → NOT_AVAIL (false, NOT ERROR). */
	stub_ges_reject_reason = GES_REJECT_REASON_LOCK_CONFLICT;
	r = cluster_lock_acquire_s4_remote_request_wait(&req);
	UT_ASSERT_EQ((int)r, (int)CLUSTER_LOCK_ACQUIRE_NOT_AVAIL);

	/* dontwait + wire TIMEOUT (unreachable master) → FAIL_TIMEOUT (fail-closed,
	 * mutual exclusion unprovable; NOT a silent false). */
	stub_ges_reject_reason = GES_REJECT_REASON_TIMEOUT;
	r = cluster_lock_acquire_s4_remote_request_wait(&req);
	UT_ASSERT_EQ((int)r, (int)CLUSTER_LOCK_ACQUIRE_FAIL_TIMEOUT);
	UT_ASSERT_EQ(stub_ges_request_nowait_wait_calls, nowait_calls + 3);

	/* BLOCKING + LOCK_CONFLICT is a protocol violation (blocking conflicts
	 * enqueue a waiter, never REJECT) → FAIL_INTERNAL, never NOT_AVAIL. */
	req.dontwait = false;
	stub_ges_reject_reason = GES_REJECT_REASON_LOCK_CONFLICT;
	r = cluster_lock_acquire_s4_remote_request_wait(&req);
	UT_ASSERT_EQ((int)r, (int)CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);

	stub_ges_reject_reason = saved_reject;
	cluster_node_id = saved_node;
}

UT_TEST(test_hw_ko_grant_trace_follows_original_s5_s6_results)
{
	ClusterLockAcquireRequest req = {0};
	ClusterGrdEntryResult saved_promote = owner_promote_result;
	int32 saved_master = stub_master_node;
	uint32 saved_release = stub_local_release_result;
	unsigned grants = trace_grants, releases = trace_releases;
	req.resid = (ClusterResId){1, 2, 3, 0, 0xf6, 1};
	req.holder = (ClusterGrdHolderId){0, 2, 7, 101};
	req.op = CLUSTER_LOCK_OP_REQUEST; req.lockmode = ExclusiveLock;
	owner_promote_result = CLUSTER_GRD_ENTRY_OK;
	UT_ASSERT_EQ(cluster_lock_acquire_s5_promote(&req), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT_EQ(trace_grants, grants + 1); UT_ASSERT_EQ(trace_grant_resid.type, 0xf6);
	UT_ASSERT_EQ(trace_grant_holder.request_id, 101); UT_ASSERT_EQ(trace_grant_mode, ExclusiveLock);
	req.resid.type = 0xf2;
	UT_ASSERT_EQ(cluster_lock_acquire_s5_promote(&req), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT_EQ(trace_grants, grants + 2);
	owner_promote_result = CLUSTER_GRD_ENTRY_NOT_FOUND;
	UT_ASSERT_EQ(cluster_lock_acquire_s5_promote(&req), CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT_EQ(trace_grants, grants + 2);
	req.resid.type = 0xf6;
	stub_master_node = cluster_node_id;
	stub_local_release_result = GES_REJECT_REASON_TIMEOUT;
	trace_expect_release = releases + 1;
	UT_ASSERT_EQ(cluster_lock_acquire_s6_release(&req), CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT_EQ(trace_releases, releases + 1);
	stub_master_node = cluster_node_id + 1;
	trace_expect_release = releases + 2;
	UT_ASSERT_EQ(cluster_lock_acquire_s6_release(&req), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT_EQ(trace_releases, releases + 2);
	trace_expect_release = -1;
	owner_promote_result = saved_promote; stub_master_node = saved_master;
	stub_local_release_result = saved_release;
}

UT_TEST(test_walr_convert_nowait_routes_upgrade_only_and_maps_conflict)
{
	ClusterLockAcquireRequest req;
	ClusterLockAcquireResult result;
	int blocking_calls = stub_ges_convert_wait_calls;
	int nowait_calls = stub_ges_convert_nowait_wait_calls;

	memset(&req, 0, sizeof(req));
	req.op = CLUSTER_LOCK_OP_CONVERT;
	req.current_mode = ShareLock;
	req.lockmode = ExclusiveLock;
	req.dontwait = true;
	req.request_id = UINT64_C(99002);
	req.convert_old_request_id = UINT64_C(99001);

	stub_ges_reject_reason = GES_REJECT_REASON_NONE;
	result = cluster_lock_acquire_s5_promote(&req);
	UT_ASSERT_EQ(result, CLUSTER_LOCK_ACQUIRE_OK_CONVERTED);
	UT_ASSERT_EQ(stub_ges_convert_nowait_wait_calls, nowait_calls + 1);
	UT_ASSERT_EQ(stub_ges_convert_wait_calls, blocking_calls);
	UT_ASSERT_EQ(stub_convert_nowait_requested_mode, ExclusiveLock);
	UT_ASSERT_EQ(stub_convert_nowait_current_mode, ShareLock);
	UT_ASSERT_EQ(stub_convert_nowait_old_request_id, UINT64_C(99001));

	stub_ges_reject_reason = GES_REJECT_REASON_LOCK_CONFLICT;
	result = cluster_lock_acquire_s5_promote(&req);
	UT_ASSERT_EQ(result, CLUSTER_LOCK_ACQUIRE_NOT_AVAIL);
	UT_ASSERT_EQ(stub_ges_convert_nowait_wait_calls, nowait_calls + 2);

	/* X->S is compatible by construction and stays on existing opcode-2
	 * CONVERT; dontwait does not change it into the opcode-15 upgrade. */
	req.current_mode = ExclusiveLock;
	req.lockmode = ShareLock;
	stub_ges_reject_reason = GES_REJECT_REASON_NONE;
	result = cluster_lock_acquire_s5_promote(&req);
	UT_ASSERT_EQ(result, CLUSTER_LOCK_ACQUIRE_OK_CONVERTED);
	UT_ASSERT_EQ(stub_ges_convert_wait_calls, blocking_calls + 1);
	UT_ASSERT_EQ(stub_ges_convert_nowait_wait_calls, nowait_calls + 2);
}


/* RF A1 R2: a CF resource can never use dead-master native fallback. */
UT_TEST(test_cf_s4_dead_master_native_is_nonaffirmative)
{
	ClusterLockAcquireRequest req;
	ClusterLockAcquireResult result;
	uint32 saved_reject = stub_ges_reject_reason;

	memset(&req, 0, sizeof(req));
	req.resid.type = CLUSTER_CF_RESID_TYPE;
	req.op = CLUSTER_LOCK_OP_REQUEST;
	req.lockmode = ExclusiveLock;
	stub_ges_reject_reason = GES_REJECT_REASON_MASTER_DEAD_NATIVE;
	result = cluster_lock_acquire_s4_remote_request_wait(&req);
	UT_ASSERT_EQ((int)result, (int)CLUSTER_LOCK_ACQUIRE_FAIL_LMS_UNAVAILABLE);

	/* Control: the existing dead-master native fallback remains unchanged for
	 * a non-CF resource. */
	req.resid.type = 0;
	result = cluster_lock_acquire_s4_remote_request_wait(&req);
	UT_ASSERT_EQ((int)result, (int)CLUSTER_LOCK_ACQUIRE_OK_NATIVE);

	stub_ges_reject_reason = saved_reject;
}


/*
 * spec-5.3 — native-probe PG parallel lock-group exemption helper.  Pure
 * pointer/flag logic (no shmem deref), so it is driven directly with distinct
 * dummy group-leader PGPROC addresses.  Mirrors PG LockCheckConflicts.
 */
UT_TEST(test_native_probe_same_lock_group_exempt)
{
	char slotA;
	char slotB;
	const struct PGPROC *leaderA = (const struct PGPROC *)&slotA;
	const struct PGPROC *leaderB = (const struct PGPROC *)&slotB;

	/* a. same lock group + normal relation lock -> exempt (skip conflict). */
	UT_ASSERT(cluster_native_lock_probe_same_group_exempt((uint8)LOCKTAG_RELATION, true, leaderA,
														  leaderA));

	/* b. different lock group -> NOT exempt (keep conflict). */
	UT_ASSERT(!cluster_native_lock_probe_same_group_exempt((uint8)LOCKTAG_RELATION, true, leaderA,
														   leaderB));

	/* c. LOCKTAG_RELATION_EXTEND + same group -> NOT exempt (PG exception). */
	UT_ASSERT(!cluster_native_lock_probe_same_group_exempt((uint8)LOCKTAG_RELATION_EXTEND, true,
														   leaderA, leaderA));

	/* d. requester not local -> NOT exempt. */
	UT_ASSERT(!cluster_native_lock_probe_same_group_exempt((uint8)LOCKTAG_RELATION, false, leaderA,
														   leaderA));

	/* e. missing requester/holder group leader -> NOT exempt. */
	UT_ASSERT(
		!cluster_native_lock_probe_same_group_exempt((uint8)LOCKTAG_RELATION, true, NULL, leaderA));
	UT_ASSERT(
		!cluster_native_lock_probe_same_group_exempt((uint8)LOCKTAG_RELATION, true, leaderA, NULL));

	/* f. non-parallel backends are each their own leader (distinct addrs) ->
	 * keep conflict;  proves we do not over-exclude unrelated backends. */
	UT_ASSERT(!cluster_native_lock_probe_same_group_exempt((uint8)LOCKTAG_RELATION, true, leaderA,
														   leaderB));
}


/*
 * spec-5.3 D1 — S5-promote NOT_FOUND benign exemption is strictly narrowed to
 * {LOCKTAG_TRANSACTION, ShareLock, CLUSTER_GRD_ENTRY_NOT_FOUND} (the
 * XactLockTableWait waiter whose awaited txn finished).  Everything else stays
 * a failure.
 */
UT_TEST(test_s5_not_found_benign_narrow)
{
	/* a. transaction + ShareLock + NOT_FOUND -> benign success. */
	UT_ASSERT(cluster_lock_acquire_s5_not_found_is_benign((uint8)LOCKTAG_TRANSACTION, ShareLock,
														  CLUSTER_GRD_ENTRY_NOT_FOUND));

	/* b. transaction + ExclusiveLock holder + NOT_FOUND -> NOT benign (P0). */
	UT_ASSERT(!cluster_lock_acquire_s5_not_found_is_benign(
		(uint8)LOCKTAG_TRANSACTION, ExclusiveLock, CLUSTER_GRD_ENTRY_NOT_FOUND));

	/* c. non-transaction lock + NOT_FOUND -> NOT benign. */
	UT_ASSERT(!cluster_lock_acquire_s5_not_found_is_benign((uint8)LOCKTAG_RELATION, ShareLock,
														   CLUSTER_GRD_ENTRY_NOT_FOUND));

	/* d. transaction + ShareLock + other GRD error -> NOT benign. */
	UT_ASSERT(!cluster_lock_acquire_s5_not_found_is_benign((uint8)LOCKTAG_TRANSACTION, ShareLock,
														   CLUSTER_GRD_ENTRY_FULL));
	UT_ASSERT(!cluster_lock_acquire_s5_not_found_is_benign((uint8)LOCKTAG_TRANSACTION, ShareLock,
														   CLUSTER_GRD_ENTRY_OK));
}


/* Each fixture starts at accepted epoch 11, reconstruction generation 7. */
static void
setup_redeclare_walk(PGPROC *proc, uint32 registered_count, int visible_count)
{
	int i;

	memset(proc, 0, sizeof(*proc));
	pg_atomic_init_u32(&proc->cluster_grd_registered_count, registered_count);
	pg_atomic_init_u64(&proc->cluster_grd_redeclare_acked, 0);
	pg_atomic_init_u64(&proc->cluster_grd_redeclare_acked_epoch, 0);
	MyProc = proc;
	cluster_enabled = true;
	stub_redeclare_epoch = 11;
	stub_redeclare_generation = 7;
	stub_redeclare_hash_available = true;
	stub_redeclare_lock_count = visible_count;
	stub_redeclare_drift = REDECLARE_WALK_STABLE;
	memset(stub_redeclare_locks, 0, sizeof(stub_redeclare_locks));
	for (i = 0; i < visible_count; i++) {
		ClusterGrdHolderId holder = { 0 };
		LOCALLOCK *lock = &stub_redeclare_locks[i];

		holder.node_id = 0;
		holder.procno = 3;
		holder.cluster_epoch = 11;
		holder.request_id = 91 + i;
		lock->cluster_registered = true;
		lock->nLocks = 1;
		lock->tag.mode = ShareLock;
		lock->cluster_request_id = holder.request_id;
		memcpy(lock->cluster_holder_raw, &holder, sizeof(holder));
	}
}

static void
reset_redeclare_walk(void)
{
	MyProc = NULL;
	cluster_enabled = false;
	stub_redeclare_epoch = 1;
	stub_redeclare_generation = 0;
	stub_redeclare_hash_available = false;
	stub_redeclare_lock_count = 0;
	stub_redeclare_drift = REDECLARE_WALK_STABLE;
}

UT_TEST(test_redeclare_walk_requires_complete_registered_census)
{
	const struct {
		uint32 registered_count;
		int visible_count;
		bool hash_available;
		bool want_ack;
	} cases[] = { { 0, 0, false, true }, { 1, 0, false, false }, { 1, 0, true, false },
				  { 1, 1, true, true },	 { 2, 1, true, false },	 { 2, 2, true, true } };
	PGPROC proc;
	size_t i;

	for (i = 0; i < lengthof(cases); i++) {
		setup_redeclare_walk(&proc, cases[i].registered_count, cases[i].visible_count);
		stub_redeclare_hash_available = cases[i].hash_available;
		cluster_grd_redeclare_all_registered();
		UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked),
					 cases[i].want_ack ? 7 : 0);
		UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked_epoch),
					 cases[i].want_ack ? 11 : 0);
	}
	reset_redeclare_walk();
}

UT_TEST(test_redeclare_walk_does_not_count_unregistered_records)
{
	PGPROC proc;

	setup_redeclare_walk(&proc, 2, 2);
	stub_redeclare_locks[1].cluster_registered = false;
	cluster_grd_redeclare_all_registered();
	UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked), 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked_epoch), 0);
	reset_redeclare_walk();
}

UT_TEST(test_redeclare_walk_requires_stable_cut)
{
	PGPROC proc;
	RedeclareWalkDrift drift;

	for (drift = REDECLARE_WALK_EPOCH_CHANGED; drift <= REDECLARE_WALK_COUNT_CHANGED; drift++) {
		setup_redeclare_walk(&proc, 1, 1);
		stub_redeclare_drift = drift;
		cluster_grd_redeclare_all_registered();
		UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked), 0);
		UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked_epoch), 0);
	}
	reset_redeclare_walk();
}

UT_TEST(test_redeclare_walk_cached_ack_requires_exact_epoch)
{
	PGPROC proc;

	setup_redeclare_walk(&proc, 0, 0);
	pg_atomic_write_u64(&proc.cluster_grd_redeclare_acked, 7);
	pg_atomic_write_u64(&proc.cluster_grd_redeclare_acked_epoch, 10);
	cluster_grd_redeclare_all_registered();
	UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked), 7);
	UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked_epoch), 11);
	reset_redeclare_walk();
}

UT_TEST(test_redeclare_walk_release_in_flight_keeps_old_identity)
{
	PGPROC proc;
	ClusterGrdHolderId holder;

	setup_redeclare_walk(&proc, 1, 1);
	memcpy(&holder, stub_redeclare_locks[0].cluster_holder_raw, sizeof(holder));
	holder.cluster_epoch = 10;
	memcpy(stub_redeclare_locks[0].cluster_holder_raw, &holder, sizeof(holder));
	stub_redeclare_locks[0].nLocks = 0;
	cluster_grd_redeclare_all_registered();
	UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked), 7);
	UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked_epoch), 11);
	UT_ASSERT_EQ(memcmp(stub_redeclare_locks[0].cluster_holder_raw, &holder, sizeof(holder)), 0);
	UT_ASSERT_EQ(stub_redeclare_locks[0].cluster_request_id, 91);
	reset_redeclare_walk();
}

UT_TEST(test_redeclare_walk_includes_actual_private_owner)
{
	PGPROC proc;
	ClusterLockOwner owner;

	setup_redeclare_walk(&proc, 1, 1);
	memset(&owner, 0, sizeof(owner));
	owner.request.resid.type = CLUSTER_CF_RESID_TYPE;
	owner.request.op = CLUSTER_LOCK_OP_REQUEST;
	owner.request.lockmode = ShareLock;
	owner.request.holder.node_id = cluster_node_id;
	owner.request.holder.procno = proc.pgprocno;
	owner.request.holder.cluster_epoch = 11;
	owner.request.holder.request_id = owner.request.request_id = 92;
	/* Controlled S4 proof boundary for the census-only test. Actual proof
	 * production, validation and private installation run in handoff tests. */
	owner.request.hw_grant.key.request_id = 92;
	owner.request.hw_grant.master = cluster_node_id;
	owner_promote_result = CLUSTER_GRD_ENTRY_OK;
	UT_ASSERT(cluster_lock_owner_install(&owner));
	UT_ASSERT_EQ(pg_atomic_read_u32(&proc.cluster_grd_registered_count), 2);
	cluster_grd_redeclare_all_registered();
	UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked), 7);
	UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked_epoch), 11);
	stub_master_node = cluster_node_id;
	stub_local_release_result = GES_REJECT_REASON_NONE;
	UT_ASSERT(cluster_lock_owner_release(&owner));
	UT_ASSERT_EQ(pg_atomic_read_u32(&proc.cluster_grd_registered_count), 1);
	owner_promote_result = CLUSTER_GRD_ENTRY_NOT_FOUND;
	stub_master_node = -1;
	reset_redeclare_walk();
}

/* Auxiliary WALR local USERLOCKs are not registered GES holders. The
 * production walker must skip them even when their local bytes predate the
 * cut; an empty native hash is also valid, not a reason to sleep on LMON.
 * Author: SqlRush <sqlrush@gmail.com> */
UT_TEST(test_auxiliary_native_walr_does_not_redeclare_or_wait)
{
	PGPROC proc;
	LOCKTAG tag = { 0 };
	BackendType saved = MyBackendType;

	tag.locktag_type = LOCKTAG_USERLOCK;
	tag.locktag_lockmethodid = DEFAULT_LOCKMETHOD;
	UT_ASSERT(!cluster_lock_should_globalize(&tag, ShareLock, false));
	UT_ASSERT(!cluster_lock_should_globalize(&tag, ExclusiveLock, false));
	UT_ASSERT(!cluster_lock_should_globalize(&tag, ShareLock, true));
	setup_redeclare_walk(&proc, 0, 1);
	MyBackendType = B_LMON;
	stub_redeclare_locks[0].tag.lock = tag;
	stub_redeclare_locks[0].cluster_registered = false;
	cluster_grd_redeclare_all_registered();
	UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked), 7);
	UT_ASSERT_EQ(pg_atomic_read_u64(&proc.cluster_grd_redeclare_acked_epoch), 11);
	MyBackendType = saved;
	reset_redeclare_walk();
}

static void
pending_entry_setup(ClusterLockAcquireRequest *req, PGPROC *proc)
{
	memset(req, 0, sizeof(*req));
	memset(proc, 0, sizeof(*proc));
	MyProc = proc;
	MyBackendType = B_BACKEND;
	cluster_shared_config = true;
	cluster_lms_enabled = true;
	stub_authority_managed_for_test = true;
	stub_lms_ready_for_test = true;
	stub_recovery_ready_for_test = false;
	stub_serving_ready_for_test = false;
	stub_serving_pending_for_test = true;
	stub_admission_waits = 0;
	stub_admission_finish_after = 2;
	stub_admission_becomes_ready = true;
	stub_admission_interrupt = false;
	stub_reserve_calls = 0;
	stub_admission_request = req;
}

static void
pending_entry_reset(void)
{
	MyProc = NULL;
	MyBackendType = B_BACKEND;
	cluster_shared_config = false;
	stub_authority_managed_for_test = false;
	stub_serving_pending_for_test = false;
	stub_serving_ready_for_test = false;
	stub_admission_interrupt = false;
	stub_admission_request = NULL;
	InterruptPending = 0;
}

UT_TEST(test_pending_entry_recovers_before_any_reservation)
{
	ClusterLockAcquireRequest req;
	PGPROC proc;
	uint64 before_cleanup = cluster_lock_acquire_s7_cleanup_count();

	pending_entry_setup(&req, &proc);
	UT_ASSERT_EQ(cluster_lock_acquire_s1_entry(&req), CLUSTER_LOCK_ACQUIRE_PENDING);
	UT_ASSERT_EQ(cluster_lock_acquire_seven_step(&req), CLUSTER_LOCK_ACQUIRE_FAIL_GRD_NOT_READY);
	UT_ASSERT_EQ(stub_admission_waits, 2);
	UT_ASSERT_EQ(stub_reserve_calls, 1);
	UT_ASSERT_EQ(cluster_lock_acquire_s7_cleanup_count(), before_cleanup);
	pending_entry_reset();
}

UT_TEST(test_pending_entry_nowait_background_and_proven_loss)
{
	ClusterLockAcquireRequest req;
	PGPROC proc;

	pending_entry_setup(&req, &proc);
	req.dontwait = true;
	UT_ASSERT_EQ(cluster_lock_acquire_seven_step(&req), CLUSTER_LOCK_ACQUIRE_NOT_AVAIL);
	UT_ASSERT_EQ(stub_admission_waits, 0);
	req.dontwait = false;
	MyBackendType = B_LMON;
	UT_ASSERT_EQ(cluster_lock_acquire_seven_step(&req), CLUSTER_LOCK_ACQUIRE_PENDING);
	MyBackendType = B_LMS;
	UT_ASSERT_EQ(cluster_lock_acquire_seven_step(&req), CLUSTER_LOCK_ACQUIRE_PENDING);
	MyBackendType = B_BACKEND;
	MyProc = NULL;
	UT_ASSERT_EQ(cluster_lock_acquire_seven_step(&req), CLUSTER_LOCK_ACQUIRE_PENDING);
	UT_ASSERT_EQ(stub_admission_waits, 0);
	MyProc = &proc;
	stub_admission_becomes_ready = false;
	UT_ASSERT_EQ(cluster_lock_acquire_seven_step(&req), CLUSTER_LOCK_ACQUIRE_FAIL_LMS_UNAVAILABLE);
	UT_ASSERT_EQ(stub_admission_waits, 2);
	UT_ASSERT_EQ(stub_reserve_calls, 0);
	UT_ASSERT_EQ(req.request_id, 0);
	pending_entry_reset();
}

UT_TEST(test_pending_entry_cancel_keeps_no_request_or_reservation)
{
	ClusterLockAcquireRequest req;
	PGPROC proc;
	volatile bool caught = false;
	uint64 before_cleanup = cluster_lock_acquire_s7_cleanup_count();

	pending_entry_setup(&req, &proc);
	stub_admission_interrupt = true;
	PG_TRY();
	{
		(void)cluster_lock_acquire_seven_step(&req);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(stub_admission_waits, 1);
	UT_ASSERT_EQ(stub_reserve_calls, 0);
	UT_ASSERT_EQ(req.request_id, 0);
	UT_ASSERT_EQ(cluster_lock_acquire_s7_cleanup_count(), before_cleanup);
	pending_entry_reset();
}

UT_TEST(test_relation_fence_sample_precedes_reservation_and_survives_retries)
{
	for (int refused = 0; refused <= 1; refused++) {
		ClusterLockAcquireRequest req = { 0 };
		int before = stub_reserve_calls;

		req.resid.type = LOCKTAG_RELATION;
		req.op = CLUSTER_LOCK_OP_REQUEST;
		req.lockmode = AccessShareLock;
		ko_sample_calls = 0;
		ko_sample_limit = refused ? UINT64_MAX : 12;
		stub_reserve_result = CLUSTER_GRD_ENTRY_NOT_READY;
		UT_ASSERT_EQ(cluster_lock_acquire_s3_partition_reservation(&req),
			CLUSTER_LOCK_ACQUIRE_FAIL_GRD_NOT_READY);
		UT_ASSERT_EQ(req.ko_fence_serial_limit, ko_sample_limit);
		UT_ASSERT_EQ(req.ko_fence_request_id, req.request_id);
		UT_ASSERT_EQ(ko_sample_reserve_count, before);
		ko_sample_limit = 99;
		UT_ASSERT_EQ(cluster_lock_acquire_s3_partition_reservation(&req),
			CLUSTER_LOCK_ACQUIRE_FAIL_GRD_NOT_READY);
		UT_ASSERT_EQ(req.ko_fence_serial_limit, refused ? UINT64_MAX : 12);
		UT_ASSERT_EQ(ko_sample_calls, 1);
		UT_ASSERT_EQ(stub_reserve_calls, before + 2);
	}
	ko_sample_limit = UINT64_MAX;
}

UT_TEST(test_relation_fence_sample_never_created_after_a_grant)
{
	ClusterLockAcquireRequest req = { 0 };

	req.resid.type = LOCKTAG_RELATION;
	req.op = CLUSTER_LOCK_OP_REQUEST;
	req.lockmode = AccessShareLock;
	req.hw_grant.key.request_id = 123;
	ko_sample_calls = 0;
	UT_ASSERT_EQ(cluster_lock_acquire_s3_partition_reservation(&req),
		CLUSTER_LOCK_ACQUIRE_FAIL_GRD_NOT_READY);
	UT_ASSERT_EQ(req.ko_fence_serial_limit, UINT64_MAX);
	UT_ASSERT_EQ(ko_sample_calls, 0);
}

UT_TEST(test_blocking_wait_trace_matches_original_request_and_retires)
{
	PGPROC proc = {0};
	ClusterLockAcquireRequest req = {0};
	unsigned before = trace_sets;
	PGPROC *saved_proc = MyProc;
	uint32 saved_reject = stub_ges_reject_reason;

	MyProc = &proc;
	req.resid = (ClusterResId){11, 22, 33, 44, LOCKTAG_ADVISORY, 2};
	req.locktag.locktag_type = LOCKTAG_ADVISORY;
	req.holder = (ClusterGrdHolderId){3, 17, 19, 23};
	req.request_id = 29; req.lockmode = ExclusiveLock; req.current_mode = ShareLock;
	trace_expect_send = 1; stub_ges_reject_reason = GES_REJECT_REASON_NONE;
	UT_ASSERT_EQ(cluster_lock_acquire_s4_remote_request_wait(&req), CLUSTER_LOCK_ACQUIRE_NEED_PG_NATIVE_LOCK);
	UT_ASSERT_EQ(trace_sets, before + 1); UT_ASSERT(!trace_active);
	UT_ASSERT(memcmp(&trace_resid, &req.resid, sizeof(trace_resid)) == 0);
	UT_ASSERT(memcmp(&trace_holder, &req.holder, sizeof(trace_holder)) == 0);
	UT_ASSERT_EQ(trace_mode, ExclusiveLock); UT_ASSERT_EQ(trace_current_mode, ShareLock);
	UT_ASSERT(!trace_convert); UT_ASSERT_EQ(trace_request, 29);
	UT_ASSERT_EQ(trace_epoch, stub_redeclare_epoch); UT_ASSERT_EQ(trace_sequence, trace_wait_seq);
	req.dontwait = true; trace_expect_send = 0; stub_ges_reject_reason = GES_REJECT_REASON_LOCK_CONFLICT;
	UT_ASSERT_EQ(cluster_lock_acquire_s4_remote_request_wait(&req), CLUSTER_LOCK_ACQUIRE_NOT_AVAIL);
	UT_ASSERT_EQ(trace_sets, before + 1);
	req.dontwait = false; req.op = CLUSTER_LOCK_OP_CONVERT; trace_expect_send = 1;
	UT_ASSERT_EQ(cluster_lock_acquire_s5_promote(&req), CLUSTER_LOCK_ACQUIRE_NOT_AVAIL);
	UT_ASSERT_EQ(trace_sets, before + 2); UT_ASSERT(!trace_active); UT_ASSERT(trace_convert);
	req.dontwait = true; trace_expect_send = 0;
	UT_ASSERT_EQ(cluster_lock_acquire_s5_promote(&req), CLUSTER_LOCK_ACQUIRE_NOT_AVAIL);
	UT_ASSERT_EQ(trace_sets, before + 2);
	trace_expect_send = -1; MyProc = saved_proc; stub_ges_reject_reason = saved_reject;
}

UT_TEST(test_blocking_wait_trace_retires_on_original_error_exit)
{
	PGPROC proc = {0};
	ClusterLockAcquireRequest req = {0};
	PGPROC *saved_proc = MyProc;
	unsigned before = trace_clears;

	MyProc = &proc; req.resid.type = LOCKTAG_ADVISORY;
	req.locktag.locktag_type = LOCKTAG_ADVISORY;
	req.current_mode = ShareLock; req.lockmode = ExclusiveLock;
	trace_expect_send = 1; trace_throw = true;
	for (int convert = 0; convert < 2; convert++) {
		volatile bool caught = false;
		req.op = convert ? CLUSTER_LOCK_OP_CONVERT : CLUSTER_LOCK_OP_REQUEST;
		PG_TRY();
		{
			if (convert)
				(void)cluster_lock_acquire_s5_promote(&req);
			else
				(void)cluster_lock_acquire_s4_remote_request_wait(&req);
		}
		PG_CATCH();
		{
			caught = true;
			FlushErrorState();
		}
		PG_END_TRY();
		UT_ASSERT(caught); UT_ASSERT(!trace_active);
	}
	UT_ASSERT_EQ(trace_clears, before + 2);
	trace_throw = false; trace_expect_send = -1; MyProc = saved_proc;
}

UT_DEFINE_GLOBALS();
volatile uint32 CritSectionCount;
bool cluster_trace_control_config;



int
main(int argc pg_attribute_unused(), char **const argv pg_attribute_unused())
{
	UT_PLAN(34);
	UT_RUN(test_hw_ko_grant_trace_follows_original_s5_s6_results);

	UT_RUN(test_7step_api_surface_linkable_and_initial_counters_zero);
	UT_RUN(test_7step_s1_hc1_fail_closed);
	UT_RUN(test_7step_s1_recovery_allowlist_and_no_native_fallback);
	UT_RUN(test_7step_individual_steps_null_req_internal);
	UT_RUN(test_s6_local_master_unconfirmed_release_fails_closed);
	UT_RUN(test_7step_top_level_null_req_s7_cleanup_invoked);
	UT_RUN(test_7step_top_level_monotonic_forward_no_cleanup_on_success);
	UT_RUN(test_7step_s4_master_reject_default_deny);
	UT_RUN(test_7step_transaction_should_globalize_gate);
	UT_RUN(test_shared_catalog_relation_gate);
	UT_RUN(test_shared_object_references_conflict_with_remote_drop);
	UT_RUN(test_7step_transaction_locktag_path_routes_through_cluster);
	UT_RUN(test_7step_transaction_locktag_release_path_safe);
	UT_RUN(test_ul_session_advisory_globalize_gate);
	UT_RUN(test_ul_try_lock_nowait_s4_reject_mapping);
	UT_RUN(test_walr_convert_nowait_routes_upgrade_only_and_maps_conflict);
	UT_RUN(test_cf_s4_dead_master_native_is_nonaffirmative);
	UT_RUN(test_native_probe_same_lock_group_exempt);
	UT_RUN(test_s5_not_found_benign_narrow);
	UT_RUN(test_redeclare_walk_requires_complete_registered_census);
	UT_RUN(test_redeclare_walk_does_not_count_unregistered_records);
	UT_RUN(test_redeclare_walk_requires_stable_cut);
	UT_RUN(test_redeclare_walk_cached_ack_requires_exact_epoch);
	UT_RUN(test_redeclare_walk_release_in_flight_keeps_old_identity);
	UT_RUN(test_redeclare_walk_includes_actual_private_owner);
	UT_RUN(test_auxiliary_native_walr_does_not_redeclare_or_wait);
	UT_RUN(test_pending_entry_recovers_before_any_reservation);
	UT_RUN(test_pending_entry_nowait_background_and_proven_loss);
	UT_RUN(test_pending_entry_cancel_keeps_no_request_or_reservation);
	UT_RUN(test_relation_fence_sample_precedes_reservation_and_survives_retries);
	UT_RUN(test_relation_fence_sample_never_created_after_a_grant);
	UT_RUN(test_blocking_wait_trace_matches_original_request_and_retires);
	UT_RUN(test_blocking_wait_trace_retires_on_original_error_exit);

	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

/* Local KO owner boundary, before any reservation or native promotion. */
static bool ko_ax_pending;
static unsigned ko_ax_reads, ko_ax_pending_after;
bool
cluster_ko_ax_native_wait_v3(const LOCKTAG *tag, bool dontwait)
{
	return !ko_ax_pending;
}
bool
cluster_ko_ax_acquire_pending_v3(const ClusterResId *resid, uint32 procno, uint32 group)
{
	ko_ax_reads++;
	return ko_ax_pending || (ko_ax_pending_after != 0 && ko_ax_reads >= ko_ax_pending_after);
}

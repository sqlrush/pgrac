/*-------------------------------------------------------------------------
 *
 * test_cluster_lmon.c
 *	  Compile-time / link-level invariants for spec-1.11 LMON Sprint A.
 *
 *	  Locks:
 *	    - ClusterLmonStatus enum values (NOT_STARTED=0, SPAWNING=1,
 *	      READY=2, SHUTTING_DOWN=3, EXITED=4) are frozen.
 *	    - ClusterLmonSharedState size stays under 4 KiB (catch
 *	      accidental field bloat early).
 *	    - cluster_lmon_status_to_string() returns non-null for every
 *	      enum value and "(unknown)" for out-of-range.
 *	    - Public symbols cluster_lmon_start / wait_for_ready /
 *	      request_shutdown / status / shmem_register/init / LmonMain
 *	      resolve at link time.
 *
 *	  Behavior tests (postmaster spawns LMON, phase 1 sync wait ready,
 *	  clean shutdown, kill -9 crash recovery) live in TAP
 *	  t/061_lmon_skeleton.pl.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_lmon.c
 *
 * NOTES
 *	  This is a pgrac-original file.
 *	  Spec: spec-1.11-lmon-skeleton.md (Sprint A scope).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "utils/ps_status.h"
#include "utils/guc.h"
#include "storage/procsignal.h"
#include "postmaster/interrupt.h"
#include "cluster/cluster_sinval.h"
#include "cluster/cluster_native_lock_probe.h"
#include "cluster/cluster_lmon.h"
#include "cluster/cluster_ic_chunk.h"
#include "cluster/cluster_gcs.h"
#include "cluster/cluster_cr_server.h"

#include <setjmp.h>
#include <signal.h>
#include <time.h>

#include "cluster/cluster_ic_rdma.h"
#include "cluster/cluster_clean_leave.h"
#include "cluster/cluster_content_trace.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_qvotec.h"
#include "cluster/cluster_storage_quorum.h"
#include "cluster/cluster_ko.h"
#include "cluster/cluster_control_retire.h"
#include "cluster/cluster_lock_owner.h"
#include "cluster/cluster_content_trace.h"
#include "cluster/cluster_service_observe.h"
#include "cluster/cluster_cf_enqueue.h"
#include "cluster/cluster_lmd.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_thread_recovery.h"
#include "cluster/cluster_pi_data.h"
#include "cluster/cluster_pi_writeback.h"
#include "cluster/cluster_wal_cut.h"
#include "cluster/cluster_tt_status_hint.h"
#include "cluster/cluster_sf_dep.h"
#include "storage/proc.h"
#include "storage/ipc.h"
#include "postmaster/auxprocess.h"
#include "utils/elog.h"
#include "cluster/cluster_config_members.h"
#include "cluster/cluster_shared_config.h"

#undef printf
#undef fprintf
#undef snprintf
#undef sprintf
#undef vsnprintf
#undef vfprintf
#undef vprintf
#undef vsprintf
#undef strerror
#undef strerror_r

#include "unit_test.h"


/* ----------
 * Stubs needed to link cluster_lmon.o standalone.  Runtime paths
 * (LmonMain / shmem init) are not exercised here; these are address-
 * only / pure-function tests.
 * ----------
 */

bool IsUnderPostmaster = false;
bool cluster_lmd_enabled = true;
bool cluster_trace_normal_stop;
volatile sig_atomic_t ConfigReloadPending = false;
volatile sig_atomic_t ShutdownRequestPending = false;
int MyProcPid = 0;
PGPROC *MyProc = NULL;

static ClusterLmonSharedState test_lmon_state;
static bool test_lmon_shmem_found = false;
static bool test_lmon_exit_armed = false;
static jmp_buf test_lmon_exit_jump;
static int test_lmon_wait_calls = 0;
static bool test_lmon_clock_active = false;
static uint64 test_lmon_clock_ns[2];
static int test_lmon_clock_calls = 0;
static bool test_lmon_seed_saturation = false;
static int test_pcm_reclaim_ticks = 0;

/* Actual service primitives; attachment/controller/module payloads are
 * explicit boundary fixtures, not a full normal-stop identity proof. */
static ClusterCleanLeaveSharedState test_stop_region;
static ClusterLeaveState *cl_state = &test_stop_region.leave;
static ClusterNormalStopState *cl_normal_stop;
static unsigned test_deadline_calls;
static uint32 test_deadline_reason;

/* Record the real failure hook; graph export has separate collector tests. */
void
cluster_content_trace_deadline_dump(uint32 reason)
{
	test_deadline_reason = reason;
	test_deadline_calls++;
}

static uint32 cl_normal_stop_service_depth, cl_normal_stop_service_bit;
AuxProcType MyAuxProcType = LmonProcess;
sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;
static pg_on_exit_callback test_stop_exit_callback;
static bool test_stop_on, test_stop_transport;
static int test_stop_case, test_stop_exit_code, test_stop_error_level;
static unsigned test_stop_duties, test_stop_events, test_stop_polls, test_stop_frees;
static char test_stop_last_detail[256];
static char test_stop_control_detail[4096];
static char test_stop_heartbeat_detail[1024];
static unsigned test_stop_control_logs;

void
cluster_qvotec_diagnostic_format(char *out, size_t size)
{
	snprintf(out, size, "qvotec_fixture=passive");
}
void
cluster_storage_quorum_diagnostic_format(char *out, size_t size)
{
	snprintf(out, size, "storage_fixture=passive token_rx=unobserved");
}
uint64
cluster_qvotec_get_self_incarnation(void)
{
	return 17;
}
/* Original epoch read with explicit host publication scheduling. */
static uint64 test_native_epoch = 3;
static void (*test_native_epoch_read_hook)(void);
uint64
cluster_epoch_get_current(void)
{
	if (test_native_epoch_read_hook != NULL) test_native_epoch_read_hook();
	return test_native_epoch;
}

static TimestampTz test_stop_now;
static LWLock *test_stop_locks[8];
static unsigned test_stop_lock_depth;
static ClusterNormalStopPollResult test_stop_observation[25];
bool cluster_shared_config;
static unsigned test_control_owner_polls;

/* Configuration coordination has separate real driver/channel tests. This
 * original-stop fixture has no selected image or channel command. */
void
cluster_config_members_register(void)
{}
void
cluster_shared_config_delivery_lmon_tick(void)
{}
void
cluster_shared_config_delivery_lmon_cancel(void)
{}

void
cluster_cf_retirement_poll(void)
{}
void
cluster_control_retire_lmon_start(void)
{}
void
cluster_control_retire_lmon_tick(void)
{}
/* PRE2 final-send fencing is exercised with the actual outbound/registry/TCP
 * in test_cluster_control_transport, not this stop-loop fixture. */
bool
cluster_control_retire_outbound_allowed(uint8 type pg_attribute_unused(),
										const void *payload pg_attribute_unused(),
										uint16 len pg_attribute_unused())
{
	return true;
}
void
cluster_lock_owners_service_poll(void)
{
	test_control_owner_polls++;
}
static void test_stop_work(bool event);
static int test_stop_wait(WaitEvent *events);
static bool test_producer_case(void);
static void test_producer_prepare(void);
static void test_producer_poll_boundary(unsigned module);
static void test_producer_work_boundary(bool event);
static int test_producer_wait_boundary(WaitEvent *events);
static bool test_collection_on;
static void test_collection_prepare(void);
static void test_collection_work(bool event);
static int test_collection_wait(WaitEvent *events);
static int (*test_collection_extra_wait)(WaitEvent *events);

#include "test_cluster_lmon_stop_service.inc"
static void (*test_collection_barrier_hook)(void);
static void
test_collection_read_barrier(void)
{
	pg_read_barrier_impl();
	if (test_collection_barrier_hook != NULL)
		test_collection_barrier_hook();
}
#undef pg_read_barrier
#define pg_read_barrier() test_collection_read_barrier()
#include "test_cluster_shared_admission_observe.inc"
#undef pg_read_barrier
#define pg_read_barrier() pg_read_barrier_impl()
#include "test_cluster_lmon_producer_observe.inc"

/* Real staging, refusal/requeue, bounded drain and queue observation. Only
 * the unrelated module observations and transport admission are fixtures. */
ClusterNormalStopPollResult test_real_outbound_stop_poll(uint32 *slot, const char **reason);
#define cluster_grd_outbound_normal_stop_poll test_real_outbound_stop_poll
#include "../../backend/cluster/cluster_grd_outbound.c"
#undef cluster_grd_outbound_normal_stop_poll
static ClusterGrdOutboundShared *test_outbound_region;
int MaxBackends = 200;
int max_prepared_xacts = 0;

int
cluster_conf_declared_node_count_early(void)
{
	return 4;
}

Size
add_size(Size left, Size right)
{
	if (left > SIZE_MAX - right)
		abort();
	return left + right;
}

Size
mul_size(Size left, Size right)
{
	if (right != 0 && left > SIZE_MAX / right)
		abort();
	return left * right;
}

static LWLockPadded test_outbound_lock;
static unsigned test_outbound_produced, test_outbound_admitted, test_outbound_attempted;
static bool test_outbound_transport_pending;
static bool test_outbound_event_idle;
ProcessingMode Mode = NormalProcessing;
int cluster_lms_workers = 2;

static bool
test_outbound_case(void)
{
	return test_stop_on && test_stop_case >= 43 && test_stop_case <= 47;
}

static void
test_outbound_publish(void)
{
	ClusterSfDurableGossipMsg msg = { 0 };

	UT_ASSERT_EQ(cl_normal_stop_service_depth, 1);
	msg.msg_version = CLUSTER_SF_DURABLE_GOSSIP_VERSION;
	msg.origin_node = 0;
	msg.durable_lsn = 3500;
	for (uint32 peer = 1; peer <= 3; peer++) {
		UT_ASSERT(cluster_grd_outbound_enqueue_backend_msg(PGRAC_IC_MSG_SMART_FUSION_DURABLE, peer,
														   &msg, sizeof(msg)));
		test_outbound_produced++;
	}
}

void
ExceptionalCondition(const char *conditionName pg_attribute_unused(),
					 const char *fileName pg_attribute_unused(),
					 int lineNumber pg_attribute_unused())
{
	abort();
}

bool
errstart(int e, const char *d pg_attribute_unused())
{
	test_stop_error_level = e;
	return e >= ERROR || (test_stop_on && e == LOG);
}
bool
errstart_cold(int e, const char *d)
{
	return errstart(e, d);
}
void
errfinish(const char *f pg_attribute_unused(), int l pg_attribute_unused(),
		  const char *fn pg_attribute_unused())
{
	if (test_stop_error_level < ERROR)
		return;
	if (test_stop_error_level >= FATAL)
		proc_exit(1);
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	proc_exit(1);
}
void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	proc_exit(1);
}
int
errcode(int s pg_attribute_unused())
{
	return 0;
}
int
errmsg(const char *f pg_attribute_unused(), ...)
{
	return 0;
}
int
errmsg_internal(const char *f pg_attribute_unused(), ...)
{
	return 0;
}
int
errdetail(const char *f, ...)
{
	va_list args;
	va_start(args, f);
	if (test_stop_on && strstr(f, "domain=%s") != NULL)
		vsnprintf(test_stop_last_detail, sizeof(test_stop_last_detail), f, args);
	va_end(args);
	if (test_stop_on && strstr(f, "lmon_duty_started_mono_us=") != NULL) {
		UT_ASSERT_EQ(test_stop_lock_depth, 0);
		test_stop_control_logs++;
		va_start(args, f);
		vsnprintf(test_stop_control_detail, sizeof(test_stop_control_detail), f, args);
		va_end(args);
	}
	if (test_stop_on && strstr(f, "hb_tx_done_calls=") != NULL) {
		UT_ASSERT_EQ(test_stop_lock_depth, 0);
		va_start(args, f);
		vsnprintf(test_stop_heartbeat_detail, sizeof(test_stop_heartbeat_detail), f, args);
		va_end(args);
	}
	return 0;
}
int
errhint(const char *f pg_attribute_unused(), ...)
{
	return 0;
}
void elog_start(const char *f, int l, const char *fn);
void
elog_start(const char *f pg_attribute_unused(), int l pg_attribute_unused(),
		   const char *fn pg_attribute_unused())
{}
void elog_finish(int e, const char *f, ...);
void
elog_finish(int e pg_attribute_unused(), const char *f pg_attribute_unused(), ...)
{}
void
pre_format_elog_string(int n pg_attribute_unused(), const char *d pg_attribute_unused())
{}
char *
format_elog_string(const char *f pg_attribute_unused(), ...)
{
	return NULL;
}

#include "storage/lwlock.h"
#include "storage/shmem.h"
static bool test_lwlock_conditional_result = true;
static int test_lwlock_blocking_calls = 0;
static int test_lwlock_conditional_calls = 0;
static long ready_sleep_us;

void
LWLockInitialize(LWLock *lock pg_attribute_unused(), int tranche_id pg_attribute_unused())
{}
bool
LWLockAcquire(LWLock *lock, LWLockMode mode pg_attribute_unused())
{
	if (test_stop_on) {
		if (test_stop_lock_depth >= lengthof(test_stop_locks))
			abort();
		if (lock == &cl_state->lock)
			UT_ASSERT_EQ(test_stop_lock_depth, 0);
		test_stop_locks[test_stop_lock_depth++] = lock;
	}
	test_lwlock_blocking_calls++;
	return true;
}
bool
LWLockConditionalAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	test_lwlock_conditional_calls++;
	if (test_stop_on && test_lwlock_conditional_result)
		return LWLockAcquire(lock, mode);
	return test_lwlock_conditional_result;
}
void
LWLockRelease(LWLock *lock)
{
	if (test_stop_on) {
		if (test_stop_lock_depth == 0 || test_stop_locks[test_stop_lock_depth - 1] != lock)
			abort();
		test_stop_lock_depth--;
	}
}
void
LWLockReleaseAll(void)
{
	test_stop_lock_depth = 0;
}
void *
ShmemInitStruct(const char *name pg_attribute_unused(), Size size pg_attribute_unused(),
				bool *foundPtr)
{
	if (strcmp(name, "pgrac cluster grd outbound") == 0) {
		UT_ASSERT_EQ(size, cluster_grd_outbound_shmem_size());
		free(test_outbound_region);
		test_outbound_region = calloc(1, size);
		if (test_outbound_region == NULL)
			abort();
		*foundPtr = false;
		return test_outbound_region;
	}
	if (foundPtr != NULL)
		*foundPtr = test_lmon_shmem_found;
	test_lmon_shmem_found = true;
	return &test_lmon_state;
}

LWLockPadded *
GetNamedLWLockTranche(const char *name)
{
	UT_ASSERT(strcmp(name, "ClusterGrdOutbound") == 0);
	return &test_outbound_lock;
}

bool
LWLockHeldByMe(LWLock *lock)
{
	for (unsigned i = 0; i < test_stop_lock_depth; i++)
		if (test_stop_locks[i] == lock)
			return true;
	return false;
}

void
cluster_grd_inc_ges_cleanup_deferred(void)
{}
void
cluster_grd_inc_ges_reply_deferred(void)
{}
void
cluster_grd_inc_ges_reply_dropped(void)
{}

const ClusterICMsgTypeInfo *
cluster_ic_get_msg_type_info(uint8 type pg_attribute_unused())
{
	return NULL; /* Durability gossip is on the CONTROL plane. */
}

int
cluster_gcs_block_payload_shard(uint8 type pg_attribute_unused(),
								const void *payload pg_attribute_unused(),
								uint16 length pg_attribute_unused(),
								int workers pg_attribute_unused())
{
	abort(); /* This test never stages a DATA-plane frame. */
}

bool
cluster_lms_outbound_enqueue(int worker pg_attribute_unused(), uint8 type pg_attribute_unused(),
							 uint32 peer pg_attribute_unused(),
							 const void *payload pg_attribute_unused(),
							 uint16 length pg_attribute_unused())
{
	abort();
}

bool
cluster_grd_work_queue_enqueue(uint32 peer pg_attribute_unused(),
							   const void *payload pg_attribute_unused(),
							   uint16 length pg_attribute_unused())
{
	abort(); /* No synthetic local cleanup acknowledgement. */
}

void
cluster_gcs_block_lmon_prepare_outbound_request(
	GcsBlockRequestPayload *request pg_attribute_unused(), int32 peer pg_attribute_unused())
{
	abort();
}

#include "cluster/cluster_shmem.h"
void
cluster_shmem_register_region(const ClusterShmemRegion *region pg_attribute_unused())
{}

#include "datatype/timestamp.h"
TimestampTz
GetCurrentTimestamp(void)
{
	return test_stop_on ? test_stop_now : 0;
}

/*
 * R1-A O3: instr_time is deliberately sourced from a deterministic
 * monotonic clock while the real LmonMain duty loop runs.  Wall-clock
 * scheduling continues to use the independent GetCurrentTimestamp stub.
 */
int
clock_gettime(clockid_t clock_id pg_attribute_unused(), struct timespec *tp)
{
	uint64 now_ns = 0;

	if (test_lmon_clock_active) {
		int index = Min(test_lmon_clock_calls, 1);

		now_ns = test_lmon_clock_ns[index];
		test_lmon_clock_calls++;
	}

	tp->tv_sec = (time_t)(now_ns / UINT64CONST(1000000000));
	tp->tv_nsec = (long)(now_ns % UINT64CONST(1000000000));
	return 0;
}

/* postmaster-owned wrapper: LMON main never invokes the runtime path
 * here, but cluster_lmon_start() is a thin proxy that forwards to it,
 * so the symbol must resolve at link time. */
pid_t cluster_postmaster_start_lmon(void);
pid_t
cluster_postmaster_start_lmon(void)
{
	return 0;
}

/* Spec-1.11 Sprint B: cluster_lmon.c references
 * cluster_lmon_main_loop_interval GUC + WaitLatch / ResetLatch /
 * MyLatch + cluster_inject framework.  Stubs cover them all --
 * runtime LmonMain is not exercised. */
int cluster_lmon_main_loop_interval = 1000;
int cluster_lmon_slow_iteration_warn_ms = 1000;

#include "cluster/cluster_inject.h"
int cluster_injection_armed_count = 0;
char *cluster_injection_points = NULL;

/*
 * spec-2.2 D5 Step 7 stubs -- cluster_lmon.c now references tier1
 * helpers + WaitEventSet API + cluster_enabled / cluster_interconnect_tier
 * GUCs.  Stub here because this unit test only takes function addresses
 * and never invokes LmonMain at runtime; runtime behaviour is verified
 * at TAP layer (075/076 in spec-2.2 Steps 10-11).
 */
bool cluster_enabled = false;
int cluster_interconnect_tier = 0;			  /* CLUSTER_IC_TIER_STUB */
int cluster_interconnect_rdma_completion = 0; /* CLUSTER_IC_RDMA_COMPLETION_EVENT */

/* spec-2.2 D7 GUCs (cluster_lmon.c references heartbeat_interval_ms). */
int cluster_interconnect_heartbeat_interval_ms = 1000;
int cluster_interconnect_connect_timeout_ms = 5000;
int cluster_interconnect_recv_timeout_ms = 30000;

/* spec-7.2 D1 GUC (cluster_lmon_duty_should_run references it). */
bool cluster_ic_duty_lazy = true;

/* spec-7.2 D4 stub: plane-flip registry probe (skeleton = CONTROL). */
bool
cluster_gcs_block_family_on_data_plane(void)
{
	return false;
}

#include "cluster/cluster_ic_tier1.h"

/* A connected peer's next heartbeat is available while a duty delays the
 * real LmonMain receive phase. Socket/frame verification remains covered by
 * test_cluster_ic_tier1_partial; only that boundary is scripted here. */
static ClusterICPeerStateShmem test_liveness_peer;
static int test_liveness_fd = -1;
static unsigned test_liveness_reads, test_liveness_closes;
static char test_liveness_close_reason[80];

static bool
test_liveness_case(void)
{
	return test_stop_on && test_stop_case >= 39 && test_stop_case <= 42;
}

int
cluster_ic_tier1_listener_bind(void)
{
	return test_stop_on ? 42 : -1;
}
bool
cluster_ic_tier1_accept_one(int *out_peer_fd pg_attribute_unused(),
							int32 *out_peer_id pg_attribute_unused())
{
	if (test_stop_on)
		test_stop_work(true);
	return false;
}
int
cluster_ic_tier1_get_listener_fd(void)
{
	return test_stop_on ? 42 : -1;
}
int
cluster_ic_tier1_get_peer_fd(int32 peer_id)
{
	if (test_liveness_case() && peer_id == 1)
		return test_liveness_fd;
	return -1;
}
bool
cluster_ic_tier1_connect_one(int32 peer_id, int *out_peer_fd)
{
	if (test_liveness_case() && peer_id == 1) {
		*out_peer_fd = test_liveness_fd = 43;
		pg_atomic_write_u64(&test_liveness_peer.heartbeat_send_count, 17);
		pg_atomic_write_u64(&test_liveness_peer.heartbeat_recv_count, 13);
		return true;
	}
	return false;
}
bool
cluster_ic_tier1_finish_connect(int32 peer_id, int peer_fd)
{
	if (test_liveness_case() && peer_id == 1 && peer_fd == test_liveness_fd) {
		test_liveness_peer.last_heartbeat_recv_at = test_stop_now;
		return true;
	}
	return false;
}
bool
cluster_ic_tier1_recv_and_verify_hello(int32 peer_id pg_attribute_unused(),
									   int peer_fd pg_attribute_unused())
{
	return false;
}
ClusterICSendResult
cluster_ic_tier1_send_heartbeat(int32 peer_id pg_attribute_unused())
{
	if (test_liveness_case())
		return CLUSTER_IC_SEND_DONE;
	return CLUSTER_IC_SEND_HARD_ERROR;
}
bool
cluster_ic_tier1_pending_outbound(int32 peer_id pg_attribute_unused())
{
	return false;
}
/* GCS serve-stall round-5: LMON's WRITEABLE arm drains via the frame-free
 * entry now (never re-enters send_heartbeat while backpressured). */
ClusterICSendResult
cluster_ic_tier1_drain_outbound(int32 peer_id pg_attribute_unused())
{
	return CLUSTER_IC_SEND_DONE;
}

ClusterICPeerTransport
cluster_ic_mux_peer_transport(int32 peer_id pg_attribute_unused())
{
	return CLUSTER_IC_PEER_TRANSPORT_TCP;
}

ClusterICSendResult
cluster_ic_send_envelope(uint8 msg_type pg_attribute_unused(),
						 int32 dest_node_id pg_attribute_unused(),
						 const void *payload pg_attribute_unused(),
						 uint32 payload_len pg_attribute_unused())
{
	if (test_outbound_case()) {
		const ClusterSfDurableGossipMsg *msg = payload;
		UT_ASSERT_EQ(cl_normal_stop_service_depth, 1);
		UT_ASSERT_EQ(test_stop_lock_depth, 0);
		UT_ASSERT_EQ(msg_type, PGRAC_IC_MSG_SMART_FUSION_DURABLE);
		UT_ASSERT(dest_node_id >= 1 && dest_node_id <= 3);
		UT_ASSERT_EQ(payload_len, sizeof(*msg));
		UT_ASSERT_EQ(msg->msg_version, CLUSTER_SF_DURABLE_GOSSIP_VERSION);
		UT_ASSERT_EQ(msg->origin_node, 0);
		UT_ASSERT_EQ(msg->durable_lsn, 3500);
		test_outbound_attempted++;
		if (test_stop_case == 44)
			return CLUSTER_IC_SEND_NOT_ADMITTED;
		test_outbound_admitted++;
		if (test_stop_case == 45 && test_lmon_wait_calls == 0) {
			test_outbound_transport_pending = true;
			return CLUSTER_IC_SEND_WOULD_BLOCK;
		}
	}
	return CLUSTER_IC_SEND_DONE;
}

int
cluster_ic_rdma_lmon_cm_fd(void)
{
	return -1;
}

int
cluster_ic_rdma_lmon_completion_fd(void)
{
	return -1;
}

void
cluster_ic_rdma_lmon_start(void)
{}

void
cluster_ic_rdma_lmon_stop(void)
{}

void
cluster_ic_rdma_lmon_handle_cm_events(void)
{}

void
cluster_ic_rdma_retry_dispatch(void)
{}

void
cluster_ic_rdma_lmon_handle_completion_events(void)
{}

void
cluster_ic_chunk_scan_reassembly_timeouts(void)
{}
bool
cluster_ic_tier1_lmon_drain_close_requests(void)
{
	return false;
}

/* spec-2.5 D2.6 stub: LMON tick drain CSSD outbound queue.  Tests don't
 * exercise CSSD shmem;return NULL → drain noop branch in LmonMain. */
#include "cluster/cluster_cssd.h"
ClusterCssdOutboundSlot *
cluster_cssd_outbound_slots(void)
{
	return NULL;
}

/* spec-2.5 D12 stub: CSSD heartbeat dispatch handler registered in
 * postmaster phase 1.  Tests don't dispatch heartbeats here. */
void
cluster_cssd_dispatch_heartbeat(const ClusterICEnvelope *env pg_attribute_unused(),
								const void *payload pg_attribute_unused())
{}

/* spec-2.9 D1 / L104 stub: BOC broadcast dispatch handler registered in
 * postmaster phase 1.  Tests don't dispatch BOC pulses here;  body in
 * cluster_scn.c is not linked into this standalone binary. */
void
cluster_scn_boc_broadcast_handler(const ClusterICEnvelope *env pg_attribute_unused(),
								  const void *payload pg_attribute_unused())
{}

void
cluster_scn_lmon_drain_boc_broadcast(void)
{}

/* spec-2.5 D2.6 stubs: cluster_ic_envelope_build + cluster_ic_send_bytes
 * referenced by LmonMain CSSD drain branch.  drain noop above means body
 * is unreachable in tests, but link must resolve. */
#include "cluster/cluster_ic_envelope.h"
#include "cluster/cluster_ic.h"
bool
cluster_ic_envelope_build(ClusterICEnvelope *env pg_attribute_unused(),
						  uint8 msg_type pg_attribute_unused(),
						  uint32 source_node_id pg_attribute_unused(),
						  uint32 dest_node_id pg_attribute_unused(),
						  const void *payload pg_attribute_unused(),
						  uint32 payload_length pg_attribute_unused())
{
	return true;
}
ClusterICSendResult
cluster_ic_send_bytes(int32 target_node_id pg_attribute_unused(),
					  const void *buf pg_attribute_unused(), size_t len pg_attribute_unused())
{
	return CLUSTER_IC_SEND_DONE;
}
bool
cluster_ic_tier1_recv_heartbeat_drain(int32 peer_id, int peer_fd)
{
	if (test_liveness_case()) {
		UT_ASSERT_EQ(peer_id, 1);
		UT_ASSERT_EQ(peer_fd, test_liveness_fd);
		UT_ASSERT_EQ(cl_normal_stop_service_depth, 1);
		UT_ASSERT_EQ(test_stop_lock_depth, 0);
		test_liveness_reads++;
		if (test_stop_case == 39)
			test_liveness_peer.last_heartbeat_recv_at = test_stop_now;
		return test_stop_case != 41;
	}
	return false;
}
void
cluster_ic_tier1_close_peer(int32 peer_id, const char *reason)
{
	if (test_liveness_case()) {
		UT_ASSERT_EQ(peer_id, 1);
		if (!cluster_normal_stop_protocol_closed())
			test_liveness_closes++;
		test_liveness_fd = -1;
		snprintf(test_liveness_close_reason, sizeof(test_liveness_close_reason), "%s", reason);
	}
}

/* Hardening v1.0.1 stubs (F1 + F2). */
bool
cluster_ic_tier1_continue_hello_send(int32 peer_id pg_attribute_unused(),
									 int peer_fd pg_attribute_unused())
{
	return false;
}
int
cluster_ic_tier1_hello_send_remaining(int32 peer_id pg_attribute_unused())
{
	return 0;
}
bool
cluster_ic_tier1_continue_hello_recv(int anon_slot pg_attribute_unused(),
									 int peer_fd pg_attribute_unused(), int32 *out_learned_peer_id)
{
	if (out_learned_peer_id != NULL)
		*out_learned_peer_id = -1;
	return false;
}
void
cluster_ic_tier1_anon_hello_reset(int anon_slot pg_attribute_unused())
{}
const ClusterICPeerStateShmem *
cluster_ic_tier1_peer_get(int32 peer_id)
{
	if (test_liveness_case() && peer_id == 1)
		return &test_liveness_peer;
	return NULL;
}

/* spec-2.3 D5: cluster_lmon_shmem_init now registers HEARTBEAT msg_type
 * with cluster_ic_router.  Stub the register API so this address-only
 * link test passes without pulling in the whole router. */
#include "cluster/cluster_ic_router.h"
#include "cluster/cluster_startup_exit.h"
static bool test_semantic_ack_registered;
static ClusterICMsgTypeInfo test_semantic_ack_registration;

/* PGRAC: this fixture does not certify startup evidence or CONTROL ingress;
 * the actual registration/handler is tested by test_cluster_startup_exit.
 * Author: SqlRush <sqlrush@gmail.com> */
void
cluster_startup_exit_register(void)
{}

/* Mailbox/collector bodies are exercised by test_cluster_startup_exit. */
void
cluster_startup_exit_shmem_register(void)
{}

void
cluster_startup_exit_lmon_tick(void)
{}

void
cluster_ic_register_msg_type(const ClusterICMsgTypeInfo *info)
{
	if (info != NULL && info->msg_type == PGRAC_IC_MSG_SEMANTIC_ACTIVATION_ACK_V1) {
		test_semantic_ack_registration = *info;
		test_semantic_ack_registered = true;
	}
}

void
cluster_semantic_activation_ack_handler(const ClusterICEnvelope *env pg_attribute_unused(),
										const void *payload pg_attribute_unused())
{}

/* spec-2.32 D4 stub:  cluster_lmon_shmem_init calls cluster_gcs_register_msg_types. */
void
cluster_gcs_register_msg_types(void)
{}

/* spec-2.33 D4 stub:  cluster_lmon_shmem_init also calls
 * cluster_gcs_register_block_msg_types (block-shipping data plane). */
void
cluster_gcs_register_block_msg_types(void)
{}

/* spec-2.38 hardening stubs: LMON registers the SINVAL msg type and
 * drains its outbound queue, but this standalone unit binary does not
 * link cluster_sinval.o. */
void
cluster_sinval_register_msg_type(void)
{}

void
cluster_sinval_drain_outbound_and_broadcast(void)
{}

/* spec-2.39 D5 + D7:  LMON-mediated ack drain + RESET-all broadcast. */
void
cluster_sinval_drain_ack_outbound_and_send(void)
{}
void
cluster_sinval_broadcast_reset_all(void)
{}

/* spec-3.2 D6 + D1 / spec-8.4 D10: gated drain + msg_type register. */
ClusterSemanticAdmissionResult
cluster_tt_status_hint_source_dispatch(ClusterTTStatusHintSourceOp op pg_attribute_unused(),
									   const ClusterTTStatusHintSourceRequest *request
										   pg_attribute_unused())
{
	return CLUSTER_SEMANTIC_ADMISSION_OK;
}
void
cluster_tt_status_hint_register_msg_type(void)
{}

/* spec-5.7 D1 stub:  cluster_lmon_shmem_init registers the HW_ALLOC IC msg
 * types, but this standalone unit binary does not link cluster_hw_ic.o. */
void
cluster_hw_register_ic_msg_types(void)
{}

/* spec-5.7 D6 stub:  cluster_lmon_shmem_init registers the KO_FLUSH IC msg
 * types, but this standalone unit binary does not link cluster_ko_lock.o. */
void
cluster_ko_register_ic_msg_types(void)
{}

/* spec-5.13 D8 stub:  cluster_lmon_shmem_init registers the CLEAN_LEAVE IC msg
 * types, but this standalone unit binary does not link cluster_clean_leave.o. */
void
cluster_clean_leave_register_ic_msg_types(void)
{}

/* spec-5.13 D6 stub:  the LMON tick calls the clean-leave orchestration; this
 * standalone unit binary does not link cluster_clean_leave.o. */
void
cluster_clean_leave_lmon_tick(void)
{}

/* spec-5.18 D9/D10 stubs: the LMON tick drives node removal + registers its IC
 * msg types; this standalone unit binary does not link cluster_node_remove.o. */
void cluster_node_remove_lmon_tick(void);
void
cluster_node_remove_lmon_tick(void)
{}
void cluster_node_remove_register_ic_msg_types(void);
void
cluster_node_remove_register_ic_msg_types(void)
{}

/* spec-6.5 D1/D4 stubs: cluster_lmon registers and ticks the backup
 * coordinator/peer ACK path, but this standalone unit binary intentionally
 * does not link cluster_backup.o or backend backup symbols. */
void cluster_backup_register_ic_msg_types(void);
void
cluster_backup_register_ic_msg_types(void)
{}
void cluster_backup_lmon_tick(void);
void
cluster_backup_lmon_tick(void)
{}

/* spec-5.22e D5-2 stub: LmonMain also ticks the undo horizon publisher and
 * registers its msg type (cluster_undo_horizon_ic.c not linked here). */
void cluster_undo_horizon_lmon_tick(void);
void
cluster_undo_horizon_lmon_tick(void)
{}
void cluster_undo_horizon_register_ic_msg_types(void);
void
cluster_undo_horizon_register_ic_msg_types(void)
{}

/* spec-6.2 D7 stub: cluster_lmon_shmem_init registers Smart Fusion durable
 * gossip IC msg types; this standalone unit binary does not link
 * cluster_sf_dep.o. */
void
cluster_sf_dep_register_ic_msg_types(void)
{}

/* The real publisher/rate cap execute in test_cluster_sf_dep. Here its
 * due-publication boundary stages actual frames in the real outbound ring. */
void cluster_sf_origin_durable_lmon_tick(void);
void
cluster_sf_origin_durable_lmon_tick(void)
{
	if (test_outbound_case() && test_stop_case != 47)
		test_outbound_publish();
}

/* spec-2.2 additive amendment (spec-5.22e D5 prereq) stub:
 * cluster_lmon_shmem_init registers the PEER_CAPS_REPLY msg type; this
 * standalone unit binary does not link cluster_ic_tier1.o. */
void
cluster_ic_tier1_register_caps_reply_msg_type(void)
{}

/* GCS-race round-3 P0-1 stubs: LmonMain ticks the xid wrap barrier and
 * cluster_lmon_shmem_init registers its DISABLE/ACK msg types; this
 * standalone unit binary does not link cluster_xid_wrap_barrier.o. */
void cluster_xid_wrap_barrier_lmon_tick(void);
void
cluster_xid_wrap_barrier_lmon_tick(void)
{}
void cluster_xid_wrap_barrier_register_ic_msg_types(void);
void
cluster_xid_wrap_barrier_register_ic_msg_types(void)
{}

/* spec-2.2 D5 LMON drive references cluster_conf_lookup_node + cluster_node_id. */
const struct ClusterNodeInfo *
cluster_conf_lookup_node(int32 node_id)
{
	static struct ClusterNodeInfo peer;
	if (test_liveness_case() && node_id == 1)
		return &peer;
	return NULL;
}
int cluster_node_id = -1;

/* WaitEventSet API stubs (storage/latch.h).  Never invoked at unit-test
 * runtime because the test doesn't call LmonMain. */
struct WaitEventSet;
struct WaitEvent;
typedef struct WaitEventSet WaitEventSet;
typedef struct WaitEvent WaitEvent;

/* CurrentMemoryContext type is MemoryContext (struct MemoryContextData *)
 * declared in utils/memutils.h indirectly via cluster_lmon.c includes. */
MemoryContext CurrentMemoryContext = NULL;
WaitEventSet *
CreateWaitEventSet(MemoryContext cxt pg_attribute_unused(), int nevents pg_attribute_unused())
{
	return test_stop_on ? (WaitEventSet *)(uintptr_t)1 : NULL;
}
int
AddWaitEventToSet(WaitEventSet *set pg_attribute_unused(), uint32 events pg_attribute_unused(),
				  pgsocket fd pg_attribute_unused(), Latch *latch pg_attribute_unused(),
				  void *user_data pg_attribute_unused())
{
	return -1;
}
int
WaitEventSetWait(WaitEventSet *set pg_attribute_unused(), long timeout pg_attribute_unused(),
				 WaitEvent *occurred_events, int nevents pg_attribute_unused(),
				 uint32 wait_event_info pg_attribute_unused())
{
	if (test_stop_on)
		return test_stop_wait(occurred_events);
	return 0;
}
void
FreeWaitEventSet(WaitEventSet *set pg_attribute_unused())
{
	if (test_stop_on) {
		if (test_liveness_case() && cl_normal_stop_service_depth == 1) {
			UT_ASSERT_EQ(test_stop_lock_depth, 0);
			return; /* Live connection state changed: rebuild, not exit. */
		}
		UT_ASSERT_EQ(cl_normal_stop_service_depth, 0);
		if (test_stop_case == 10 || test_stop_case == 46)
			UT_ASSERT_EQ(test_stop_polls, 0);
		else
			UT_ASSERT(test_stop_polls >= 6);
		test_stop_frees++;
		if (test_stop_case == 7)
			cluster_normal_stop_fail(CLUSTER_NORMAL_STOP_FAILURE_MODULE);
	}
}
void
cluster_injection_run(const char *name pg_attribute_unused())
{}
/* spec-1.14.1 F20 stub: cluster_*_start() now calls should_skip. */
bool
cluster_injection_should_skip(const char *name pg_attribute_unused())
{
	return false;
}

/* libpq + procsignal stubs (pulled in transitively via cluster_lmon.c
 * includes; LmonMain runtime is not invoked). */
struct sigaction;
typedef void (*pqsigfunc)(int);
pqsigfunc
pqsignal(int signum pg_attribute_unused(), pqsigfunc handler pg_attribute_unused())
{
	return handler;
}
void
SignalHandlerForConfigReload(int sig pg_attribute_unused())
{}
void
SignalHandlerForShutdownRequest(int sig pg_attribute_unused())
{}
void
procsignal_sigusr1_handler(int sig pg_attribute_unused())
{}
sigset_t UnBlockSig;
void
ProcessConfigFile(GucContext context pg_attribute_unused())
{}

void
init_ps_display(const char *fixed_part pg_attribute_unused())
{}

void
proc_exit(int code)
{
	pg_on_exit_callback callback = test_stop_exit_callback;
	test_stop_exit_callback = NULL; /* native before_shmem_exit pops first */
	test_stop_exit_code = code;
	if (callback != NULL)
		callback(code, 0);
	if (test_lmon_exit_armed)
		longjmp(test_lmon_exit_jump, 1);
	abort();
}

#include "utils/timestamp.h"

/* CHECK_FOR_INTERRUPTS stubs */
volatile sig_atomic_t InterruptPending = false;
void
ProcessInterrupts(void)
{}

void
pg_usleep(long microsec)
{
	ready_sleep_us += microsec;
}

/* Sprint B: Latch / WaitLatch / ResetLatch stubs (LmonMain runtime
 * is not invoked at unit-test level). */
struct Latch *MyLatch = NULL;
void
SetLatch(struct Latch *latch pg_attribute_unused())
{}
int
WaitLatch(struct Latch *latch pg_attribute_unused(), int wakeEvents pg_attribute_unused(),
		  long timeout pg_attribute_unused(), uint32 wait_event_info pg_attribute_unused())
{
	if (test_stop_on)
		return test_stop_wait(NULL);
	test_lmon_wait_calls++;
	ShutdownRequestPending = true;
	return 0;
}
void
ResetLatch(struct Latch *latch pg_attribute_unused())
{}

#include "storage/ipc.h"
void
on_shmem_exit(pg_on_exit_callback function pg_attribute_unused(), Datum arg pg_attribute_unused())
{}
void
before_shmem_exit(pg_on_exit_callback function, Datum arg)
{
	if (test_stop_exit_callback != NULL || arg != 0)
		abort();
	test_stop_exit_callback = function;
}

/* cluster_lmon.c references MyBackendType (set by LmonMain). */
#include "miscadmin.h"
BackendType MyBackendType = B_INVALID;

/* spec-2.28 Sprint A Step 3 stub:  cluster_lmon.c now calls
 * cluster_fence_lmon_tick() in its main loop (D5).  Empty stub for
 * unit-test link;real broadcast logic is in cluster_fence.c +
 * verified by test_cluster_fence T-fence-2/3/4/5/6 + 098 TAP. */
void cluster_fence_lmon_tick(void);
void
cluster_fence_lmon_tick(void)
{
	if (test_stop_on)
		test_stop_work(false);
	if (test_lmon_seed_saturation) {
		test_lmon_state.timed_duty_sample_count = PG_UINT64_MAX;
		test_lmon_state.total_iter_us = PG_UINT64_MAX - 5;
		test_lmon_seed_saturation = false;
	}
}

/* spec-2.29 Sprint A Step 2 stub: cluster_lmon.c now calls
 * cluster_reconfig_lmon_tick() in its main loop.  Empty stub for
 * unit-test link;real coordinator behavior is covered by
 * test_cluster_reconfig and TAP 099. */
void cluster_reconfig_lmon_tick(void);
void
cluster_reconfig_lmon_tick(void)
{}

void
cluster_thread_recovery_lmon_tick(void)
{}

void
cluster_thread_recovery_lmon_shutdown(void)
{}

void cluster_semantic_activation_lmon_tick(void);
void
cluster_semantic_activation_lmon_tick(void)
{}

/* spec-2.16 D8 L104 stub:  cluster_lmon.c calls cluster_grd_lmon_tick_
 * dead_sweep() each tick before reconfig_lmon_tick.  test_cluster_lmon
 * standalone doesn't link cluster_grd.o,  vacuous stub. */
void cluster_grd_lmon_tick_dead_sweep(void);
void
cluster_grd_lmon_tick_dead_sweep(void)
{}

int cluster_grd_reclaim_sweep(void);
int
cluster_grd_reclaim_sweep(void)
{
	return 0;
}

void
cluster_pcm_lock_lmon_reclaim_tick(void)
{
	test_pcm_reclaim_ticks++;
}

/* spec-5.10 fix-forward — cluster_lmon.c calls the runtime-off starvation sweep. */
uint32 cluster_grd_lmon_tick_starvation_sweep(void);
uint32
cluster_grd_lmon_tick_starvation_sweep(void)
{
	return 0;
}

/* spec-4.6 D1 L104 stub:  cluster_lmon.c calls cluster_grd_recovery_
 * lmon_tick() after reconfig_lmon_tick (P0-P7 recovery sequence).
 * Standalone fixture doesn't link cluster_grd.o;  vacuous stub. */
void cluster_grd_recovery_lmon_tick(void);
void
cluster_grd_recovery_lmon_tick(void)
{}

void cluster_gcs_block_pcm_x_formation_tick(void);
void
cluster_gcs_block_pcm_x_formation_tick(void)
{}

bool
cluster_gcs_block_resource_x_cutover_tick(void)
{
	return false;
}

/* spec-2.34 D6 L104 stub:  cluster_lmon.c LMON tick body calls
 * cluster_gcs_block_dedup_sweep_expired(now).  Standalone fixture has
 * no dedup HTAB linked; vacuous stub. */
void cluster_gcs_block_dedup_sweep_expired(TimestampTz now);
void
cluster_gcs_block_dedup_sweep_expired(TimestampTz now pg_attribute_unused())
{}

/* spec-6.12h D-h2 stub:  LMON tick body drains the PI-discard note ring.
 * Standalone fixture has no gcs_block shmem linked; vacuous stub. */
void cluster_gcs_block_pi_discard_drain(void);
void
cluster_gcs_block_pi_discard_drain(void)
{}

/* spec-2.17 Step 5 L104 stub:  cluster_grd_deadlock_lmon_tick wired
 * into LMON tick body after dead sweep. */
void cluster_grd_deadlock_lmon_tick(void);
void
cluster_grd_deadlock_lmon_tick(void)
{}

/* spec-2.18 Sprint A Step 3 D8 L104 stub:  cluster_lms_owns_grant
 * gates LMON ges drain path so LMS owns grant once READY. */
bool cluster_lms_owns_grant(void);
bool
cluster_lms_owns_grant(void)
{
	return false;
}

int
cluster_ges_lmon_drain_work_queue(void)
{
	return 0;
}

/* spec-6.12b — LmonMain ships finished CR-server results each tick; stub it
 * (no LMS / no IC in the lmon unit harness). */
void
cluster_lms_cr_ship_ready(void)
{}

/* spec-5.16 — LmonMain sweeps abandoned reply-wait tombstones each tick; stub it
 * (real impl in cluster_ges_reply_wait.o, not linked into this standalone test). */
int
cluster_ges_reply_wait_sweep_timeout(TimestampTz now pg_attribute_unused())
{
	return 0;
}

int
cluster_gcs_block_lmon_drain_direct_land_aborts(void)
{
	return 0;
}

void
cluster_lms_native_probe_retry_tick(void)
{}

/* spec-2.13 D8 / L104 stubs: cluster_lmon.c registers 2 GES handler
 * function pointers (cluster_ges_{request,reply}_handler) into the
 * ICMsgType registry in postmaster phase 1.  test_cluster_lmon
 * standalone binary doesn't link cluster_ges.o, so symbols need
 * vacuous stubs to satisfy the linker.  Real handler behavior
 * verified by test_cluster_ges T-ges-1 a/b/c/d/e. */
void
cluster_ges_request_handler(const ClusterICEnvelope *env pg_attribute_unused(),
							const void *payload pg_attribute_unused())
{}

void
cluster_ges_reply_handler(const ClusterICEnvelope *env pg_attribute_unused(),
						  const void *payload pg_attribute_unused())
{}

/* spec-2.14 D12 / L104 stub: cluster_lmon.c calls
 * cluster_grd_master_map_init() at postmaster phase 1.  Vacuous stub
 * for standalone link;  real master_map init behavior verified by
 * test_cluster_grd T-grd-1d (sparse declared list). */
void
cluster_grd_master_map_init(void)
{}

void
cluster_grd_recovery_authority_lmon_tick(void)
{}


UT_DEFINE_GLOBALS();


/* ============================================================
 * Compile-time anchors
 * ============================================================ */

UT_TEST(test_lmon_status_enum_values_frozen)
{
	UT_ASSERT_EQ((int)CLUSTER_LMON_NOT_STARTED, 0);
	UT_ASSERT_EQ((int)CLUSTER_LMON_SPAWNING, 1);
	UT_ASSERT_EQ((int)CLUSTER_LMON_READY, 2);
	UT_ASSERT_EQ((int)CLUSTER_LMON_SHUTTING_DOWN, 3);
	UT_ASSERT_EQ((int)CLUSTER_LMON_EXITED, 4);
	UT_ASSERT_EQ((int)CLUSTER_LMON_STATUS_LAST, 4);
}


UT_TEST(test_lmon_shared_state_size_under_4kb)
{
	/* Catch accidental field bloat early (typical size ~80 bytes). */
	UT_ASSERT(sizeof(ClusterLmonSharedState) < 4096);
}


UT_TEST(test_lmon_status_to_string_lookup)
{
	int i;

	for (i = 0; i <= (int)CLUSTER_LMON_STATUS_LAST; i++) {
		const char *s = cluster_lmon_status_to_string((ClusterLmonStatus)i);
		UT_ASSERT_NOT_NULL(s);
		if (s != NULL)
			UT_ASSERT(s[0] != '\0');
	}
}


UT_TEST(test_lmon_status_unknown_returns_unknown)
{
	const char *neg = cluster_lmon_status_to_string((ClusterLmonStatus)-1);
	const char *over
		= cluster_lmon_status_to_string((ClusterLmonStatus)((int)CLUSTER_LMON_STATUS_LAST + 1));

	UT_ASSERT_STR_EQ(neg, "(unknown)");
	UT_ASSERT_STR_EQ(over, "(unknown)");
}


UT_TEST(test_lmon_public_symbols_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_lmon_start);
	UT_ASSERT_NOT_NULL((void *)cluster_lmon_wait_for_ready);
	UT_ASSERT_NOT_NULL((void *)cluster_lmon_status);
	UT_ASSERT_NOT_NULL((void *)cluster_lmon_status_to_string);
	UT_ASSERT_NOT_NULL((void *)cluster_lmon_shmem_size);
	UT_ASSERT_NOT_NULL((void *)cluster_lmon_shmem_init);
	UT_ASSERT_NOT_NULL((void *)cluster_lmon_shmem_register);
	UT_ASSERT_NOT_NULL((void *)cluster_lmon_last_iter_us);
	UT_ASSERT_NOT_NULL((void *)cluster_lmon_max_iter_us);
	UT_ASSERT_NOT_NULL((void *)cluster_lmon_slow_iter_count);
	UT_ASSERT_NOT_NULL((void *)cluster_lmon_marker_complete_wakeup);
	UT_ASSERT_NOT_NULL((void *)LmonMain);
}

UT_TEST(test_lmon_iteration_counters_null_safe)
{
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_last_iter_us(), 0ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_max_iter_us(), 0ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_slow_iter_count(), 0ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_timed_duty_sample_count(), 0ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_total_iter_us(), 0ULL);
	cluster_lmon_marker_complete_wakeup();
}

UT_TEST(test_lmon_registers_semantic_ack_control_handler_without_broadcast)
{
	test_semantic_ack_registered = false;
	memset(&test_semantic_ack_registration, 0, sizeof(test_semantic_ack_registration));
	cluster_lmon_shmem_init();

	UT_ASSERT(test_semantic_ack_registered);
	UT_ASSERT_EQ(test_semantic_ack_registration.msg_type, PGRAC_IC_MSG_SEMANTIC_ACTIVATION_ACK_V1);
	UT_ASSERT_STR_EQ(test_semantic_ack_registration.name, "semantic_activation_ack_v1");
	UT_ASSERT_EQ(test_semantic_ack_registration.allowed_producer_mask, CLUSTER_IC_PRODUCER_LMON);
	UT_ASSERT(!test_semantic_ack_registration.broadcast_ok);
	UT_ASSERT(test_semantic_ack_registration.handler == cluster_semantic_activation_ack_handler);
	UT_ASSERT_EQ(test_semantic_ack_registration.plane, CLUSTER_IC_PLANE_CONTROL);
}

static void
run_one_real_lmon_duty(uint64 start_us, uint64 finish_us, bool seed_saturation)
{
	if (!test_lmon_shmem_found)
		cluster_lmon_shmem_init();

	IsUnderPostmaster = true;
	MyAuxProcType = LmonProcess;
	cluster_enabled = false;
	ConfigReloadPending = false;
	ShutdownRequestPending = false;
	test_lmon_state.shutdown_requested = false;
	test_lmon_wait_calls = 0;
	test_lmon_clock_ns[0] = start_us * UINT64CONST(1000);
	test_lmon_clock_ns[1] = finish_us * UINT64CONST(1000);
	test_lmon_clock_calls = 0;
	test_lmon_clock_active = true;
	test_lmon_seed_saturation = seed_saturation;
	test_pcm_reclaim_ticks = 0;
	test_lmon_exit_armed = true;

	if (test_producer_case())
		test_producer_prepare();
	if (setjmp(test_lmon_exit_jump) == 0)
		LmonMain();

	test_lmon_exit_armed = false;
	test_lmon_clock_active = false;
	IsUnderPostmaster = false;
}

/*
 * R1-A O3: execute the real disabled-interconnect LMON loop once.  The
 * recorder consumes one monotonic interval and publishes every member of
 * the old timing triple plus the new exact count/time pair from that same
 * elapsed value.  WaitLatch requests shutdown only after the completed duty.
 */
UT_TEST(test_lmon_completed_duty_records_one_exact_timed_pair)
{
	uint64 sample_count = 0;
	uint64 total_us = 0;

	cluster_lmon_slow_iteration_warn_ms = 1;
	run_one_real_lmon_duty(500, 2000, false);

	UT_ASSERT_EQ((unsigned long long)cluster_lmon_last_iter_us(), 1500ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_max_iter_us(), 1500ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_slow_iter_count(), 1ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_timed_duty_sample_count(), 1ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_total_iter_us(), 1500ULL);
	UT_ASSERT_EQ((long long)cluster_lmon_main_loop_iters(), 1LL);
	UT_ASSERT_EQ(test_lmon_clock_calls, 2);
	UT_ASSERT_EQ(test_lmon_wait_calls, 1);
	UT_ASSERT_EQ(pg_atomic_read_u64(&test_lmon_state.diagnostic_duty_started_mono_us), 500);
	UT_ASSERT_EQ(pg_atomic_read_u64(&test_lmon_state.diagnostic_duty_finished_mono_us), 2000);

	cluster_lmon_timed_duty_pair(&sample_count, &total_us);
	UT_ASSERT_EQ((unsigned long long)sample_count, 1ULL);
	UT_ASSERT_EQ((unsigned long long)total_us, 1500ULL);
}

UT_TEST(test_lmon_zero_elapsed_is_still_one_completed_sample)
{
	cluster_lmon_slow_iteration_warn_ms = 1;
	run_one_real_lmon_duty(700, 700, false);

	UT_ASSERT_EQ((unsigned long long)cluster_lmon_last_iter_us(), 0ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_max_iter_us(), 0ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_slow_iter_count(), 0ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_timed_duty_sample_count(), 1ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_total_iter_us(), 0ULL);
	UT_ASSERT_EQ((long long)cluster_lmon_main_loop_iters(), 1LL);
	UT_ASSERT_EQ(test_lmon_clock_calls, 2);
	UT_ASSERT_EQ(test_lmon_wait_calls, 1);
}

UT_TEST(test_lmon_timed_pair_saturates_without_wrapping)
{
	cluster_lmon_slow_iteration_warn_ms = 1;
	run_one_real_lmon_duty(900, 910, true);

	UT_ASSERT_EQ((unsigned long long)cluster_lmon_last_iter_us(), 10ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_max_iter_us(), 10ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_slow_iter_count(), 0ULL);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_timed_duty_sample_count(), PG_UINT64_MAX);
	UT_ASSERT_EQ((unsigned long long)cluster_lmon_total_iter_us(), PG_UINT64_MAX);
	UT_ASSERT_EQ((long long)cluster_lmon_main_loop_iters(), 1LL);
	UT_ASSERT_EQ(test_lmon_clock_calls, 2);
	UT_ASSERT_EQ(test_lmon_wait_calls, 1);
}

UT_TEST(test_lmon_runs_pcm_reclaim_once_per_duty)
{
	run_one_real_lmon_duty(920, 930, false);
	UT_ASSERT_EQ(test_pcm_reclaim_ticks, 1);
}

/*
 * spec-7.2 D1 -- duty classification truth table (§3.7).
 *
 *	Pins EVERY ClusterLmonDuty row to its never-lazy / lazy-able class.
 *	Re-classifying a duty (or adding one) MUST update this table
 *	deliberately -- that is the anti-drift gate against a future spec
 *	silently sliding a correctness family into the lazy set.
 */
UT_TEST(test_lmon_duty_lazy_truth_table)
{
	/* never-lazy (correctness families) */
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_LIVENESS));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_FENCE));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_GRD_DEAD_SWEEP));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_GRD_RECLAIM));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_GRD_STARVATION_SWEEP));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_DEADLOCK));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_GES_REPLY_WAIT_SWEEP));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_DIRECT_LAND_ABORTS));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_LMS_NATIVE_PROBE_RETRY));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_CLEAN_LEAVE));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_NODE_REMOVE));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_RECONFIG));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_GRD_RECOVERY));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_BOC_BROADCAST));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_SINVAL_RESET_ALL));
	UT_ASSERT(!cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_PI_DISCARD));
	/* lazy-able (queue-consumption families) */
	UT_ASSERT(cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_GES_WORK_QUEUE));
	UT_ASSERT(cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_SHIP_READY));
	UT_ASSERT(cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_GRD_OUTBOUND));
	UT_ASSERT(cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_SINVAL_OUT));
	UT_ASSERT(cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_SINVAL_ACK_OUT));
	UT_ASSERT(cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_TT_HINT));
	UT_ASSERT(cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_DEDUP_TTL));
	UT_ASSERT(cluster_lmon_duty_is_lazy(CLUSTER_LMON_DUTY_BACKUP));
	/* enum shape: lazy block is contiguous + fits the uint32 bitmask */
	UT_ASSERT_EQ(CLUSTER_LMON_DUTY_N - CLUSTER_LMON_DUTY_LAZY_FIRST, 8);
	/* pre-shmem safety: mark is a no-op, should_run fails open (true) */
	cluster_lmon_duty_mark_dirty(CLUSTER_LMON_DUTY_GRD_OUTBOUND);
	UT_ASSERT(cluster_lmon_duty_should_run(CLUSTER_LMON_DUTY_GRD_OUTBOUND, false));
	UT_ASSERT(cluster_lmon_duty_should_run(CLUSTER_LMON_DUTY_FENCE, false));
}


UT_TEST(test_lmon_pid_no_pgproc_never_uses_blocking_lwlock)
{
	PGPROC fake_proc;

	cluster_lmon_shmem_init();
	test_lmon_state.pid = 4321;
	MyProc = NULL;
	test_lwlock_blocking_calls = 0;
	test_lwlock_conditional_calls = 0;
	test_lwlock_conditional_result = false;
	UT_ASSERT_EQ((int)cluster_lmon_pid(), 0);
	UT_ASSERT_EQ(test_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(test_lwlock_conditional_calls, 1);

	test_lwlock_conditional_result = true;
	UT_ASSERT_EQ((int)cluster_lmon_pid(), 4321);
	UT_ASSERT_EQ(test_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(test_lwlock_conditional_calls, 2);

	memset(&fake_proc, 0, sizeof(fake_proc));
	MyProc = &fake_proc;
	test_lwlock_blocking_calls = 0;
	test_lwlock_conditional_calls = 0;
	UT_ASSERT_EQ((int)cluster_lmon_pid(), 4321);
	UT_ASSERT_EQ(test_lwlock_blocking_calls, 1);
	UT_ASSERT_EQ(test_lwlock_conditional_calls, 0);
	MyProc = NULL;
}


/* Full production LmonMain and original service functions, with only the
 * module observations, controller publication and socket readiness supplied
 * by this harness. No fabricated transport shutdown is used as an idle poll. */
static ClusterNormalStopPollResult
test_stop_poll(unsigned module)
{
	UT_ASSERT(test_stop_on);
	UT_ASSERT_EQ(cl_normal_stop_service_depth, 0);
	UT_ASSERT_EQ(test_stop_lock_depth, 0);
	UT_ASSERT_EQ(test_stop_frees, 0);
	test_stop_polls++;
	if (test_producer_case())
		test_producer_poll_boundary(module);
	return test_stop_observation[module];
}
/* Mailbox owners are explicit observations here; their actual transport and
 * physical consumers have dedicated DATA/writeback/WAL-cut suites. */
void
cluster_pi_data_register_v1(void)
{}
void
cluster_pi_data_shmem_register_v1(void)
{}
void
cluster_pi_data_lmon_tick_v1(void)
{}
void
cluster_pi_writeback_register_v1(void)
{}
void
cluster_pi_writeback_shmem_register_v1(void)
{}
void
cluster_pi_writeback_lmon_tick_v1(void)
{}
void
cluster_ko_lmon_tick_v2(void)
{}
void
cluster_wal_cut_register_v1(void)
{}
void
cluster_wal_cut_shmem_register_v1(void)
{}
void
cluster_wal_cut_lmon_tick_v1(void)
{}
ClusterNormalStopPollResult
cluster_pi_data_normal_stop_poll_v1(const char **reason)
{
	*reason = "FIXTURE_PI_DATA";
	return test_stop_poll(21);
}
ClusterNormalStopPollResult
cluster_pi_writeback_normal_stop_poll_v1(const char **reason)
{
	*reason = "FIXTURE_PI_WRITEBACK";
	return test_stop_poll(22);
}
ClusterNormalStopPollResult
cluster_ko_shared_normal_stop_poll_v2(const char **reason)
{
	*reason = "FIXTURE_SHARED_KO";
	return test_stop_poll(24);
}
ClusterNormalStopPollResult
cluster_wal_cut_normal_stop_poll_v1(const char **reason)
{
	*reason = "FIXTURE_WAL_CUT";
	return test_stop_poll(23);
}
bool
cluster_control_request_empty(void)
{
	return test_stop_poll(20) == CLUSTER_NORMAL_STOP_READY;
}
ClusterNormalStopPollResult
cluster_grd_work_queue_normal_stop_poll(uint32 *slot, const char **reason)
{
	*slot = 0;
	*reason = "FIXTURE_WORK_QUEUE";
	return test_stop_poll(0);
}
ClusterNormalStopPollResult
cluster_grd_outbound_normal_stop_poll(uint32 *slot, const char **reason)
{
	if (test_outbound_case()) {
		ClusterNormalStopPollResult result;
		(void)test_stop_poll(1);
		result = test_real_outbound_stop_poll(slot, reason);
		if (test_stop_case == 47 && test_stop_events != 0 && test_stop_duties == 1)
			test_outbound_event_idle = result == CLUSTER_NORMAL_STOP_READY;
		return result;
	}
	*slot = 0;
	*reason = "FIXTURE_OUTBOUND";
	return test_stop_poll(1);
}
ClusterNormalStopPollResult
cluster_cr_server_normal_stop_poll(int *slot, const char **reason)
{
	*slot = 0;
	*reason = "FIXTURE_CR";
	return test_stop_poll(2);
}
ClusterNormalStopPollResult
cluster_lms_native_probe_normal_stop_poll(int *slot, const char **reason)
{
	*slot = 0;
	*reason = "FIXTURE_NATIVE_PROBE";
	return test_stop_poll(3);
}
ClusterNormalStopPollResult
cluster_gcs_block_normal_stop_local_poll(int *slot, const char **reason)
{
	*slot = 0;
	*reason = "FIXTURE_GCS_LOCAL";
	return test_stop_poll(4);
}
ClusterNormalStopPollResult
cluster_ic_normal_stop_poll(const char **domain, int *peer, uint32 *seq, const char **reason)
{
	*domain = "FIXTURE_IC";
	*peer = 1;
	*seq = 0;
	*reason = "FIXTURE_RETAINED_TAIL";
	if (test_outbound_case() && test_outbound_transport_pending) {
		(void)test_stop_poll(5);
		return CLUSTER_NORMAL_STOP_PENDING;
	}
	return test_stop_poll(5);
}

ClusterNormalStopPollResult
cluster_semantic_normal_stop_poll(const char **domain, uint64 *key, const char **reason)
{
	*domain = "FIXTURE_R4";
	*key = 16;
	*reason = "FIXTURE_UNCONSUMED_R4_OWNER";
	return test_stop_poll(6);
}

ClusterNormalStopPollResult
cluster_scn_normal_stop_poll(const char **domain, uint64 *key, const char **reason)
{
	*domain = "FIXTURE_SCN";
	*key = 1;
	*reason = "FIXTURE_SCN_BOC_PENDING";
	return test_stop_poll(7);
}

ClusterNormalStopPollResult
cluster_reconfig_normal_stop_poll(const char **domain, uint64 *key, const char **reason)
{
	*domain = "FIXTURE_RECONFIG";
	*key = 1;
	*reason = "FIXTURE_MARKER_OWNER_PENDING";
	return test_stop_poll(8);
}

ClusterNormalStopPollResult
cluster_clean_leave_normal_stop_local_poll(int *peer, const char **reason)
{
	*peer = 1;
	*reason = "FIXTURE_RETAINED_CLOSE_CONTROL";
	return test_stop_poll(9);
}

ClusterNormalStopPollResult
cluster_node_remove_normal_stop_poll(const char **domain, uint64 *key, const char **reason)
{
	*domain = "FIXTURE_NODE_REMOVE";
	*key = 1;
	*reason = "FIXTURE_NODE_REMOVE_OWNER_PENDING";
	return test_stop_poll(10);
}

ClusterNormalStopPollResult
cluster_fence_normal_stop_poll(const char **domain, uint64 *key, const char **reason)
{
	*domain = "FIXTURE_FENCE";
	*key = 1;
	*reason = "FIXTURE_SELF_REQUEST";
	return test_stop_poll(11);
}

ClusterNormalStopPollResult
cluster_write_fence_normal_stop_poll(const char **domain, uint64 *key, const char **reason)
{
	*domain = "FIXTURE_WRITE_FENCE";
	*key = 1;
	*reason = "FIXTURE_MARKER_OWNER";
	return test_stop_poll(12);
}

ClusterNormalStopPollResult
cluster_cf_normal_stop_poll(bool post_checkpoint, const char **reason)
{
	UT_ASSERT(!post_checkpoint); /* shared join hint awaits the original checkpoint */
	*reason = "FIXTURE_CF_OWNER";
	return test_stop_poll(13);
}

ClusterNormalStopPollResult
cluster_recovery_normal_stop_poll(const char **domain, uint64 *key, const char **reason)
{
	*domain = "FIXTURE_RECOVERY";
	*key = 128;
	*reason = "FIXTURE_REPLAY_OWNER";
	return test_stop_poll(14);
}

ClusterNormalStopPollResult
cluster_backup_normal_stop_poll(const char **domain, uint64 *key, const char **reason)
{
	*domain = "FIXTURE_BACKUP";
	*key = 127;
	*reason = "FIXTURE_BACKUP_OWNER";
	return test_stop_poll(15);
}

ClusterNormalStopPollResult
cluster_mrp_normal_stop_poll(const char **domain, uint64 *key, const char **reason)
{
	*domain = "FIXTURE_MRP";
	*key = 1;
	*reason = "FIXTURE_PRIMARY_STATE";
	return test_stop_poll(16);
}

ClusterNormalStopPollResult
cluster_gcs_dedup_normal_stop_poll(const char **domain, uint64 *key, const char **reason)
{
	*domain = "FIXTURE_GCS_DEDUP";
	*key = 1037;
	*reason = "FIXTURE_GCS_UNCOMPLETED";
	return test_stop_poll(17);
}

ClusterNormalStopPollResult
cluster_ges_dedup_normal_stop_poll(const char **domain, uint64 *key, const char **reason)
{
	*domain = "FIXTURE_GES_DEDUP";
	*key = 1038;
	*reason = "FIXTURE_GES_UNCOMPLETED";
	return test_stop_poll(18);
}

ClusterNormalStopPollResult
cluster_lmd_probe_normal_stop_poll(uint64 *key, const char **reason)
{
	*key = 81;
	*reason = "FIXTURE_LMD_PROBE";
	return test_stop_poll(19);
}

static void
test_stop_work(bool event)
{
	if (test_producer_case())
		test_producer_work_boundary(event);
	UT_ASSERT_EQ(cl_normal_stop_service_depth, 1);
	UT_ASSERT_EQ(test_stop_lock_depth, 0);
	if (event)
		test_stop_events++;
	else
		test_stop_duties++;
	if (test_outbound_case()) {
		if (!event)
			test_stop_now += INT64CONST(1000000); /* Every pass spans the gossip period. */
		else if (test_stop_case == 47)
			test_outbound_publish();
	}
	if (test_liveness_case() && !event && test_stop_duties == 2)
		test_stop_now += test_stop_case == 42 ? INT64CONST(1000000) : INT64CONST(4000000);
	if (test_stop_case == 2 && !event && test_stop_duties == 1) {
		UT_ASSERT(!cluster_normal_stop_requested());
		pg_atomic_write_u32(&cl_normal_stop->requested, 1); /* postmaster boundary */
		UT_ASSERT_EQ(cluster_normal_stop_service_idle(CLUSTER_NORMAL_STOP_READY),
					 CLUSTER_NORMAL_STOP_PENDING);
		UT_ASSERT_EQ(pg_atomic_read_u32(&cl_normal_stop->service_idle_mask), 0);
		UT_ASSERT_EQ(pg_atomic_read_u64(&test_lmon_state.diagnostic_duty_finished_mono_us), 0);
	}
	if ((test_stop_case == 4 && !event) || (test_stop_case == 5 && event)) {
		LWLockAcquire(&test_lmon_state.lwlock, LW_EXCLUSIVE);
		ereport(ERROR, (errmsg("fixture failure while native LMON lock is held")));
	}
	if (test_stop_case == 9 && event) {
		UT_ASSERT(!cluster_normal_stop_service_new_work(true));
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_LATE_UNSEALED_WORK);
	}
}

static int
test_stop_wait(WaitEvent *events)
{
	UT_ASSERT_EQ(cl_normal_stop_service_depth, 0);
	UT_ASSERT_EQ(test_stop_lock_depth, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&cl_normal_stop->service_active_mask), 0);
	test_lmon_wait_calls++;
	if (test_producer_case())
		return test_producer_wait_boundary(events);
	if (test_lmon_wait_calls > 3)
		abort();
	if (test_outbound_case()) {
		bool pending = test_stop_case == 44 || (test_stop_case == 45 && test_lmon_wait_calls == 1);
		if (test_stop_case == 46) {
			UT_ASSERT(!cluster_normal_stop_requested());
			UT_ASSERT_EQ(cluster_grd_outbound_ring_depth(), 3);
			UT_ASSERT_EQ(test_outbound_admitted, 0);
			ShutdownRequestPending = true;
			return 0;
		}
		UT_ASSERT_EQ(pg_atomic_read_u32(&cl_normal_stop->service_idle_mask) & 1, !pending);
		if (test_lmon_wait_calls == 1) {
			test_outbound_transport_pending = false; /* Explicit transport completion. */
			if (test_stop_case == 47) {
				events[0].events = WL_SOCKET_READABLE;
				events[0].fd = 42;
				events[0].user_data = (void *)(intptr_t)-1;
				return 1;
			}
			return 0;
		}
		pg_atomic_write_u32(&cl_normal_stop->phase, CLUSTER_NORMAL_STOP_PROTOCOL_CLOSED);
		ShutdownRequestPending = true;
		return 0;
	}
	if (test_liveness_case() && test_lmon_wait_calls == 1) {
		UT_ASSERT(events != NULL);
		events[0].events = WL_SOCKET_WRITEABLE;
		events[0].fd = 43;
		events[0].user_data = (void *)(intptr_t)1;
		return 1; /* Actual connect completion; next duty delays the read. */
	}
	if (test_stop_case == 10)
		UT_ASSERT_EQ(test_stop_polls, 0);
	else {
		UT_ASSERT(test_stop_polls >= 10);
		UT_ASSERT_EQ(pg_atomic_read_u32(&cl_normal_stop->service_idle_mask) & 1,
					 (test_stop_case == 1 || test_stop_case == 11 || test_stop_case == 13
					  || test_stop_case == 15 || test_stop_case == 17 || test_stop_case == 19
					  || test_stop_case == 21 || test_stop_case == 23 || test_stop_case == 25
					  || test_stop_case == 27 || test_stop_case == 29 || test_stop_case == 31
					  || test_stop_case == 33 || test_stop_case == 35 || test_stop_case == 37
					  || test_stop_case == 48
					  || (test_stop_case >= 49 && test_stop_case <= 56 && test_stop_case % 2))
							 && test_lmon_wait_calls == 1
						 ? 0
						 : 1);
	}
	if (test_stop_case == 1 && test_lmon_wait_calls == 1) {
		test_stop_observation[0] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* real owner becomes idle only in the following pass */
	}
	if (test_stop_case == 48 && test_lmon_wait_calls == 1) {
		test_stop_observation[20] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* Exact cleanup consumer, not observer, discharges debt. */
	}
	if (test_stop_case >= 49 && test_stop_case <= 56 && test_stop_case % 2
		&& test_lmon_wait_calls == 1) {
		test_stop_observation[21 + (test_stop_case - 49) / 2] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* Simulated original mailbox consumer, not its stop observer. */
	}
	if (test_stop_case == 11 && test_lmon_wait_calls == 1) {
		test_stop_observation[6] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* original R4 consumer completes in the next work segment */
	}
	if (test_stop_case == 13 && test_lmon_wait_calls == 1) {
		test_stop_observation[7] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* original SCN/BOC owner completes before the next poll */
	}
	if (test_stop_case == 15 && test_lmon_wait_calls == 1) {
		test_stop_observation[8] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* original LMON marker owner completes, not the observer */
	}
	if (test_stop_case == 17 && test_lmon_wait_calls == 1) {
		test_stop_observation[9] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* original retained control consumer completes next pass */
	}
	if (test_stop_case == 19 && test_lmon_wait_calls == 1) {
		test_stop_observation[10] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* original node-removal owner consumes its completion */
	}
	if ((test_stop_case == 21 || test_stop_case == 23) && test_lmon_wait_calls == 1) {
		test_stop_observation[(test_stop_case - 21) / 2 + 11] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* original quorum/marker owner, not the stop observer */
	}
	if (test_stop_case == 25 && test_lmon_wait_calls == 1) {
		test_stop_observation[13] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* original CF owner completes outside the poll */
	}
	if (test_stop_case == 27 && test_lmon_wait_calls == 1) {
		test_stop_observation[14] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* original replay owner, not the observer */
	}
	if (test_stop_case == 29 && test_lmon_wait_calls == 1) {
		test_stop_observation[15] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* original backup owner, not the observer */
	}
	if (test_stop_case == 31 && test_lmon_wait_calls == 1) {
		test_stop_observation[16] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* original mailbox publication, not the observer */
	}
	if ((test_stop_case == 33 || test_stop_case == 35 || test_stop_case == 37)
		&& test_lmon_wait_calls == 1) {
		test_stop_observation[(test_stop_case - 33) / 2 + 17] = CLUSTER_NORMAL_STOP_READY;
		return 0; /* original reply/handoff publication, not the observer */
	}
	if (test_stop_case == 9) {
		pg_atomic_write_u32(&cl_normal_stop->phase, CLUSTER_NORMAL_STOP_WAIT_DRAIN_ACK);
		cl_state->ack_bitmap[0] = UINT32_C(15) & ~(UINT32_C(1) << cluster_node_id);
		cl_normal_stop->peer_reply_sent = cl_state->ack_bitmap[0];
		/* Other actual actors are an explicit controller boundary here. */
		pg_atomic_write_u32(&cl_normal_stop->service_idle_mask,
							pg_atomic_read_u32(&cl_normal_stop->service_idle_mask) | 1538);
		MyAuxProcType = CheckpointerProcess;
		UT_ASSERT_EQ(cluster_normal_stop_service_seal(1539, 1), CLUSTER_NORMAL_STOP_READY);
		MyAuxProcType = LmonProcess;
	} else
		pg_atomic_write_u32(&cl_normal_stop->phase, CLUSTER_NORMAL_STOP_PROTOCOL_CLOSED);
	if (test_stop_case == 8) {
		test_stop_observation[5] = CLUSTER_NORMAL_STOP_PENDING;
		/* The final observation must remain visible even after another
		 * pending domain was logged inside this same one-second interval. */
		test_stop_observation[0] = CLUSTER_NORMAL_STOP_PENDING;
		(void)cluster_lmon_normal_stop_poll();
		test_stop_observation[0] = CLUSTER_NORMAL_STOP_READY;
	}
	ShutdownRequestPending = true;
	if (events != NULL && (test_stop_case == 0 || test_stop_case == 5 || test_stop_case == 9)) {
		events[0].events = WL_SOCKET_READABLE;
		events[0].fd = 42;
		events[0].user_data = (void *)(intptr_t)-1;
		return 1; /* the actual listener/dispatch arm; no real socket IO */
	}
	return 0;
}

static void
test_run_normal_stop_lmon(bool transport, int scenario)
{
	int saved_node_id = cluster_node_id;

	cluster_node_id = 0;
	if (!test_lmon_shmem_found)
		cluster_lmon_shmem_init();
	memset(&test_stop_region, 0, sizeof(test_stop_region));
	cl_normal_stop = &test_stop_region.normal_stop;
	pg_atomic_init_u32(&cl_normal_stop->requested,
					   scenario == 2 || scenario == 10 || scenario == 46 || (scenario >= 60 && scenario <= 63) ? 0 : 1);
	pg_atomic_init_u32(&cl_normal_stop->frontends_gone, 1);
	pg_atomic_init_u32(&cl_normal_stop->phase, CLUSTER_NORMAL_STOP_DRAIN);
	pg_atomic_init_u32(&cl_normal_stop->failure_reason, 0);
	pg_atomic_init_u32(&cl_normal_stop->identity_published, 1);
	pg_atomic_init_u32(&cl_normal_stop->service_active_mask, 0);
	pg_atomic_init_u32(&cl_normal_stop->service_idle_mask, 0);
	pg_atomic_init_u32(&cl_normal_stop->service_seal, 0);
	pg_atomic_init_u32(&cl_normal_stop->cleaner_quiesce_requested, 1);
	pg_atomic_init_u32(&cl_normal_stop->cleaner_quiesced_mask, 255);
	cl_normal_stop->peer_requests_seen = 15;
	cl_normal_stop_service_depth = cl_normal_stop_service_bit = 0;
	test_stop_case = scenario;
	memset(&test_liveness_peer, 0, sizeof(test_liveness_peer));
	test_liveness_fd = -1;
	test_liveness_reads = test_liveness_closes = 0;
	test_liveness_close_reason[0] = '\0';
	test_stop_now += INT64CONST(2000000);
	test_stop_transport = transport;
	test_stop_exit_code = -1;
	test_stop_duties = test_stop_events = test_stop_polls = test_stop_frees = 0;
	test_control_owner_polls = 0;
	cluster_shared_config = (scenario >= 48 && scenario <= 56) || (scenario >= 60 && scenario <= 63);
	test_stop_last_detail[0] = '\0';
	test_stop_control_detail[0] = '\0';
	test_stop_control_logs = 0;
	test_stop_heartbeat_detail[0] = '\0';
	test_stop_lock_depth = 0;
	test_lmon_wait_calls = 0;
	test_stop_exit_callback = NULL;
	PG_exception_stack = NULL;
	error_context_stack = NULL;
	for (unsigned i = 0; i < lengthof(test_stop_observation); i++)
		test_stop_observation[i] = CLUSTER_NORMAL_STOP_READY;
	if (scenario == 48)
		test_stop_observation[20] = CLUSTER_NORMAL_STOP_PENDING;
	if (scenario >= 49 && scenario <= 56)
		test_stop_observation[21 + (scenario - 49) / 2]
			= scenario % 2 ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
	if (scenario == 1 || scenario == 6)
		test_stop_observation[0] = CLUSTER_NORMAL_STOP_PENDING;
	if (scenario == 6)
		test_stop_observation[5] = CLUSTER_NORMAL_STOP_INVALID;
	if (scenario == 11 || scenario == 12)
		test_stop_observation[6]
			= scenario == 11 ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
	if (scenario == 13 || scenario == 14)
		test_stop_observation[7]
			= scenario == 13 ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
	if (scenario == 15 || scenario == 16)
		test_stop_observation[8]
			= scenario == 15 ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
	if (scenario == 17 || scenario == 18)
		test_stop_observation[9]
			= scenario == 17 ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
	if (scenario == 19 || scenario == 20)
		test_stop_observation[10]
			= scenario == 19 ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
	if (scenario >= 21 && scenario <= 24)
		test_stop_observation[(scenario - 21) / 2 + 11]
			= scenario % 2 ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
	if (scenario == 25 || scenario == 26)
		test_stop_observation[13]
			= scenario == 25 ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
	if (scenario == 27 || scenario == 28)
		test_stop_observation[14]
			= scenario == 27 ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
	if (scenario == 29 || scenario == 30)
		test_stop_observation[15]
			= scenario == 29 ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
	if (scenario == 31 || scenario == 32)
		test_stop_observation[16]
			= scenario == 31 ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
	if (scenario >= 33 && scenario <= 38)
		test_stop_observation[(scenario - 33) / 2 + 17]
			= scenario % 2 ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
	IsUnderPostmaster = true;
	MyAuxProcType = LmonProcess;
	cluster_enabled = true;
	cluster_interconnect_tier = transport ? CLUSTER_IC_TIER_1 : CLUSTER_IC_TIER_STUB;
	ConfigReloadPending = false;
	ShutdownRequestPending = scenario == 3;
	test_lmon_state.shutdown_requested = false;
	test_stop_on = test_lmon_exit_armed = true;
	if (test_outbound_case()) {
		cluster_grd_outbound_shmem_init();
		test_outbound_produced = test_outbound_admitted = test_outbound_attempted = 0;
		test_outbound_transport_pending = false;
		test_outbound_event_idle = false;
	}
	if (test_producer_case())
		test_producer_prepare();
	if (setjmp(test_lmon_exit_jump) == 0)
		LmonMain();
	test_stop_on = test_lmon_exit_armed = false;
	cluster_shared_config = false;
	PG_exception_stack = NULL;
	error_context_stack = NULL;
	UT_ASSERT_EQ(test_stop_lock_depth, 0);
	UT_ASSERT_EQ(cl_normal_stop_service_depth, 0);
	IsUnderPostmaster = false;
	cluster_node_id = saved_node_id;
}

UT_TEST(test_stop_real_lmon_pi_wal_and_ko_mailboxes_block_until_original_consumer)
{
	for (int mode = 0; mode < 2; mode++)
		for (unsigned scenario = 49; scenario <= 56; scenario += 2) {
			test_run_normal_stop_lmon(mode, scenario);
			UT_ASSERT_EQ(test_stop_exit_code, 0);
			UT_ASSERT_EQ(test_lmon_wait_calls, 2);
			test_run_normal_stop_lmon(mode, scenario + 1);
			UT_ASSERT_EQ(test_stop_exit_code, 1);
			UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
		}
}

UT_TEST(test_stop_real_lmon_both_modes_work_wait_exit)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 0);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_stop_duties, 1);
		UT_ASSERT_EQ(test_stop_events, mode);
		UT_ASSERT(test_stop_polls >= 12);
		test_run_normal_stop_lmon(mode, 1);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_lmon_wait_calls, 2);
		test_run_normal_stop_lmon(mode, 10);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_stop_polls, 0);
	}
}
UT_TEST(test_stop_real_lmon_request_during_outer_pass)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 2);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT(test_stop_polls >= 12);
	}
}
UT_TEST(test_stop_real_lmon_early_and_last_cut_refuse_exit)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 3);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(test_stop_frees, 0);
		test_run_normal_stop_lmon(mode, 8);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(test_stop_frees, 0);
	}
}
UT_TEST(test_stop_real_lmon_both_error_segments_unwind)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 4);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_SERVICE);
		UT_ASSERT_EQ(pg_atomic_read_u32(&cl_normal_stop->service_idle_mask), 0);
	}
	test_run_normal_stop_lmon(true, 5);
	UT_ASSERT_EQ(test_stop_exit_code, 1);
	UT_ASSERT_EQ(pg_atomic_read_u64(&test_lmon_state.diagnostic_dispatch_finished_mono_us), 0);
	UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_SERVICE);
}
UT_TEST(test_stop_real_lmon_late_invalid_overrides_pending)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 6);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		/* The native profile skips the shared-config registry and the four
		 * shared PI/DATA/WAL/KO mailbox owners. */
		UT_ASSERT_EQ(test_stop_polls, lengthof(test_stop_observation) - 5);
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
	}
}
UT_TEST(test_stop_real_lmon_seal_wakeup_and_postclose_failure)
{
	test_run_normal_stop_lmon(true, 9);
	UT_ASSERT_EQ(test_stop_exit_code, 1);
	UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_LATE_UNSEALED_WORK);
	UT_ASSERT_EQ(test_stop_frees, 0);
	test_run_normal_stop_lmon(true, 7);
	UT_ASSERT_EQ(test_stop_exit_code, 1);
	UT_ASSERT_EQ(test_stop_frees, 1);
	UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
}

UT_TEST(test_stop_real_lmon_r4_owner_blocks_idle_and_failure_blocks_exit)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 11);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_lmon_wait_calls, 2);
		test_run_normal_stop_lmon(mode, 12);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
		UT_ASSERT_EQ(test_stop_frees, 0);
	}
}

UT_TEST(test_stop_real_lmon_scn_owner_blocks_idle_and_failure_blocks_exit)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 13);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_lmon_wait_calls, 2);
		test_run_normal_stop_lmon(mode, 14);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
		UT_ASSERT_EQ(test_stop_frees, 0);
	}
}

UT_TEST(test_stop_real_lmon_reconfig_owner_blocks_idle_and_failure_blocks_exit)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 15);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_lmon_wait_calls, 2);
		test_run_normal_stop_lmon(mode, 16);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
		UT_ASSERT_EQ(test_stop_frees, 0);
	}
}

/* ============================================================
 * Test runner
 * ============================================================ */

UT_TEST(test_stop_real_lmon_retained_control_blocks_idle_and_exit)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 17);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_lmon_wait_calls, 2);
		test_run_normal_stop_lmon(mode, 18);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
		UT_ASSERT_EQ(test_stop_frees, 0);
	}
}

UT_TEST(test_stop_suppression_reads_request_without_pm_lock_or_identity)
{
	memset(&test_stop_region, 0, sizeof(test_stop_region));
	cl_normal_stop = &test_stop_region.normal_stop;
	pg_atomic_init_u32(&cl_normal_stop->requested, 1);
	test_lwlock_blocking_calls = test_lwlock_conditional_calls = 0;
	pg_atomic_write_u32(&test_lmon_state.reconfig_suppressed, 0);
	MyProc = NULL;
	UT_ASSERT(cluster_lmon_reconfig_suppressed());
	UT_ASSERT_EQ(test_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(test_lwlock_conditional_calls, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&test_lmon_state.reconfig_suppressed), 0);
	pg_atomic_write_u32(&cl_normal_stop->requested, 0);
	UT_ASSERT(!cluster_lmon_reconfig_suppressed());
	UT_ASSERT_EQ(test_lwlock_blocking_calls, 0); /* both stop branches remain nonblocking */
	cl_normal_stop = NULL;
}

UT_TEST(test_stop_real_lmon_node_remove_owner_blocks_idle_and_exit)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 19);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_lmon_wait_calls, 2);
		test_run_normal_stop_lmon(mode, 20);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
		UT_ASSERT_EQ(test_stop_frees, 0);
	}
}

UT_TEST(test_stop_real_lmon_fence_owners_block_idle_and_exit)
{
	for (int mode = 0; mode < 2; mode++) {
		for (int first = 21; first <= 23; first += 2) {
			test_run_normal_stop_lmon(mode, first);
			UT_ASSERT_EQ(test_stop_exit_code, 0);
			UT_ASSERT_EQ(test_lmon_wait_calls, 2);
			test_run_normal_stop_lmon(mode, first + 1);
			UT_ASSERT_EQ(test_stop_exit_code, 1);
			UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
			UT_ASSERT_EQ(test_stop_frees, 0);
		}
	}
}

UT_TEST(test_stop_real_lmon_cf_owner_blocks_idle_and_exit)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 25);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_lmon_wait_calls, 2);
		test_run_normal_stop_lmon(mode, 26);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
		UT_ASSERT_EQ(test_stop_frees, 0);
	}
}

UT_TEST(test_stop_real_lmon_recovery_owner_blocks_idle_and_exit)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 27);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_lmon_wait_calls, 2);
		test_run_normal_stop_lmon(mode, 28);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
		UT_ASSERT_EQ(test_stop_frees, 0);
	}
}

UT_TEST(test_stop_real_lmon_backup_owner_blocks_idle_and_exit)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 29);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_lmon_wait_calls, 2);
		test_run_normal_stop_lmon(mode, 30);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
		UT_ASSERT_EQ(test_stop_frees, 0);
	}
}

UT_TEST(test_stop_real_lmon_mrp_outside_primary_blocks_exit)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 31);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_lmon_wait_calls, 2);
		test_run_normal_stop_lmon(mode, 32);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
		UT_ASSERT_EQ(test_stop_frees, 0);
	}
}

UT_TEST(test_stop_real_lmon_dedup_execution_not_cache_count)
{
	for (int mode = 0; mode < 2; mode++) {
		for (int scenario = 33; scenario <= 35; scenario += 2) {
			test_run_normal_stop_lmon(mode, scenario);
			UT_ASSERT_EQ(test_stop_exit_code, 0);
			UT_ASSERT_EQ(test_lmon_wait_calls, 2);
			test_run_normal_stop_lmon(mode, scenario + 1);
			UT_ASSERT_EQ(test_stop_exit_code, 1);
			UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
			UT_ASSERT_EQ(test_stop_frees, 0);
		}
	}
}

UT_TEST(test_stop_real_lmon_report_collector_not_diagnostic_cache)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 37);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_lmon_wait_calls, 2);
		test_run_normal_stop_lmon(mode, 38);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_MODULE);
		UT_ASSERT_EQ(test_stop_frees, 0);
	}
}

UT_TEST(test_stop_final_pending_reason_is_not_hidden_by_periodic_log_limit)
{
	for (int mode = 0; mode < 2; mode++) {
		test_run_normal_stop_lmon(mode, 8);
		UT_ASSERT_EQ(test_stop_exit_code, 1);
		UT_ASSERT_EQ(test_stop_frees, 0);
		UT_ASSERT(strstr(test_stop_last_detail, "FIXTURE_RETAINED_TAIL") != NULL);
	}
}

UT_TEST(test_liveness_reads_queued_heartbeat_before_expiring_connection)
{
	test_run_normal_stop_lmon(true, 39);
	UT_ASSERT_EQ(test_stop_exit_code, 0);
	UT_ASSERT_EQ(test_liveness_closes, 0);
	UT_ASSERT_EQ(test_liveness_reads, 1);
}

UT_TEST(test_liveness_empty_or_failed_receive_still_closes_silent_peer)
{
	for (int scenario = 40; scenario <= 41; scenario++) {
		test_run_normal_stop_lmon(true, scenario);
		UT_ASSERT_EQ(test_liveness_closes, 1);
		UT_ASSERT_EQ(test_liveness_reads, 1);
		UT_ASSERT(
			strstr(test_liveness_close_reason, scenario == 40 ? "liveness timeout" : "recv failed")
			!= NULL);
	}
}

UT_TEST(test_liveness_recent_heartbeat_keeps_normal_receive_schedule)
{
	test_run_normal_stop_lmon(true, 42);
	UT_ASSERT_EQ(test_liveness_closes, 0);
	UT_ASSERT_EQ(test_liveness_reads, 0);
	UT_ASSERT(strstr(test_stop_heartbeat_detail, "hb_tx_done_calls=17") != NULL);
	UT_ASSERT(strstr(test_stop_heartbeat_detail, "hb_rx_verified=13") != NULL);
	UT_ASSERT(strstr(test_stop_heartbeat_detail, "hb_queued_completion=unobserved") != NULL);
	UT_ASSERT(strstr(test_stop_heartbeat_detail, "token_rx=unobserved") != NULL);
}

UT_TEST(test_stop_drains_late_durability_before_each_idle_observation)
{
	test_run_normal_stop_lmon(true, 43);
	UT_ASSERT_EQ(test_stop_exit_code, 0);
	UT_ASSERT_EQ(test_outbound_produced, 6); /* Supply was not disabled. */
	UT_ASSERT_EQ(test_outbound_admitted, 6);
	UT_ASSERT_EQ(cluster_grd_outbound_ring_depth(), 0);
}

UT_TEST(test_stop_late_send_refusal_retains_frames_and_blocks_exit)
{
	test_run_normal_stop_lmon(true, 44);
	UT_ASSERT_EQ(test_stop_exit_code, 1);
	UT_ASSERT(test_outbound_attempted > 0);
	UT_ASSERT_EQ(test_outbound_admitted, 0);
	UT_ASSERT_EQ(cluster_grd_outbound_ring_depth(), 6);
}

UT_TEST(test_stop_late_accepted_transport_tail_still_blocks_idle)
{
	test_run_normal_stop_lmon(true, 45);
	UT_ASSERT_EQ(test_stop_exit_code, 0);
	UT_ASSERT_EQ(test_outbound_admitted, 6);
	UT_ASSERT_EQ(cluster_grd_outbound_ring_depth(), 0);
}

UT_TEST(test_online_late_publication_keeps_existing_drain_schedule)
{
	test_run_normal_stop_lmon(true, 46);
	UT_ASSERT_EQ(test_stop_exit_code, 0);
	UT_ASSERT_EQ(test_outbound_produced, 3);
	UT_ASSERT_EQ(test_outbound_admitted, 0);
}

UT_TEST(test_stop_drains_dispatch_created_work_before_post_dispatch_idle)
{
	test_run_normal_stop_lmon(true, 47);
	UT_ASSERT_EQ(test_stop_exit_code, 0);
	UT_ASSERT(test_outbound_event_idle);
	UT_ASSERT_EQ(test_outbound_produced, 3);
	UT_ASSERT_EQ(test_outbound_admitted, 3);
}

UT_TEST(test_stop_control_debt_survives_until_service_completion)
{
	for (int mode = 0; mode < 2; ++mode) {
		test_run_normal_stop_lmon(mode, 48);
		UT_ASSERT_EQ(test_stop_exit_code, 0);
		UT_ASSERT_EQ(test_lmon_wait_calls, 2);
		UT_ASSERT(test_control_owner_polls >= 2);
	}
}

/* A READY stop still needs a timeline while checkpointer retains control. */
UT_TEST(test_normal_stop_control_diagnostic_does_not_change_ready)
{
	test_run_normal_stop_lmon(false, 0);
	UT_ASSERT_EQ(test_stop_exit_code, 0);
	UT_ASSERT(strstr(test_stop_control_detail, "lmon_duty_started_mono_us=") != NULL);
	UT_ASSERT(strstr(test_stop_control_detail, "lmon_duty_finished_mono_us=") != NULL);
	UT_ASSERT(strstr(test_stop_control_detail, "token_rx=unobserved") != NULL);
	UT_ASSERT_EQ(test_stop_control_logs, 2); /* One periodic sample, one final sample. */
	UT_ASSERT(strstr(test_stop_control_detail, "incarnation=17 epoch=3 stop_result=2") != NULL);
	cl_normal_stop = NULL; /* Do not leak this stop into later non-stop duties. */
}

/* PGRAC: neither a busy READY observation nor a stop intent queues the PM. */
UT_TEST(test_postmaster_ready_busy_and_suppression_are_nonblocking)
{
	test_lmon_shmem_found = false;
	cluster_lmon_shmem_init();
	test_lmon_state.status = CLUSTER_LMON_READY;
	IsUnderPostmaster = false;
	test_lwlock_conditional_result = false;
	test_lwlock_blocking_calls = 0;
	ready_sleep_us = 0;
	UT_ASSERT(!cluster_lmon_wait_for_ready(37));
	UT_ASSERT_EQ(test_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(ready_sleep_us, 37000);
	cluster_lmon_suppress_reconfig();
	UT_ASSERT(cluster_lmon_reconfig_suppressed());
	UT_ASSERT_EQ(test_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(test_lmon_state.status, CLUSTER_LMON_READY);
	cluster_lmon_shmem_init(); /* Existing attach cannot clear the one-way intent. */
	UT_ASSERT(cluster_lmon_reconfig_suppressed());
	test_lwlock_conditional_result = true;
	UT_ASSERT(cluster_lmon_wait_for_ready(37));
	test_lmon_shmem_found = false;
	cluster_lmon_shmem_init();
}

#include "test_cluster_lmon_producer_pause.inc"
#include "test_cluster_lmon_admission_pause.inc"

UT_TEST(test_stop_deadline_preserves_failure_and_exports_reason)
{
	memset(&test_stop_region, 0, sizeof(test_stop_region));
	cl_normal_stop = &test_stop_region.normal_stop;
	pg_atomic_init_u32(&cl_normal_stop->failure_reason, CLUSTER_NORMAL_STOP_FAILURE_NONE);
	test_deadline_calls = test_deadline_reason = 0;
	cluster_normal_stop_fail(CLUSTER_NORMAL_STOP_FAILURE_DEADLINE);
	UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_DEADLINE);
	UT_ASSERT_EQ(test_deadline_calls, 1);
	UT_ASSERT_EQ(test_deadline_reason, CLUSTER_NORMAL_STOP_FAILURE_DEADLINE);
	cluster_normal_stop_fail(CLUSTER_NORMAL_STOP_FAILURE_MODULE);
	UT_ASSERT_EQ(cluster_normal_stop_failure(), CLUSTER_NORMAL_STOP_FAILURE_DEADLINE);
	UT_ASSERT_EQ(test_deadline_calls, 1);
	cl_normal_stop = NULL;
}

int
main(void)
{
	UT_PLAN(54);
	UT_RUN(test_lmon_status_enum_values_frozen);
	UT_RUN(test_lmon_shared_state_size_under_4kb);
	UT_RUN(test_lmon_status_to_string_lookup);
	UT_RUN(test_lmon_status_unknown_returns_unknown);
	UT_RUN(test_lmon_public_symbols_linkable);
	UT_RUN(test_lmon_iteration_counters_null_safe);
	UT_RUN(test_lmon_registers_semantic_ack_control_handler_without_broadcast);
	UT_RUN(test_lmon_completed_duty_records_one_exact_timed_pair);
	UT_RUN(test_normal_stop_control_diagnostic_does_not_change_ready);
	UT_RUN(test_lmon_zero_elapsed_is_still_one_completed_sample);
	UT_RUN(test_lmon_timed_pair_saturates_without_wrapping);
	UT_RUN(test_lmon_runs_pcm_reclaim_once_per_duty);
	UT_RUN(test_lmon_duty_lazy_truth_table);
	UT_RUN(test_lmon_pid_no_pgproc_never_uses_blocking_lwlock);
	UT_RUN(test_stop_real_lmon_both_modes_work_wait_exit);
	UT_RUN(test_stop_real_lmon_pi_wal_and_ko_mailboxes_block_until_original_consumer);
	UT_RUN(test_stop_real_lmon_request_during_outer_pass);
	UT_RUN(test_stop_real_lmon_early_and_last_cut_refuse_exit);
	UT_RUN(test_stop_real_lmon_both_error_segments_unwind);
	UT_RUN(test_stop_real_lmon_late_invalid_overrides_pending);
	UT_RUN(test_stop_real_lmon_seal_wakeup_and_postclose_failure);
	UT_RUN(test_stop_real_lmon_r4_owner_blocks_idle_and_failure_blocks_exit);
	UT_RUN(test_stop_real_lmon_scn_owner_blocks_idle_and_failure_blocks_exit);
	UT_RUN(test_stop_real_lmon_reconfig_owner_blocks_idle_and_failure_blocks_exit);
	UT_RUN(test_stop_real_lmon_retained_control_blocks_idle_and_exit);
	UT_RUN(test_stop_suppression_reads_request_without_pm_lock_or_identity);
	UT_RUN(test_stop_real_lmon_node_remove_owner_blocks_idle_and_exit);
	UT_RUN(test_stop_real_lmon_fence_owners_block_idle_and_exit);
	UT_RUN(test_stop_real_lmon_cf_owner_blocks_idle_and_exit);
	UT_RUN(test_stop_real_lmon_recovery_owner_blocks_idle_and_exit);
	UT_RUN(test_stop_real_lmon_backup_owner_blocks_idle_and_exit);
	UT_RUN(test_stop_real_lmon_mrp_outside_primary_blocks_exit);
	UT_RUN(test_stop_real_lmon_dedup_execution_not_cache_count);
	UT_RUN(test_stop_real_lmon_report_collector_not_diagnostic_cache);
	UT_RUN(test_stop_final_pending_reason_is_not_hidden_by_periodic_log_limit);
	UT_RUN(test_liveness_reads_queued_heartbeat_before_expiring_connection);
	UT_RUN(test_liveness_empty_or_failed_receive_still_closes_silent_peer);
	UT_RUN(test_liveness_recent_heartbeat_keeps_normal_receive_schedule);
	UT_RUN(test_stop_drains_late_durability_before_each_idle_observation);
	UT_RUN(test_stop_late_send_refusal_retains_frames_and_blocks_exit);
	UT_RUN(test_stop_late_accepted_transport_tail_still_blocks_idle);
	UT_RUN(test_online_late_publication_keeps_existing_drain_schedule);
	UT_RUN(test_stop_drains_dispatch_created_work_before_post_dispatch_idle);
	UT_RUN(test_stop_control_debt_survives_until_service_completion);
	UT_RUN(test_postmaster_ready_busy_and_suppression_are_nonblocking);
	UT_RUN(test_online_lmon_collection_observes_each_original_owner_in_both_loops);
	UT_RUN(test_online_lmon_collection_keeps_invalid_over_pending_in_both_loops);
	UT_RUN(test_online_lmon_collection_rechecks_actual_caller_after_module_fanout);
	UT_RUN(test_online_lmon_dispatch_work_reopens_debt_before_the_next_collection);
	UT_RUN(test_lmon_collects_shared_debt_before_original_owner_returns);
	UT_RUN(test_lmon_collects_dispatch_created_shared_debt_before_next_duty);
	UT_RUN(test_lmon_collection_preserves_original_invalid_over_unknown_shared_scope);
	UT_RUN(test_lmon_collection_detects_shared_scan_generation_and_late_actor_work);
	UT_RUN(test_stop_deadline_preserves_failure_and_exports_reason);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

/*-------------------------------------------------------------------------
 *
 * test_cluster_startup_phase.c
 *	  Compile-time / link-level invariants for the cluster startup
 *	  phase machinery shipped at stage 1.10.
 *
 *	  Locks:
 *	    - ClusterStartupPhase enum values (PRE_INIT=0, 0_BASE=1, ...,
 *	      SHUTDOWN=7) are frozen.  Spec-1.10 §1.5 HC2 SSOT relies on
 *	      these specific integer values.
 *	    - CLUSTER_PHASE_LAST == CLUSTER_PHASE_SHUTDOWN (the array
 *	      bounds in cluster_phase_start_times depend on this).
 *	    - CLUSTER_PHASE_HISTORY_RING_SIZE == 8 (HC5 fixed-size ring;
 *	      avoids unbounded string accumulation under reconfig phase
 *	      reentry in Stage 6).
 *	    - cluster_startup_phase_to_string() returns non-null for every
 *	      enum value and "(unknown)" for out-of-range values.
 *	    - Public symbols cluster_advance_phase / cluster_run_startup_
 *	      sequence / cluster_run_shutdown_sequence resolve at link
 *	      time.
 *
 *	  Behavior-level tests (transition rejection of backward / skip,
 *	  Postmaster-once Assert(!IsUnderPostmaster) firing) live in TAP
 *	  t/060_postmaster_phases.pl because they depend on postmaster
 *	  startup orchestration that is not reproducible at unit test level.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_startup_phase.c
 *
 * NOTES
 *	  This is a pgrac-original file.  Linking cluster_startup_phase.o
 *	  standalone pulls in references to ereport, GetCurrentTimestamp,
 *	  timestamptz_to_str, the cluster_phase legacy mirror, and the
 *	  cluster_inject framework; the test stubs every one of those
 *	  because we only take addresses + read enum constants.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include <unistd.h>

#include "cluster/cluster_cf_enqueue.h"
#include "cluster/cluster_cssd.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_grd.h"
#include "cluster/cluster_lms.h"
#include "cluster/cluster_qvotec.h"
#include "cluster/cluster_recovery_duty.h"
#include "cluster/cluster_reconfig.h"
#include "cluster/cluster_startup_phase.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_config_members.h"
#include "cluster/cluster_lock_acquire.h"
#include "cluster/cluster_ges.h"
#include "cluster/cluster_wal_retention.h"
#include "storage/proc.h"
#include "storage/pmsignal.h"
#include <sys/wait.h>
#include "utils/wait_event.h"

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

#include <setjmp.h>

#include "unit_test.h"

#ifndef STARTUP_PHASE_SOURCE_PATH
#error "STARTUP_PHASE_SOURCE_PATH must identify production cluster_startup_phase.c"
#endif

static char *
read_startup_phase_source(void)
{
	FILE *file;
	char *source;
	long length;

	file = fopen(STARTUP_PHASE_SOURCE_PATH, "rb");
	if (file == NULL)
		return NULL;
	if (fseek(file, 0, SEEK_END) != 0 || (length = ftell(file)) < 0
		|| fseek(file, 0, SEEK_SET) != 0) {
		fclose(file);
		return NULL;
	}
	source = malloc((size_t)length + 1);
	if (source == NULL) {
		fclose(file);
		return NULL;
	}
	if (fread(source, 1, (size_t)length, file) != (size_t)length) {
		free(source);
		fclose(file);
		return NULL;
	}
	source[length] = '\0';
	fclose(file);
	return source;
}


/* ----------
 * Stubs needed to link cluster_startup_phase.o standalone.  None of
 * these paths run during the unit test -- we only take addresses and
 * exercise pure-function APIs (cluster_startup_phase_to_string).
 * ----------
 */

#include "cluster/cluster_inject.h"
int cluster_injection_armed_count = 0;
char *cluster_injection_points = NULL;
static void (*phase_injection_hook)(const char *);
void
cluster_injection_run(const char *name)
{
	if (phase_injection_hook != NULL)
		phase_injection_hook(name);
}

/* miscadmin: HC1 Assert reads IsUnderPostmaster. */
bool IsUnderPostmaster = false;
PGPROC *MyProc = NULL;
#ifdef USE_ASSERT_CHECKING
bool PostmasterLWLockWaitForbidden;
#endif
BackendType MyBackendType = B_INVALID;
AuxProcType MyAuxProcType = NotAnAuxProcess;
volatile uint32 CritSectionCount;
static bool phase_test_cf_held;
bool
cluster_cf_held(LOCKMODE mode pg_attribute_unused())
{
	return phase_test_cf_held;
}

/* cluster_phase legacy mirror (HC2 derived).  Real backend gets it from
 * cluster_elog.o; the unit test provides a local writable storage so
 * cluster_advance_phase's mirror update has somewhere to land. */
const char *cluster_phase = "pre_init";

void
ExceptionalCondition(const char *conditionName, const char *fileName, int lineNumber)
{
	fprintf(stderr, "assertion failed: %s (%s:%d)\n", conditionName, fileName, lineNumber);
	abort();
}

/* ereport machinery; the quorum-negative test captures the expected FATAL. */
static jmp_buf phase4_fatal_jump;
static bool phase4_capture_fatal = false;
static int phase4_last_elevel = 0;
static int phase4_last_sqlstate;
static char phase4_last_error[512];
static bool phase_stable_read_detail;
static bool capture_authority_clear;
static int authority_clear_logs;
static bool authority_clear_under_lock;
static char authority_clear_detail[1024];
static unsigned phase_lwlock_depth;

bool
errstart(int e, const char *d pg_attribute_unused())
{
	phase4_last_elevel = e;
	return phase4_capture_fatal || capture_authority_clear || e >= ERROR;
}

/* Runtime boundary: distinguish the HW worker from the native startup owner. */
static bool phase_test_hw_worker = false;

bool
cluster_hw_remaster_worker_active(void)
{
	return phase_test_hw_worker;
}
bool
errstart_cold(int e, const char *d pg_attribute_unused())
{
	phase4_last_elevel = e;
	return phase4_capture_fatal || capture_authority_clear || e >= ERROR;
}
void
errfinish(const char *f pg_attribute_unused(), int l pg_attribute_unused(),
		  const char *fn pg_attribute_unused())
{
	if (phase4_capture_fatal && phase4_last_elevel >= ERROR)
		longjmp(phase4_fatal_jump, 1);
	if (phase4_last_elevel >= ERROR) {
		fprintf(stderr, "unexpected error: %s\n", phase4_last_error);
		abort();
	}
}
int
errcode(int s)
{
	phase4_last_sqlstate = s;
	return 0;
}
int
errmsg(const char *f, ...)
{
	if (phase4_last_elevel >= ERROR) {
		va_list ap;
		va_start(ap, f);
		vsnprintf(phase4_last_error, sizeof(phase4_last_error), f, ap);
		va_end(ap);
	}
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
	if (strcmp(f, "%s") == 0) {
		va_list ap;
		va_start(ap, f);
		if (strstr(va_arg(ap, const char *), "stable") != NULL)
			phase_stable_read_detail = true;
		va_end(ap);
	}
	if (capture_authority_clear && strstr(f, "PGRAC_FAMILY=AUTHORITY_CLEAR") != NULL) {
		va_list ap;
		va_start(ap, f);
		vsnprintf(authority_clear_detail, sizeof(authority_clear_detail), f, ap);
		va_end(ap);
		authority_clear_logs++;
		authority_clear_under_lock |= phase_lwlock_depth != 0;
	}
	return 0;
}
int
errhint(const char *f pg_attribute_unused(), ...)
{
	return 0;
}
void
elog_start(const char *f pg_attribute_unused(), int l pg_attribute_unused(),
		   const char *fn pg_attribute_unused())
{}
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

/* Test clock: pg_usleep advances it without wall-clock delay. */
static TimestampTz phase4_test_now = 0;
static void (*phase_sleep_hook)(void);

TimestampTz
GetCurrentTimestamp(void)
{
	return phase4_test_now;
}
void
TimestampDifference(TimestampTz start_time, TimestampTz stop_time, long *secs, int *microsecs)
{
	int64 delta = Max(stop_time - start_time, 0);

	*secs = delta / USECS_PER_SEC;
	*microsecs = delta % USECS_PER_SEC;
}

bool
TimestampDifferenceExceeds(TimestampTz start_time pg_attribute_unused(),
						   TimestampTz stop_time pg_attribute_unused(),
						   int msec pg_attribute_unused())
{
	return false;
}
const char *
timestamptz_to_str(TimestampTz dt pg_attribute_unused())
{
	return "(stub)";
}

void
pg_usleep(long microsec)
{
	phase4_test_now += microsec;
	if (phase_sleep_hook != NULL)
		phase_sleep_hook();
}

/* pg_snprintf: cluster_startup_phase.c uses snprintf (macro'd to
 * pg_snprintf in PG).  Forward to libc vsnprintf in unit test. */
#include <stdarg.h>
int
pg_snprintf(char *str, size_t count, const char *fmt, ...)
{
	int n;
	va_list ap;

	va_start(ap, fmt);
	n = vsnprintf(str, count, fmt, ap);
	va_end(ap);
	return n;
}


/*
 * Spec-1.10.1 D1 F1 stubs: cluster_startup_phase.o now references
 * LWLock + ShmemInitStruct (phase state migrated to shmem) +
 * cluster.phase{1..4}_timeout GUC variables (D2 F2 driver elapsed
 * check) + cluster_shmem_register_region (registry).  The runtime
 * tests below only exercise pure-function APIs; the stubs are
 * address-only / no-op.
 */
#include "storage/lwlock.h"
#include "storage/shmem.h"
static bool phase_lwlock_conditional_result = true;
static int phase_lwlock_blocking_calls = 0;
static int phase_lwlock_conditional_calls = 0;
static ClusterPhaseSharedState *phase_fixture_state;
static bool phase_attach_existing;
static bool phase_pm_alive = true;
static bool phase_death_on_wait;
static bool phase_cancel_on_interrupt;
static unsigned phase_wait_calls;
static unsigned phase_reset_calls;
static bool phase_complete_on_wait;
static Latch phase_test_latch;
Latch *MyLatch = &phase_test_latch;
volatile sig_atomic_t InterruptPending;
#ifdef USE_POSTMASTER_DEATH_SIGNAL
volatile sig_atomic_t postmaster_possibly_dead = 1;
#endif

void
ProcessInterrupts(void)
{
	if (phase_cancel_on_interrupt && CritSectionCount == 0)
		ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("fixture cancellation")));
}
bool
PostmasterIsAliveInternal(void)
{
	return phase_pm_alive;
}
void
ResetLatch(Latch *latch)
{
	phase_reset_calls++;
}
void
SetLatch(Latch *latch)
{
	latch->is_set = true;
}
int
WaitLatch(Latch *latch, int wake_events, long timeout, uint32 wait_event)
{
	UT_ASSERT_EQ(wake_events, WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH);
	UT_ASSERT_EQ(timeout, 1);
	UT_ASSERT_EQ(wait_event, WAIT_EVENT_CLUSTER_STARTUP_PHASE_PUBLISH);
	UT_ASSERT_EQ(phase_lwlock_depth, 0);
	phase_wait_calls++;
	if (phase_complete_on_wait && phase_wait_calls == 2)
		pg_atomic_write_u32(&phase_fixture_state->phase_change_count, 2);
	return phase_pm_alive && !phase_death_on_wait ? WL_TIMEOUT : WL_POSTMASTER_DEATH;
}
void
proc_exit(int code)
{
	/* Distinguish callback-bearing exit from the critical-section _exit. */
	_exit(10 + code);
}
static bool phase_exclusive_busy;
static bool phase_shared_busy;
static int phase_binding_drift;

static void
phase_before_exclusive(LWLockMode mode)
{
	if (mode != LW_EXCLUSIVE || phase_binding_drift == 0)
		return;
	switch (phase_binding_drift) {
	case 1:
		phase_fixture_state->authority_origin_thread++;
		break;
	case 2:
		phase_fixture_state->authority_boot_incarnation++;
		break;
	case 3:
		phase_fixture_state->authority_quorum_generation++;
		break;
	case 4:
		phase_fixture_state->authority_storage_generation++;
		break;
	case 5:
		((unsigned char *)&phase_fixture_state->authority_fence)[0] ^= 1;
		break;
	case 6:
		((unsigned char *)&phase_fixture_state->authority_formation)[0] ^= 1;
		break;
	case 7:
		pg_atomic_write_u32(&phase_fixture_state->authority_managed, 0);
		break;
	}
	phase_binding_drift = 0;
}

void
LWLockInitialize(LWLock *lock pg_attribute_unused(), int tranche_id pg_attribute_unused())
{}

bool
LWLockAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	phase_lwlock_blocking_calls++;
	phase_before_exclusive(mode);
	phase_lwlock_depth++;
	return true;
}

bool
LWLockConditionalAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	phase_lwlock_conditional_calls++;
	if ((mode == LW_EXCLUSIVE && phase_exclusive_busy) || (mode == LW_SHARED && phase_shared_busy))
		return false;
	phase_before_exclusive(mode);
	if (phase_lwlock_conditional_result)
		phase_lwlock_depth++;
	return phase_lwlock_conditional_result;
}

void
LWLockRelease(LWLock *lock pg_attribute_unused())
{
	if (phase_lwlock_depth != 0)
		phase_lwlock_depth--;
}

void *
ShmemInitStruct(const char *name pg_attribute_unused(), Size size pg_attribute_unused(),
				bool *foundPtr)
{
	/* AD-023 A1: the phase state now embeds pg_atomic_uint32 words; the
	 * fake region must be maximally aligned so the atomic loads/stores
	 * never touch an under-aligned address (arm64 traps on that). */
	static char fake_shmem[4096] pg_attribute_aligned(MAXIMUM_ALIGNOF);

	if (!phase_attach_existing)
		memset(fake_shmem, 0, sizeof(fake_shmem));
	if (foundPtr != NULL)
		*foundPtr = phase_attach_existing;
	phase_fixture_state = (ClusterPhaseSharedState *)fake_shmem;
	return fake_shmem;
}

int cluster_phase1_timeout = 60;
int cluster_phase2_timeout = 30;
int cluster_phase3_timeout = 600;
int cluster_phase4_timeout = 30;
/* Spec-1.11 Sprint B: cluster_startup_phase.c references cluster_enabled */
bool cluster_enabled = true;
bool cluster_lms_enabled = true;
bool cluster_controlfile_shared_authority = true;
char *cluster_wal_threads_dir = "/rf-a1/formed";
/* Spec-1.16 D13: cluster_finalize_startup_running references cluster_node_id
 * for SCN_NODE_ID_VALID validation.  Pin to 0 (valid) so unit test does
 * not trip the FATAL ereport path; behavioral test lives in TAP 060 L19. */
int cluster_node_id = 0;
/* Spec-2.1 D1: cluster_finalize_startup_running references allow_single_node;
 * stub matches storage default (true) so WARNING/FATAL dual path stays
 * on WARNING side -- unit test pins node_id = 0 (valid) anyway so this
 * stub value is moot.  Behavioral validation in TAP 072. */
bool cluster_allow_single_node = true;
/* spec-2.6 Q7 validator: cluster_startup_phase.c reads cluster_voting_disks */
char *cluster_voting_disks = NULL;
/* spec-2.6 Q7 validator: cluster_startup_phase.c reads cluster_conf_node_count */
int
cluster_conf_node_count(void)
{
	return 4;
}

#include "cluster/cluster_shmem.h"
void
cluster_shmem_register_region(const ClusterShmemRegion *region pg_attribute_unused())
{}

/* spec-4.12 D6 stub: cluster_startup_phase.o references the rejoin self-fence gate. */
static int startup_self_check_calls = 0;
bool cluster_write_fence_startup_self_check(void);
bool
cluster_write_fence_startup_self_check(void)
{
	startup_self_check_calls++;
	return false;
}

static char phase4_events[512];
static int phase4_event_count = 0;
static bool phase4_test_in_quorum = true;
static ClusterConfigMountResult test_mount_result;
ClusterConfigMountResult
cluster_config_members_mount_status(void)
{
	return test_mount_result;
}
static int phase4_quorum_check_calls = 0;
static int phase_test_cssd_status_reads;
static ClusterCssdStatus phase_test_cssd_status = CLUSTER_CSSD_DOWN;
static ClusterQvotecStatus phase_test_qvotec_status = CLUSTER_QVOTEC_DOWN;
static bool phase_test_cssd_spawn_ok = true;
static bool phase_test_cssd_ready_ok = true;
static bool phase_test_qvotec_spawn_ok = true;
static bool phase_test_qvotec_ready_ok = true;
static ClusterFormationWitnessResult phase_test_formation_result = CLUSTER_FORMATION_WITNESS_READY;
static int phase_test_formation_unavailable_attempts = 0;
static int64 phase_test_formation_unavailable_advance_us = 0;
static bool phase_test_classification_current = true;
static bool phase_test_fence_cache_expired = false;
static bool phase_test_fresh_marker_changed = false;
static bool phase_test_witness_control = false;
static bool phase_test_grd_authority_ok = true;
static bool phase_test_lms_recovery_ready_ok = true;
static uint64 phase_test_lms_generation = 7;
static uint64 phase_test_self_incarnation = 11;
static int phase_test_lms_start_calls = 0;
static int phase_test_lms_pid = 0;
static uint8 phase_test_formation_epoch = 1;
static bool phase_test_expire_formation_during_lms = false;
static bool phase_test_formation_expired = false;
static int phase_test_live_formation_calls = 0;
static int phase_test_recovery_control_formation_calls = 0;
static bool phase_test_live_refreshes_classification = false;
static bool phase_test_cf_peer_verified = false;
static bool phase_test_epoch0_late_founder_evidence = false;
static bool phase_test_late_founder_after_grd_barrier = false;
static bool phase_test_publish_recovery_after_grd_barrier = false;
static bool phase_test_drift_lms_generation_after_grd_barrier = false;
static int phase_test_grd_barrier_calls = 0;
static int phase_test_join_readonly_handoff_calls = 0;
static uint64 phase_test_join_readonly_handoff_incarnation = 0;
static uint64 phase_test_join_readonly_handoff_predecessor_floor = 0;
static uint64 phase_test_last_admitted_incarnation = 11;
/* RF-ROOT P6 (L4/L5 wiring): steady-state defaults for the membership /
 * reconfig / GRD accessor stubs added below. */
static bool phase_test_membership_member = true;
static ClusterMembershipState phase_test_nonmember_state = CLUSTER_MEMBER_JOINING;
static bool phase_test_self_join_admitted = false;
static unsigned phase_test_join_busy_reads;
static uint64 phase_test_episode_epoch = 0;
static bool phase_test_join_remaster = false;
bool cluster_shared_config = false;
static int phase_test_semantic_poll_calls;
static int phase_test_semantic_ready_after;

bool
cluster_semantic_activation_startup_poll(ClusterSemanticActivationRefusal *refusal)
{
	phase_test_semantic_poll_calls++;
	memset(refusal, 0, sizeof(*refusal));
	refusal->result = CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED;
	/* Original postmaster caller must remain off every backend wait edge. */
	Assert(!IsUnderPostmaster && MyProc == NULL && !phase_test_cf_held);
	return phase_test_semantic_ready_after > 0
		   && phase_test_semantic_poll_calls >= phase_test_semantic_ready_after;
}
static ReconfigEvent phase_test_protocol_event;
static uint32 phase_test_protocol_state = GRD_RECOVERY_IDLE;
static uint64 phase_test_protocol_event_id;
static uint64 phase_test_protocol_hash;
static uint64 phase_test_protocol_generation;
static bool phase_test_protocol_prebump;
static bool phase_test_protocol_drift;
static int phase_test_protocol_event_reads;
/* RF-ROOT P6 (contract-verify-early): the phase-3 handler passes DataDir to
 * the verify stub; the pure unit harness has no data directory. */
char *DataDir = NULL;

static void
record_phase4_event(char event)
{
	UT_ASSERT(phase4_event_count < (int)sizeof(phase4_events) - 1);
	phase4_events[phase4_event_count++] = event;
	phase4_events[phase4_event_count] = '\0';
}

/* Spec-1.11 Sprint A stubs (cluster_startup_phase.o references). */
int
cluster_lmon_start(void)
{
	return 9;
}

bool
cluster_lmon_wait_for_ready(int timeout_ms pg_attribute_unused())
{
	return true;
}

/* Spec-1.12 stubs. */
int
cluster_lck_start(void)
{
	return 10;
}
bool
cluster_lck_wait_for_ready(int timeout_ms pg_attribute_unused())
{
	return true;
}

/* Spec-1.13 stubs. */
int
cluster_diag_start(void)
{
	record_phase4_event('D');
	return 11;
}
bool
cluster_diag_wait_for_ready(int timeout_ms pg_attribute_unused())
{
	record_phase4_event('d');
	return true;
}

/* Spec-1.14 stubs. */
int
cluster_stats_start(void)
{
	record_phase4_event('S');
	return 15;
}
bool
cluster_stats_wait_for_ready(int timeout_ms pg_attribute_unused())
{
	record_phase4_event('s');
	return true;
}

/* Spec-2.5 stubs. */
int
cluster_cssd_start(void)
{
	record_phase4_event('C');
	if (!phase_test_cssd_spawn_ok)
		return 0;
	phase_test_cssd_status = CLUSTER_CSSD_STARTING;
	return 12;
}
bool
cluster_cssd_wait_for_ready(int timeout_ms pg_attribute_unused())
{
	record_phase4_event('c');
	if (!phase_test_cssd_ready_ok)
		return false;
	phase_test_cssd_status = CLUSTER_CSSD_READY;
	return true;
}
ClusterCssdStatus
cluster_cssd_get_status(void)
{
	phase_test_cssd_status_reads++;
	return phase_test_cssd_status;
}
static bool phase_test_cssd_status_busy;
ClusterCssdStatus
cluster_cssd_get_status_nowait(bool *busy)
{
	*busy = phase_test_cssd_status_busy;
	return *busy ? CLUSTER_CSSD_STARTING : phase_test_cssd_status;
}
pid_t
cluster_cssd_get_pid(void)
{
	return phase_test_cssd_status == CLUSTER_CSSD_DOWN ? 0 : 12;
}

/* spec-2.6 Sprint A Step 3 D7 stubs. */
pid_t
cluster_qvotec_start(void)
{
	record_phase4_event('Q');
	if (!phase_test_qvotec_spawn_ok)
		return 0;
	phase_test_qvotec_status = CLUSTER_QVOTEC_STARTING;
	return 13;
}
static int phase_test_qvotec_wait_ms;
bool
cluster_qvotec_wait_for_ready(int timeout_ms)
{
	phase_test_qvotec_wait_ms = timeout_ms;
	record_phase4_event('q');
	if (!phase_test_qvotec_ready_ok)
		return false;
	phase_test_qvotec_status = CLUSTER_QVOTEC_READY;
	return true;
}
int
cluster_qvotec_get_status(void)
{
	return phase_test_qvotec_status;
}
int
cluster_qvotec_get_pid(void)
{
	return phase_test_qvotec_status == CLUSTER_QVOTEC_DOWN ? 0 : 13;
}
bool
cluster_qvotec_in_quorum(void)
{
	phase4_quorum_check_calls++;
	if (phase4_quorum_check_calls == 1)
		record_phase4_event('V');
	return phase4_test_in_quorum;
}

static int phase_quorum_busy_reads;
static bool phase_admission_publishing;

ClusterQuorumRead
cluster_qvotec_read_quorum(void)
{
	if (phase_quorum_busy_reads > 0) {
		phase_quorum_busy_reads--;
		return CLUSTER_QUORUM_PUBLISHING;
	}
	return cluster_qvotec_in_quorum() ? CLUSTER_QUORUM_PRESENT : CLUSTER_QUORUM_ABSENT;
}

bool
cluster_qvotec_check_admission(ClusterQvotecAdmissionCheck *out)
{
	bool allowed = cluster_qvotec_in_quorum();

	memset(out, 0, sizeof(*out));
	if (allowed && phase_admission_publishing) {
		out->result = CLUSTER_QVOTEC_ADMISSION_ALLOWED;
		out->continuity_pending = true;
		return false;
	}
	out->result = allowed ? CLUSTER_QVOTEC_ADMISSION_ALLOWED : CLUSTER_QVOTEC_ADMISSION_DB_STATE;
	if (allowed) {
		out->continuity.quorum_generation = 1;
		out->continuity.storage_generation = 1;
		out->continuity_valid = true;
	}
	return allowed;
}

uint16
cluster_wal_thread_id(void)
{
	return 1;
}

const char *
cluster_qvotec_get_quorum_state_name(void)
{
	return "FIXTURE";
}
bool
cluster_formation_witness_last_diagnostic_v1(ClusterFormationWitnessDiagnosticV1 *out)
{
	memset(out, 0, sizeof(*out));
	out->predicate = "fixture";
	return true;
}

ClusterFormationWitnessResult
cluster_formation_witness_build_live_wait(uint16 origin_thread pg_attribute_unused(),
										  int timeout_ms pg_attribute_unused(),
										  ClusterFormationWitnessV1 **out)
{
	phase_test_live_formation_calls++;
	phase_test_witness_control = false;
	record_phase4_event('F');
	if (phase_test_live_refreshes_classification) {
		phase_test_classification_current = true;
		phase_test_fence_cache_expired = false;
	}
	if (phase_test_formation_unavailable_attempts > 0) {
		phase_test_formation_unavailable_attempts--;
		phase4_test_now += phase_test_formation_unavailable_advance_us;
		*out = NULL;
		return CLUSTER_FORMATION_WITNESS_CAPABILITY_UNAVAILABLE;
	}
	*out = phase_test_formation_result == CLUSTER_FORMATION_WITNESS_READY
			   ? (ClusterFormationWitnessV1 *)(uintptr_t)1
			   : NULL;
	return phase_test_formation_result;
}

static int phase_live_shared_reads;
static int phase_live_publication_reads;
static bool phase_live_publish_then_lose;

ClusterFormationWitnessResult
cluster_formation_witness_build_phase4_wait(uint16 origin, int timeout_ms, bool publication_wait,
											ClusterFormationWitnessV1 **out)
{
	phase_live_shared_reads++;
	if (publication_wait)
		phase_live_publication_reads++;
	if (phase_live_publish_then_lose) {
		phase4_test_in_quorum = false;
		*out = NULL;
		return CLUSTER_FORMATION_WITNESS_PUBLISHING;
	}
	return cluster_formation_witness_build_live_wait(origin, timeout_ms, out);
}

ClusterFormationWitnessResult
cluster_formation_witness_build_recovery_control_wait(uint16 origin_thread pg_attribute_unused(),
													  int timeout_ms pg_attribute_unused(),
													  ClusterFormationWitnessV1 **out)
{
	phase_test_recovery_control_formation_calls++;
	phase_test_witness_control = true;
	record_phase4_event('F');
	if (phase_test_live_refreshes_classification) {
		phase_test_classification_current = true;
		phase_test_fence_cache_expired = false;
	}
	if (phase_test_formation_unavailable_attempts > 0) {
		phase_test_formation_unavailable_attempts--;
		phase4_test_now += phase_test_formation_unavailable_advance_us;
		*out = NULL;
		return CLUSTER_FORMATION_WITNESS_CAPABILITY_UNAVAILABLE;
	}
	*out = phase_test_formation_result == CLUSTER_FORMATION_WITNESS_READY
			   ? (ClusterFormationWitnessV1 *)(uintptr_t)1
			   : NULL;
	return phase_test_formation_result;
}

void
cluster_formation_witness_destroy(ClusterFormationWitnessV1 **witness)
{
	*witness = NULL;
}

bool
cluster_formation_witness_copy_classification_v1(
	const ClusterFormationWitnessV1 *witness pg_attribute_unused(), uint16 *origin_thread,
	ClusterFenceAuthorityProof *authority, ClusterFormationSnapshotV1 *snapshot)
{
	record_phase4_event('X');
	memset(authority, 0, sizeof(*authority));
	memset(snapshot, 0, sizeof(*snapshot));
	if (phase_test_fresh_marker_changed)
		authority->marker.fence_epoch++;
	*origin_thread = 1;
	snapshot->membership.membership_state[0] = CLUSTER_MEMBER_MEMBER;
	snapshot->membership.last_admitted_incarnation[0] = phase_test_last_admitted_incarnation;
	snapshot->local_epoch = phase_test_formation_epoch;
	snapshot->reserved[0]
		= phase_test_witness_control ? CLUSTER_FORMATION_SNAPSHOT_RECOVERY_CONTROL : 0;
	return true;
}

ClusterFormationWitnessResult
cluster_formation_witness_revalidate_nowait(
	const ClusterFormationWitnessV1 *witness pg_attribute_unused())
{
	return phase_test_classification_current ? CLUSTER_FORMATION_WITNESS_READY
											 : CLUSTER_FORMATION_WITNESS_UNSTABLE;
}

static int phase_marker_busy_reads;
static bool phase_busy_at_serving;

ClusterFormationWitnessResult
cluster_formation_classification_revalidate_nowait(
	uint16 origin_thread pg_attribute_unused(),
	const ClusterFenceAuthorityProof *authority pg_attribute_unused(),
	const ClusterFormationSnapshotV1 *snapshot pg_attribute_unused())
{
	if (phase_marker_busy_reads > 0) {
		phase_marker_busy_reads--;
		return CLUSTER_FORMATION_WITNESS_CAPABILITY_UNAVAILABLE;
	}
	if (phase_test_classification_current && snapshot->local_epoch == phase_test_formation_epoch
		&& phase_test_fence_cache_expired)
		return CLUSTER_FORMATION_WITNESS_CACHE_EXPIRED;
	return phase_test_classification_current && snapshot->local_epoch == phase_test_formation_epoch
			   ? CLUSTER_FORMATION_WITNESS_READY
			   : CLUSTER_FORMATION_WITNESS_UNSTABLE;
}

ClusterFormationWitnessResult
cluster_formation_sample_classification(uint16 origin, const ClusterFenceAuthorityProof *authority,
										const ClusterFormationSnapshotV1 *snapshot, bool *pending)
{
	*pending = phase_marker_busy_reads > 0;
	return cluster_formation_classification_revalidate_nowait(origin, authority, snapshot);
}

#include "test_cluster_startup_snapshot_native.inc"

bool
cluster_reconfig_capture_formation_snapshot_v1(uint16 origin_thread,
											   ClusterFormationSnapshotV1 *snapshot)
{
	if (origin_thread != 1 || snapshot == NULL)
		return false;
	memset(snapshot, 0, sizeof(*snapshot));
	snapshot->membership.membership_state[0] = CLUSTER_MEMBER_MEMBER;
	snapshot->membership.last_admitted_incarnation[0] = phase_test_last_admitted_incarnation;
	snapshot->local_epoch = phase_test_formation_epoch;
	return true;
}

static bool phase_test_serving_formation_busy;

ClusterServingFormationResult
cluster_reconfig_capture_serving_formation_v1(uint16 origin_thread,
											  const ClusterQvotecAdmissionCheck *check,
											  ClusterFormationSnapshotV1 *snapshot,
											  bool *snapshot_valid, const char **predicate)
{
	bool pending = (check->result == CLUSTER_QVOTEC_ADMISSION_ALLOWED && check->continuity_pending)
				   || (check->result == CLUSTER_QVOTEC_ADMISSION_STORAGE
					   && check->storage.result == CLUSTER_STORAGE_CHECK_UNSTABLE
					   && (check->storage.snapshot_stop == CLUSTER_STORAGE_SNAPSHOT_DEADLINE
						   || check->storage.snapshot_stop == CLUSTER_STORAGE_SNAPSHOT_READ_LIMIT));
	bool admitted = check->result == CLUSTER_QVOTEC_ADMISSION_ALLOWED && check->continuity_valid;

	*predicate = "FIXTURE_FORMATION";
	*snapshot_valid = false;
	memset(snapshot, 0, sizeof(*snapshot));
	if (!admitted && !pending)
		return CLUSTER_SERVING_FORMATION_REFUSED;
	if (phase_test_serving_formation_busy)
		return CLUSTER_SERVING_FORMATION_PENDING;
	*snapshot_valid = cluster_reconfig_capture_formation_snapshot_v1(origin_thread, snapshot);
	if (!*snapshot_valid)
		return CLUSTER_SERVING_FORMATION_REFUSED;
	return pending ? CLUSTER_SERVING_FORMATION_PENDING : CLUSTER_SERVING_FORMATION_CURRENT;
}

uint64
cluster_qvotec_get_self_incarnation(void)
{
	return phase_test_self_incarnation;
}

uint64
cluster_membership_get_last_admitted_incarnation(int32 node_id pg_attribute_unused())
{
	return phase_test_last_admitted_incarnation;
}

bool
cluster_grd_recovery_authority_barrier_wait(
	const ClusterFormationSnapshotV1 *formation pg_attribute_unused(), uint64 boot_incarnation,
	uint64 lms_generation, int timeout_ms pg_attribute_unused())
{
	bool saved_grd_authority_ok;

	record_phase4_event('G');
	phase_test_grd_barrier_calls++;
	if (phase_test_late_founder_after_grd_barrier)
		phase_test_epoch0_late_founder_evidence = true;
	if (phase_test_publish_recovery_after_grd_barrier) {
		saved_grd_authority_ok = phase_test_grd_authority_ok;
		phase_test_grd_authority_ok = true;
		UT_ASSERT(cluster_authority_readiness_publish_recovery(lms_generation));
		phase_test_grd_authority_ok = saved_grd_authority_ok;
	}
	if (phase_test_drift_lms_generation_after_grd_barrier)
		phase_test_lms_generation++;
	return phase_test_grd_authority_ok && boot_incarnation == 11
		   && lms_generation == phase_test_lms_generation;
}

bool
cluster_grd_recovery_seal_matches(uint64 boot_incarnation, uint64 lms_generation)
{
	return phase_test_grd_authority_ok && boot_incarnation == 11
		   && lms_generation == phase_test_lms_generation;
}

bool
cluster_grd_recovery_authority_is_current(uint64 boot, uint64 generation)
{
	return !phase_admission_publishing && cluster_grd_recovery_seal_matches(boot, generation);
}

bool
cluster_grd_recovery_authority_for_admission(uint64 boot_incarnation, uint64 lms_generation,
											 const ClusterQvotecAdmissionCheck *check,
											 bool *pending)
{
	*pending = false;
	if (!cluster_grd_recovery_authority_is_current(boot_incarnation, lms_generation))
		return false;
	return cluster_authority_serving_admission_current_v1(check, pending);
}

/* PGRAC: this startup consumer fixture has no real control census. Preserve
 * the legacy admission, but never invent a shared-config control grant here.
 * The actual GRD census is exercised by its separate production-object tests.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static bool phase_test_control_acquire_ready = false;

bool
cluster_grd_control_acquire_allowed(const ClusterResId *resid pg_attribute_unused(),
									LOCKMODE mode pg_attribute_unused())
{
	return !cluster_shared_config || phase_test_control_acquire_ready;
}

bool
cluster_grd_control_recovery_ready(const ClusterResId *resid pg_attribute_unused(),
								   LOCKMODE mode pg_attribute_unused())
{
	return false;
}

bool
cluster_grd_serving_authority_rebind_lmon(const ClusterFormationSnapshotV1 *formation,
										  uint64 boot_incarnation, uint64 lms_generation)
{
	return phase_test_grd_authority_ok && formation != NULL
		   && formation->local_epoch == phase_test_formation_epoch && boot_incarnation == 11
		   && lms_generation == phase_test_lms_generation;
}

/* RF-ROOT P6 (L5 leaver serving rebind): cluster_startup_phase.o references
 * the leaver-side GRD rebind; the pure unit pins it to the same authority
 * gate as the LMON rebind above. */
bool
cluster_grd_serving_authority_rebind_leaver(const ClusterFormationSnapshotV1 *formation,
											uint64 boot_incarnation, uint64 lms_generation)
{
	return phase_test_grd_authority_ok && formation != NULL
		   && formation->local_epoch == phase_test_formation_epoch && boot_incarnation == 11
		   && lms_generation == phase_test_lms_generation;
}

/* RF-ROOT P6 (L4/L5 wiring): unit stubs for the membership / reconfig / GRD
 * accessors the startup-phase predicates consult.  Deterministic, mirroring
 * the production semantics in the pure unit's single-process harness. */
bool
cluster_membership_is_member(int32 node_id pg_attribute_unused())
{
	return phase_test_membership_member;
}

ClusterMembershipState
cluster_membership_get_state(int32 node_id pg_attribute_unused())
{
	return phase_test_membership_member ? CLUSTER_MEMBER_MEMBER : phase_test_nonmember_state;
}

bool
cluster_reconfig_self_join_admitted(void)
{
	return phase_test_self_join_admitted;
}

bool
cluster_reconfig_sample_self_join(bool *busy)
{
	if (phase_test_join_busy_reads > 0) {
		phase_test_join_busy_reads--;
		*busy = true;
		return false;
	}
	*busy = false;
	return cluster_reconfig_self_join_admitted();
}

bool
cluster_reconfig_epoch0_late_founder_evidence_current(void)
{
	return phase_test_epoch0_late_founder_evidence;
}

bool
cluster_reconfig_stage_pre_publish_join_handoff(uint64 expected_self_incarnation,
												uint64 expected_predecessor_floor)
{
	phase_test_join_readonly_handoff_calls++;
	phase_test_join_readonly_handoff_incarnation = expected_self_incarnation;
	phase_test_join_readonly_handoff_predecessor_floor = expected_predecessor_floor;
	phase_test_membership_member = false;
	phase_test_nonmember_state = CLUSTER_MEMBER_JOINING;
	return expected_self_incarnation == 11 && expected_predecessor_floor == 10;
}

uint64
cluster_grd_recovery_episode_epoch_value(void)
{
	return phase_test_episode_epoch;
}

bool
cluster_grd_join_remaster_in_progress(void)
{
	return phase_test_join_remaster;
}

/* Real readiness consumer, substituted shared GRD/event observations. */
uint32
cluster_grd_recovery_state_value(void)
{
	return phase_test_protocol_state;
}

uint64
cluster_grd_recovery_last_event_id(void)
{
	return phase_test_protocol_event_id;
}

uint64
cluster_grd_recovery_event_bitmap_hash_value(void)
{
	return phase_test_protocol_hash;
}

uint64
cluster_grd_redeclare_generation(void)
{
	return phase_test_protocol_generation;
}

uint64
cluster_grd_dead_bitmap_hash(const uint8 *bitmap)
{
	return bitmap[0] == 2 ? UINT64_C(0x5511) : UINT64_C(0x6611);
}

bool
cluster_reconfig_has_pending_prebump_stage(void)
{
	return phase_test_protocol_prebump;
}

void
cluster_reconfig_get_last_event(ReconfigEvent *out)
{
	*out = phase_test_protocol_event;
	if (phase_test_protocol_drift && ++phase_test_protocol_event_reads > 1)
		out->event_id++;
}

/* RF-ROOT P6 (contract-verify-early + THREAD_OPEN wiring): unit stubs for the
 * phase-3 handler's new collaborators.  Deliberate no-ops — the pure unit
 * harness has no DataDir/control-root/epoch subsystem, and the phase4 event-
 * sequence assertions above are exact strings. */
void
cluster_cf_phase2_verify_or_fail(const char *datadir pg_attribute_unused())
{}

bool
cluster_cf_phase2_peer_verified(void)
{
	return phase_test_cf_peer_verified;
}

bool
cluster_control_root_thread_open_publish(uint64 boot_incarnation pg_attribute_unused())
{
	return false;
}

uint64
cluster_epoch_get_current(void)
{
	return phase_test_formation_epoch;
}

/* spec-2.18 Sprint A stubs. */
int
cluster_lms_start(void)
{
	phase_test_lms_start_calls++;
	phase_test_lms_pid = 14;
	record_phase4_event('L');
	return phase_test_lms_pid;
}
pid_t
cluster_lms_get_pid(void)
{
	return phase_test_lms_pid;
}
bool
cluster_lms_wait_for_recovery_ready(int timeout_ms pg_attribute_unused())
{
	record_phase4_event('r');
	if (phase_test_expire_formation_during_lms && !phase_test_formation_expired) {
		phase_test_formation_epoch++;
		phase_test_formation_expired = true;
	}
	return phase_test_lms_recovery_ready_ok;
}
bool
cluster_lms_is_recovery_ready(void)
{
	return phase_test_lms_recovery_ready_ok;
}
uint64
cluster_lms_get_lms_restart_generation(void)
{
	return phase_test_lms_generation;
}
void
cluster_lms_wakeup(int worker_id)
{
	UT_ASSERT_EQ(worker_id, 0);
	record_phase4_event('W');
}
bool
cluster_lms_request_serving(void)
{
	cluster_lms_wakeup(0);
	return phase_test_lms_recovery_ready_ok;
}
bool
cluster_lms_wait_for_ready(int timeout_ms pg_attribute_unused())
{
	record_phase4_event('l');
	if (phase_busy_at_serving)
		phase_marker_busy_reads = INT_MAX;
	return true;
}
bool
cluster_lms_is_ready(void)
{
	record_phase4_event('E');
	return true;
}

static void
reset_phase_service_fixture(bool formed_registry)
{
	phase_sleep_hook = NULL;
	phase_test_semantic_poll_calls = 0;
	phase_test_semantic_ready_after = 1;
	MyBackendType = B_INVALID;
	MyAuxProcType = NotAnAuxProcess;
	phase_test_fence_cache_expired = false;
	phase_test_fresh_marker_changed = false;
	phase_test_witness_control = false;
	phase_test_cf_held = false;
	CritSectionCount = 0;
	phase4_event_count = 0;
	phase4_events[0] = '\0';
	phase4_test_now = 0;
	phase4_test_in_quorum = true;
	test_mount_result = CLUSTER_CONFIG_MOUNT_UNPROVEN;
	phase4_quorum_check_calls = 0;
	phase_test_cssd_status = CLUSTER_CSSD_DOWN;
	phase_test_qvotec_status = CLUSTER_QVOTEC_DOWN;
	phase_test_cssd_spawn_ok = true;
	phase_test_cssd_ready_ok = true;
	phase_test_qvotec_spawn_ok = true;
	phase_test_qvotec_ready_ok = true;
	phase_test_formation_result = CLUSTER_FORMATION_WITNESS_READY;
	phase_test_formation_unavailable_attempts = 0;
	phase_marker_busy_reads = 0;
	phase_quorum_busy_reads = 0;
	phase_admission_publishing = false;
	phase_stable_read_detail = false;
	phase_busy_at_serving = false;
	phase_test_formation_unavailable_advance_us = 0;
	phase_test_classification_current = true;
	phase_test_grd_authority_ok = true;
	phase_test_lms_recovery_ready_ok = true;
	phase_test_lms_generation = 7;
	phase_test_self_incarnation = 11;
	phase_test_lms_start_calls = 0;
	phase_test_lms_pid = 0;
	phase_test_formation_epoch = 1;
	phase_test_expire_formation_during_lms = false;
	phase_test_formation_expired = false;
	phase_test_live_formation_calls = 0;
	phase_test_recovery_control_formation_calls = 0;
	phase_test_live_refreshes_classification = false;
	phase_test_cf_peer_verified = false;
	phase_test_epoch0_late_founder_evidence = false;
	phase_test_late_founder_after_grd_barrier = false;
	phase_test_publish_recovery_after_grd_barrier = false;
	phase_test_drift_lms_generation_after_grd_barrier = false;
	phase_test_grd_barrier_calls = 0;
	phase_test_join_readonly_handoff_calls = 0;
	phase_test_join_readonly_handoff_incarnation = 0;
	phase_test_join_readonly_handoff_predecessor_floor = 0;
	phase_test_last_admitted_incarnation = 11;
	phase_test_membership_member = true;
	phase_test_nonmember_state = CLUSTER_MEMBER_JOINING;
	phase_test_self_join_admitted = true;
	phase_test_join_busy_reads = 0;
	cluster_shared_config = false;
	phase_test_control_acquire_ready = false;
	phase_test_hw_worker = false;
	memset(&phase_test_protocol_event, 0, sizeof(phase_test_protocol_event));
	phase_test_protocol_state = GRD_RECOVERY_IDLE;
	phase_test_protocol_event_id = 0;
	phase_test_protocol_hash = 0;
	phase_test_protocol_generation = 0;
	phase_test_protocol_prebump = false;
	phase_test_protocol_drift = false;
	phase_test_protocol_event_reads = 0;
	phase_test_episode_epoch = 0;
	phase_test_join_remaster = false;
	cluster_enabled = true;
	cluster_wal_threads_dir = formed_registry ? "/rf-a1/formed" : NULL;
	cluster_phase_shmem_init();
}


UT_DEFINE_GLOBALS();


/* spec-4.2 D3 stub: cluster_startup_phase.c publishes ACTIVE to the
 * WAL-state registry at the phase->RUNNING transition; the registry
 * module is not linked here (L104). */
static int postmaster_publish_active_calls = 0;
void cluster_wal_state_publish_active(void);
void
cluster_wal_state_publish_active(void)
{
	postmaster_publish_active_calls++;
}


/* ============================================================
 * Compile-time anchors
 * ============================================================ */

UT_TEST(test_phase_enum_values_frozen)
{
	/*
	 * Spec-1.10 §1.5 HC2 SSOT: these specific integer values are
	 * relied upon by pg_cluster_state.phase.phase_enum_value (int4
	 * field exposed to user) and by 030 acceptance §S.  Changing them
	 * is a public-facing breakage.
	 */
	UT_ASSERT_EQ((int)CLUSTER_PHASE_PRE_INIT, 0);
	UT_ASSERT_EQ((int)CLUSTER_PHASE_0_BASE, 1);
	UT_ASSERT_EQ((int)CLUSTER_PHASE_1_CLUSTER, 2);
	UT_ASSERT_EQ((int)CLUSTER_PHASE_2_LOCK, 3);
	UT_ASSERT_EQ((int)CLUSTER_PHASE_3_RECOVERY, 4);
	UT_ASSERT_EQ((int)CLUSTER_PHASE_4_NORMAL, 5);
	UT_ASSERT_EQ((int)CLUSTER_PHASE_RUNNING, 6);
	UT_ASSERT_EQ((int)CLUSTER_PHASE_SHUTDOWN, 7);
}


UT_TEST(test_phase_last_is_shutdown)
{
	/*
	 * Spec-1.10 enum total at Stage 1.10 is 8 values; CLUSTER_PHASE_
	 * LAST is used as the upper bound when sizing per-phase arrays
	 * (e.g. cluster_phase_start_times in cluster_startup_phase.c).
	 */
	UT_ASSERT_EQ((int)CLUSTER_PHASE_LAST, (int)CLUSTER_PHASE_SHUTDOWN);
	UT_ASSERT_EQ((int)CLUSTER_PHASE_LAST, 7);
}


UT_TEST(test_phase_history_ring_size_is_eight)
{
	/*
	 * Spec-1.10 §1.5 HC5: fixed-size ring at 8 entries to bound
	 * pg_cluster_state.phase.phase_history string length and prevent
	 * Stage 6 reconfig phase reentry from causing unbounded growth.
	 */
	UT_ASSERT_EQ((int)CLUSTER_PHASE_HISTORY_RING_SIZE, 8);
}


UT_TEST(test_phase_string_lookup_returns_non_null_for_each_value)
{
	int i;

	for (i = 0; i <= (int)CLUSTER_PHASE_LAST; i++) {
		const char *s = cluster_startup_phase_to_string((ClusterStartupPhase)i);

		UT_ASSERT_NOT_NULL(s);
		/*
		 * Defensive: cppcheck doesn't model UT_ASSERT_NOT_NULL's abort
		 * semantics, so the explicit `s != NULL` keeps the static
		 * analyser happy without relaxing the assertion's meaning.
		 */
		if (s != NULL)
			UT_ASSERT(s[0] != '\0');
	}
}


UT_TEST(test_phase_string_lookup_invalid_returns_unknown)
{
	const char *neg = cluster_startup_phase_to_string((ClusterStartupPhase)-1);
	const char *over
		= cluster_startup_phase_to_string((ClusterStartupPhase)((int)CLUSTER_PHASE_LAST + 1));

	UT_ASSERT_STR_EQ(neg, "(unknown)");
	UT_ASSERT_STR_EQ(over, "(unknown)");
}


/* ============================================================
 * Public symbol linkability
 *
 *	If any of these unresolves at link time, this test binary will
 *	fail to build.  Taking the address (cast to void *) is enough to
 *	pin link-time presence without invoking the body.
 * ============================================================ */

UT_TEST(test_public_symbols_linkable)
{
	UT_ASSERT_NOT_NULL((void *)cluster_startup_phase_to_string);
	UT_ASSERT_NOT_NULL((void *)cluster_current_phase);
	UT_ASSERT_NOT_NULL((void *)cluster_phase_started_at);
	UT_ASSERT_NOT_NULL((void *)cluster_phase_elapsed_seconds);
	UT_ASSERT_NOT_NULL((void *)cluster_phase_history_format);
	UT_ASSERT_NOT_NULL((void *)cluster_advance_phase);
	UT_ASSERT_NOT_NULL((void *)cluster_run_startup_sequence);
	UT_ASSERT_NOT_NULL((void *)cluster_run_shutdown_sequence);
}


/* ============================================================
 * Spec-1.10.1 D1 F1 / D4 F4 anchors
 * ============================================================ */

UT_TEST(test_phase_shmem_state_size_under_4kb)
{
	/*
	 * Spec-1.10.1 D1 F1: ClusterPhaseSharedState lives in shmem now.
	 * The struct is small by design (LWLock + 1 enum + 8 timestamps +
	 * 8-entry ring + 2 ints).  Bound it well below 4 KiB so a future
	 * field accidentally bloating the layout is caught early; on
	 * macOS arm64 the current size is ~256 bytes.
	 */
	UT_ASSERT(sizeof(ClusterPhaseSharedState) < 4096);
}


UT_TEST(test_phase_shmem_register_init_linkable)
{
	/*
	 * Spec-1.10.1 D1 F1: cluster_phase_shmem_register +
	 * cluster_phase_shmem_init are part of the public surface and must
	 * resolve at link time.  cluster_finalize_startup_running (D4 F4)
	 * is the new public entry that PostmasterMain calls before
	 * ServerLoop.  All three are address-only here -- the runtime
	 * paths require real shmem and PG init that the unit harness lacks.
	 */
	UT_ASSERT_NOT_NULL((void *)cluster_phase_shmem_register);
	UT_ASSERT_NOT_NULL((void *)cluster_phase_shmem_init);
	UT_ASSERT_NOT_NULL((void *)cluster_phase_shmem_size);
	UT_ASSERT_NOT_NULL((void *)cluster_finalize_startup_running);
}


UT_TEST(test_rf_a1_no_pgproc_phase_reads_never_block)
{
	PGPROC fake_proc;

	cluster_phase_shmem_init();
	MyProc = NULL;
	phase_lwlock_conditional_result = false;
	phase_lwlock_blocking_calls = 0;
	phase_lwlock_conditional_calls = 0;
	UT_ASSERT_EQ((int)cluster_current_phase(), (int)CLUSTER_PHASE_PRE_INIT);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_OFF);
	UT_ASSERT(!cluster_authority_readiness_managed());
	/*
	 * AD-023 A1 (lock-free branch): the three hot phase-state words are
	 * read through pg_atomic and never take the LWLock at all, so a
	 * no-PGPROC caller cannot block and cannot be starved by the
	 * per-grant serving gates; the conditional-acquire discipline only
	 * remains for the large binding copy.
	 */
	UT_ASSERT_EQ(phase_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(phase_lwlock_conditional_calls, 0);

	phase_lwlock_conditional_result = true;
	phase_lwlock_blocking_calls = 0;
	phase_lwlock_conditional_calls = 0;
	UT_ASSERT_EQ((int)cluster_current_phase(), (int)CLUSTER_PHASE_PRE_INIT);
	UT_ASSERT_EQ(phase_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(phase_lwlock_conditional_calls, 0);

	memset(&fake_proc, 0, sizeof(fake_proc));
	MyProc = &fake_proc;
	phase_lwlock_blocking_calls = 0;
	phase_lwlock_conditional_calls = 0;
	UT_ASSERT_EQ((int)cluster_current_phase(), (int)CLUSTER_PHASE_PRE_INIT);
	UT_ASSERT_EQ(phase_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(phase_lwlock_conditional_calls, 0);
	MyProc = NULL;
}

/* PGRAC: phase publication must progress while authority's lock is busy. */
UT_TEST(test_phase_publication_does_not_wait_for_authority_lock)
{
	char history[256];

	cluster_phase_shmem_init();
	IsUnderPostmaster = false;
	MyProc = NULL;
	phase_lwlock_conditional_result = false;
	phase_lwlock_blocking_calls = 0;
	phase_lwlock_conditional_calls = 0;
	phase4_test_now = 1234567;
	cluster_advance_phase(CLUSTER_PHASE_0_BASE);
	UT_ASSERT_EQ(cluster_current_phase(), CLUSTER_PHASE_0_BASE);
	UT_ASSERT_EQ(cluster_phase_started_at(CLUSTER_PHASE_0_BASE), 1234567);
	cluster_phase_history_format(history, sizeof(history));
	UT_ASSERT_STR_EQ(history, "phase0_base@(stub)");
	UT_ASSERT_EQ(phase_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(phase_lwlock_conditional_calls, 0);
	phase_lwlock_conditional_result = true;
}

UT_TEST(test_phase_snapshot_child_without_pgproc_does_not_wait_on_lwlock)
{
	char history[256];

	cluster_phase_shmem_init();
	IsUnderPostmaster = false;
	phase4_test_now = 1234567;
	cluster_advance_phase(CLUSTER_PHASE_0_BASE);
	IsUnderPostmaster = true;
	MyProc = NULL;
	phase_lwlock_blocking_calls = 0;
	phase_lwlock_conditional_calls = 0;
	UT_ASSERT_EQ(cluster_phase_started_at(CLUSTER_PHASE_0_BASE), 1234567);
	UT_ASSERT_EQ(cluster_phase_elapsed_seconds(), 0);
	cluster_phase_history_format(history, sizeof(history));
	UT_ASSERT_STR_EQ(history, "phase0_base@(stub)");
	UT_ASSERT_EQ(phase_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(phase_lwlock_conditional_calls, 0);
	IsUnderPostmaster = false;
}


UT_TEST(test_serving_publish_needs_available_lock_and_unchanged_entire_binding)
{
	for (int drift = 0; drift <= 7; drift++) {
		reset_phase_service_fixture(true);
		cluster_run_startup_sequence();
		cluster_advance_phase(CLUSTER_PHASE_4_NORMAL);
		UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
		phase_exclusive_busy = drift == 0;
		phase_binding_drift = drift;
		phase_lwlock_blocking_calls = 0;
		UT_ASSERT(!cluster_authority_readiness_publish_serving());
		UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
		UT_ASSERT_EQ(phase_lwlock_blocking_calls, 0);
		phase_exclusive_busy = false;
		if (drift == 0) {
			int checks_before = phase4_quorum_check_calls;
			UT_ASSERT(cluster_authority_readiness_publish_serving());
			UT_ASSERT(phase4_quorum_check_calls > checks_before);
		}
	}
	reset_phase_service_fixture(true);
}

static unsigned phase_enters, phase_exits;
static bool phase_inject_exit_error;

static void
check_phase_injection_boundary(const char *name)
{
	UT_ASSERT_EQ(pg_atomic_read_u32(&phase_fixture_state->phase_change_count) & 1, 0);
	if (strstr(name, "-enter") != NULL)
		phase_enters++;
	if (strstr(name, "-exit") != NULL) {
		phase_exits++;
		if (phase_inject_exit_error)
			ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("fixture phase exit")));
	}
}

UT_TEST(test_phase_callbacks_and_public_terminal_entries_publish_once)
{
	reset_phase_service_fixture(true);
	cluster_injection_armed_count = 1;
	phase_injection_hook = check_phase_injection_boundary;
	phase_enters = phase_exits = 0;
	cluster_run_startup_sequence();
	cluster_run_phase4_sequence();
	cluster_finalize_startup_running();
	cluster_finalize_startup_running();
	UT_ASSERT_EQ(phase_fixture_state->phase_history_count, 6);
	UT_ASSERT_EQ(pg_atomic_read_u32(&phase_fixture_state->phase_change_count), 12);
	UT_ASSERT_EQ(phase_enters, 5);
	UT_ASSERT_EQ(phase_exits, 5);
	cluster_run_shutdown_sequence();
	cluster_run_shutdown_sequence();
	UT_ASSERT_EQ(phase_fixture_state->phase_history_count, 7);
	UT_ASSERT_EQ(pg_atomic_read_u32(&phase_fixture_state->phase_change_count), 14);
	UT_ASSERT_EQ(phase_enters, 5);
	UT_ASSERT_EQ(phase_exits, 5);
	cluster_injection_armed_count = 0;
	phase_injection_hook = NULL;
	reset_phase_service_fixture(true);
}

UT_TEST(test_phase_exit_error_does_not_leave_partial_publication)
{
	bool caught = false;
	cluster_phase_shmem_init();
	cluster_advance_phase(CLUSTER_PHASE_0_BASE);
	cluster_injection_armed_count = 1;
	phase_injection_hook = check_phase_injection_boundary;
	phase_inject_exit_error = true;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_advance_phase(CLUSTER_PHASE_1_CLUSTER);
	else
		caught = true;
	phase4_capture_fatal = false;
	phase_inject_exit_error = false;
	cluster_injection_armed_count = 0;
	phase_injection_hook = NULL;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(phase4_last_sqlstate, ERRCODE_QUERY_CANCELED);
	UT_ASSERT_EQ(cluster_current_phase(), CLUSTER_PHASE_0_BASE);
	UT_ASSERT_EQ(phase_fixture_state->phase_history_count, 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&phase_fixture_state->phase_change_count), 2);
	cluster_phase_shmem_init();
}

UT_TEST(test_phase_busy_keeps_original_child_cancel)
{
	bool caught = false;
	cluster_phase_shmem_init();
	pg_atomic_write_u32(&phase_fixture_state->phase_change_count, 1);
	IsUnderPostmaster = true;
	InterruptPending = true;
	phase_cancel_on_interrupt = true;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		(void)cluster_phase_started_at(CLUSTER_PHASE_0_BASE);
	else
		caught = true;
	phase4_capture_fatal = false;
	phase_cancel_on_interrupt = false;
	InterruptPending = false;
	IsUnderPostmaster = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(phase4_last_sqlstate, ERRCODE_QUERY_CANCELED);
	UT_ASSERT_EQ(pg_atomic_read_u32(&phase_fixture_state->phase_change_count), 1);
	cluster_phase_shmem_init();
}

/* PGRAC: BUSY is not invalid authority, including a CF-X critical reader. */
UT_TEST(test_phase_busy_child_waits_until_complete_even_without_pgproc)
{
	for (int critical = 0; critical < 2; critical++) {
		cluster_phase_shmem_init();
		phase4_test_now = 1234567;
		cluster_advance_phase(CLUSTER_PHASE_0_BASE);
		pg_atomic_write_u32(&phase_fixture_state->phase_change_count, 1);
		IsUnderPostmaster = true;
		MyProc = NULL;
		CritSectionCount = critical;
		phase_test_cf_held = critical;
		phase_wait_calls = phase_reset_calls = 0;
		phase_complete_on_wait = true;
		UT_ASSERT_EQ(cluster_phase_started_at(CLUSTER_PHASE_0_BASE), 1234567);
		UT_ASSERT_EQ(phase_wait_calls, 2);
		UT_ASSERT_EQ(phase_reset_calls, 2);
		UT_ASSERT(MyLatch->is_set);
		UT_ASSERT_EQ(pg_atomic_read_u32(&phase_fixture_state->phase_change_count), 2);
		IsUnderPostmaster = false;
		CritSectionCount = 0;
		phase_test_cf_held = false;
	}
	phase_complete_on_wait = false;
}

UT_TEST(test_phase_pm_busy_is_bounded_and_invalid_payload_is_rejected)
{
	char history[128];
	cluster_phase_shmem_init();
	pg_atomic_write_u32(&phase_fixture_state->phase_change_count, 1);
	phase_wait_calls = phase_reset_calls = 0;
	UT_ASSERT_EQ(cluster_phase_started_at(CLUSTER_PHASE_0_BASE), 0);
	UT_ASSERT_EQ(phase_wait_calls, 0);
	UT_ASSERT_EQ(phase_reset_calls, 0);
	pg_atomic_write_u32(&phase_fixture_state->phase_change_count, 2);
	phase_fixture_state->phase_history_head = 8;
	cluster_phase_history_format(history, sizeof(history));
	UT_ASSERT_STR_EQ(history, "");
	UT_ASSERT_EQ(cluster_phase_elapsed_seconds(), 0);
	phase_fixture_state->phase_history_head = 0;
	pg_atomic_write_u32(&phase_fixture_state->current_phase, 99);
	UT_ASSERT_EQ(cluster_phase_elapsed_seconds(), 0);
	cluster_phase_shmem_init();
}

UT_TEST(test_phase_writer_rejects_odd_saturation_and_bad_bounds_before_publication)
{
	for (int variant = 0; variant < 5; variant++) {
		bool caught = false;
		cluster_phase_shmem_init();
		if (variant < 2)
			pg_atomic_write_u32(&phase_fixture_state->phase_change_count,
								variant == 0 ? 1 : UINT32_MAX - 1);
		else if (variant == 2)
			phase_fixture_state->phase_history_head = 8;
		else if (variant == 3)
			phase_fixture_state->phase_history_count = INT_MAX;
		else
			IsUnderPostmaster = true;
		phase4_capture_fatal = true;
		if (setjmp(phase4_fatal_jump) == 0)
			cluster_advance_phase(CLUSTER_PHASE_0_BASE);
		else
			caught = true;
		phase4_capture_fatal = false;
		IsUnderPostmaster = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(phase4_last_elevel, FATAL);
		UT_ASSERT_EQ(phase4_last_sqlstate, ERRCODE_CLUSTER_PHASE_PRECONDITION_FAILED);
		UT_ASSERT_EQ(cluster_current_phase(), CLUSTER_PHASE_PRE_INIT);
		UT_ASSERT_EQ(phase_fixture_state->phase_start_times[CLUSTER_PHASE_0_BASE], 0);
	}
	cluster_phase_shmem_init();
}

UT_TEST(test_phase_writer_death_uses_original_exit_without_fixing_odd)
{
	cluster_phase_shmem_init();
	pg_atomic_write_u32(&phase_fixture_state->phase_change_count, 1);
	for (int variant = 0; variant < 4; variant++) {
		int critical = variant % 2;
		pid_t pid;
		int status;
		fflush(NULL);
		pid = fork();
		UT_ASSERT(pid >= 0);
		if (pid == 0) {
			IsUnderPostmaster = true;
			CritSectionCount = critical;
			phase_pm_alive = variant >= 2;
			phase_death_on_wait = variant >= 2;
			(void)cluster_phase_started_at(CLUSTER_PHASE_0_BASE);
			_exit(99);
		}
		if (pid > 0) {
			UT_ASSERT_EQ(waitpid(pid, &status, 0), pid);
			UT_ASSERT(WIFEXITED(status));
			UT_ASSERT_EQ(WEXITSTATUS(status), critical ? 2 : 11);
		}
	}
	phase_attach_existing = true;
	cluster_phase_shmem_init();
	UT_ASSERT_EQ(pg_atomic_read_u32(&phase_fixture_state->phase_change_count), 1);
	phase_attach_existing = false;
	cluster_phase_shmem_init();
	UT_ASSERT_EQ(pg_atomic_read_u32(&phase_fixture_state->phase_change_count), 0);
}

UT_TEST(test_rf_a1_phase3_establishes_formation_and_phase4_does_not_respawn)
{
	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";

	cluster_run_startup_sequence();
	UT_ASSERT_EQ((int)cluster_current_phase(), (int)CLUSTER_PHASE_3_RECOVERY);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqVFXLrG");
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_RECOVERY_READY);
	UT_ASSERT(cluster_recovery_authority_is_current());
	UT_ASSERT(!cluster_serving_ready_is_current());
	UT_ASSERT_EQ(phase_test_lms_start_calls, 1);
	UT_ASSERT_EQ(phase_test_recovery_control_formation_calls, 1);
	UT_ASSERT_EQ(phase_test_live_formation_calls, 0);

	cluster_run_phase4_sequence();

	UT_ASSERT_STR_EQ(phase4_events, "CcQqVFXLrGDdFXWlEESs");
	UT_ASSERT_EQ(phase_test_lms_start_calls, 1);
	UT_ASSERT_EQ(phase_test_live_formation_calls, 1);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_SERVING_READY);
	UT_ASSERT(cluster_serving_ready_is_current());
}

UT_TEST(test_phase3_join_readonly_defers_authority_until_post_startup_admission)
{
	bool caught_fatal = false;

	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	phase_test_cf_peer_verified = true;
	phase_test_membership_member = false;
	phase_test_self_join_admitted = false;
	phase_test_epoch0_late_founder_evidence = true;

	/* A peer-attaching node may finish StartupXLOG under the existing
	 * JOIN_READONLY contract, but it must not create recovery or serving
	 * authority before its exact post-recovery admission. */
	cluster_run_startup_sequence();
	/* A prior-instance observation can consume an entire 60s voting lease. */
	UT_ASSERT(phase_test_qvotec_wait_ms > 60000);
	UT_ASSERT(phase_test_qvotec_wait_ms <= cluster_phase3_timeout * 1000);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqV");
	UT_ASSERT_EQ(phase_test_recovery_control_formation_calls, 0);
	UT_ASSERT_EQ(phase_test_lms_start_calls, 0);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_OFF);

	/* StartupXLOG has returned.  The unchanged stripe/JOIN-WAL/JCMK path now
	 * admits this boot; only then may the same phase-3 recovery state machine
	 * complete before phase 4 publishes ordinary serving. */
	phase4_test_now = (TimestampTz)(cluster_phase3_timeout + 60) * INT64CONST(1000000);
	phase_test_membership_member = true;
	phase_test_self_join_admitted = true;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_phase4_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	UT_ASSERT(!caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqVFXLrGDdFXWlEESs");
	UT_ASSERT_EQ(phase_test_recovery_control_formation_calls, 1);
	UT_ASSERT_EQ(phase_test_lms_start_calls, 1);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_SERVING_READY);
}

static unsigned join_admission_polls;
static TimestampTz join_original_phase_started;

static void
admit_join_after_observing_the_original_phase(void)
{
	UT_ASSERT_EQ(cluster_current_phase(), CLUSTER_PHASE_3_RECOVERY);
	UT_ASSERT_EQ(cluster_phase_started_at(CLUSTER_PHASE_3_RECOVERY), join_original_phase_started);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
	UT_ASSERT_EQ(phase_test_lms_start_calls, 0);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqV");
	if (++join_admission_polls == 5) {
		/* The external JOIN owner changes admission; a phase read cannot. */
		phase_test_membership_member = true;
		phase_test_self_join_admitted = true;
		phase_sleep_hook = NULL;
	}
}

UT_TEST(test_join_readonly_wait_does_not_publish_or_repeat_startup)
{
	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	phase_test_cf_peer_verified = true;
	phase_test_membership_member = false;
	phase_test_self_join_admitted = false;
	phase_test_epoch0_late_founder_evidence = true;
	cluster_run_startup_sequence();
	join_original_phase_started = cluster_phase_started_at(CLUSTER_PHASE_3_RECOVERY);
	join_admission_polls = 0;
	phase_sleep_hook = admit_join_after_observing_the_original_phase;
	cluster_run_phase4_sequence();
	UT_ASSERT_EQ(join_admission_polls, 5);
	UT_ASSERT_EQ(cluster_phase_started_at(CLUSTER_PHASE_3_RECOVERY), join_original_phase_started);
	UT_ASSERT_EQ(cluster_phase_started_at(CLUSTER_PHASE_4_NORMAL), INT64CONST(100000));
	UT_ASSERT_EQ(phase_test_lms_start_calls, 1);
	UT_ASSERT_EQ(phase_test_recovery_control_formation_calls, 1);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqVFXLrGDdFXWlEESs");
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_SERVING_READY);
}

/* A transient bootstrap HOLD may expose JOINING before any peer from the
 * current boot has published WAL ACTIVE.  JOINING is not late-founder
 * evidence: without the exact same-boot peer proof phase 3 must retain the
 * recovery-control owner and establish GRD authority normally. */
UT_TEST(test_phase3_joining_without_exact_peer_active_stays_recovery_control)
{
	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	phase_test_cf_peer_verified = true;
	phase_test_membership_member = false;
	phase_test_self_join_admitted = false;
	phase_test_epoch0_late_founder_evidence = false;

	cluster_run_startup_sequence();
	UT_ASSERT_STR_EQ(phase4_events, "CcQqVFXLrG");
	UT_ASSERT_EQ(phase_test_recovery_control_formation_calls, 1);
	UT_ASSERT_EQ(phase_test_grd_barrier_calls, 1);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_RECOVERY_READY);
}

UT_TEST(test_phase3_epoch0_late_founder_defers_only_with_exact_current_evidence)
{
	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	phase_test_cf_peer_verified = true;
	/* AD-023 control membership is not service admission.  The approved
	 * epoch-0 late-founder edge may use it only together with the new exact
	 * current peer evidence, and only to finish StartupXLOG read-only. */
	phase_test_membership_member = true;
	phase_test_self_join_admitted = false;
	phase_test_epoch0_late_founder_evidence = true;

	cluster_run_startup_sequence();
	UT_ASSERT_STR_EQ(phase4_events, "CcQqV");
	UT_ASSERT_EQ(phase_test_recovery_control_formation_calls, 0);
	UT_ASSERT_EQ(phase_test_lms_start_calls, 0);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_OFF);

	/* Missing exact epoch-0 peer evidence preserves the existing recovery-
	 * control path; CFP2 alone is never admission or a stripe owner. */
	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	phase_test_cf_peer_verified = true;
	phase_test_membership_member = true;
	phase_test_self_join_admitted = false;
	phase_test_epoch0_late_founder_evidence = false;
	cluster_run_startup_sequence();
	UT_ASSERT_STR_EQ(phase4_events, "CcQqVFXLrG");
}

/* A founder can select recovery-control before the first same-boot peer has
 * published WAL ACTIVE.  If its GRD barrier is still pre-publish and the exact
 * late-founder evidence arrives after that failed attempt, the approved pivot
 * clears the matching STARTING binding once and finishes StartupXLOG as
 * JOIN_READONLY.  The already-running, authority-free LMS is reused only after
 * ordinary stripe/JCMK admission; neither deadline nor worker is duplicated. */
UT_TEST(test_phase3_pre_published_recovery_pivots_once_to_join_readonly)
{
	bool caught_fatal = false;
	int saved_phase3_timeout = cluster_phase3_timeout;

	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	phase_test_cf_peer_verified = true;
	phase_test_membership_member = true;
	phase_test_self_join_admitted = false;
	phase_test_grd_authority_ok = false;
	phase_test_late_founder_after_grd_barrier = true;
	phase_test_last_admitted_incarnation = 10;
	cluster_phase3_timeout = 1;

	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	cluster_phase3_timeout = saved_phase3_timeout;

	UT_ASSERT(!caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqVFXLrG");
	UT_ASSERT_EQ(phase_test_grd_barrier_calls, 1);
	UT_ASSERT_EQ(phase_test_join_readonly_handoff_calls, 1);
	UT_ASSERT_EQ(phase_test_join_readonly_handoff_incarnation, 11);
	UT_ASSERT_EQ(phase_test_join_readonly_handoff_predecessor_floor, 10);
	UT_ASSERT(cluster_authority_handoff_identity_current(11, 10));
	UT_ASSERT_EQ(phase_test_recovery_control_formation_calls, 1);
	UT_ASSERT_EQ(phase_test_lms_start_calls, 1);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_OFF);

	/* The pivot owns no admission.  Only the existing terminal ordinary join
	 * permits Phase 4 to rebuild authority, reusing the same idle LMS. */
	phase_test_membership_member = true;
	phase_test_self_join_admitted = true;
	phase_test_last_admitted_incarnation = 11;
	phase_test_grd_authority_ok = true;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_phase4_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	UT_ASSERT(!caught_fatal);
	UT_ASSERT_EQ(phase_test_lms_start_calls, 1);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_SERVING_READY);
}

/* The handoff owns only the exact reversible STARTING generation captured by
 * phase 3.  A concurrently published RECOVERY_READY binding or a changed LMS
 * generation is not this caller's transition and must never reach JOINING. */
UT_TEST(test_phase3_pivot_rejects_published_or_generation_drift)
{
	bool caught_fatal = false;
	int saved_phase3_timeout = cluster_phase3_timeout;

	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	phase_test_cf_peer_verified = true;
	phase_test_membership_member = true;
	phase_test_self_join_admitted = false;
	phase_test_grd_authority_ok = false;
	phase_test_late_founder_after_grd_barrier = true;
	phase_test_publish_recovery_after_grd_barrier = true;
	/* A genuinely published recovery binding already has current admission
	 * lineage; it is not the predecessor-floor handoff case. */
	phase_test_last_admitted_incarnation = 11;
	cluster_phase3_timeout = 1;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	UT_ASSERT(caught_fatal);
	UT_ASSERT_EQ(phase_test_join_readonly_handoff_calls, 0);

	caught_fatal = false;
	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	phase_test_cf_peer_verified = true;
	phase_test_membership_member = true;
	phase_test_self_join_admitted = false;
	phase_test_grd_authority_ok = false;
	phase_test_late_founder_after_grd_barrier = true;
	phase_test_drift_lms_generation_after_grd_barrier = true;
	phase_test_last_admitted_incarnation = 10;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	cluster_phase3_timeout = saved_phase3_timeout;
	UT_ASSERT(caught_fatal);
	UT_ASSERT_EQ(phase_test_join_readonly_handoff_calls, 0);
}

UT_TEST(test_phase3_join_readonly_obeys_existing_join_failure_terminal)
{
	bool caught_fatal = false;

	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	phase_test_cf_peer_verified = true;
	phase_test_membership_member = false;
	phase_test_self_join_admitted = false;
	phase_test_epoch0_late_founder_evidence = true;
	cluster_run_startup_sequence();
	UT_ASSERT_STR_EQ(phase4_events, "CcQqV");

	/* LMON owns admission failure through its frozen stripe/JCMK deadline.
	 * The postmaster observes that terminal and must not create another timer
	 * or any recovery/serving authority. */
	phase_test_nonmember_state = CLUSTER_MEMBER_REJECTED;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_phase4_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	UT_ASSERT(caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqV");
	UT_ASSERT_EQ(phase_test_lms_start_calls, 0);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_OFF);
}

UT_TEST(test_rf_a1_phase4_waits_for_stripe_admission_before_serving)
{
	bool caught_fatal = false;
	int saved_timeout = cluster_phase4_timeout;

	reset_phase_service_fixture(true);
	phase_test_self_join_admitted = false;
	cluster_phase4_timeout = 1;
	cluster_run_startup_sequence();
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_RECOVERY_READY);

	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_phase4_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	cluster_phase4_timeout = saved_timeout;

	UT_ASSERT(caught_fatal);
	UT_ASSERT(strchr(phase4_events, 'W') == NULL);
	UT_ASSERT_EQ(phase_test_live_formation_calls, 0);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_RECOVERY_READY);
}


UT_TEST(test_rf_a1_phase4_refreshes_expired_recovery_proof_before_serving)
{
	bool caught_fatal = false;

	reset_phase_service_fixture(true);
	cluster_run_startup_sequence();
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_RECOVERY_READY);

	/* The phase-3 cache can expire while StartupXLOG and the exact stripe
	 * admission complete.  A post-admission live reread must refresh the same
	 * durable proof before ASSERTING ordinary LMS service. */
	phase_test_classification_current = false;
	phase_test_live_refreshes_classification = true;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_phase4_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;

	UT_ASSERT(!caught_fatal);
	UT_ASSERT_EQ(phase_test_live_formation_calls, 1);
	UT_ASSERT(strstr(phase4_events, "DdFXW") != NULL);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_SERVING_READY);
}


UT_TEST(test_rf_a2_serving_does_not_consume_recovery_duty_cache)
{
	reset_phase_service_fixture(true);
	cluster_run_startup_sequence();
	cluster_run_phase4_sequence();

	/* The finite IR-held recovery cache expires while the admitted
	 * formation and sealed serving generation remain current. */
	phase_test_classification_current = false;
	UT_ASSERT(cluster_serving_ready_is_current());
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_SERVING_READY);
}

UT_TEST(test_authority_clear_reports_original_identity_once_outside_lock)
{
	reset_phase_service_fixture(true);
	/* Shared configuration is fixed before the boot binds authority. */
	cluster_shared_config = true;
	test_mount_result = CLUSTER_CONFIG_MOUNT_MATCH;
	cluster_run_startup_sequence();
	cluster_run_phase4_sequence();
	UT_ASSERT(cluster_serving_ready_is_current());
	phase_lwlock_depth = 0;
	authority_clear_logs = 0;
	authority_clear_under_lock = false;
	capture_authority_clear = true;
	/* Diagnostic only: the existing refusal and destructive clear remain. */
	phase4_test_in_quorum = false;
	UT_ASSERT(!cluster_serving_ready_is_current());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
	UT_ASSERT_EQ(authority_clear_logs, 1);
	UT_ASSERT(strstr(authority_clear_detail, "caller=serving_ready_stale") != NULL);
	UT_ASSERT(strstr(authority_clear_detail, "lms_generation=7") != NULL);
	UT_ASSERT(strstr(authority_clear_detail, "formation_epoch=1") != NULL);
	UT_ASSERT(strstr(authority_clear_detail, "lms_ready_after_clear=1") != NULL);
	UT_ASSERT(!authority_clear_under_lock);
	phase4_test_in_quorum = true;
	UT_ASSERT(!cluster_serving_ready_is_current());
	UT_ASSERT_EQ(authority_clear_logs, 1);
	capture_authority_clear = false;
	reset_phase_service_fixture(true);
}


UT_TEST(test_rf_a2_serving_rebinds_only_after_lmon_closes_recovery)
{
	reset_phase_service_fixture(true);
	cluster_run_startup_sequence();
	cluster_run_phase4_sequence();

	phase_test_formation_epoch++;
	UT_ASSERT(!cluster_serving_ready_is_current());
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_SERVING_READY);
	UT_ASSERT(cluster_authority_serving_rebind_lmon());
	UT_ASSERT(cluster_serving_ready_is_current());
}

static void
setup_survivor_protocol_fixture(void)
{
	reset_phase_service_fixture(true);
	/* Shared configuration is fixed before the boot binds authority. */
	cluster_shared_config = true;
	test_mount_result = CLUSTER_CONFIG_MOUNT_MATCH;
	cluster_run_startup_sequence();
	cluster_run_phase4_sequence();
	UT_ASSERT(cluster_serving_ready_is_current());
	phase_test_formation_epoch = 2;
	phase_test_episode_epoch = 2;
	phase_test_grd_authority_ok = false;
	phase_test_protocol_event.event_id = 91;
	phase_test_protocol_event.new_epoch = 2;
	phase_test_protocol_event.reconfig_kind = RECONFIG_KIND_FAIL_STOP;
	phase_test_protocol_event.dead_bitmap[0] = 2;
	phase_test_protocol_event_id = 91;
	phase_test_protocol_hash = UINT64_C(0x5511);
	phase_test_protocol_generation = 7;
	phase_test_protocol_state = GRD_RECOVERY_WAIT_BARRIER;
}

/* Break caught: waiting for the serving seal drops the very REDECLARE
 * messages that rebuild it. This is not permission to acquire CF or DATA. */
UT_TEST(test_pre2_survivor_reconstruction_precedes_serving)
{
	ClusterResId cf = { 0 };

	setup_survivor_protocol_fixture();
	UT_ASSERT(!cluster_serving_ready_is_current());
	UT_ASSERT(cluster_recovery_transport_is_current());
	phase_test_protocol_state = GRD_RECOVERY_WAIT_CLUSTER;
	UT_ASSERT(cluster_recovery_transport_is_current());
	UT_ASSERT(!cluster_recovery_transport_components_current());
	UT_ASSERT(!cluster_recovery_authority_is_current());
	cf.type = CLUSTER_CF_RESID_TYPE;
	cf.lockmethodid = DEFAULT_LOCKMETHOD;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ShareLock, true));
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_SERVING_READY);
}

UT_TEST(test_pre2_survivor_reconstruction_rejects_wrong_episode)
{
	int variant;

	for (variant = 0; variant < 12; variant++) {
		setup_survivor_protocol_fixture();
		UT_ASSERT(cluster_recovery_transport_is_current());
		switch (variant) {
		case 0:
			phase_test_protocol_event_id++;
			break;
		case 1:
			phase_test_protocol_event.new_epoch++;
			break;
		case 2:
			phase_test_episode_epoch++;
			break;
		case 3:
			phase_test_protocol_hash++;
			break;
		case 4:
			phase_test_protocol_state = GRD_RECOVERY_IDLE;
			break;
		case 5:
			phase_test_protocol_state = GRD_RECOVERY_WAIT_EPOCH;
			break;
		case 6:
			phase_test_protocol_event.reconfig_kind = RECONFIG_KIND_JOIN_COMMITTED;
			break;
		case 7:
			phase_test_protocol_event.dead_bitmap[0] = 3;
			break;
		case 8:
			phase_test_protocol_prebump = true;
			break;
		case 9:
			phase_test_protocol_generation = 0;
			break;
		case 10:
			phase_test_protocol_event.event_id = 0;
			break;
		case 11:
			phase_test_protocol_event.dead_bitmap[0] = 0;
			phase_test_protocol_hash = UINT64_C(0x6611);
			break;
		}
		UT_ASSERT(!cluster_recovery_transport_is_current());
	}
}

/* The non-coordinator records E before learning the coordinator's E+1.
 * Requiring that old observation to be rewritten strands valid survivors. */
UT_TEST(test_pre2_survivor_reconstruction_accepts_prebump_observation)
{
	setup_survivor_protocol_fixture();
	phase_test_protocol_event.old_epoch = 1;
	phase_test_protocol_event.new_epoch = 1;
	phase_test_protocol_event.observer_role = CLUSTER_RECONFIG_OBSERVER_SURVIVOR;
	UT_ASSERT(cluster_recovery_transport_is_current());
	UT_ASSERT(!cluster_serving_ready_is_current());
	UT_ASSERT(!cluster_recovery_transport_components_current());
	phase_test_protocol_state = GRD_RECOVERY_WAIT_CLUSTER;
	UT_ASSERT(cluster_recovery_transport_is_current());
	phase_test_protocol_event.new_epoch = 0;
	UT_ASSERT(!cluster_recovery_transport_is_current());
}

UT_TEST(test_pre2_survivor_reconstruction_rejects_component_loss)
{
	int variant;

	for (variant = 0; variant < 9; variant++) {
		setup_survivor_protocol_fixture();
		UT_ASSERT(cluster_recovery_transport_is_current());
		switch (variant) {
		case 0:
			cluster_shared_config = false;
			break;
		case 1:
			phase4_test_in_quorum = false;
			break;
		case 2:
			phase_test_lms_generation++;
			break;
		case 3:
			phase_test_last_admitted_incarnation++;
			break;
		case 4:
			phase_test_membership_member = false;
			break;
		case 5:
			phase_test_self_join_admitted = false;
			break;
		case 6:
			phase_test_cssd_status = CLUSTER_CSSD_DOWN;
			break;
		case 7:
			phase_test_qvotec_status = CLUSTER_QVOTEC_DOWN;
			break;
		case 8:
			phase_test_join_remaster = true;
			break;
		}
		UT_ASSERT(!cluster_recovery_transport_is_current());
	}
}

UT_TEST(test_pre2_survivor_reconstruction_rechecks_event)
{
	setup_survivor_protocol_fixture();
	UT_ASSERT(cluster_recovery_transport_is_current());
	phase_test_protocol_drift = true;
	phase_test_protocol_event_reads = 0;
	UT_ASSERT(!cluster_recovery_transport_is_current());
}

/* Real serving publisher, with the member observation as an explicit boundary.
 * No full-cluster startup certification is inferred from this test. */
UT_TEST(test_phase3_waits_for_publishing_marker)
{
	volatile bool fatal = false;

	reset_phase_service_fixture(true);
	phase_marker_busy_reads = 2;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		fatal = true;
	phase4_capture_fatal = false;
	UT_ASSERT(!fatal);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
}

UT_TEST(test_recovery_formation_publication_retains_matching_binding)
{
	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	phase_marker_busy_reads = 2;
	UT_ASSERT(!cluster_recovery_authority_is_current());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
	phase_marker_busy_reads = 0;
	UT_ASSERT(cluster_recovery_authority_is_current());

	/* A stable contradiction still invalidates the exact recovery owner. */
	phase_test_classification_current = false;
	UT_ASSERT(!cluster_recovery_authority_is_current());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
}

UT_TEST(test_checkpoint_rechecks_original_majority_after_wait)
{
	static PGPROC startup_proc;

	for (unsigned fault = 0; fault < 3; fault++) {
		bool pending;
		TimestampTz deadline;

		reset_phase_service_fixture(true);
		cluster_shared_config = true;
		cluster_run_startup_sequence();
		IsUnderPostmaster = true;
		MyBackendType = B_STARTUP;
		MyAuxProcType = StartupProcess;
		MyProc = &startup_proc;
		deadline = cluster_phase_recovery_read_deadline();
		phase_admission_publishing = true;
		UT_ASSERT(!cluster_authority_startup_quorum_current(deadline, &pending) && pending);
		phase_admission_publishing = false;
		if (fault == 1)
			phase4_test_in_quorum = false;
		if (fault == 2)
			phase_fixture_state->authority_quorum_generation++;
		UT_ASSERT_EQ(cluster_authority_startup_quorum_current(deadline, &pending), fault == 0);
		UT_ASSERT(!pending);
		UT_ASSERT_EQ(cluster_authority_readiness_get(),
					 fault == 0 ? CLUSTER_AUTHORITY_RECOVERY_READY : CLUSTER_AUTHORITY_OFF);
		MyProc = NULL;
		IsUnderPostmaster = false;
	}
}

UT_TEST(test_startup_configuration_probe_distinguishes_publication_from_loss)
{
	static PGPROC startup_proc;

	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	IsUnderPostmaster = true;
	MyBackendType = B_STARTUP;
	MyAuxProcType = StartupProcess;
	MyProc = &startup_proc;
	phase_lwlock_blocking_calls = 0;
	phase_lwlock_conditional_result = false;
	UT_ASSERT_EQ(cluster_authority_startup_refresh_recovery(0), CLUSTER_FORMATION_WITNESS_PUBLISHING);
	UT_ASSERT_EQ(phase_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
	phase_lwlock_conditional_result = true;
	phase_admission_publishing = true;
	UT_ASSERT_EQ(cluster_authority_startup_refresh_recovery(0), CLUSTER_FORMATION_WITNESS_PUBLISHING);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
	phase_admission_publishing = false;
	phase_marker_busy_reads = 1;
	UT_ASSERT_EQ(cluster_authority_startup_refresh_recovery(0), CLUSTER_FORMATION_WITNESS_PUBLISHING);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
	UT_ASSERT_EQ(cluster_authority_startup_refresh_recovery(0), CLUSTER_FORMATION_WITNESS_READY);
	phase_test_fence_cache_expired = true;
	UT_ASSERT_EQ(cluster_authority_startup_refresh_recovery(0), CLUSTER_FORMATION_WITNESS_CACHE_EXPIRED);
	/* A terminal quorum read must retire the binding before touching CSSD. */
	phase_test_cssd_status_reads = 0;
	phase4_test_in_quorum = false;
	UT_ASSERT_NE(cluster_authority_startup_refresh_recovery(0), CLUSTER_FORMATION_WITNESS_PUBLISHING);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
	UT_ASSERT_EQ(phase_test_cssd_status_reads, 0);
	UT_ASSERT_EQ(phase_fixture_state->authority_quorum_generation, UINT64_MAX);
	MyProc = NULL;
	IsUnderPostmaster = false;
	reset_phase_service_fixture(true);
}

static void
phase_restore_quorum_and_unlock(void)
{
	UT_ASSERT_EQ(phase_lwlock_depth, 0);
	phase4_test_in_quorum = true;
	phase_exclusive_busy = false;
	phase_sleep_hook = NULL;
}

UT_TEST(test_startup_retires_original_denial_after_phase_lock_contention)
{
	static PGPROC startup_proc;
	volatile bool fatal = false;
	TimestampTz deadline;

	for (int fault = 0; fault < 3; fault++) {
		reset_phase_service_fixture(true);
		cluster_shared_config = true;
		cluster_run_startup_sequence();
		IsUnderPostmaster = true;
		MyBackendType = B_STARTUP;
		MyAuxProcType = StartupProcess;
		MyProc = &startup_proc;
		deadline = cluster_phase_recovery_read_deadline();
		phase_lwlock_blocking_calls = 0;
		phase_exclusive_busy = true;
		phase4_test_in_quorum = false;
		if (fault < 2) {
			phase_sleep_hook = phase_restore_quorum_and_unlock;
			phase_binding_drift = fault == 1 ? 2 : 0;
			UT_ASSERT_EQ(cluster_authority_startup_refresh_recovery(0), CLUSTER_FORMATION_WITNESS_UNSTABLE);
			UT_ASSERT(phase_sleep_hook == NULL);
			if (fault == 0) {
				UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
				UT_ASSERT_EQ(phase_fixture_state->authority_quorum_generation, UINT64_MAX);
			} else {
				UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
				UT_ASSERT_NE(phase_fixture_state->authority_quorum_generation, UINT64_MAX);
			}
		} else {
			phase4_test_now = deadline - 1000;
			phase4_capture_fatal = true;
			if (setjmp(phase4_fatal_jump) == 0)
				(void)cluster_authority_startup_refresh_recovery(0);
			else
				fatal = true;
			phase4_capture_fatal = false;
			UT_ASSERT(fatal);
			UT_ASSERT_EQ(phase4_test_now, deadline);
			UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
		}
		UT_ASSERT_EQ(phase_lwlock_blocking_calls, 0);
		phase_exclusive_busy = false;
		phase_binding_drift = 0;
		phase_sleep_hook = NULL;
		MyProc = NULL;
		IsUnderPostmaster = false;
	}
	reset_phase_service_fixture(true);
}

UT_TEST(test_admitted_join_lock_wait_uses_phase4_budget)
{
	volatile bool fatal = false;
	int saved_timeout = cluster_phase4_timeout;
	TimestampTz admitted_at;

	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	phase_test_cf_peer_verified = true;
	phase_test_membership_member = false;
	phase_test_self_join_admitted = false;
	phase_test_epoch0_late_founder_evidence = true;
	cluster_run_startup_sequence();

	phase_test_membership_member = true;
	phase_test_self_join_admitted = true;
	/* More 20ms lock misses than fit in the original one-second budget. */
	phase_test_join_busy_reads = 60;
	cluster_phase4_timeout = 1;
	admitted_at = phase4_test_now;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_phase4_sequence();
	else
		fatal = true;
	phase4_capture_fatal = false;
	cluster_phase4_timeout = saved_timeout;
	UT_ASSERT(fatal && phase_stable_read_detail);
	UT_ASSERT_EQ(phase4_test_now - admitted_at, USECS_PER_SEC);
	UT_ASSERT(phase_test_join_busy_reads > 0);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
	UT_ASSERT_EQ(phase_test_lms_start_calls, 0);
}

UT_TEST(test_join_readonly_retries_publication_without_restarting_children)
{
	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	phase_test_cf_peer_verified = true;
	phase_test_membership_member = false;
	phase_test_self_join_admitted = false;
	phase_test_epoch0_late_founder_evidence = true;
	cluster_run_startup_sequence();
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);

	phase_test_membership_member = true;
	phase_test_self_join_admitted = true;
	phase_quorum_busy_reads = 1;
	phase_marker_busy_reads = 1;
	cluster_run_phase4_sequence();
	UT_ASSERT_EQ(phase_quorum_busy_reads, 0);
	UT_ASSERT_EQ(phase_marker_busy_reads, 0);
	UT_ASSERT_EQ(phase_test_lms_start_calls, 1);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_SERVING_READY);
}

UT_TEST(test_phase3_persistent_marker_stops_at_original_deadline)
{
	volatile bool fatal = false;
	int saved = cluster_phase3_timeout;

	reset_phase_service_fixture(true);
	cluster_phase3_timeout = 1;
	phase_marker_busy_reads = INT_MAX;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		fatal = true;
	phase4_capture_fatal = false;
	cluster_phase3_timeout = saved;
	UT_ASSERT(fatal && phase_stable_read_detail);
	UT_ASSERT_EQ(phase4_test_now, cluster_phase_recovery_read_deadline());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
}

UT_TEST(test_serving_persistent_publication_reaches_deadline_without_clearing_binding)
{
	volatile bool fatal = false;
	int saved = cluster_phase4_timeout;
	TimestampTz started;

	reset_phase_service_fixture(true);
	cluster_run_startup_sequence();
	started = phase4_test_now;
	cluster_phase4_timeout = 1;
	phase_busy_at_serving = true;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_phase4_sequence();
	else
		fatal = true;
	phase4_capture_fatal = false;
	cluster_phase4_timeout = saved;
	UT_ASSERT(fatal && phase_stable_read_detail);
	UT_ASSERT_EQ(phase4_test_now - started, USECS_PER_SEC);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
}

UT_TEST(test_serving_rejects_proven_loss_during_marker_publication)
{
	reset_phase_service_fixture(true);
	cluster_run_startup_sequence();
	cluster_advance_phase(CLUSTER_PHASE_4_NORMAL);
	phase_marker_busy_reads = 1;
	phase4_test_in_quorum = false;
	UT_ASSERT(!cluster_authority_readiness_publish_serving());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
}

UT_TEST(test_serving_keeps_binding_during_marker_publication)
{
	reset_phase_service_fixture(true);
	cluster_run_startup_sequence();
	cluster_advance_phase(CLUSTER_PHASE_4_NORMAL);
	phase_marker_busy_reads = 1;
	UT_ASSERT(!cluster_authority_readiness_publish_serving());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
	UT_ASSERT(cluster_authority_readiness_publish_serving());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_SERVING_READY);
}

UT_TEST(test_phase4_refresh_uses_owned_published_witness_and_retires_new_loss)
{
	volatile bool fatal = false;
	int saved = cluster_phase4_timeout;
	TimestampTz started;

	for (int loss = 0; loss < 2; loss++) {
		reset_phase_service_fixture(true);
		cluster_shared_config = true;
		test_mount_result = CLUSTER_CONFIG_MOUNT_MATCH;
		cluster_run_startup_sequence();
		phase_quorum_busy_reads = 1;
		phase_live_shared_reads = phase_live_publication_reads = 0;
		phase_live_publish_then_lose = loss != 0;
		cluster_phase4_timeout = 1;
		started = phase4_test_now;
		phase4_capture_fatal = true;
		if (setjmp(phase4_fatal_jump) == 0)
			cluster_run_phase4_sequence();
		else
			fatal = true;
		phase4_capture_fatal = false;
		UT_ASSERT_EQ(phase_live_shared_reads, 1);
		UT_ASSERT_EQ(phase_live_publication_reads, 1);
		UT_ASSERT_EQ(fatal, loss != 0);
		if (loss) {
			UT_ASSERT_EQ(phase4_test_now - started, 100000);
			UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
			UT_ASSERT_EQ(phase_fixture_state->authority_quorum_generation, UINT64_MAX);
		} else
			UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_SERVING_READY);
	}
	phase_live_publish_then_lose = false;
	cluster_phase4_timeout = saved;
	reset_phase_service_fixture(true);
}

UT_TEST(test_phase4_entry_retires_the_binding_that_lost_quorum)
{
	for (int replaced = 0; replaced < 2; replaced++) {
		volatile bool fatal = false;
		TimestampTz started;

		reset_phase_service_fixture(true);
		cluster_shared_config = true;
		test_mount_result = CLUSTER_CONFIG_MOUNT_MATCH;
		cluster_run_startup_sequence();
		UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
		phase4_test_in_quorum = false;
		/* The first sleep restores quorum. The denial must survive until
		 * the phase lock is available, and belong only to the sampled boot. */
		phase_exclusive_busy = true;
		phase_sleep_hook = phase_restore_quorum_and_unlock;
		phase_binding_drift = replaced ? 2 : 0;
		started = phase4_test_now;
		phase4_capture_fatal = true;
		if (setjmp(phase4_fatal_jump) == 0)
			cluster_run_phase4_sequence();
		else
			fatal = true;
		phase4_capture_fatal = false;
		UT_ASSERT(fatal);
		UT_ASSERT_EQ(phase4_last_sqlstate, ERRCODE_CLUSTER_QUORUM_LOST);
		UT_ASSERT_EQ(phase4_test_now - started, 1000);
		UT_ASSERT_EQ(cluster_authority_readiness_get(),
					 replaced ? CLUSTER_AUTHORITY_RECOVERY_READY : CLUSTER_AUTHORITY_OFF);
		UT_ASSERT_EQ(phase_fixture_state->authority_quorum_generation == UINT64_MAX, !replaced);
		UT_ASSERT_EQ(phase_fixture_state->authority_storage_generation == UINT64_MAX, !replaced);
		phase_binding_drift = 0;
		phase_exclusive_busy = false;
	}
	reset_phase_service_fixture(true);
}

UT_TEST(test_unbound_join_can_establish_quorum_in_both_phases)
{
	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	test_mount_result = CLUSTER_CONFIG_MOUNT_MATCH;
	phase_test_cf_peer_verified = true;
	phase_test_membership_member = false;
	phase_test_self_join_admitted = false;
	phase_test_epoch0_late_founder_evidence = true;
	phase4_test_in_quorum = false;
	phase_sleep_hook = phase_restore_quorum_and_unlock;
	cluster_run_startup_sequence();
	UT_ASSERT(phase_sleep_hook == NULL);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);

	phase_test_membership_member = true;
	phase_test_self_join_admitted = true;
	phase4_test_in_quorum = false;
	phase_sleep_hook = phase_restore_quorum_and_unlock;
	cluster_run_phase4_sequence();
	UT_ASSERT(phase_sleep_hook == NULL);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_SERVING_READY);
}

static void
phase_hold_formation_lock_after_join_read(void)
{
	phase_shared_busy = true;
	phase_sleep_hook = NULL;
}

UT_TEST(test_phase4_formation_lock_deadline_keeps_recovery_binding)
{
	volatile bool fatal = false;
	int saved = cluster_phase4_timeout;
	TimestampTz started;

	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	started = phase4_test_now;
	/* Let the entry quorum check complete before contending formation. */
	phase_test_join_busy_reads = 1;
	phase_sleep_hook = phase_hold_formation_lock_after_join_read;
	cluster_phase4_timeout = 1;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_phase4_sequence();
	else
		fatal = true;
	phase4_capture_fatal = false;
	cluster_phase4_timeout = saved;
	phase_shared_busy = false;
	UT_ASSERT(fatal && phase_stable_read_detail);
	UT_ASSERT_EQ(phase4_test_now - started, USECS_PER_SEC);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
}

UT_TEST(test_shared_mount_publication_deadline_keeps_recovery_binding)
{
	volatile bool fatal = false;
	int saved = cluster_phase4_timeout;
	TimestampTz started;

	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	started = phase4_test_now;
	test_mount_result = CLUSTER_CONFIG_MOUNT_PUBLISHING;
	cluster_phase4_timeout = 1;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_phase4_sequence();
	else
		fatal = true;
	phase4_capture_fatal = false;
	cluster_phase4_timeout = saved;
	UT_ASSERT(fatal && phase_stable_read_detail);
	UT_ASSERT_EQ(phase4_test_now - started, USECS_PER_SEC);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
}

UT_TEST(test_shared_mount_quorum_loss_clears_matching_binding_on_this_attempt)
{
	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	cluster_advance_phase(CLUSTER_PHASE_4_NORMAL);
	test_mount_result = CLUSTER_CONFIG_MOUNT_PUBLISHING;
	UT_ASSERT(!cluster_authority_readiness_publish_serving());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
	test_mount_result = CLUSTER_CONFIG_MOUNT_QUORUM_LOST;
	UT_ASSERT(!cluster_authority_readiness_publish_serving());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
	UT_ASSERT_EQ(phase_fixture_state->authority_quorum_generation, UINT64_MAX);
	UT_ASSERT_EQ(phase_fixture_state->authority_storage_generation, UINT64_MAX);
}

UT_TEST(test_static_common_blocks_serving_without_destroying_recovery)
{
	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	cluster_advance_phase(CLUSTER_PHASE_4_NORMAL);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
	test_mount_result = CLUSTER_CONFIG_MOUNT_UNPROVEN;
	UT_ASSERT(!cluster_authority_readiness_publish_serving());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
	test_mount_result = CLUSTER_CONFIG_MOUNT_MISMATCH;
	UT_ASSERT(!cluster_authority_readiness_publish_serving());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
	test_mount_result = CLUSTER_CONFIG_MOUNT_MATCH;
	UT_ASSERT(cluster_authority_readiness_publish_serving());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_SERVING_READY);
	reset_phase_service_fixture(true);
}

UT_TEST(test_rf_a1_readiness_is_monotone_and_generation_bound)
{
	ClusterResId recovery_resid;

	reset_phase_service_fixture(true);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_OFF);
	UT_ASSERT(!cluster_authority_readiness_publish_serving());

	cluster_run_startup_sequence();
	UT_ASSERT(cluster_recovery_authority_is_current());
	memset(&recovery_resid, 0, sizeof(recovery_resid));
	recovery_resid.type = CLUSTER_CF_RESID_TYPE;
	recovery_resid.lockmethodid = DEFAULT_LOCKMETHOD;
	UT_ASSERT(cluster_recovery_authority_request_allowed(&recovery_resid, ShareLock, true));
	recovery_resid.field1 = 1;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&recovery_resid, ShareLock, true));
	memset(&recovery_resid, 0, sizeof(recovery_resid));
	recovery_resid.field1 = 1;
	recovery_resid.type = CLUSTER_WAL_RETENTION_RESID_TYPE;
	recovery_resid.lockmethodid = DEFAULT_LOCKMETHOD;
	UT_ASSERT(cluster_recovery_authority_request_allowed(&recovery_resid, ExclusiveLock, true));
	recovery_resid.field1 = 0;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&recovery_resid, ExclusiveLock, true));
	phase_test_lms_generation++;
	UT_ASSERT(!cluster_recovery_authority_is_current());
	UT_ASSERT(!cluster_serving_ready_is_current());
	/* Once this boot enters the managed readiness lifecycle, loss of its
	 * generation must leave the boot fail-closed.  OFF is a readiness level,
	 * not permission to fall back to the legacy one-dimensional LMS gate. */
	UT_ASSERT(cluster_authority_readiness_managed());
}

/* PGRAC: real readiness predicates at the explicit GRD/runtime boundary;
 * this is not a certificate for cold-formation or native startup.
 * Author: SqlRush <sqlrush@gmail.com> */
UT_TEST(test_pre2_startup_cf_x_needs_sealed_owner)
{
	ClusterResId cf = { 0 };

	reset_phase_service_fixture(true);
	cluster_run_startup_sequence();
	cf.type = CLUSTER_CF_RESID_TYPE;
	cf.lockmethodid = DEFAULT_LOCKMETHOD;
	UT_ASSERT(!cluster_recovery_authority_resid_mode_allowed(&cf, ExclusiveLock));
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ExclusiveLock, true));
	/* Exercise the distinct shared boot, without changing a live GUC. */
	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	phase_test_control_acquire_ready = true;
	UT_ASSERT(cluster_recovery_authority_resid_mode_allowed(&cf, ExclusiveLock));
	UT_ASSERT(cluster_recovery_authority_request_allowed(&cf, ExclusiveLock, true));
	UT_ASSERT(!cluster_serving_ready_is_current());
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ExclusiveLock, false));
	phase_test_hw_worker = true;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ExclusiveLock, false));
	phase_test_hw_worker = false;
	cf.field1 = 1;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ExclusiveLock, true));
	cf.field1 = 0;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, AccessExclusiveLock, true));
	phase_test_control_acquire_ready = false;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ExclusiveLock, true));
	reset_phase_service_fixture(true);
}

UT_TEST(test_config_lmon_can_read_before_startup_and_cannot_write)
{
	ClusterResId cf = { .type = CLUSTER_CF_RESID_TYPE, .lockmethodid = DEFAULT_LOCKMETHOD };
	ClusterResId wal = { .type = CLUSTER_WAL_RETENTION_RESID_TYPE,
						 .field1 = 1,
						 .lockmethodid = DEFAULT_LOCKMETHOD };
	static PGPROC lmon_proc;

	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	phase_test_control_acquire_ready = true;
	IsUnderPostmaster = true;
	MyBackendType = B_LMON;
	MyProc = &lmon_proc;
	UT_ASSERT(!cluster_serving_ready_is_current());
	UT_ASSERT(cluster_recovery_authority_request_allowed(&cf, ShareLock, false));
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ExclusiveLock, false));
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&wal, ExclusiveLock, false));
	cf.field1 = 1;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ShareLock, false));
	cf.field1 = 0;
	MyBackendType = B_BACKEND;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ShareLock, false));
	MyBackendType = B_LMON;
	MyProc = NULL;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ShareLock, false));
	MyProc = &lmon_proc;
	phase_test_control_acquire_ready = false;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ShareLock, false));
	phase_test_control_acquire_ready = true;
	IsUnderPostmaster = false;
	MyProc = NULL;
	cluster_advance_phase(CLUSTER_PHASE_4_NORMAL);
	IsUnderPostmaster = true;
	MyProc = &lmon_proc;
	UT_ASSERT(cluster_recovery_authority_request_allowed(&cf, ShareLock, false));
	phase_test_lms_generation++;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ShareLock, false));
	MyProc = NULL;
	IsUnderPostmaster = false;
	reset_phase_service_fixture(true);
}

static pg_atomic_uint64 stub_s1_entry_count;
static void
ensure_counter_initialized(void)
{
	pg_atomic_init_u64(&stub_s1_entry_count, 0);
}

#include "test_cluster_config_s1_native.inc"
#include "test_cluster_config_ges_native.inc"
#include "test_cluster_startup_walr_native.inc"

/* Real retention request bytes and real S1/GES gates; no grant or native
 * acquisition is inferred from these boundary tests. */
UT_TEST(test_native_initializer_walr_share_nowait_reaches_all_startup_gates)
{
	ClusterLockAcquireRequest req;
	ClusterGrdGrantIdentity grant = { 0 };
	static PGPROC startup_proc;

	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	phase_test_control_acquire_ready = true;
	IsUnderPostmaster = true;
	MyBackendType = B_STARTUP;
	MyAuxProcType = StartupProcess;
	MyProc = &startup_proc;
	UT_ASSERT(walr_share_request_init(1, &req));
	UT_ASSERT_EQ(req.lockmode, ShareLock);
	UT_ASSERT(req.dontwait);
	grant.mode = req.lockmode;
	grant.request_opcode = GES_REQ_OPCODE_REQUEST_NOWAIT;
	UT_ASSERT(ges_readiness_allows_early_opcode(grant.request_opcode,
												cluster_serving_ready_is_current()));
	UT_ASSERT(cluster_recovery_authority_request_allowed(&req.resid, req.lockmode, true));
	UT_ASSERT_EQ(cluster_lock_acquire_s1_entry(&req), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT(ges_readiness_allows_local_origin(grant.request_opcode, &req.resid, req.lockmode,
												NoLock, cluster_serving_ready_is_current()));
	UT_ASSERT(ges_readiness_allows_protocol_request(grant.request_opcode, &req.resid, req.lockmode,
													cluster_serving_ready_is_current()));
	UT_ASSERT(ges_readiness_allows_grant(&grant, &req.resid, cluster_serving_ready_is_current()));
	UT_ASSERT(
		ges_readiness_allows_local_release_origin(&req.resid, cluster_serving_ready_is_current()));
	UT_ASSERT(ges_readiness_allows_protocol_request(GES_REQ_OPCODE_RELEASE, &req.resid, NoLock,
													cluster_serving_ready_is_current()));
	UT_ASSERT(!cluster_serving_ready_is_current());
	/* S1/GES can re-enter phase state while unwinding a CF/WALR owner.
	 * No new grant or confirmed release follows from an unavailable lock. */
	phase_test_cf_held = true;
	phase_lwlock_conditional_result = false;
	phase_lwlock_blocking_calls = 0;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&req.resid, req.lockmode, true));
	UT_ASSERT_EQ(cluster_lock_acquire_s1_entry(&req), CLUSTER_LOCK_ACQUIRE_FAIL_LMS_UNAVAILABLE);
	UT_ASSERT(!ges_readiness_allows_local_release_origin(&req.resid, false));
	UT_ASSERT_EQ(phase_lwlock_blocking_calls, 0);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
	phase_lwlock_conditional_result = true;
	UT_ASSERT(ges_readiness_allows_local_release_origin(&req.resid, false));
	phase_test_cf_held = false;
	MyProc = NULL;
	IsUnderPostmaster = false;
	reset_phase_service_fixture(true);
}

UT_TEST(test_native_initializer_walr_share_cannot_borrow_another_role_or_generation)
{
	ClusterLockAcquireRequest req;
	static PGPROC startup_proc;

	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	phase_test_control_acquire_ready = true;
	IsUnderPostmaster = true;
	MyBackendType = B_STARTUP;
	MyAuxProcType = StartupProcess;
	MyProc = &startup_proc;
	UT_ASSERT(walr_share_request_init(1, &req));
	UT_ASSERT(cluster_recovery_authority_request_allowed(&req.resid, ShareLock, true));
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&req.resid, ShareLock, false));
	MyProc = NULL;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&req.resid, ShareLock, true));
	MyProc = &startup_proc;
	phase_test_hw_worker = true;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&req.resid, ShareLock, true));
	phase_test_hw_worker = false;
	req.resid.field2 = 1;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&req.resid, ShareLock, true));
	req.resid.field2 = 0;
	phase_test_grd_authority_ok = false;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&req.resid, ShareLock, true));
	UT_ASSERT(!ges_readiness_allows_protocol_request(
		GES_REQ_OPCODE_REQUEST_NOWAIT, &req.resid, ShareLock, cluster_serving_ready_is_current()));
	MyProc = NULL;
	IsUnderPostmaster = false;
	reset_phase_service_fixture(true);
}

/* A remote master can finish its local Startup while another cohort member
 * is still installing. These are the real protocol predicates, not a grant
 * fixture. Local startup admission remains phase-3-only. */
UT_TEST(test_slow_startup_control_crosses_remote_master_phase4)
{
	for (int kind = 0; kind < 4; kind++) {
		ClusterResId resid = { .lockmethodid = DEFAULT_LOCKMETHOD };
		ClusterGrdGrantIdentity grant = { 0 };
		static PGPROC startup_proc;
		uint32 opcode = kind == 2 ? GES_REQ_OPCODE_REQUEST_NOWAIT : GES_REQ_OPCODE_REQUEST;
		LOCKMODE mode = kind % 2 == 0 ? ShareLock : ExclusiveLock;

		reset_phase_service_fixture(true);
		cluster_shared_config = true;
		cluster_run_startup_sequence();
		phase_test_control_acquire_ready = true;
		resid.type = kind < 2 ? CLUSTER_CF_RESID_TYPE : CLUSTER_WAL_RETENTION_RESID_TYPE;
		resid.field1 = kind < 2 ? 0 : 4;
		IsUnderPostmaster = true;
		MyBackendType = B_STARTUP;
		MyAuxProcType = StartupProcess;
		MyProc = &startup_proc;
		UT_ASSERT(cluster_recovery_authority_request_allowed(&resid, mode, true));
		grant.mode = mode;
		grant.request_opcode = opcode;
		UT_ASSERT(ges_readiness_allows_protocol_request(opcode, &resid, mode,
														cluster_serving_ready_is_current()));
		UT_ASSERT(ges_readiness_allows_grant(&grant, &resid, cluster_serving_ready_is_current()));
		IsUnderPostmaster = false;
		MyProc = NULL;
		cluster_advance_phase(CLUSTER_PHASE_4_NORMAL);
		IsUnderPostmaster = true;
		MyProc = &startup_proc;
		UT_ASSERT(!cluster_recovery_authority_request_allowed(&resid, mode, true));
		MyBackendType = B_LMON;
		MyAuxProcType = NotAnAuxProcess;
		UT_ASSERT(ges_readiness_allows_early_opcode(opcode, cluster_serving_ready_is_current()));
		UT_ASSERT(ges_readiness_allows_protocol_request(opcode, &resid, mode,
														cluster_serving_ready_is_current()));
		UT_ASSERT(ges_readiness_allows_grant(&grant, &resid, cluster_serving_ready_is_current()));
		UT_ASSERT(ges_readiness_allows_protocol_request(GES_REQ_OPCODE_RELEASE, &resid, NoLock,
														cluster_serving_ready_is_current()));
		UT_ASSERT(!cluster_serving_ready_is_current());
		UT_ASSERT(!ges_readiness_allows_protocol_request(GES_REQ_OPCODE_CONVERT, &resid, mode,
														 cluster_serving_ready_is_current()));
		UT_ASSERT(!ges_readiness_allows_protocol_request(GES_REQ_OPCODE_REDECLARE, &resid, mode,
														 cluster_serving_ready_is_current()));
		if (ut_current_failed)
			printf("# startup control kind %d\n", kind);
		MyProc = NULL;
		IsUnderPostmaster = false;
	}
	reset_phase_service_fixture(true);
}

UT_TEST(test_phase4_startup_control_keeps_identity_and_namespace_refusals)
{
	for (int variant = 0; variant < 13; variant++) {
		ClusterResId resid = { .type = CLUSTER_WAL_RETENTION_RESID_TYPE,
							   .field1 = 4,
							   .lockmethodid = DEFAULT_LOCKMETHOD };
		ClusterGrdGrantIdentity grant
			= { .mode = ShareLock, .request_opcode = GES_REQ_OPCODE_REQUEST_NOWAIT };
		reset_phase_service_fixture(true);
		cluster_shared_config = true;
		cluster_run_startup_sequence();
		phase_test_control_acquire_ready = true;
		cluster_advance_phase(CLUSTER_PHASE_4_NORMAL);
		switch (variant) {
		case 0:
			phase_test_fence_cache_expired = true;
			break;
		case 1:
			phase_test_lms_generation++;
			break;
		case 2:
			phase_test_grd_authority_ok = false;
			break;
		case 3:
			phase_test_classification_current = false;
			break;
		case 4:
			phase_test_membership_member = false;
			break;
		case 5:
			phase4_test_in_quorum = false;
			break;
		case 6:
			phase_test_last_admitted_incarnation++;
			break;
		case 7:
			phase_test_lms_recovery_ready_ok = false;
			break;
		case 8:
			phase_test_control_acquire_ready = false;
			break;
		case 9:
			resid.field2 = 1;
			break;
		case 10:
			resid.type = LOCKTAG_RELATION;
			break;
		case 11:
			grant.mode = AccessExclusiveLock;
			break;
		case 12:
			cluster_shared_config = false;
			break;
		}
		UT_ASSERT(!ges_readiness_allows_protocol_request(grant.request_opcode, &resid, grant.mode,
														 cluster_serving_ready_is_current()));
		UT_ASSERT(!ges_readiness_allows_grant(&grant, &resid, cluster_serving_ready_is_current()));
		UT_ASSERT(!cluster_serving_ready_is_current());
		if (ut_current_failed)
			printf("# startup control refusal %d\n", variant);
	}
	reset_phase_service_fixture(true);
}

UT_TEST(test_expired_cache_refuses_control_without_destroying_refresh_identity)
{
	ClusterResId cf = { .type = CLUSTER_CF_RESID_TYPE, .lockmethodid = DEFAULT_LOCKMETHOD };

	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	phase_test_control_acquire_ready = true;
	phase_test_fence_cache_expired = true;
	UT_ASSERT(!cluster_recovery_authority_is_current());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_RECOVERY_READY);
	UT_ASSERT(!cluster_configuration_read_transport_is_current(&cf, ShareLock));
	UT_ASSERT(!ges_readiness_allows_protocol_request(GES_REQ_OPCODE_REQUEST, &cf, ShareLock,
													 cluster_serving_ready_is_current()));
	UT_ASSERT(!cluster_serving_ready_is_current());
	phase_test_lms_generation++;
	UT_ASSERT(!cluster_recovery_authority_is_current());
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
	reset_phase_service_fixture(true);
}

UT_TEST(test_startup_refresh_requires_exact_owner_and_fresh_unchanged_proof)
{
	static PGPROC startup_proc;

	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	phase_test_control_acquire_ready = true;
	IsUnderPostmaster = true;
	MyBackendType = B_STARTUP;
	MyAuxProcType = StartupProcess;
	MyProc = &startup_proc;
	phase_test_fence_cache_expired = true;
	phase_test_live_refreshes_classification = true;
	UT_ASSERT_EQ(cluster_authority_startup_refresh_recovery(100), CLUSTER_FORMATION_WITNESS_READY);
	UT_ASSERT(cluster_recovery_authority_is_current());
	UT_ASSERT(!cluster_serving_ready_is_current());
	phase_test_fence_cache_expired = true;
	MyBackendType = B_LMON;
	MyAuxProcType = NotAnAuxProcess;
	UT_ASSERT_NE(cluster_authority_startup_refresh_recovery(100), CLUSTER_FORMATION_WITNESS_READY);
	MyBackendType = B_STARTUP;
	MyAuxProcType = StartupProcess;
	MyProc = NULL;
	UT_ASSERT_NE(cluster_authority_startup_refresh_recovery(100), CLUSTER_FORMATION_WITNESS_READY);
	MyProc = &startup_proc;
	phase_test_fresh_marker_changed = true;
	phase_test_cf_held = true;
	UT_ASSERT_NE(cluster_authority_startup_refresh_recovery(100), CLUSTER_FORMATION_WITNESS_READY);
	phase_test_cf_held = false;
	CritSectionCount = 1;
	UT_ASSERT_NE(cluster_authority_startup_refresh_recovery(100), CLUSTER_FORMATION_WITNESS_READY);
	CritSectionCount = 0;
	UT_ASSERT_NE(cluster_authority_startup_refresh_recovery(100), CLUSTER_FORMATION_WITNESS_READY);
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
	MyProc = NULL;
	IsUnderPostmaster = false;
	reset_phase_service_fixture(true);
}

UT_TEST(test_config_read_crosses_real_s1_and_ges_admission_before_serving)
{
	ClusterLockAcquireRequest req = { 0 };
	ClusterGrdGrantIdentity grant = { 0 };
	static PGPROC lmon_proc;

	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	phase_test_control_acquire_ready = true;
	IsUnderPostmaster = true;
	MyBackendType = B_LMON;
	MyProc = &lmon_proc;
	req.resid.type = CLUSTER_CF_RESID_TYPE;
	req.resid.lockmethodid = DEFAULT_LOCKMETHOD;
	req.lockmode = ShareLock;
	grant.mode = ShareLock;
	grant.request_opcode = GES_REQ_OPCODE_REQUEST;
	UT_ASSERT_EQ(cluster_lock_acquire_s1_entry(&req), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT(ges_readiness_allows_local_origin(GES_REQ_OPCODE_REQUEST, &req.resid, ShareLock,
												NoLock, cluster_serving_ready_is_current()));
	UT_ASSERT(ges_readiness_allows_protocol_request(GES_REQ_OPCODE_REQUEST, &req.resid, ShareLock,
													cluster_serving_ready_is_current()));
	UT_ASSERT(ges_readiness_allows_grant(&grant, &req.resid, cluster_serving_ready_is_current()));
	UT_ASSERT(
		ges_readiness_allows_local_release_origin(&req.resid, cluster_serving_ready_is_current()));
	UT_ASSERT(ges_readiness_allows_protocol_request(GES_REQ_OPCODE_RELEASE, &req.resid, NoLock,
													cluster_serving_ready_is_current()));
	UT_ASSERT(!cluster_serving_ready_is_current());
	req.lockmode = ExclusiveLock;
	UT_ASSERT_EQ(cluster_lock_acquire_s1_entry(&req), CLUSTER_LOCK_ACQUIRE_FAIL_LMS_UNAVAILABLE);
	UT_ASSERT(!ges_readiness_allows_local_origin(GES_REQ_OPCODE_REQUEST, &req.resid, ExclusiveLock,
												 NoLock, cluster_serving_ready_is_current()));
	IsUnderPostmaster = false;
	MyProc = NULL;
	cluster_advance_phase(CLUSTER_PHASE_4_NORMAL);
	IsUnderPostmaster = true;
	MyProc = &lmon_proc;
	req.lockmode = ShareLock;
	UT_ASSERT_EQ(cluster_lock_acquire_s1_entry(&req), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT(ges_readiness_allows_local_origin(GES_REQ_OPCODE_REQUEST, &req.resid, ShareLock,
												NoLock, cluster_serving_ready_is_current()));
	UT_ASSERT(ges_readiness_allows_protocol_request(GES_REQ_OPCODE_REQUEST, &req.resid, ShareLock,
													cluster_serving_ready_is_current()));
	UT_ASSERT(ges_readiness_allows_grant(&grant, &req.resid, cluster_serving_ready_is_current()));
	UT_ASSERT(
		ges_readiness_allows_local_release_origin(&req.resid, cluster_serving_ready_is_current()));
	UT_ASSERT(ges_readiness_allows_protocol_request(GES_REQ_OPCODE_RELEASE, &req.resid, NoLock,
													cluster_serving_ready_is_current()));
	/* Local LMON still cannot request CF-X, but the master must finish a
	 * remote Startup's original CF-X protocol after its own phase change. */
	req.lockmode = ExclusiveLock;
	UT_ASSERT_EQ(cluster_lock_acquire_s1_entry(&req), CLUSTER_LOCK_ACQUIRE_FAIL_LMS_UNAVAILABLE);
	UT_ASSERT(!ges_readiness_allows_local_origin(GES_REQ_OPCODE_REQUEST, &req.resid, ExclusiveLock,
												 NoLock, cluster_serving_ready_is_current()));
	UT_ASSERT(ges_readiness_allows_protocol_request(
		GES_REQ_OPCODE_REQUEST, &req.resid, ExclusiveLock, cluster_serving_ready_is_current()));
	grant.mode = ExclusiveLock;
	UT_ASSERT(ges_readiness_allows_grant(&grant, &req.resid, cluster_serving_ready_is_current()));
	MyProc = NULL;
	IsUnderPostmaster = false;
	reset_phase_service_fixture(true);
}

UT_TEST(test_pre2_startup_cf_x_cannot_use_components_only)
{
	ClusterResId cf = { 0 };
	ClusterFenceAuthorityProof authority = { 0 };
	ClusterFormationSnapshotV1 formation = { 0 };

	reset_phase_service_fixture(true);
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	phase_test_control_acquire_ready = true;
	cf.type = CLUSTER_CF_RESID_TYPE;
	cf.lockmethodid = DEFAULT_LOCKMETHOD;
	cluster_authority_readiness_clear();
	formation.membership.membership_state[0] = CLUSTER_MEMBER_MEMBER;
	formation.membership.last_admitted_incarnation[0] = 11;
	formation.local_epoch = phase_test_formation_epoch;
	UT_ASSERT(cluster_authority_readiness_begin(1, &authority, &formation));
	UT_ASSERT(cluster_authority_readiness_bind_recovery_generation(phase_test_lms_generation));
	UT_ASSERT(cluster_recovery_transport_components_current());
	UT_ASSERT(!cluster_recovery_authority_is_current());
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ExclusiveLock, true));
	UT_ASSERT(cluster_recovery_authority_request_allowed(&cf, ShareLock, true));
	UT_ASSERT(cluster_authority_readiness_publish_recovery(phase_test_lms_generation));
	UT_ASSERT(cluster_recovery_authority_request_allowed(&cf, ExclusiveLock, true));
	phase_test_grd_authority_ok = false;
	UT_ASSERT(!cluster_recovery_authority_request_allowed(&cf, ExclusiveLock, true));
	UT_ASSERT_EQ(cluster_authority_readiness_get(), CLUSTER_AUTHORITY_OFF);
	reset_phase_service_fixture(true);
}

UT_TEST(test_rf_a1_transport_stale_clear_skips_mid_bind_gen_zero)
{
	ClusterFenceAuthorityProof authority;
	ClusterFormationSnapshotV1 formation;

	reset_phase_service_fixture(true);
	/* The preseal gates require the aux services READY (the full startup
	 * sequence normally publishes these). */
	phase_test_cssd_status = CLUSTER_CSSD_READY;
	phase_test_qvotec_status = CLUSTER_QVOTEC_READY;
	/* Strict forward transitions only (prev + 1 == target). */
	cluster_advance_phase(CLUSTER_PHASE_0_BASE);
	cluster_advance_phase(CLUSTER_PHASE_1_CLUSTER);
	cluster_advance_phase(CLUSTER_PHASE_2_LOCK);
	cluster_advance_phase(CLUSTER_PHASE_3_RECOVERY);

	/* begin(): STARTING binding with lms_generation = 0 — the postmaster's
	 * mid-bind window (the LMS process does not exist yet, so the live
	 * generation is bound one loop iteration later). */
	memset(&authority, 0, sizeof(authority));
	memset(&formation, 0, sizeof(formation));
	formation.membership.membership_state[0] = CLUSTER_MEMBER_MEMBER;
	formation.membership.last_admitted_incarnation[0] = 11;
	formation.local_epoch = phase_test_formation_epoch;
	UT_ASSERT(cluster_authority_readiness_begin(1, &authority, &formation));
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_STARTING);

	/* The transport check fails on the unbound generation, but the binding
	 * is mid-bind, NOT stale: the stale-clear is gated on
	 * lms_generation != 0 (STOP-01 contract), so a peer DONE ingress
	 * during the window cannot destroy the STARTING binding. */
	UT_ASSERT(!cluster_recovery_transport_is_current());
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_STARTING);

	/* Once the loop binds the generation, the same check passes... */
	UT_ASSERT(cluster_authority_readiness_bind_recovery_generation(phase_test_lms_generation));
	UT_ASSERT(cluster_recovery_transport_is_current());
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_STARTING);

	/* ... and a BOUND generation whose formation drifted from the live
	 * formation IS stale: the transport check clears it (fail-closed). */
	phase_test_classification_current = false;
	UT_ASSERT(!cluster_recovery_transport_is_current());
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_OFF);
	phase_test_classification_current = true;
}

UT_TEST(test_rf_a1_missing_authoritative_grd_stops_before_recovery)
{
	bool caught_fatal = false;
	int saved_phase3_timeout = cluster_phase3_timeout;

	reset_phase_service_fixture(true);
	phase_test_grd_authority_ok = false;
	cluster_phase3_timeout = 1; /* A2 retry loop must fail closed fast */
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	cluster_phase3_timeout = saved_phase3_timeout;

	UT_ASSERT(caught_fatal);
	/* The A2 barrier retry repeats the formation re-fetch until the
	 * deadline, so the event stream keeps the phase-3 prefix and adds
	 * repeated witness/classification/barrier cycles before the FATAL. */
	UT_ASSERT(strncmp(phase4_events, "CcQqVFXLrG", 10) == 0);
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_OFF);
}


UT_TEST(test_rf_a1_refreshes_formation_if_proof_expires_during_lms_start)
{
	bool caught_fatal = false;

	reset_phase_service_fixture(true);
	phase_test_expire_formation_during_lms = true;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;

	UT_ASSERT(!caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqVFXLrFXG");
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_RECOVERY_READY);
}


UT_TEST(test_rf_a1_phase3_quorum_cannot_be_downgraded_by_compat_guc)
{
	bool caught_fatal = false;

	reset_phase_service_fixture(true);
	phase4_test_in_quorum = false;
	cluster_allow_single_node = true;

	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;

	UT_ASSERT(caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqV");
	UT_ASSERT(phase4_quorum_check_calls > 0);
	UT_ASSERT_EQ((int)cluster_current_phase(), (int)CLUSTER_PHASE_3_RECOVERY);
	phase4_test_in_quorum = true;
}


UT_TEST(test_rf_a1_phase3_service_failures_stop_before_recovery)
{
	bool caught_fatal;

	reset_phase_service_fixture(true);
	phase_test_cssd_spawn_ok = false;
	caught_fatal = false;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	UT_ASSERT(caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "C");
	UT_ASSERT_EQ((int)cluster_current_phase(), (int)CLUSTER_PHASE_3_RECOVERY);

	reset_phase_service_fixture(true);
	phase_test_cssd_ready_ok = false;
	caught_fatal = false;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	UT_ASSERT(caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "Cc");
	UT_ASSERT_EQ((int)cluster_current_phase(), (int)CLUSTER_PHASE_3_RECOVERY);

	reset_phase_service_fixture(true);
	phase_test_qvotec_spawn_ok = false;
	caught_fatal = false;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	UT_ASSERT(caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "CcQ");
	UT_ASSERT_EQ((int)cluster_current_phase(), (int)CLUSTER_PHASE_3_RECOVERY);

	reset_phase_service_fixture(true);
	phase_test_qvotec_ready_ok = false;
	caught_fatal = false;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	UT_ASSERT(caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "CcQq");
	UT_ASSERT_EQ((int)cluster_current_phase(), (int)CLUSTER_PHASE_3_RECOVERY);
}


UT_TEST(test_rf_a1_phase3_requires_live_formation_before_recovery)
{
	bool caught_fatal = false;

	reset_phase_service_fixture(true);
	phase_test_formation_result = CLUSTER_FORMATION_WITNESS_CORRUPT;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;

	UT_ASSERT(caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqVF");
	UT_ASSERT_EQ((int)cluster_current_phase(), (int)CLUSTER_PHASE_3_RECOVERY);
}


UT_TEST(test_rf_a1_phase3_retries_no_pgproc_snapshot_contention)
{
	bool caught_fatal = false;

	reset_phase_service_fixture(true);
	phase_test_formation_unavailable_attempts = 1;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;

	UT_ASSERT(!caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqVFFXLrG");
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_RECOVERY_READY);
}


UT_TEST(test_rf_a1_phase3_snapshot_contention_expires_fail_closed)
{
	bool caught_fatal = false;
	int saved_timeout = cluster_phase3_timeout;

	reset_phase_service_fixture(true);
	cluster_phase3_timeout = 1;
	phase_test_formation_unavailable_attempts = 1;
	phase_test_formation_unavailable_advance_us = INT64CONST(2000000);
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_startup_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;
	cluster_phase3_timeout = saved_timeout;

	UT_ASSERT(caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqVF");
	UT_ASSERT_EQ((int)cluster_authority_readiness_get(), (int)CLUSTER_AUTHORITY_OFF);
}


UT_TEST(test_rf_a1_cluster_disabled_keeps_phase3_and_phase4_empty)
{
	reset_phase_service_fixture(true);
	cluster_enabled = false;

	cluster_run_startup_sequence();
	cluster_run_phase4_sequence();

	UT_ASSERT_STR_EQ(phase4_events, "");
	UT_ASSERT_EQ((int)cluster_current_phase(), (int)CLUSTER_PHASE_4_NORMAL);
	cluster_enabled = true;
}


UT_TEST(test_rf_a1_unconfigured_registry_keeps_legacy_phase4_order)
{
	reset_phase_service_fixture(false);
	cluster_run_startup_sequence();

	cluster_run_phase4_sequence();

	UT_ASSERT_STR_EQ(phase4_events, "CcQqDdSs");
	startup_self_check_calls = 0;
	postmaster_publish_active_calls = 0;
	cluster_finalize_startup_running();
	UT_ASSERT_EQ(startup_self_check_calls, 1);
	UT_ASSERT_EQ(postmaster_publish_active_calls, 0);
	cluster_wal_threads_dir = "/rf-a1/formed";
}


UT_TEST(test_rf_a1_phase4_refuses_lost_prestartup_service_without_respawn)
{
	bool caught_fatal = false;

	reset_phase_service_fixture(true);
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	cluster_run_startup_sequence();
	UT_ASSERT_STR_EQ(phase4_events, "CcQqVFXLrG");
	phase_test_cssd_status = CLUSTER_CSSD_DOWN;

	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0)
		cluster_run_phase4_sequence();
	else
		caught_fatal = true;
	phase4_capture_fatal = false;

	UT_ASSERT(caught_fatal);
	UT_ASSERT_STR_EQ(phase4_events, "CcQqVFXLrG");
}


UT_TEST(test_rf_a1_finalize_never_runs_self_fence_or_active_from_postmaster)
{
	postmaster_publish_active_calls = 0;
	startup_self_check_calls = 0;
	cluster_finalize_startup_running();

	UT_ASSERT_EQ(postmaster_publish_active_calls, 0);
	UT_ASSERT_EQ(startup_self_check_calls, 0);
}


/* The post-admission JOIN_READONLY rebuild owns one exact LMS generation
 * bind per loop iteration.  A duplicate conditional lock transaction can
 * observe an unrelated contender between identical calls and spuriously
 * discard an already-bound STARTING tuple. */
UT_TEST(test_join_readonly_rebuild_binds_generation_once_per_iteration)
{
	const char *function_end;
	const char *function_start;
	const char *match;
	const char *needle = "cluster_authority_readiness_bind_recovery_generation(";
	char *source = read_startup_phase_source();
	int count = 0;

	UT_ASSERT_NOT_NULL(source);
	if (source == NULL)
		return;
	function_start = strstr(source, "\ncluster_phase4_establish_join_readonly_authority(");
	function_end = function_start == NULL
					   ? NULL
					   : strstr(function_start, "\n\n/*\n * cluster_phase_remaining_budget_ms");
	UT_ASSERT_NOT_NULL(function_start);
	UT_ASSERT_NOT_NULL(function_end);
	if (function_start != NULL && function_end != NULL) {
		match = function_start;
		while ((match = strstr(match, needle)) != NULL && match < function_end) {
			count++;
			match += strlen(needle);
		}
	}
	UT_ASSERT_EQ(count, 1);
	free(source);
}


UT_TEST(test_shared_phase4_waits_for_actual_semantic_open)
{
	bool caught_fatal = false;

	reset_phase_service_fixture(true);
	phase_lwlock_conditional_result = true;
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	test_mount_result = CLUSTER_CONFIG_MOUNT_MATCH;
	phase_test_control_acquire_ready = true;
	phase_test_semantic_ready_after = 3;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0) {
		cluster_run_phase4_sequence();
		cluster_finalize_startup_running();
	} else
		caught_fatal = true;
	phase4_capture_fatal = false;
	if (caught_fatal)
		printf("# unexpected phase4 refusal: %s\n", phase4_last_error);
	UT_ASSERT(!caught_fatal);
	UT_ASSERT_EQ(phase_test_semantic_poll_calls, 3);
	UT_ASSERT_EQ(cluster_current_phase(), CLUSTER_PHASE_RUNNING);
	UT_ASSERT(phase4_test_now >= 40000);
	reset_phase_service_fixture(true);
}

UT_TEST(test_shared_phase4_cannot_publish_running_without_semantic_open)
{
	bool caught_fatal = false;
	int saved_timeout = cluster_phase4_timeout;

	reset_phase_service_fixture(true);
	phase_lwlock_conditional_result = true;
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	cluster_shared_config = true;
	cluster_run_startup_sequence();
	test_mount_result = CLUSTER_CONFIG_MOUNT_MATCH;
	phase_test_control_acquire_ready = true;
	phase_test_semantic_ready_after = 0;
	cluster_phase4_timeout = 1;
	phase4_capture_fatal = true;
	if (setjmp(phase4_fatal_jump) == 0) {
		cluster_run_phase4_sequence();
		cluster_finalize_startup_running();
	} else
		caught_fatal = true;
	phase4_capture_fatal = false;
	cluster_phase4_timeout = saved_timeout;
	UT_ASSERT(caught_fatal);
	UT_ASSERT(phase_test_semantic_poll_calls > 1);
	UT_ASSERT_EQ(cluster_current_phase(), CLUSTER_PHASE_4_NORMAL);
	UT_ASSERT(phase4_test_now <= INT64CONST(1000000));
	reset_phase_service_fixture(true);
}

UT_TEST(test_nonshared_phase4_keeps_original_activation_entry)
{
	reset_phase_service_fixture(true);
	phase_lwlock_conditional_result = true;
	cluster_allow_single_node = false;
	cluster_voting_disks = "disk1,disk2,disk3";
	cluster_run_startup_sequence();
	phase_test_semantic_ready_after = 0;
	cluster_run_phase4_sequence();
	cluster_finalize_startup_running();
	UT_ASSERT_EQ(phase_test_semantic_poll_calls, 0);
	UT_ASSERT_EQ(cluster_current_phase(), CLUSTER_PHASE_RUNNING);
	reset_phase_service_fixture(true);
}

/* ============================================================
 * Test runner
 * ============================================================ */

int
main(void)
{
	UT_PLAN(82);
	UT_RUN(test_phase4_refresh_uses_owned_published_witness_and_retires_new_loss);
	UT_RUN(test_phase4_formation_lock_deadline_keeps_recovery_binding);
	UT_RUN(test_phase4_entry_retires_the_binding_that_lost_quorum);
	UT_RUN(test_unbound_join_can_establish_quorum_in_both_phases);
	UT_RUN(test_startup_retires_original_denial_after_phase_lock_contention);
	UT_RUN(test_join_readonly_retries_publication_without_restarting_children);
	UT_RUN(test_admitted_join_lock_wait_uses_phase4_budget);
	UT_RUN(test_checkpoint_rechecks_original_majority_after_wait);
	UT_RUN(test_startup_configuration_probe_distinguishes_publication_from_loss);
	UT_RUN(test_recovery_formation_publication_retains_matching_binding);
	UT_RUN(test_serving_persistent_publication_reaches_deadline_without_clearing_binding);
	UT_RUN(test_phase3_persistent_marker_stops_at_original_deadline);
	UT_RUN(test_serving_rejects_proven_loss_during_marker_publication);
	UT_RUN(test_phase3_waits_for_publishing_marker);
	UT_RUN(test_serving_keeps_binding_during_marker_publication);
	UT_RUN(test_join_readonly_wait_does_not_publish_or_repeat_startup);
	UT_RUN(test_phase_callbacks_and_public_terminal_entries_publish_once);
	UT_RUN(test_phase_exit_error_does_not_leave_partial_publication);
	UT_RUN(test_phase_busy_keeps_original_child_cancel);
	UT_RUN(test_phase_busy_child_waits_until_complete_even_without_pgproc);
	UT_RUN(test_phase_pm_busy_is_bounded_and_invalid_payload_is_rejected);
	UT_RUN(test_phase_writer_rejects_odd_saturation_and_bad_bounds_before_publication);
	UT_RUN(test_phase_writer_death_uses_original_exit_without_fixing_odd);
	UT_RUN(test_serving_publish_needs_available_lock_and_unchanged_entire_binding);
	UT_RUN(test_phase_publication_does_not_wait_for_authority_lock);
	UT_RUN(test_phase_snapshot_child_without_pgproc_does_not_wait_on_lwlock);
	UT_RUN(test_authority_clear_reports_original_identity_once_outside_lock);
	UT_RUN(test_slow_startup_control_crosses_remote_master_phase4);
	UT_RUN(test_phase4_startup_control_keeps_identity_and_namespace_refusals);
	UT_RUN(test_shared_phase4_waits_for_actual_semantic_open);
	UT_RUN(test_shared_phase4_cannot_publish_running_without_semantic_open);
	UT_RUN(test_nonshared_phase4_keeps_original_activation_entry);
	UT_RUN(test_startup_refresh_requires_exact_owner_and_fresh_unchanged_proof);
	UT_RUN(test_native_initializer_walr_share_nowait_reaches_all_startup_gates);
	UT_RUN(test_native_initializer_walr_share_cannot_borrow_another_role_or_generation);
	UT_RUN(test_expired_cache_refuses_control_without_destroying_refresh_identity);
	UT_RUN(test_shared_mount_publication_deadline_keeps_recovery_binding);
	UT_RUN(test_shared_mount_quorum_loss_clears_matching_binding_on_this_attempt);
	UT_RUN(test_static_common_blocks_serving_without_destroying_recovery);
	UT_RUN(test_phase_enum_values_frozen);
	UT_RUN(test_phase_last_is_shutdown);
	UT_RUN(test_phase_history_ring_size_is_eight);
	UT_RUN(test_phase_string_lookup_returns_non_null_for_each_value);
	UT_RUN(test_phase_string_lookup_invalid_returns_unknown);
	UT_RUN(test_public_symbols_linkable);
	UT_RUN(test_phase_shmem_state_size_under_4kb);
	UT_RUN(test_phase_shmem_register_init_linkable);
	UT_RUN(test_rf_a1_no_pgproc_phase_reads_never_block);
	UT_RUN(test_rf_a1_phase3_establishes_formation_and_phase4_does_not_respawn);
	UT_RUN(test_phase3_join_readonly_defers_authority_until_post_startup_admission);
	UT_RUN(test_phase3_joining_without_exact_peer_active_stays_recovery_control);
	UT_RUN(test_phase3_epoch0_late_founder_defers_only_with_exact_current_evidence);
	UT_RUN(test_phase3_pre_published_recovery_pivots_once_to_join_readonly);
	UT_RUN(test_phase3_pivot_rejects_published_or_generation_drift);
	UT_RUN(test_phase3_join_readonly_obeys_existing_join_failure_terminal);
	UT_RUN(test_rf_a1_phase4_waits_for_stripe_admission_before_serving);
	UT_RUN(test_rf_a1_phase4_refreshes_expired_recovery_proof_before_serving);
	UT_RUN(test_rf_a2_serving_does_not_consume_recovery_duty_cache);
	UT_RUN(test_rf_a2_serving_rebinds_only_after_lmon_closes_recovery);
	UT_RUN(test_pre2_survivor_reconstruction_precedes_serving);
	UT_RUN(test_pre2_survivor_reconstruction_rejects_wrong_episode);
	UT_RUN(test_pre2_survivor_reconstruction_accepts_prebump_observation);
	UT_RUN(test_pre2_survivor_reconstruction_rejects_component_loss);
	UT_RUN(test_pre2_survivor_reconstruction_rechecks_event);
	UT_RUN(test_rf_a1_finalize_never_runs_self_fence_or_active_from_postmaster);
	UT_RUN(test_rf_a1_readiness_is_monotone_and_generation_bound);
	UT_RUN(test_pre2_startup_cf_x_needs_sealed_owner);
	UT_RUN(test_config_lmon_can_read_before_startup_and_cannot_write);
	UT_RUN(test_config_read_crosses_real_s1_and_ges_admission_before_serving);
	UT_RUN(test_pre2_startup_cf_x_cannot_use_components_only);
	UT_RUN(test_rf_a1_transport_stale_clear_skips_mid_bind_gen_zero);
	UT_RUN(test_rf_a1_missing_authoritative_grd_stops_before_recovery);
	UT_RUN(test_rf_a1_refreshes_formation_if_proof_expires_during_lms_start);
	UT_RUN(test_rf_a1_unconfigured_registry_keeps_legacy_phase4_order);
	UT_RUN(test_rf_a1_phase3_quorum_cannot_be_downgraded_by_compat_guc);
	UT_RUN(test_rf_a1_phase3_service_failures_stop_before_recovery);
	UT_RUN(test_rf_a1_phase3_requires_live_formation_before_recovery);
	UT_RUN(test_rf_a1_phase3_retries_no_pgproc_snapshot_contention);
	UT_RUN(test_rf_a1_phase3_snapshot_contention_expires_fail_closed);
	UT_RUN(test_rf_a1_cluster_disabled_keeps_phase3_and_phase4_empty);
	UT_RUN(test_rf_a1_phase4_refuses_lost_prestartup_service_without_respawn);
	UT_RUN(test_join_readonly_rebuild_binds_generation_once_per_iteration);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

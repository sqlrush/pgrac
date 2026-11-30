/*-------------------------------------------------------------------------
 *
 * cluster_wal_retention.c
 *	  Control-root-aware WAL retention and reuse fencing (RF-ROOT P6).
 *
 * This first slice is deliberately authority-free.  It validates exact
 * process-local identities and folds outputs that the control-root owner has
 * already validated.  Live root reads, WALR grants, pins, guards, and every
 * destructive caller are added by later ordered P6 slices.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "access/xlog.h"
#include "access/xlogutils.h"
#include "miscadmin.h"

#include "cluster/cluster_cf_enqueue.h"
#ifdef USE_PGRAC_CLUSTER
#include "cluster/cluster_recovery_debt_internal.h"
#endif
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_grd.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_qvotec.h"
#include "cluster/cluster_startup_phase.h"
#include "cluster/cluster_lock_acquire.h"
#include "cluster/cluster_recovery_duty.h"
#include "cluster/cluster_wal_retention.h"
#include "cluster/cluster_control_relmap_delta.h"
#include "cluster/cluster_wal_thread.h"
#include "cluster_control_root_private.h"
#include "portability/instr_time.h"
#include "postmaster/interrupt.h"
#include "postmaster/startup.h"
#include "storage/latch.h"
#include "storage/lock.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/ipc.h"
#include "utils/memutils.h"
#include "cluster/cluster_lock_owner.h"
#include "utils/resowner.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"
#include "cluster_wal_inputs_job_payload_private.h"

#define CLUSTER_WAL_PIN_MAGIC UINT32_C(0x57414c50)
#define CLUSTER_WAL_READ_PIN_MAGIC UINT32_C(0x57525031)
#define CLUSTER_WAL_ROOT_PUBLISH_MAGIC UINT32_C(0x57525047)
#define CLUSTER_WALR_NATIVE_TAG_MAGIC UINT32_C(0x57414c52)

#define CLUSTER_WAL_E1_STATE_COARSE_HELD UINT8_C(1)
#define CLUSTER_WAL_E1_STATE_FILES UINT8_C(2)

typedef enum ClusterWalPinState {
	CLUSTER_WAL_PIN_STATE_ACQUIRED_UNBOUND = 1,
	CLUSTER_WAL_PIN_STATE_BOUND_ONE = 2,
	CLUSTER_WAL_PIN_STATE_BOUND_SET = 3,
	CLUSTER_WAL_PIN_STATE_SEALED = 4
} ClusterWalPinState;

typedef struct ClusterWalPinLock {
	ClusterLockAcquireRequest request;
	bool held;
	bool release_uncertain;
	/* Job-only native custody survives the original install's ERROR unwind. */
	volatile bool native_held;
} ClusterWalPinLock;

typedef struct ClusterWalPinThread {
	ClusterWalRetentionInterval *intervals;
	uint32 nintervals;
	ClusterRecoveryDutyKey duty;
	ClusterControlRootReadToken root_read; /* current exact execution token */
	ClusterControlRootReadToken original_root_read; /* immutable acquisition baseline */
	ClusterControlRootReadToken confirmation_before;
	ClusterControlPendingToken pending;
	const ClusterFormationWitnessV1 *formation;
	const PgracExternalFenceNeedSetV1 *needs;
	const PgracExternalFenceAdmissionSetV1 *admissions;
	ClusterRecoverySerialGuard *serial;
	ClusterWalPinLock walr;
} ClusterWalPinThread;

struct ClusterWalRetentionPin {
	uint32 magic;
	uint64 generation;
	int32 owner_pid;
	ResourceOwner owner;
	uint16 nthreads;
	uint8 state;
	bool poisoned;
	bool handed_off;
	ClusterRecoverySerialGuardSet *serial_set;
	ClusterWalPinThread *threads;
	const struct ClusterControlRelmapRecoveryCreateV2 *last_confirmation;
	const struct ClusterColdTypedV1 *confirmation_typed;
	const struct ClusterRecoveryFencePlan *confirmation_plan;
	uint64 confirmation_episode;
	uint16 nreaders;
	ClusterWalPinLock *readers; /* retained inputs without recovery authority */
};

bool
cluster_wal_retention_pin_output_distinct_v1(const ClusterWalRetentionPin *pin,
	const void *out, Size bytes)
{
	uintptr_t a = (uintptr_t)out, b = (uintptr_t)pin;

	return pin != NULL && out != NULL && bytes != 0
		&& (a <= b ? b - a >= bytes : a - b >= sizeof(*pin));
}

struct ClusterWalRootPublishGuard {
	uint32 magic;
	int32 owner_pid;
	ResourceOwner owner;
	uint16 thread_id;
	bool borrowed_from_pin;
	bool borrowed_from_read_pin;
	bool converted_from_pin;
	ClusterWalRetentionPin *pin;
	ClusterControlRootReadToken root_read;
	ClusterWalPinLock walr;
	uint16 nmembers;
	struct ClusterWalRootPublishGuard *members;
};

struct ClusterWalReadPinV1 {
	uint32 magic;
	uint16 cursor; /* Independent original-pin mirror of the job cleanup cursor. */
	uint64 generation;
	int32 owner_pid;
	ResourceOwner owner;
	uint16 nthreads;
	bool poisoned;
	bool retiring;
	ClusterWalInputsJobV1 *job;
	ClusterWalPinLock locks[FLEXIBLE_ARRAY_MEMBER];
};

StaticAssertDecl(offsetof(ClusterWalReadPinV1, locks)
				 + CLUSTER_WAL_RETENTION_MAX_THREADS * sizeof(ClusterWalPinLock)
				 <= CLUSTER_WAL_INPUT_JOB_PIN_BYTES,
				 "WAL input read pin exceeds its payload envelope");
StaticAssertDecl(sizeof(((ClusterWalPinLock *)0)->native_held)
				 <= sizeof(((ClusterWalInputsJobControlBudgetV1 *)0)->native_flags[0][0]),
				 "WAL input native flag exceeds its control charge");
StaticAssertDecl(sizeof(((ClusterWalReadPinV1 *)0)->retiring)
				 <= sizeof(((ClusterWalInputsJobControlBudgetV1 *)0)->pin_retiring[0]),
				 "WAL input retiring flag exceeds its control charge");
StaticAssertDecl(sizeof(((ClusterWalReadPinV1 *)0)->cursor)
				 <= sizeof(((ClusterWalInputsJobControlBudgetV1 *)0)->pin_cursors[0]),
				 "WAL input pin cursor exceeds its control charge");

static ClusterWalRetentionPin *active_pin;
static ClusterWalReadPinV1 *active_read_pin;
/* Process-local incarnation only; never wrap or reuse one for a new grant set. */
static uint64 read_pin_generation;
static uint64 recovery_pin_generation;
static ClusterWalRootPublishGuard *active_root_publish_guard;
static ClusterWalReuseActionGuard *active_reuse_guard;
static ClusterWalRetentionE1Context *active_e1_context;
static ClusterWalRetentionE1Context *active_action_context;
static bool walr_resource_callback_registered;

static void walr_resource_release_callback(ResourceReleasePhase phase, bool isCommit,
										   bool isTopLevel, void *arg);

static void
wal_reuse_guard_close_handles(ClusterWalReuseActionGuard *guard)
{
#ifndef WIN32
	if (guard->fork_source_handle >= 0)
		close((int)guard->fork_source_handle);
	if (guard->source_handle >= 0)
		close((int)guard->source_handle);
	if (guard->source_dir_handle >= 0)
		close((int)guard->source_dir_handle);
#endif
	guard->fork_source_handle = (intptr_t)-1;
	guard->source_handle = (intptr_t)-1;
	guard->source_dir_handle = (intptr_t)-1;
}

static void
walr_resource_ensure_callback(void)
{
	if (!walr_resource_callback_registered) {
		RegisterResourceReleaseCallback(walr_resource_release_callback, NULL);
		walr_resource_callback_registered = true;
	}
}

static void
fold_unknown(ClusterWalRootFold *fold)
{
	memset(fold, 0, sizeof(*fold));
	fold->result = CLUSTER_WAL_FOLD_UNKNOWN;
}

static bool
control_root_read_ready(ClusterControlRootResult result)
{
	return result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		   || result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED;
}

bool
cluster_wal_thread_directory_parse(const char *basename, uint16 *out_thread_id)
{
	const char *digits;
	uint32 value = 0;

	if (out_thread_id == NULL)
		return false;
	*out_thread_id = 0;
	if (basename == NULL || strncmp(basename, "thread_", 7) != 0)
		return false;
	digits = basename + 7;
	if (*digits < '1' || *digits > '9')
		return false;
	for (; *digits != '\0'; digits++) {
		if (*digits < '0' || *digits > '9')
			return false;
		value = value * 10 + (uint32)(*digits - '0');
		if (value > CLUSTER_WAL_RETENTION_MAX_THREADS)
			return false;
	}
	if (value == 0)
		return false;
	*out_thread_id = (uint16)value;
	return true;
}

bool
cluster_wal_file_identity_valid(const ClusterWalFileIdentity *identity, int wal_segsz_bytes)
{
	uint64 segments_per_id;

	if (identity == NULL || !IsValidWalSegSize(wal_segsz_bytes) || identity->thread_id == 0
		|| identity->thread_id > CLUSTER_WAL_RETENTION_MAX_THREADS
		|| (identity->kind != CLUSTER_WAL_FILE_NORMAL && identity->kind != CLUSTER_WAL_FILE_PARTIAL)
		|| identity->reserved_zero != 0 || identity->tli == 0)
		return false;
	segments_per_id = XLogSegmentsPerXLogId(wal_segsz_bytes);
	return identity->segno / segments_per_id <= UINT32_MAX;
}

bool
cluster_wal_file_identity_parse(const char *basename, uint16 thread_id, int wal_segsz_bytes,
								ClusterWalFileIdentity *out_identity)
{
	ClusterWalFileIdentity identity;
	char canonical[MAXFNAMELEN];
	char normal[XLOG_FNAME_LEN + 1];
	uint32 tli;
	uint32 log;
	uint32 seg;
	uint64 segments_per_id;
	bool partial;

	if (out_identity == NULL)
		return false;
	memset(out_identity, 0, sizeof(*out_identity));
	if (basename == NULL || !IsValidWalSegSize(wal_segsz_bytes) || thread_id == 0
		|| thread_id > CLUSTER_WAL_RETENTION_MAX_THREADS)
		return false;
	partial = IsPartialXLogFileName(basename);
	if (!partial && !IsXLogFileName(basename))
		return false;
	memcpy(normal, basename, XLOG_FNAME_LEN);
	normal[XLOG_FNAME_LEN] = '\0';
	if (sscanf(normal, "%8X%8X%8X", &tli, &log, &seg) != 3 || tli == 0)
		return false;
	segments_per_id = XLogSegmentsPerXLogId(wal_segsz_bytes);
	if ((uint64)seg >= segments_per_id)
		return false;
	memset(&identity, 0, sizeof(identity));
	identity.thread_id = thread_id;
	identity.kind = partial ? CLUSTER_WAL_FILE_PARTIAL : CLUSTER_WAL_FILE_NORMAL;
	identity.tli = (TimeLineID)tli;
	identity.segno = (XLogSegNo)((uint64)log * segments_per_id + seg);
	if (!cluster_wal_file_identity_valid(&identity, wal_segsz_bytes))
		return false;
	XLogFileName(canonical, identity.tli, identity.segno, wal_segsz_bytes);
	if (memcmp(canonical, normal, XLOG_FNAME_LEN + 1) != 0)
		return false;
	*out_identity = identity;
	return true;
}

bool
cluster_wal_file_long_header_matches(const ClusterWalFileIdentity *identity,
									 const XLogLongPageHeaderData *header, uint64 system_identifier,
									 int wal_segsz_bytes)
{
	XLogRecPtr expected_pageaddr;

	if (!cluster_wal_file_identity_valid(identity, wal_segsz_bytes) || header == NULL
		|| system_identifier == 0)
		return false;
	expected_pageaddr = (XLogRecPtr)(identity->segno * (uint64)wal_segsz_bytes);
	return header->std.xlp_magic == XLOG_PAGE_MAGIC && (header->std.xlp_info & ~XLP_ALL_FLAGS) == 0
		   && (header->std.xlp_info & XLP_LONG_HEADER) != 0 && header->std.xlp_tli == identity->tli
		   && header->std.xlp_pageaddr == expected_pageaddr
		   && header->std.xlp_thread_id == identity->thread_id
		   && header->std.xlp_cluster_flags == XLP_CLUSTER_FLAGS_RESERVED
		   && header->xlp_sysid == system_identifier
		   && header->xlp_seg_size == (uint32)wal_segsz_bytes
		   && header->xlp_xlog_blcksz == XLOG_BLCKSZ;
}

bool
cluster_wal_retention_interval_segment_bounds(const ClusterWalRetentionInterval *interval,
											  int wal_segsz_bytes, XLogSegNo *out_first,
											  XLogSegNo *out_last)
{
	if (out_first == NULL || out_last == NULL)
		return false;
	*out_first = 0;
	*out_last = 0;
	if (interval == NULL || !IsValidWalSegSize(wal_segsz_bytes) || interval->thread_id == 0
		|| interval->thread_id > CLUSTER_WAL_RETENTION_MAX_THREADS || interval->reserved_zero != 0
		|| interval->tli == 0 || interval->start_lsn == InvalidXLogRecPtr
		|| interval->end_lsn <= interval->start_lsn)
		return false;
	*out_first = interval->start_lsn / (uint64)wal_segsz_bytes;
	*out_last = (interval->end_lsn - 1) / (uint64)wal_segsz_bytes;
	return true;
}

bool
cluster_wal_retention_interval_intersects_file(const ClusterWalRetentionInterval *interval,
											   const ClusterWalFileIdentity *identity,
											   int wal_segsz_bytes)
{
	XLogSegNo first;
	XLogSegNo last;

	if (!cluster_wal_file_identity_valid(identity, wal_segsz_bytes)
		|| !cluster_wal_retention_interval_segment_bounds(interval, wal_segsz_bytes, &first, &last))
		return false;
	return interval->thread_id == identity->thread_id && interval->tli == identity->tli
		   && identity->segno >= first && identity->segno <= last;
}

bool
cluster_wal_retention_resid_encode(uint16 thread_id, ClusterResId *out_resid)
{
	if (out_resid == NULL)
		return false;
	memset(out_resid, 0, sizeof(*out_resid));
	if (thread_id == 0 || thread_id > CLUSTER_WAL_RETENTION_MAX_THREADS)
		return false;
	out_resid->field1 = thread_id;
	out_resid->type = CLUSTER_WAL_RETENTION_RESID_TYPE;
	out_resid->lockmethodid = DEFAULT_LOCKMETHOD;
	return true;
}

/*
 * WALR is outside the public PG locktag domain, but a NEED_PG_NATIVE_LOCK
 * result still requires the local leg of the existing seven-step contract.
 * Reserve one otherwise-unused USERLOCK namespace for that process-local
 * conflict.  The cross-node identity remains the frozen 0xFA ClusterResId;
 * this tag is never serialized or used as GES authority.
 */
static void
walr_native_locktag_init(uint16 thread_id, LOCKTAG *tag)
{
	memset(tag, 0, sizeof(*tag));
	tag->locktag_field1 = CLUSTER_WALR_NATIVE_TAG_MAGIC;
	tag->locktag_field2 = thread_id;
	tag->locktag_field3 = CLUSTER_WAL_RETENTION_RESID_TYPE;
	tag->locktag_type = LOCKTAG_USERLOCK;
	tag->locktag_lockmethodid = DEFAULT_LOCKMETHOD;
}

static bool
walr_request_has_native_lock(const ClusterLockAcquireRequest *request)
{
	return request->locktag.locktag_field1 == CLUSTER_WALR_NATIVE_TAG_MAGIC
		   && request->locktag.locktag_field2 == request->resid.field1
		   && request->locktag.locktag_field3 == CLUSTER_WAL_RETENTION_RESID_TYPE
		   && request->locktag.locktag_field4 == 0
		   && request->locktag.locktag_type == LOCKTAG_USERLOCK
		   && request->locktag.locktag_lockmethodid == DEFAULT_LOCKMETHOD;
}

static void
walr_native_lock_release_or_fatal(const ClusterLockAcquireRequest *request)
{
	if (walr_request_has_native_lock(request)
		&& !LockRelease(&request->locktag, request->lockmode, request->sessionLock))
		elog(FATAL, "could not release WALR PG-native lock");
}

/* Complete the PG-native leg before promoting a WALR reservation to a GES
 * holder.  A native refusal cancels the reservation and can never be recorded
 * as a coordinated grant. */
static ClusterLockAcquireResult
walr_request_finish_native(ClusterLockAcquireRequest *request, void *argument)
{
	ClusterLockAcquireResult result;
	LockAcquireResult native_result;
	volatile bool *native_held = argument;

	walr_native_locktag_init((uint16)request->resid.field1, &request->locktag);
	native_result = LockAcquire(&request->locktag, request->lockmode, request->sessionLock,
								request->dontwait);
	if (native_result != LOCKACQUIRE_OK) {
		if (native_result == LOCKACQUIRE_ALREADY_CLEAR || native_result == LOCKACQUIRE_ALREADY_HELD)
			walr_native_lock_release_or_fatal(request);
		(void)cluster_lock_acquire_s7_cleanup(request);
		return CLUSTER_LOCK_ACQUIRE_NOT_AVAIL;
	}
	*native_held = true;
	result = cluster_lock_acquire_s5_promote(request);
	if (result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED && result != CLUSTER_LOCK_ACQUIRE_OK_CONVERTED) {
		walr_native_lock_release_or_fatal(request);
		*native_held = false;
	}
	return result;
}

/* Only the cold Startup caller supplies an absolute monotonic deadline.
 * Zero is its complete first attempt; ordinary cleanup still uses timeout 0. */
static int
walr_deadline_budget(uint64 deadline_ns, int ceiling_ms)
{
	struct timespec now;
	uint64 ns;

	if (deadline_ns == 0)
		return ceiling_ms;
	if (clock_gettime(CLOCK_MONOTONIC, &now) != 0 || now.tv_sec < 0 || now.tv_nsec < 0
		|| now.tv_nsec >= NS_PER_S || (uint64)now.tv_sec > (UINT64_MAX - NS_PER_S) / NS_PER_S)
		return 0;
	ns = (uint64)now.tv_sec * NS_PER_S + (uint64)now.tv_nsec;
	if (ns >= deadline_ns)
		return 0;
	return (int)Min((uint64)ceiling_ms, (deadline_ns - ns) / NS_PER_MS);
}

static ClusterLockAcquireResult
walr_request_acquire(ClusterLockAcquireRequest *request, uint64 deadline_ns)
{
	ClusterLockAcquireResult result;
	volatile bool native_held = false;
	ClusterLockAcquireRequest native = *request;

	if (cluster_shared_config) {
		/* NOWAIT forbids queueing on a conflicting lock, not waiting for its
		 * remote reply. Use the existing GES exchange budget, which the same
		 * stable owner also needs to observe its exact RETIRE acknowledgement. */
		request->timeout_ms = 0;
		if (deadline_ns != 0) {
			int ceiling
				= cluster_ges_request_timeout_ms > 0 ? cluster_ges_request_timeout_ms : 600000;

			request->timeout_ms = walr_deadline_budget(deadline_ns, ceiling);
			if (request->timeout_ms <= 0) {
				request->timeout_ms = 0;
				return CLUSTER_LOCK_ACQUIRE_FAIL_TIMEOUT;
			}
		}
		walr_native_locktag_init((uint16)native.resid.field1, &native.locktag);
		PG_TRY();
		{
			result = cluster_lock_owner_request_acquire(request, walr_request_finish_native,
														(void *)&native_held);
		}
		PG_CATCH();
		{
			request->timeout_ms = 0;
			if (native_held)
				walr_native_lock_release_or_fatal(&native);
			PG_RE_THROW();
		}
		PG_END_TRY();
		request->timeout_ms = 0;
		/* S5 can succeed before its publication cut changes. The stable
		 * request owns remote cleanup; no unreturned guard owns native work. */
		if (native_held && result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED
			&& result != CLUSTER_LOCK_ACQUIRE_OK_CONVERTED)
			walr_native_lock_release_or_fatal(request);
		return result;
	}
	result = cluster_lock_acquire_seven_step(request);
	if (result == CLUSTER_LOCK_ACQUIRE_NEED_PG_NATIVE_LOCK)
		result = walr_request_finish_native(request, (void *)&native_held);
	return result;
}

static ClusterLockAcquireResult
walr_request_acquire_actual(ClusterLockAcquireRequest *request)
{
	return walr_request_acquire(request, 0);
}

static ClusterLockAcquireResult
walr_convert_finish_native(ClusterLockAcquireRequest *request, void *argument)
{
	LockAcquireResult native_result;
	volatile bool *native_held = argument;

	walr_native_locktag_init((uint16)request->resid.field1, &request->locktag);
	native_result = LockAcquire(&request->locktag, request->lockmode, request->sessionLock,
								request->dontwait);
	if (native_result != LOCKACQUIRE_OK && native_result != LOCKACQUIRE_ALREADY_HELD) {
		if (native_result == LOCKACQUIRE_ALREADY_CLEAR)
			walr_native_lock_release_or_fatal(request);
		return CLUSTER_LOCK_ACQUIRE_NOT_AVAIL;
	}
	*native_held = true;
	return cluster_lock_acquire_s5_promote(request);
}

/* Convert one existing WALR holder without creating a second GES holder.
 * PRE2 registers a fresh S->X identity before dispatch; X->S retains the
 * confirmed identity and fences queued old-mode frames before dispatch. */
static ClusterLockAcquireResult
walr_request_convert_actual(ClusterLockAcquireRequest *request, uint64 preserve_request_id,
							bool *out_cleanup_required)
{
	ClusterLockAcquireResult result;
	volatile bool native_held = false;
	ClusterLockAcquireRequest native = *request;

	if (out_cleanup_required != NULL)
		*out_cleanup_required = false;
	if (cluster_shared_config) {
		/* A manual NOWAIT conversion must not restore the old 1ms exchange
		 * budget after the shared owner has already acquired its original S. */
		request->timeout_ms = 0;
		walr_native_locktag_init((uint16)native.resid.field1, &native.locktag);
		PG_TRY();
		{
			result = cluster_lock_owner_request_convert(
				request, preserve_request_id, walr_convert_finish_native, (void *)&native_held);
		}
		PG_CATCH();
		{
			if (native_held)
				walr_native_lock_release_or_fatal(&native);
			PG_RE_THROW();
		}
		PG_END_TRY();
		/* The stable owner keeps remote cleanup. No failed conversion
		 * transfers an untracked extra native ref into the caller's guard. */
		if (native_held && result != CLUSTER_LOCK_ACQUIRE_OK_CONVERTED)
			walr_native_lock_release_or_fatal(&native);
		return result;
	}
	result = cluster_lock_acquire_seven_step(request);
	if (result != CLUSTER_LOCK_ACQUIRE_NEED_PG_NATIVE_LOCK)
		return result;
	if (preserve_request_id != 0) {
		request->request_id = preserve_request_id;
		request->holder.request_id = preserve_request_id;
	}
	result = walr_convert_finish_native(request, (void *)&native_held);
	if (!native_held)
		return result;
	if (result != CLUSTER_LOCK_ACQUIRE_OK_CONVERTED) {
		if (request->lockmode == ExclusiveLock && result != CLUSTER_LOCK_ACQUIRE_NOT_AVAIL) {
			if (out_cleanup_required != NULL)
				*out_cleanup_required = true;
		} else
			walr_native_lock_release_or_fatal(request);
	}
	return result;
}

/* S6 confirmation and the matching local USERLOCK release are one recorded
 * WALR release.  On S6 uncertainty the local leg remains held for cleanup. */
static ClusterLockAcquireResult
walr_request_release_actual(const ClusterLockAcquireRequest *request)
{
	ClusterLockAcquireResult result;

	result = cluster_shared_config ? cluster_lock_owner_request_release(request)
								   : cluster_lock_acquire_s6_release(request);
	if (result == CLUSTER_LOCK_ACQUIRE_OK_GRANTED)
		walr_native_lock_release_or_fatal(request);
	return result;
}

static bool
root_token_matches_identity(const ClusterControlRootReadToken *token,
							const ClusterRecoveryDutyKey *duty)
{
	uint32 required_flags
		= CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID;

	return token != NULL && duty != NULL && token->origin_thread_id == duty->origin_thread_id
		   && token->root_lineage_seq == duty->root_lineage_seq
		   && memcmp(token->authority_uuid, duty->authority_uuid, sizeof(token->authority_uuid))
				  == 0
		   && token->source != 0 && token->lifecycle >= CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
		   && token->lifecycle <= CLUSTER_CONTROL_ROOT_LIFECYCLE_RETIRED && token->reserved20 == 0
		   && token->reserved32 == 0 && token->file_txn_seq != 0 && token->root_publish_seq != 0
		   && (token->root_flags & required_flags) == required_flags
		   && (token->root_flags & ~CLUSTER_CONTROL_ROOT_FLAGS_V1) == 0;
}

static bool
root_token_matches_recovery_duty(const ClusterControlRootReadToken *token,
								 const ClusterRecoveryDutyKey *duty)
{
	uint32 required_flags
		= CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID;

	return root_token_matches_identity(token, duty)
		   && token->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
		   && (token->root_flags & required_flags) == required_flags;
}

static bool
pin_request_valid(const ClusterWalRetentionPinThreadRequest *request, int wal_segsz_bytes,
				  Size *total_bytes)
{
	uint32 i;
	Size interval_bytes;
	const ClusterControlPendingToken zero_pending = { 0 };
	const ClusterControlRootReadToken zero_root = { 0 };

	if (request == NULL
		|| !cluster_recovery_duty_key_valid_for_claim(&request->duty, cluster_shared_config)
		|| request->formation == NULL || request->needs == NULL || request->admissions == NULL
		|| request->nintervals > MaxAllocSize / sizeof(*request->intervals))
		return false;
	if (request->pending.generation != 0)
		return cluster_shared_config && request->intervals == NULL && request->nintervals == 0
			   && memcmp(&request->root_read, &zero_root, sizeof(zero_root)) == 0
			   && cluster_control_pending_token_matches(&request->pending, &request->duty);
	if (request->intervals == NULL || request->nintervals == 0
		|| memcmp(&request->pending, &zero_pending, sizeof(zero_pending)) != 0
		|| !root_token_matches_recovery_duty(&request->root_read, &request->duty))
		return false;
	interval_bytes = (Size)request->nintervals * sizeof(*request->intervals);
	if (*total_bytes > MaxAllocSize - interval_bytes)
		return false;
	*total_bytes += interval_bytes;

	for (i = 0; i < request->nintervals; i++) {
		const ClusterWalRetentionInterval *interval = &request->intervals[i];
		XLogSegNo first;
		XLogSegNo last;

		if (interval->thread_id != request->duty.origin_thread_id
			|| !cluster_wal_retention_interval_segment_bounds(interval, wal_segsz_bytes, &first,
															  &last))
			return false;
		if (i > 0) {
			const ClusterWalRetentionInterval *previous = &request->intervals[i - 1];

			if (previous->tli > interval->tli
				|| (previous->tli == interval->tli && previous->end_lsn >= interval->start_lsn))
				return false;
		}
	}
	return true;
}

static bool
pin_valid(const ClusterWalRetentionPin *pin)
{
	return pin != NULL && pin == active_pin && pin->magic == CLUSTER_WAL_PIN_MAGIC
		   && pin->generation != 0
		   && pin->owner_pid == MyProcPid && pin->owner == CurrentResourceOwner && pin->nthreads > 0
		   && pin->nthreads <= CLUSTER_WAL_RETENTION_MAX_THREADS && pin->threads != NULL
		   && pin->nreaders <= CLUSTER_WAL_RETENTION_MAX_THREADS - pin->nthreads
		   && (pin->nreaders == 0 || pin->readers != NULL)
		   && pin->state >= CLUSTER_WAL_PIN_STATE_ACQUIRED_UNBOUND
		   && pin->state <= CLUSTER_WAL_PIN_STATE_SEALED;
}

static void
pin_free(ClusterWalRetentionPin *pin)
{
	uint16 i;

	if (pin == NULL)
		return;
	if (pin->threads != NULL) {
		for (i = 0; i < pin->nthreads; i++)
			if (pin->threads[i].intervals != NULL)
				pfree(pin->threads[i].intervals);
		pfree(pin->threads);
	}
	if (pin->readers != NULL)
		pfree(pin->readers);
	explicit_bzero(pin, sizeof(*pin));
	pfree(pin);
}

/* Both arrays are disjoint. Only threads[] has recovery duties/IR. */
static ClusterWalPinLock *
pin_walr_for_thread(ClusterWalRetentionPin *pin, uint16 thread_id)
{
	for (uint16 i = 0; i < pin->nthreads; i++)
		if (pin->threads[i].duty.origin_thread_id == thread_id)
			return &pin->threads[i].walr;
	for (uint16 i = 0; i < pin->nreaders; i++)
		if (pin->readers[i].request.resid.field1 == thread_id)
			return &pin->readers[i];
	return NULL;
}

static ClusterWalrReleaseResult
pin_release_locks(ClusterWalRetentionPin *pin)
{
	bool unconfirmed = false;

	/* Reverse the complete physical union, including partial acquisition. */
	for (uint16 tid = CLUSTER_WAL_RETENTION_MAX_THREADS; tid > 0; tid--) {
		ClusterWalPinLock *walr = pin_walr_for_thread(pin, tid);
		ClusterLockAcquireResult result;

		if (walr == NULL || (!walr->held && !walr->release_uncertain))
			continue;
		result = walr_request_release_actual(&walr->request);
		if (result == CLUSTER_LOCK_ACQUIRE_OK_GRANTED) {
			walr->held = false;
			walr->release_uncertain = false;
		} else {
			walr->held = true;
			walr->release_uncertain = true;
			unconfirmed = true;
		}
	}
	return unconfirmed ? CLUSTER_WALR_RELEASE_UNCONFIRMED : CLUSTER_WALR_RELEASE_CONFIRMED;
}

static ClusterWalPinResult
pin_fail_after_locks(ClusterWalRetentionPin *pin, ClusterWalPinResult result,
					 ClusterWalRetentionPin **out_pin)
{
	if (pin_release_locks(pin) == CLUSTER_WALR_RELEASE_UNCONFIRMED) {
		pin->poisoned = true;
		*out_pin = pin;
		return CLUSTER_WAL_PIN_RELEASE_UNCERTAIN;
	}
	active_pin = NULL;
	pin_free(pin);
	return result;
}

/* A held flag owns cleanup; only a current logical owner protects WAL. A
 * pin temporarily upgraded by its exact reuse guard is protected by that X,
 * never by an unrelated X or by a copied pre-rebuild S identity. */
static bool
walr_request_current(const ClusterLockAcquireRequest *request)
{
	return !cluster_shared_config || cluster_lock_owner_request_usable(request);
}

static bool
pin_readers_current(ClusterWalRetentionPin *pin)
{
	for (uint16 i = 0; i < pin->nreaders; i++) {
		const ClusterWalPinLock *walr = &pin->readers[i];

		if (!walr->held || walr->release_uncertain || !walr_request_current(&walr->request)) {
			pin->poisoned = true;
			return false;
		}
	}
	return true;
}

static const ClusterWalRootPublishGuard *
root_publish_member(const ClusterWalRootPublishGuard *guard, uint16 thread_id)
{
	if (guard == NULL)
		return NULL;
	if (guard->nmembers == 0)
		return guard->thread_id == thread_id ? guard : NULL;
	for (uint16 i = 0; i < guard->nmembers; i++)
		if (guard->members[i].thread_id == thread_id)
			return &guard->members[i];
	return NULL;
}

static bool
pin_thread_walr_current(const ClusterWalRetentionPin *pin, const ClusterWalPinThread *thread)
{
	const ClusterWalReuseActionGuard *guard = active_reuse_guard;
	const ClusterWalRootPublishGuard *publisher =
		root_publish_member(active_root_publish_guard, thread->duty.origin_thread_id);

	if (!thread->walr.held || thread->walr.release_uncertain)
		return false;
	if (walr_request_current(&thread->walr.request))
		return true;
	if (thread->pending.generation != 0)
		return false;
	if (publisher != NULL && publisher->pin == pin && publisher->borrowed_from_pin
		&& publisher->converted_from_pin && publisher->thread_id == thread->duty.origin_thread_id
		&& publisher->walr.held && !publisher->walr.release_uncertain
		&& publisher->walr.request.lockmode == ExclusiveLock
		&& publisher->walr.request.control_owner_id != 0
		&& publisher->walr.request.control_owner_id == thread->walr.request.control_owner_id
		&& memcmp(&publisher->root_read, &thread->root_read, sizeof(thread->root_read)) == 0
		&& memcmp(&publisher->walr.request.resid, &thread->walr.request.resid,
				  sizeof(thread->walr.request.resid))
			   == 0
		&& walr_request_current(&publisher->walr.request))
		return true;
	return guard != NULL && guard->pin_or_null == pin && guard->serial_or_null == thread->serial
		   && guard->walr.converted_from_pin && guard->walr.held && guard->walr.coordinated
		   && !guard->walr.release_uncertain && guard->walr.mode == ExclusiveLock
		   && guard->walr.acquire_request.control_owner_id != 0
		   && guard->walr.acquire_request.control_owner_id == thread->walr.request.control_owner_id
		   && memcmp(&guard->duty, &thread->duty, sizeof(thread->duty)) == 0
		   && memcmp(&guard->root_read, &thread->root_read, sizeof(thread->root_read)) == 0
		   && memcmp(&guard->walr.resid, &thread->walr.request.resid, sizeof(guard->walr.resid))
				  == 0
		   && walr_request_current(&guard->walr.acquire_request);
}

/* Process-local input copies only: neither a pin nor cleanup receipt grants
 * permission to enter IR or accept a different ROOT cut. */
typedef struct ClusterWalPinStartupCfWait {
	PGPROC *proc;
	Latch *latch;
	ResourceOwner owner;
	ClusterWalRetentionPin *pin;
	ClusterWalRetentionPin saved;
	char *inputs;
	int pid, node;
	uint64 epoch, generation, boot, system_identifier;
	bool recovery;
} ClusterWalPinStartupCfWait;

static void
pin_startup_cf_capture(ClusterWalPinStartupCfWait *original, ClusterWalRetentionPin *pin)
{
	Size bytes
		= (Size)pin->nthreads * sizeof(*pin->threads) + (Size)pin->nreaders * sizeof(*pin->readers);
	char *next;

	memset(original, 0, sizeof(*original));
	original->proc = MyProc;
	original->latch = MyLatch;
	original->owner = CurrentResourceOwner;
	original->pin = pin;
	memcpy(&original->saved, pin, sizeof(*pin));
	original->pid = MyProcPid;
	original->node = cluster_node_id;
	original->epoch = cluster_epoch_get_current();
	original->generation = cluster_grd_redeclare_generation();
	original->boot = cluster_qvotec_get_self_incarnation();
	original->system_identifier = GetSystemIdentifier();
	original->recovery = InRecovery;
	for (uint16 i = 0; i < pin->nthreads; i++) {
		const ClusterWalPinThread *thread = &pin->threads[i];

		if ((thread->nintervals != 0 && thread->intervals == NULL)
			|| thread->nintervals > (MaxAllocSize - bytes) / sizeof(*thread->intervals))
			return;
		bytes += (Size)thread->nintervals * sizeof(*thread->intervals);
	}
	original->inputs = palloc(bytes);
	next = original->inputs;
	bytes = (Size)pin->nthreads * sizeof(*pin->threads);
	memcpy(next, pin->threads, bytes);
	next += bytes;
	bytes = (Size)pin->nreaders * sizeof(*pin->readers);
	if (bytes != 0)
		memcpy(next, pin->readers, bytes);
	next += bytes;
	for (uint16 i = 0; i < pin->nthreads; i++) {
		bytes = (Size)pin->threads[i].nintervals * sizeof(*pin->threads[i].intervals);
		if (bytes != 0)
			memcpy(next, pin->threads[i].intervals, bytes);
		next += bytes;
	}
}

static void
pin_startup_cf_free(ClusterWalPinStartupCfWait *original)
{
	if (original->inputs != NULL)
		pfree(original->inputs);
}

static bool
pin_startup_cf_current(const ClusterWalPinStartupCfWait *original)
{
	ClusterWalRetentionPin *pin = original->pin;
	const char *next = original->inputs;
	Size bytes;

	if (next == NULL || original->proc == NULL || original->latch == NULL || original->owner == NULL
		|| MyProc != original->proc || MyLatch != original->latch || MyProcPid != original->pid
		|| CurrentResourceOwner != original->owner || MyBackendType != B_STARTUP
		|| !AmStartupProcess() || ShutdownRequestPending || CritSectionCount != 0
		|| LWLockHeldByMe(ControlFileLock) || !cluster_enabled || !cluster_shared_config
		|| !cluster_controlfile_shared_authority || cluster_node_id != original->node
		|| original->epoch == 0 || original->generation == 0 || original->boot == 0
		|| original->system_identifier == 0 || GetSystemIdentifier() != original->system_identifier
		|| InRecovery != original->recovery || cluster_epoch_get_current() != original->epoch
		|| cluster_grd_redeclare_generation() != original->generation
		|| cluster_qvotec_get_self_incarnation() != original->boot
		|| !cluster_recovery_transport_components_current() || !pin_valid(pin)
		|| memcmp(pin, &original->saved, sizeof(*pin)) != 0 || pin->poisoned
		|| pin->state != CLUSTER_WAL_PIN_STATE_ACQUIRED_UNBOUND || pin->serial_set != NULL
		|| active_root_publish_guard != NULL || active_reuse_guard != NULL)
		return false;
	bytes = (Size)pin->nthreads * sizeof(*pin->threads);
	if (memcmp(next, pin->threads, bytes) != 0)
		return false;
	next += bytes;
	bytes = (Size)pin->nreaders * sizeof(*pin->readers);
	if (bytes != 0 && memcmp(next, pin->readers, bytes) != 0)
		return false;
	next += bytes;
	if (!pin_readers_current(pin))
		return false;
	for (uint16 i = 0; i < pin->nthreads; i++) {
		const ClusterWalPinThread *thread = &pin->threads[i];
		PgracExternalFenceDenyReason reason = PGRAC_EXTERNAL_FENCE_DENY_NONE;

		bytes = (Size)thread->nintervals * sizeof(*thread->intervals);
		if ((bytes != 0 && memcmp(next, thread->intervals, bytes) != 0) || thread->serial != NULL
			|| thread->walr.request.lockmode != ShareLock || !pin_thread_walr_current(pin, thread)
			|| cluster_formation_witness_revalidate_nowait(thread->formation)
				   != CLUSTER_FORMATION_WITNESS_READY
			|| !cluster_external_fence_need_set_revalidate_nowait(thread->needs, thread->formation,
																  &reason)
			|| !cluster_external_fence_revalidate_set_nowait(thread->admissions, thread->needs,
															 thread->formation, &reason))
			return false;
		next += bytes;
	}
	return true;
}

static bool
pin_startup_cf_wait(const ClusterWalPinStartupCfWait *original,
					const ClusterCfAttemptObservation *attempt, const uint64 *deadline_ns)
{
	ClusterCfRetirementSnapshot retiring;
	bool empty = attempt->owner_state_at_return == CLUSTER_LOCK_OWNER_EMPTY;
	bool empty_waited = false;
	const char *reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";

	if (!pin_startup_cf_current(original) || cluster_cf_held(ExclusiveLock))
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
		int wait_ms;

		HandleStartupProcInterrupts();
		CHECK_FOR_INTERRUPTS();
		reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";
		if (!pin_startup_cf_current(original))
			goto refuse;
		if (deadline_ns != NULL && *deadline_ns == 0) {
			reason = "ZERO_WAIT_MODE";
			goto refuse;
		}
		reason = "MERGE_DEADLINE_EXPIRED_OR_CLOCK_UNAVAILABLE";
		wait_ms = deadline_ns == NULL ? 20 : walr_deadline_budget(*deadline_ns, 100);
		if (wait_ms <= 0)
			goto refuse;
		ResetLatch(MyLatch);
		held = cluster_cf_held(ShareLock);
		if (!held && !cluster_cf_held(ExclusiveLock)) {
			if (!empty && cluster_cf_release_completed(ShareLock, retiring.cookie))
				return true;
			if (empty) {
				if (empty_waited)
					return true;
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
			reason = "MERGE_DEADLINE_EXPIRED_OR_CLOCK_UNAVAILABLE";
			wait_ms = deadline_ns == NULL ? 20 : walr_deadline_budget(*deadline_ns, 100);
			if (wait_ms <= 0)
				goto refuse;
			(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, wait_ms,
							WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
		}
	}
refuse:
	/* Return through the original pin unwind; never bypass WALR cleanup. */
	ereport(LOG, (errmsg("startup retention pin cannot continue its control-file wait"),
				  errdetail("PGRAC_FAMILY=STARTUP_CONTROL consumer=unbound_pin reason=%s "
							"cookie=" UINT64_FORMAT " request=" UINT64_FORMAT,
							reason, attempt->control_owner_id, attempt->request_id)));
	return false;
}

static ClusterWalPinResult
pin_current_after_grants(ClusterWalRetentionPin *pin, const uint64 *deadline_ns)
{
	uint16 i;
	ClusterWalPinStartupCfWait original;
	bool startup = cluster_shared_config && MyBackendType == B_STARTUP && AmStartupProcess();
	bool waited = false;

	if (!pin_readers_current(pin))
		return CLUSTER_WAL_PIN_STALE;
	if (startup)
		pin_startup_cf_capture(&original, pin);
	for (i = 0; i < pin->nthreads; i++) {
		ClusterWalPinThread *thread = &pin->threads[i];
		ClusterControlRootSnapshot snapshot;
		ClusterControlRootResult result;
		PgracExternalFenceDenyReason reason = PGRAC_EXTERNAL_FENCE_DENY_NONE;
		bool root_current;
		for (;;) {
			ClusterCfAttemptObservation attempt;
			uint64 before = startup ? cluster_cf_attempt_sequence() : 0;

			if (deadline_ns != NULL && *deadline_ns != 0
				&& walr_deadline_budget(*deadline_ns, 100) <= 0)
				goto stale;

			if (thread->pending.generation != 0) {
				ClusterControlRecoverySubject subject;
				result = cluster_control_root_read_recovery_subject(thread->duty.origin_thread_id,
																	&thread->duty, &subject);
				root_current
					= result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
					  && subject.kind == CLUSTER_CONTROL_RECOVERY_PENDING_INITIALIZER
					  && memcmp(&subject.duty, &thread->duty, sizeof(thread->duty)) == 0
					  && memcmp(&subject.pending, &thread->pending, sizeof(thread->pending)) == 0;
			} else {
				if (deadline_ns != NULL) {
					ClusterControlRootReadToken fresh;

					result = cluster_control_root_v3_read_canonical_deadline_v1(
						thread->duty.origin_thread_id, &thread->duty, &snapshot, &fresh,
						*deadline_ns);
					if (control_root_read_ready(result)
						&& memcmp(&fresh, &thread->root_read, sizeof(fresh)) != 0)
						result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
				} else
					result = cluster_control_root_revalidate(&thread->root_read, &thread->duty,
															 &snapshot);
				root_current
					= control_root_read_ready(result)
					  && memcmp(&snapshot.identity, &thread->duty, sizeof(thread->duty)) == 0
					  && snapshot.lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
					  && snapshot.root_flags == thread->root_read.root_flags;
			}
			/* A canonical acquire may yield. Do not accept provisional output
			 * under a different pin, actor or original input binding. */
			if (deadline_ns != NULL && *deadline_ns != 0
				&& walr_deadline_budget(*deadline_ns, 100) <= 0) {
				ereport(LOG, (errmsg("startup retention pin exhausted its original merge deadline"),
							  errdetail("PGRAC_FAMILY=STARTUP_CONTROL consumer=unbound_pin "
										"reason=MERGE_DEADLINE_EXPIRED_OR_CLOCK_UNAVAILABLE")));
				goto stale;
			}
			if (waited && !pin_startup_cf_current(&original)) {
				ereport(LOG, (errmsg("startup retention pin input changed after control-file wait"),
							  errdetail("PGRAC_FAMILY=STARTUP_CONTROL consumer=unbound_pin "
										"reason=CONTEXT_CHANGED_AFTER_READ")));
				goto stale;
			}
			if (result != CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE || !startup
				|| !cluster_cf_last_attempt_since(before, &attempt)
				|| !cluster_cf_attempt_wait_slice(&attempt) || attempt.mode != ShareLock)
				break;
			if (!pin_startup_cf_wait(&original, &attempt, deadline_ns))
				goto stale;
			waited = true;
		}

		if (waited && !root_current)
			ereport(LOG, (errmsg("startup retention pin rejected its original ROOT input"),
						  errdetail("PGRAC_FAMILY=STARTUP_CONTROL consumer=unbound_pin "
									"reason=ROOT_OR_TOKEN_REFUSED result=%d thread=%u",
									(int)result, (unsigned)thread->duty.origin_thread_id)));

		if (!root_current || !pin_thread_walr_current(pin, thread)
			|| cluster_formation_witness_revalidate_nowait(thread->formation)
				   != CLUSTER_FORMATION_WITNESS_READY
			|| !cluster_external_fence_need_set_revalidate_nowait(thread->needs, thread->formation,
																  &reason)
			|| !cluster_external_fence_revalidate_set_nowait(thread->admissions, thread->needs,
															 thread->formation, &reason))
			goto stale;
	}
	if (startup)
		pin_startup_cf_free(&original);
	return CLUSTER_WAL_PIN_OK;
stale:
	if (startup)
		pin_startup_cf_free(&original);
	return CLUSTER_WAL_PIN_STALE;
}

static bool walr_share_request_init(uint16 thread_id, ClusterLockAcquireRequest *request);

static ClusterWalPinResult
pin_acquire_inputs(const ClusterWalRetentionPinThreadRequest *requests, uint16 nthreads,
				   const uint16 *input_threads, uint16 ninput_threads,
				   ClusterWalRetentionPin **out_pin, const uint64 *deadline_ns)
{
	ClusterWalRetentionPin *pin;
	Size total_bytes;
	uint16 i;
	uint16 nreaders = 0;

	if (out_pin == NULL || *out_pin != NULL || requests == NULL || CurrentResourceOwner == NULL
		|| nthreads == 0 || nthreads > CLUSTER_WAL_RETENTION_MAX_THREADS
		|| ninput_threads > CLUSTER_WAL_RETENTION_MAX_THREADS
		|| (ninput_threads != 0 && input_threads == NULL))
		return CLUSTER_WAL_PIN_INVALID;
	if (active_pin != NULL || active_read_pin != NULL || recovery_pin_generation == UINT64_MAX)
		return CLUSTER_WAL_PIN_CAPACITY;
	total_bytes = sizeof(*pin);
	if (nthreads > (MaxAllocSize - total_bytes) / sizeof(ClusterWalPinThread))
		return CLUSTER_WAL_PIN_INVALID;
	total_bytes += (Size)nthreads * sizeof(ClusterWalPinThread);
	for (i = 0; i < ninput_threads; i++)
		if (input_threads[i] == 0 || input_threads[i] > CLUSTER_WAL_RETENTION_MAX_THREADS
			|| (i > 0 && input_threads[i - 1] >= input_threads[i]))
			return CLUSTER_WAL_PIN_INVALID;
	for (i = 0; i < nthreads; i++) {
		bool found = ninput_threads == 0;

		if (!pin_request_valid(&requests[i], wal_segment_size, &total_bytes)
			|| (deadline_ns != NULL && requests[i].pending.generation != 0)
			|| (i > 0
				&& requests[i - 1].duty.origin_thread_id >= requests[i].duty.origin_thread_id))
			return CLUSTER_WAL_PIN_INVALID;
		for (uint16 j = 0; j < ninput_threads; j++)
			if (input_threads[j] == requests[i].duty.origin_thread_id)
				found = true;
		if (!found)
			return CLUSTER_WAL_PIN_INVALID;
	}
	if (ninput_threads != 0)
		nreaders = ninput_threads - nthreads;
	if (nreaders > (MaxAllocSize - total_bytes) / sizeof(ClusterWalPinLock))
		return CLUSTER_WAL_PIN_INVALID;
	walr_resource_ensure_callback();

	pin = palloc0(sizeof(*pin));
	pin->threads = palloc0((Size)nthreads * sizeof(*pin->threads));
	pin->magic = CLUSTER_WAL_PIN_MAGIC;
	pin->generation = ++recovery_pin_generation;
	pin->owner_pid = MyProcPid;
	pin->owner = CurrentResourceOwner;
	pin->nthreads = nthreads;
	pin->state = CLUSTER_WAL_PIN_STATE_ACQUIRED_UNBOUND;
	if (nreaders != 0)
		pin->readers = palloc0((Size)nreaders * sizeof(*pin->readers));
	for (i = 0; i < nthreads; i++) {
		ClusterWalPinThread *thread = &pin->threads[i];
		Size bytes = (Size)requests[i].nintervals * sizeof(*thread->intervals);

		if (bytes != 0) {
			thread->intervals = palloc0(bytes);
			memcpy(thread->intervals, requests[i].intervals, bytes);
		}
		thread->nintervals = requests[i].nintervals;
		thread->duty = requests[i].duty;
		thread->root_read = requests[i].root_read;
		thread->original_root_read = thread->root_read;
		thread->pending = requests[i].pending;
		thread->formation = requests[i].formation;
		thread->needs = requests[i].needs;
		thread->admissions = requests[i].admissions;
		walr_share_request_init(thread->duty.origin_thread_id, &thread->walr.request);
	}
	for (i = 0; i < ninput_threads; i++)
		if (pin_walr_for_thread(pin, input_threads[i]) == NULL) {
			walr_share_request_init(input_threads[i], &pin->readers[pin->nreaders].request);
			pin->nreaders++;
		}
	/* Register the complete owner before any actual grant, including ERROR. */
	active_pin = pin;
	for (uint16 tid = 1; tid <= CLUSTER_WAL_RETENTION_MAX_THREADS; tid++) {
		ClusterWalPinLock *walr = pin_walr_for_thread(pin, tid);
		ClusterLockAcquireResult result;

		if (walr == NULL)
			continue;
		result = deadline_ns != NULL ? walr_request_acquire(&walr->request, *deadline_ns)
									 : walr_request_acquire_actual(&walr->request);
		if (result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED)
			return pin_fail_after_locks(pin, CLUSTER_WAL_PIN_UNAVAILABLE, out_pin);
		walr->held = true;
	}
	if (pin_current_after_grants(pin, deadline_ns) != CLUSTER_WAL_PIN_OK)
		return pin_fail_after_locks(pin, CLUSTER_WAL_PIN_STALE, out_pin);
	*out_pin = pin;
	return CLUSTER_WAL_PIN_OK;
}

ClusterWalPinResult
cluster_wal_retention_pin_acquire(const ClusterWalRetentionPinThreadRequest *requests,
								  uint16 nthreads, ClusterWalRetentionPin **out_pin)
{
	return pin_acquire_inputs(requests, nthreads, NULL, 0, out_pin, NULL);
}

ClusterWalPinResult
cluster_wal_retention_pin_acquire_inputs_v1(
	const ClusterWalRetentionPinThreadRequest *requests, uint16 nthreads,
	const uint16 *input_threads, uint16 ninput_threads, ClusterWalRetentionPin **out_pin)
{
	if (input_threads == NULL || ninput_threads == 0)
		return CLUSTER_WAL_PIN_INVALID;
	return pin_acquire_inputs(requests, nthreads, input_threads, ninput_threads, out_pin, NULL);
}

ClusterWalPinResult
cluster_wal_retention_pin_acquire_deadline_v1(const ClusterWalRetentionPinThreadRequest *requests,
											  uint16 nthreads, const uint16 *input_threads,
											  uint16 ninput_threads,
											  ClusterWalRetentionPin **out_pin, uint64 deadline_ns)
{
	if (!cluster_shared_config || MyBackendType != B_STARTUP || !AmStartupProcess())
		return CLUSTER_WAL_PIN_INVALID;
	return pin_acquire_inputs(requests, nthreads, input_threads, ninput_threads, out_pin,
							  &deadline_ns);
}

static bool
serial_matches_thread(ClusterRecoverySerialGuard *serial, const ClusterWalPinThread *thread)
{
	return serial != NULL && serial->held && !serial->release_uncertain
		   && memcmp(&serial->duty, &thread->duty, sizeof(thread->duty)) == 0
		   && memcmp(&serial->root_read_token, &thread->root_read, sizeof(thread->root_read)) == 0
		   && memcmp(&serial->pending, &thread->pending, sizeof(thread->pending)) == 0
		   && serial->formation == thread->formation && serial->fence_need_set == thread->needs
		   && serial->fence_admission_set == thread->admissions
		   && (thread->pending.generation != 0
				   ? cluster_recovery_serial_initializer_revalidate(serial)
				   : cluster_recovery_serial_revalidate(serial))
				  == CLUSTER_RECOVERY_SERIAL_CURRENT;
}

static ClusterWalPinThread *
pin_find_thread(ClusterWalRetentionPin *pin, uint16 thread_id)
{
	uint16 i;

	if (!pin_valid(pin))
		return NULL;
	for (i = 0; i < pin->nthreads; i++)
		if (pin->threads[i].duty.origin_thread_id == thread_id)
			return &pin->threads[i];
	return NULL;
}

ClusterWalPinResult
cluster_wal_retention_pin_bind_one(ClusterWalRetentionPin *pin,
								   ClusterRecoverySerialGuard *held_serial)
{
	if (!pin_valid(pin))
		return CLUSTER_WAL_PIN_INVALID;
	if (pin->poisoned)
		return CLUSTER_WAL_PIN_RELEASE_UNCERTAIN;
	if (pin->state != CLUSTER_WAL_PIN_STATE_ACQUIRED_UNBOUND || pin->nthreads != 1)
		return CLUSTER_WAL_PIN_INVALID;
	if (!pin_readers_current(pin) || !pin_thread_walr_current(pin, &pin->threads[0])
		|| !serial_matches_thread(held_serial, &pin->threads[0]))
		return CLUSTER_WAL_PIN_STALE;
	pin->threads[0].serial = held_serial;
	pin->state = CLUSTER_WAL_PIN_STATE_BOUND_ONE;
	return CLUSTER_WAL_PIN_OK;
}

ClusterWalPinResult
cluster_wal_retention_pin_bind_set(ClusterWalRetentionPin *pin,
								   ClusterRecoverySerialGuardSet *held_set)
{
	uint16 i;

	if (!pin_valid(pin))
		return CLUSTER_WAL_PIN_INVALID;
	if (pin->poisoned)
		return CLUSTER_WAL_PIN_RELEASE_UNCERTAIN;
	if (pin->state != CLUSTER_WAL_PIN_STATE_ACQUIRED_UNBOUND || pin->nthreads <= 1
		|| held_set == NULL || held_set->count != pin->nthreads)
		return CLUSTER_WAL_PIN_INVALID;
	if (!pin_readers_current(pin))
		return CLUSTER_WAL_PIN_STALE;
	for (i = 0; i < pin->nthreads; i++)
		if (!pin_thread_walr_current(pin, &pin->threads[i])
			|| !serial_matches_thread(&held_set->guards[i], &pin->threads[i]))
			return CLUSTER_WAL_PIN_STALE;
	for (i = 0; i < pin->nthreads; i++)
		pin->threads[i].serial = &held_set->guards[i];
	pin->serial_set = held_set;
	pin->state = CLUSTER_WAL_PIN_STATE_BOUND_SET;
	return CLUSTER_WAL_PIN_OK;
}

static ClusterWalPinResult
pin_revalidate_bound(ClusterWalRetentionPin *pin)
{
	uint16 i;

	if (pin->state != CLUSTER_WAL_PIN_STATE_BOUND_ONE
		&& pin->state != CLUSTER_WAL_PIN_STATE_BOUND_SET)
		return CLUSTER_WAL_PIN_INVALID;
	if (!pin_readers_current(pin))
		return CLUSTER_WAL_PIN_STALE;
	for (i = 0; i < pin->nthreads; i++)
		if (!pin_thread_walr_current(pin, &pin->threads[i])
			|| !serial_matches_thread(pin->threads[i].serial, &pin->threads[i])) {
			pin->poisoned = true;
			return CLUSTER_WAL_PIN_STALE;
		}
	return CLUSTER_WAL_PIN_OK;
}

ClusterWalPinResult
cluster_wal_retention_pin_preflight_revalidate_wait_v1(ClusterWalRetentionPin *pin)
{
	ClusterWalPinResult result;

	if (!pin_valid(pin) || pin->state != CLUSTER_WAL_PIN_STATE_ACQUIRED_UNBOUND)
		return CLUSTER_WAL_PIN_INVALID;
	if (pin->poisoned)
		return CLUSTER_WAL_PIN_STALE;
	result = pin_current_after_grants(pin, NULL);
	if (result != CLUSTER_WAL_PIN_OK)
		pin->poisoned = true;
	return result;
}

ClusterWalPinResult
cluster_wal_retention_pin_preflight_deadline_v1(ClusterWalRetentionPin *pin, uint64 deadline_ns)
{
	ClusterWalPinResult result;

	if (!cluster_shared_config || MyBackendType != B_STARTUP || !AmStartupProcess()
		|| !pin_valid(pin) || pin->state != CLUSTER_WAL_PIN_STATE_ACQUIRED_UNBOUND)
		return CLUSTER_WAL_PIN_INVALID;
	if (pin->poisoned)
		return CLUSTER_WAL_PIN_STALE;
	for (uint16 i = 0; i < pin->nthreads; i++)
		if (pin->threads[i].pending.generation != 0)
			return CLUSTER_WAL_PIN_INVALID;
	result = pin_current_after_grants(pin, &deadline_ns);
	if (result != CLUSTER_WAL_PIN_OK)
		pin->poisoned = true;
	return result;
}

ClusterWalPinResult
cluster_wal_retention_pin_revalidate(ClusterWalRetentionPin *pin)
{
	if (!pin_valid(pin))
		return CLUSTER_WAL_PIN_INVALID;
	if (pin->poisoned)
		return CLUSTER_WAL_PIN_STALE;
	return pin_revalidate_bound(pin);
}

ClusterWalPinResult
cluster_wal_retention_pin_serial_suspended_current_v1(
	ClusterWalRetentionPin *pin, const ClusterRecoverySerialGuardSet *released_set)
{
	if (!pin_valid(pin) || released_set == NULL || released_set->count != 0
		|| (pin->state != CLUSTER_WAL_PIN_STATE_BOUND_ONE
			&& pin->state != CLUSTER_WAL_PIN_STATE_BOUND_SET)
		|| (pin->state == CLUSTER_WAL_PIN_STATE_BOUND_SET && pin->serial_set != released_set))
		return CLUSTER_WAL_PIN_INVALID;
	if (pin->poisoned)
		return CLUSTER_WAL_PIN_STALE;
	if (!pin_readers_current(pin))
		return CLUSTER_WAL_PIN_STALE;
	for (uint16 i = 0; i < pin->nthreads; i++) {
		const ClusterWalPinThread *thread = &pin->threads[i];
		PgracExternalFenceDenyReason reason = PGRAC_EXTERNAL_FENCE_DENY_NONE;

		if (thread->serial != &released_set->guards[i] || thread->serial->held
			|| thread->serial->release_uncertain || thread->pending.generation != 0
			|| thread->nintervals != 1 || !pin_thread_walr_current(pin, thread)
			|| cluster_formation_witness_revalidate_nowait(thread->formation)
				   != CLUSTER_FORMATION_WITNESS_READY
			|| !cluster_external_fence_need_set_revalidate_nowait(thread->needs, thread->formation,
																  &reason)
			|| !cluster_external_fence_revalidate_set_nowait(thread->admissions, thread->needs,
															 thread->formation, &reason)) {
			pin->poisoned = true;
			return CLUSTER_WAL_PIN_STALE;
		}
	}
	return CLUSTER_WAL_PIN_OK;
}

ClusterWalPinResult
cluster_wal_retention_pin_confirm_delta_v1(ClusterWalRetentionPin *pin,
	const ClusterRecoverySerialGuardSet *released_set, const struct ClusterColdTypedV1 *typed,
	const struct ClusterRecoveryFencePlan *plan, uint64 episode_id,
	const struct ClusterControlRelmapRecoveryCreateV2 *confirmation)
{
	ClusterControlRootReadToken after[CLUSTER_WAL_RETENTION_MAX_THREADS];
	volatile bool valid = false;

	if (!pin_valid(pin))
		return CLUSTER_WAL_PIN_INVALID;
	PG_TRY();
	{
		do {
			bool repeated = pin->last_confirmation == confirmation;
			bool matches = true;

			if (typed == NULL || plan == NULL || confirmation == NULL || episode_id == 0
				|| (pin->last_confirmation != NULL
					&& (typed != pin->confirmation_typed || plan != pin->confirmation_plan
						|| episode_id != pin->confirmation_episode))
				|| cluster_wal_retention_pin_serial_suspended_current_v1(pin, released_set)
					!= CLUSTER_WAL_PIN_OK)
				break;
			for (uint16 i = 0; i < pin->nthreads; i++) {
				const ClusterWalPinThread *thread = &pin->threads[i];
				const ClusterControlRootReadToken *before = repeated
					? &thread->confirmation_before : &thread->root_read;
				ClusterControlRootReadToken same;

				if (!cluster_control_relmap_recovery_create_confirmed_root_delta_v2(
					confirmation, typed, plan, episode_id, before, &after[i])) {
					matches = false;
					break;
				}
				same = after[i];
				same.file_txn_seq = before->file_txn_seq;
				if (!after[i].file_txn_seq || after[i].file_txn_seq < before->file_txn_seq
					|| memcmp(&same, before, sizeof(same))
					|| (repeated && memcmp(&after[i], &thread->root_read, sizeof(after[i])))) {
					matches = false;
					break;
				}
			}
			if (!matches)
				break;
			/* Getter is pure; still check every retained guard before changing
			 * any thread. No waits or grants are introduced by this operation. */
			valid = cluster_wal_retention_pin_serial_suspended_current_v1(pin, released_set)
				== CLUSTER_WAL_PIN_OK;
			if (valid && !repeated) {
				for (uint16 i = 0; i < pin->nthreads; i++) {
					pin->threads[i].confirmation_before = pin->threads[i].root_read;
					pin->threads[i].root_read = after[i];
				}
				pin->last_confirmation = confirmation;
				pin->confirmation_typed = typed;
				pin->confirmation_plan = plan;
				pin->confirmation_episode = episode_id;
			}
		} while (0);
	}
	PG_FINALLY();
	{
		if (!valid)
			pin->poisoned = true;
	}
	PG_END_TRY();
	return valid ? CLUSTER_WAL_PIN_OK : CLUSTER_WAL_PIN_STALE;
}

ClusterWalPinResult
cluster_wal_retention_pin_borrow_cold_v1(ClusterWalRetentionPin **out_pin,
										 ClusterRecoverySerialGuard **guards, uint16 capacity,
										 uint16 *out_count)
{
	ClusterWalRetentionPin *pin = active_pin;
	ClusterWalPinResult result;

	if (!cluster_shared_config || out_pin == NULL || *out_pin != NULL || guards == NULL
		|| out_count == NULL || !pin_valid(pin)
		|| (pin->state != CLUSTER_WAL_PIN_STATE_BOUND_ONE
			&& pin->state != CLUSTER_WAL_PIN_STATE_BOUND_SET))
		return CLUSTER_WAL_PIN_INVALID;
	if (capacity < pin->nthreads)
		return CLUSTER_WAL_PIN_CAPACITY;
	if (pin->state == CLUSTER_WAL_PIN_STATE_BOUND_SET
		&& (pin->serial_set == NULL || pin->serial_set->count != pin->nthreads))
		return CLUSTER_WAL_PIN_STALE;
	for (uint16 i = 0; i < pin->nthreads; i++) {
		const ClusterWalPinThread *thread = &pin->threads[i];

		if (thread->nintervals != 1 || thread->pending.generation != 0 || thread->serial == NULL
			|| thread->serial->mode != CLUSTER_RECOVERY_SERIAL_COLD_FORMED)
			return CLUSTER_WAL_PIN_INVALID;
	}
	result = cluster_wal_retention_pin_revalidate(pin);
	if (result != CLUSTER_WAL_PIN_OK)
		return result;
	/* Publish nothing until the entire original set has passed. These are
	 * borrowed objects, not a new pin, IR holder or startup authority. */
	for (uint16 i = 0; i < pin->nthreads; i++)
		guards[i] = pin->threads[i].serial;
	*out_count = pin->nthreads;
	*out_pin = pin;
	return CLUSTER_WAL_PIN_OK;
}

ClusterWalPinResult
cluster_wal_retention_pin_seal_for_root_publish(ClusterWalRetentionPin *pin)
{
	ClusterWalPinResult result;

	if (!pin_valid(pin))
		return CLUSTER_WAL_PIN_INVALID;
	if (pin->poisoned)
		return CLUSTER_WAL_PIN_STALE;
	result = pin_revalidate_bound(pin);
	if (result != CLUSTER_WAL_PIN_OK)
		return result;
	pin->state = CLUSTER_WAL_PIN_STATE_SEALED;
	return CLUSTER_WAL_PIN_OK;
}

static bool
pin_root_token_matches_snapshot(const ClusterControlRootReadToken *token,
								const ClusterControlRootSnapshot *snapshot,
								const ClusterRecoveryDutyKey *duty)
{
	return token != NULL && snapshot != NULL && duty != NULL
		   && memcmp(&snapshot->identity, duty, sizeof(*duty)) == 0
		   && memcmp(token->authority_uuid, duty->authority_uuid, 16) == 0
		   && token->origin_thread_id == duty->origin_thread_id && token->source != 0
		   && token->lifecycle == snapshot->lifecycle
		   && token->root_lineage_seq == duty->root_lineage_seq && token->reserved20 == 0
		   && token->reserved32 == 0 && token->file_txn_seq != 0 && token->root_publish_seq != 0
		   && token->record_crc32c != 0 && token->root_flags == snapshot->root_flags
		   && (token->root_flags & ~CLUSTER_CONTROL_ROOT_FLAGS_V1) == 0;
}


bool
cluster_wal_retention_pin_sealed_current_v1(ClusterWalRetentionPin *pin)
{
	if (!pin_valid(pin) || pin->poisoned || pin->state != CLUSTER_WAL_PIN_STATE_SEALED
		|| !pin_readers_current(pin))
		return false;
	for (uint16 i = 0; i < pin->nthreads; ++i) {
		const ClusterWalPinThread *thread = &pin->threads[i];
		if (thread->serial == NULL || thread->serial->held || thread->serial->release_uncertain
			|| thread->pending.generation != 0 || !pin_thread_walr_current(pin, thread))
			return false;
	}
	return true;
}

ClusterWalPinResult
cluster_wal_retention_pin_adopt_root_readback_v1(
	ClusterWalRetentionPin *pin, const ClusterControlRootSnapshot *expected_snapshot,
	const ClusterControlRootReadToken *expected_token,
	const ClusterControlRootSnapshot *observed_snapshot,
	const ClusterControlRootReadToken *observed_token)
{
	ClusterWalPinThread *thread;
	const ClusterWalRetentionInterval *interval;
	bool complete_readback;

	if (!pin_valid(pin) || expected_snapshot == NULL || expected_token == NULL
		|| observed_snapshot == NULL || observed_token == NULL)
		return CLUSTER_WAL_PIN_INVALID;
	if (pin->poisoned || pin->state != CLUSTER_WAL_PIN_STATE_SEALED)
		return CLUSTER_WAL_PIN_STALE;
	thread = pin_find_thread(pin, expected_token->origin_thread_id);
	if (thread == NULL || thread->serial == NULL || thread->serial->held
		|| thread->serial->release_uncertain || thread->nintervals != 1
		|| memcmp(&thread->root_read, expected_token, sizeof(*expected_token)) != 0
		|| !pin_root_token_matches_snapshot(expected_token, expected_snapshot, &thread->duty)
		|| !pin_root_token_matches_snapshot(observed_token, observed_snapshot, &thread->duty))
		return CLUSTER_WAL_PIN_STALE;
	interval = &thread->intervals[0];
	/* A later origin's publication advances the WHOLE file version. For an
	 * already completed record, accept only that header advance: every byte
	 * of the original observed record and all other token fields stay exact. */
	complete_readback = expected_snapshot->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE;
	if (complete_readback) {
		ClusterControlRootReadToken same_record = *expected_token;

		same_record.file_txn_seq = observed_token->file_txn_seq;
		if (memcmp(expected_snapshot, observed_snapshot, sizeof(*expected_snapshot)) != 0
			|| memcmp(&same_record, observed_token, sizeof(same_record)) != 0)
			return CLUSTER_WAL_PIN_STALE;
	}
	if ((!complete_readback
		 && expected_snapshot->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED)
		|| (observed_snapshot->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
			&& observed_snapshot->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE)
		|| interval->thread_id != thread->duty.origin_thread_id
		|| interval->tli != expected_snapshot->checkpoint_tli
		|| interval->tli != expected_snapshot->tail_tli
		|| interval->start_lsn != expected_snapshot->checkpoint_lower_lsn
		|| interval->end_lsn != expected_snapshot->validated_tail_lsn_exclusive
		|| !cluster_wal_retention_root_source_equal_v1(expected_snapshot, observed_snapshot)
		|| observed_token->file_txn_seq < expected_token->file_txn_seq
		|| observed_token->root_publish_seq < expected_token->root_publish_seq)
		return CLUSTER_WAL_PIN_STALE;
	thread->root_read = *observed_token;
	return CLUSTER_WAL_PIN_OK;
}

ClusterWalrReleaseResult
cluster_wal_retention_pin_release(ClusterWalRetentionPin **pin)
{
	ClusterWalrReleaseResult result;

	if (pin == NULL)
		return CLUSTER_WALR_RELEASE_INVALID;
	if (*pin == NULL)
		return CLUSTER_WALR_RELEASE_NOT_HELD;
	if (!pin_valid(*pin)
		|| (active_root_publish_guard != NULL && active_root_publish_guard->borrowed_from_pin))
		return CLUSTER_WALR_RELEASE_INVALID;
	result = pin_release_locks(*pin);
	if (result != CLUSTER_WALR_RELEASE_CONFIRMED) {
		(*pin)->poisoned = true;
		return result;
	}
	active_pin = NULL;
	pin_free(*pin);
	*pin = NULL;
	return CLUSTER_WALR_RELEASE_CONFIRMED;
}

static bool
walr_share_request_init(uint16 thread_id, ClusterLockAcquireRequest *request)
{
	memset(request, 0, sizeof(*request));
	/* RF-ROOT P9 verification (contract / follow-up): the resid encode must not
	 * live inside Assert — a release build would ship a zeroed resid into
	 * the GES lock request.  Explicit fail-closed instead (AGENTS.md). */
	if (!cluster_wal_retention_resid_encode(thread_id, &request->resid))
		return false;
	request->lockmode = ShareLock;
	request->op = CLUSTER_LOCK_OP_REQUEST;
	request->current_mode = NoLock;
	request->lockmethod_id = DEFAULT_LOCKMETHOD;
	request->dontwait = true;
	request->sessionLock = false;
	request->caller_local_start_ts_ms = (uint64)(GetCurrentTimestamp() / 1000);
	request->timeout_ms = 1;
	request->wait_event = WAIT_EVENT_CLUSTER_GES_REPLY_WAIT;
	return true;
}

static bool
read_pin_valid(const ClusterWalReadPinV1 *pin)
{
	return pin != NULL && pin == active_read_pin && pin->magic == CLUSTER_WAL_READ_PIN_MAGIC
		   && pin->generation != 0 && pin->owner_pid == MyProcPid && CurrentResourceOwner != NULL
		   && pin->owner == CurrentResourceOwner && pin->nthreads > 0
		   && pin->nthreads <= CLUSTER_WAL_RETENTION_MAX_THREADS;
}

bool
cluster_wal_read_pin_job_binding_v1(ClusterWalInputsJobV1 *job, ClusterWalReadPinV1 *pin,
								  uint64 generation, uint16 cursor)
{
	if (pin == NULL)
		return generation == 0 && cursor == 0
			&& (active_read_pin == NULL || active_read_pin->job != job);
	return read_pin_valid(pin) && pin->job == job && generation != 0
		&& generation == pin->generation && generation == read_pin_generation
		&& cursor == pin->cursor && cursor <= pin->nthreads && (pin->retiring || cursor == 0);
}

bool
cluster_wal_read_pin_covers_v1(ClusterWalReadPinV1 *pin, uint16 thread)
{
	bool found = false;

	if (!cluster_shared_config || !read_pin_valid(pin) || pin->poisoned)
		return false;
	if (pin->job != NULL
		&& (!cluster_wal_inputs_job_pin_matches_v1(pin->job, pin, pin->generation, false)
			|| (pin->job->flags & WAL_INPUT_JOB_FLAG_REVOKED) != 0))
		return false;
	for (uint16 i = 0; i < pin->nthreads; i++) {
		ClusterWalPinLock *lock = &pin->locks[i];

		if (!lock->held || lock->release_uncertain || !walr_request_current(&lock->request)) {
			pin->poisoned = true;
			return false;
		}
		if (lock->request.resid.field1 == thread)
			found = true;
	}
	return found;
}

/* Preserve the entire native owner, including retained read-only sources.
 * No allocation, lock acquisition, ROOT access or recovery permission here. */
bool
cluster_wal_read_pin_owner_v1(ClusterWalReadPinV1 *pin, ClusterWalReadPinOwnerV1 *out)
{
	ClusterWalReadPinOwnerV1 owner;
	Size bytes;
	uintptr_t a = (uintptr_t)out, b = (uintptr_t)pin;

	if (!read_pin_valid(pin) || out == NULL)
		return false;
	bytes = offsetof(ClusterWalReadPinV1, locks) + (Size)pin->nthreads * sizeof(ClusterWalPinLock);
	if (!(a <= b ? b - a >= sizeof(*out) : a - b >= bytes)
		|| !cluster_wal_read_pin_covers_v1(pin, pin->locks[0].request.resid.field1))
		return false;
	memset(&owner, 0, sizeof(owner));
	owner.pin = pin;
	owner.generation = pin->generation;
	*out = owner;
	return true;
}

static bool
pin_post_ir_current(ClusterWalRetentionPin *pin)
{
	if (!cluster_shared_config || !pin_valid(pin) || pin->poisoned
		|| pin->state != CLUSTER_WAL_PIN_STATE_SEALED
		|| (pin->serial_set != NULL && pin->serial_set->count != 0))
		return false;
	if (!pin_readers_current(pin))
		return false;
	for (uint16 i = 0; i < pin->nthreads; i++) {
		const ClusterWalPinThread *thread = &pin->threads[i];

		if (thread->serial == NULL || thread->serial->held || thread->serial->release_uncertain)
			return false;
		if (!pin_thread_walr_current(pin, thread)) {
			pin->poisoned = true;
			return false;
		}
	}
	return true;
}

ClusterControlRootReadToken
cluster_wal_retention_pin_root_read_v1(ClusterWalRetentionPin *pin, uint16 thread_id)
{
	ClusterControlRootReadToken empty = {0};
	ClusterWalPinThread *thread;

	if (!pin_post_ir_current(pin) || (thread = pin_find_thread(pin, thread_id)) == NULL)
		return empty;
	return thread->root_read;
}

#ifdef USE_PGRAC_CLUSTER

bool
cluster_wal_retention_debt_targets_v2(ClusterRecoveryDebtTransferV2 *w)
{
	ClusterWalRetentionPin *pin;

	if (!ClusterColdRecoveryDebtCollectingV2(w) || !cluster_wal_read_pin_owner_current_v1(&w->pin))
		return false;
	pin = w->pin.recovery_pin;
	if (pin == NULL || pin->nthreads != w->projection.count)
		return false;
	for (uint32 i = 0; i < w->projection.count; i++) {
		ClusterWalPinThread *thread = pin_find_thread(pin, w->projection.records[i].retained.origin_thread_id);
		if (!thread)
			return false;
		w->locations[i].retained = &thread->root_read;
	}
	return true;
}

#endif

bool
cluster_wal_read_pin_owner_current_v1(const ClusterWalReadPinOwnerV1 *owner)
{
	/* Locate the active allocation and its incarnation before reading any
	 * child of a released pin, even if an allocator reused its address. */
	if (owner == NULL || !cluster_shared_config)
		return false;
	if (owner->recovery_pin != NULL || owner->recovery_generation != 0) {
		ClusterWalRetentionPin *pin = owner->recovery_pin;

		if (owner->pin != NULL || owner->generation != 0 || !pin_valid(pin)
			|| owner->recovery_generation != pin->generation || !pin->handed_off)
			return false;
		return pin_post_ir_current(pin);
	}
	return read_pin_valid(owner->pin)
		&& owner->generation == owner->pin->generation
		&& cluster_wal_read_pin_covers_v1(owner->pin, owner->pin->locks[0].request.resid.field1);
}

ClusterWalReadPinOwnerV1
cluster_wal_retention_pin_owner_v1(ClusterWalRetentionPin *pin)
{
	ClusterWalReadPinOwnerV1 owner = {0}, empty = {0};

	if (!pin_valid(pin))
		return empty;
	owner.recovery_pin = pin;
	owner.recovery_generation = pin->generation;
	return cluster_wal_read_pin_owner_current_v1(&owner) ? owner : empty;
}

ClusterWalReadPinOwnerV1
cluster_wal_retention_pin_handoff_v1(ClusterWalRetentionPin *pin)
{
	ClusterWalReadPinOwnerV1 empty = {0};

	if (!pin_post_ir_current(pin))
		return empty;
	/* Original caller retains ownership of this allocation and its native
	 * cleanup, rather than allowing the generic ResourceOwner fallback to
	 * free it while its typed episode still contains borrowed descriptors. */
	pin->handed_off = true;
	return cluster_wal_retention_pin_owner_v1(pin);
}

bool
cluster_wal_read_pin_owner_covers_v1(const ClusterWalReadPinOwnerV1 *owner, uint16 thread_id)
{
	if (!cluster_wal_read_pin_owner_current_v1(owner))
		return false;
	if (owner->recovery_pin != NULL)
		return pin_walr_for_thread(owner->recovery_pin, thread_id) != NULL;
	return cluster_wal_read_pin_covers_v1(owner->pin, thread_id);
}

ClusterWalrReleaseResult
cluster_wal_read_pin_release_v1(ClusterWalReadPinV1 **pin)
{
	bool uncertain = false;
	bool reported = false;

	if (pin == NULL)
		return CLUSTER_WALR_RELEASE_INVALID;
	if (*pin == NULL)
		return CLUSTER_WALR_RELEASE_NOT_HELD;
	if (!read_pin_valid(*pin) || (*pin)->job != NULL
		|| (active_root_publish_guard != NULL && active_root_publish_guard->borrowed_from_read_pin))
		return CLUSTER_WALR_RELEASE_INVALID;
	(*pin)->poisoned = true;
	for (uint16 i = (*pin)->nthreads; i > 0; i--) {
		ClusterWalPinLock *lock = &(*pin)->locks[i - 1];
		ClusterLockAcquireResult result;

		if (!lock->held && !lock->release_uncertain)
			continue;
		result = walr_request_release_actual(&lock->request);
		if (result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED) {
			/* First failed original call only; do not probe or retry for logging. */
			if (!reported && cluster_trace_control_config && CritSectionCount == 0) {
				const ClusterLockAcquireRequest *request = &lock->request;

				ereport(LOG,
						(errmsg("PGRAC_FAMILY=WALR_RELEASE task=read_member"
								" node=%d pid=%d role=%d proc_exit=%d member=%u members=%u"
								" resource_type=%u field2=%u field3=%u field4=%u method=%u"
								" thread=%u mode=%d request=" UINT64_FORMAT " epoch=" UINT64_FORMAT
								" holder_node=%d holder_procno=%u holder_request=" UINT64_FORMAT
								" control_owner=" UINT64_FORMAT
								" lock_result=%d held_before=%d uncertain_before=%d",
								cluster_node_id, MyProcPid, (int)MyBackendType, proc_exit_inprogress,
								(unsigned)(i - 1), (unsigned)(*pin)->nthreads,
								(unsigned)request->resid.type, request->resid.field2,
								request->resid.field3, (unsigned)request->resid.field4,
								(unsigned)request->resid.lockmethodid, request->resid.field1,
								request->lockmode, request->request_id, request->holder.cluster_epoch,
								request->holder.node_id, request->holder.procno,
								request->holder.request_id, request->control_owner_id, (int)result,
								lock->held, lock->release_uncertain)));
				reported = true;
			}
			lock->release_uncertain = true;
			uncertain = true;
		} else {
			lock->held = false;
			lock->release_uncertain = false;
		}
	}
	if (uncertain)
		return CLUSTER_WALR_RELEASE_UNCONFIRMED;
	active_read_pin = NULL;
	explicit_bzero(*pin, offsetof(ClusterWalReadPinV1, locks)
							 + (Size)(*pin)->nthreads * sizeof(ClusterWalPinLock));
	pfree(*pin);
	*pin = NULL;
	return CLUSTER_WALR_RELEASE_CONFIRMED;
}

static ClusterWalPinResult
read_pin_acquire(const uint16 *threads, uint16 nthreads, ClusterWalReadPinV1 **out,
				 const uint64 *deadline)
{
	ClusterWalReadPinV1 *pin;
	ClusterWalPinResult result = CLUSTER_WAL_PIN_UNAVAILABLE;

	if (!cluster_shared_config || threads == NULL || nthreads == 0
		|| nthreads > CLUSTER_WAL_RETENTION_MAX_THREADS || out == NULL || *out != NULL
		|| CurrentResourceOwner == NULL)
		return CLUSTER_WAL_PIN_INVALID;
	if (active_read_pin != NULL || active_pin != NULL || active_root_publish_guard != NULL
		|| active_reuse_guard != NULL || active_e1_context != NULL || active_action_context != NULL)
		return CLUSTER_WAL_PIN_CAPACITY;
	for (uint16 i = 0; i < nthreads; i++)
		if (threads[i] == 0 || threads[i] > CLUSTER_WAL_RETENTION_MAX_THREADS
			|| (i > 0 && threads[i - 1] >= threads[i]))
			return CLUSTER_WAL_PIN_INVALID;
	if (read_pin_generation == UINT64_MAX)
		return CLUSTER_WAL_PIN_UNAVAILABLE;
	walr_resource_ensure_callback();
	pin = palloc0(offsetof(ClusterWalReadPinV1, locks)
				  + (Size)nthreads * sizeof(ClusterWalPinLock));
	pin->magic = CLUSTER_WAL_READ_PIN_MAGIC;
	pin->generation = ++read_pin_generation;
	pin->owner_pid = MyProcPid;
	pin->owner = CurrentResourceOwner;
	pin->nthreads = nthreads;
	pin->poisoned = true;
	/* Register before the first grant so ERROR cleanup owns earlier grants. */
	active_read_pin = pin;
	for (uint16 i = 0; i < nthreads; i++) {
		ClusterWalPinLock *lock = &pin->locks[i];

		if (!walr_share_request_init(threads[i], &lock->request)
			|| (deadline != NULL ? walr_request_acquire(&lock->request, *deadline)
								 : walr_request_acquire_actual(&lock->request))
				   != CLUSTER_LOCK_ACQUIRE_OK_GRANTED)
			goto failed;
		lock->held = true;
	}
	pin->poisoned = false;
	if ((deadline != NULL && *deadline != 0 && walr_deadline_budget(*deadline, 1) <= 0)
		|| !cluster_wal_read_pin_covers_v1(pin, threads[0])) {
		result = CLUSTER_WAL_PIN_STALE;
		goto failed;
	}
	*out = pin;
	return CLUSTER_WAL_PIN_OK;
failed:
	if (cluster_wal_read_pin_release_v1(&pin) != CLUSTER_WALR_RELEASE_CONFIRMED) {
		*out = pin;
		return CLUSTER_WAL_PIN_RELEASE_UNCERTAIN;
	}
	return result;
}

/* Same original native/S5 leg, with its owned ref in stable member storage.
 * Failed promotion and ERROR cannot discard the ref ahead of exact ACK. */
static ClusterLockAcquireResult
read_pin_job_finish_native(ClusterLockAcquireRequest *request, void *argument)
{
	volatile bool *native_held = argument;
	LockAcquireResult native;

	walr_native_locktag_init((uint16)request->resid.field1, &request->locktag);
	native = LockAcquire(&request->locktag, request->lockmode, request->sessionLock, request->dontwait);
	if (native == LOCKACQUIRE_OK || native == LOCKACQUIRE_ALREADY_CLEAR || native == LOCKACQUIRE_ALREADY_HELD)
		*native_held = true;
	if (native != LOCKACQUIRE_OK)
		return CLUSTER_LOCK_ACQUIRE_NOT_AVAIL;
	return cluster_lock_acquire_s5_promote(request);
}

ClusterWalPinResult
cluster_wal_read_pin_acquire_job_v1(const uint16 *threads, uint16 nthreads,
								 ClusterWalInputsJobV1 *job, ClusterWalReadPinV1 **out)
{
	ClusterWalReadPinV1 *pin;
	MemoryContext context = cluster_wal_inputs_job_context_v1(job);
	bool failed = false;

	if (!cluster_shared_config || context == NULL || threads == NULL || nthreads == 0
		|| nthreads > CLUSTER_WAL_RETENTION_MAX_THREADS || out == NULL || *out != NULL)
		return CLUSTER_WAL_PIN_INVALID;
	if (active_read_pin != NULL || active_pin != NULL || active_root_publish_guard != NULL
		|| active_reuse_guard != NULL || active_e1_context != NULL || active_action_context != NULL)
		return CLUSTER_WAL_PIN_CAPACITY;
	for (uint16 i = 0; i < nthreads; ++i)
		if (threads[i] == 0 || threads[i] > CLUSTER_WAL_RETENTION_MAX_THREADS
			|| (i != 0 && threads[i - 1] >= threads[i]))
			return CLUSTER_WAL_PIN_INVALID;
	if (read_pin_generation == UINT64_MAX)
		return CLUSTER_WAL_PIN_UNAVAILABLE;
	walr_resource_ensure_callback();
	pin = MemoryContextAllocZero(context, offsetof(ClusterWalReadPinV1, locks)
		+ (Size)nthreads * sizeof(ClusterWalPinLock));
	pin->magic = CLUSTER_WAL_READ_PIN_MAGIC;
	pin->generation = ++read_pin_generation;
	pin->owner_pid = MyProcPid;
	pin->owner = CurrentResourceOwner;
	pin->nthreads = nthreads;
	pin->poisoned = true;
	active_read_pin = pin;
	if (!cluster_wal_inputs_job_pin_bind_v1(job, pin, pin->generation)) {
		active_read_pin = NULL;
		pfree(pin);
		return CLUSTER_WAL_PIN_INVALID;
	}
	pin->job = job;
	*out = pin; /* Cleanup locator published before the first throwing grant. */
	PG_TRY();
	{
		for (uint16 i = 0; i < nthreads; ++i) {
			ClusterWalPinLock *lock = &pin->locks[i];
			ClusterLockAcquireResult result;

			if (!walr_share_request_init(threads[i], &lock->request))
				elog(FATAL, "invalid original WAL input job member");
			lock->request.timeout_ms = 0; /* Existing GES exchange/first-confirmation budget. */
			result = cluster_lock_owner_request_acquire_retained(&lock->request,
				read_pin_job_finish_native, (void *)&lock->native_held);
			lock->release_uncertain = lock->request.control_owner_id != 0;
			if (result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED) {
				if (!cluster_wal_inputs_job_pin_cleanup_v1(job, pin, pin->generation, false, false))
					elog(FATAL, "lost original WAL input job after partial acquire");
				failed = true;
				break;
			}
			lock->held = true;
			lock->release_uncertain = false;
		}
	}
	PG_CATCH();
	{
		if (!cluster_wal_inputs_job_pin_cleanup_v1(job, pin, pin->generation, true, false))
			elog(FATAL, "lost original WAL input job during acquire cleanup");
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (failed)
		return CLUSTER_WAL_PIN_RELEASE_UNCERTAIN;
	pin->poisoned = false;
	if (!cluster_wal_read_pin_covers_v1(pin, threads[0])) {
		pin->poisoned = true;
		if (!cluster_wal_inputs_job_pin_cleanup_v1(job, pin, pin->generation, false, false))
			elog(FATAL, "lost stale original WAL input job");
		return CLUSTER_WAL_PIN_RELEASE_UNCERTAIN;
	}
	return CLUSTER_WAL_PIN_OK;
}

static ClusterWalrReleaseResult
read_pin_job_release(ClusterWalReadPinV1 **out, ClusterWalInputsJobV1 *job, bool first, bool suspending)
{
	ClusterWalReadPinV1 *pin;
	bool synchronous;

	if (out == NULL || (pin = *out) == NULL || !read_pin_valid(pin) || pin->job != job
		|| !cluster_wal_inputs_job_pin_matches_v1(job, pin, pin->generation, false)
		|| (suspending
			? (job->state != WAL_INPUT_JOB_STATE_BUILDING || job->flags != 0 || pin->retiring
				|| !cluster_wal_inputs_scope_job_suspended_v1(job))
			: (job->state != WAL_INPUT_JOB_STATE_RETIRING_WALR
				|| (job->flags & WAL_INPUT_JOB_FLAG_REVOKED) == 0))
		|| (active_root_publish_guard != NULL && active_root_publish_guard->borrowed_from_read_pin))
		return CLUSTER_WALR_RELEASE_INVALID;
	synchronous = first && !pin->retiring;
	if (!pin->retiring) {
		pin->retiring = true;
		job->walr_next = pin->cursor = pin->nthreads;
	}
	pin->poisoned = true;
	while (job->walr_next > 0) {
		ClusterWalPinLock *lock = &pin->locks[job->walr_next - 1];
		ClusterLockAcquireResult result;

		if (lock->request.control_owner_id == 0) {
			/* Only never-registered members may be skipped. Losing an owned
			 * guard/identity is a contradiction, never terminal evidence. */
			if (lock->held || lock->release_uncertain || lock->native_held
				|| lock->request.request_id != 0 || lock->request.holder.request_id != 0)
				return CLUSTER_WALR_RELEASE_INVALID;
			--job->walr_next;
			--pin->cursor;
			continue;
		}
		if (lock->native_held && !walr_request_has_native_lock(&lock->request))
			return CLUSTER_WALR_RELEASE_INVALID;
		lock->release_uncertain = true;
		result = synchronous ? cluster_lock_owner_request_release(&lock->request)
			: cluster_lock_owner_request_release_poll(&lock->request);
		if (result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED)
			return result == CLUSTER_LOCK_ACQUIRE_PENDING
				? CLUSTER_WALR_RELEASE_UNCONFIRMED : CLUSTER_WALR_RELEASE_INVALID;
		if (lock->native_held) {
			walr_native_lock_release_or_fatal(&lock->request);
			lock->native_held = false;
		}
		memset(&lock->request, 0, sizeof(lock->request));
		lock->held = lock->release_uncertain = false;
		--job->walr_next;
		--pin->cursor;
		if (!synchronous && job->walr_next > 0) {
			/* Exact original retirement completion drives the next member,
			 * including when its predecessor consumed the original ACK latch. */
			SetLatch(MyLatch);
			return CLUSTER_WALR_RELEASE_UNCONFIRMED;
		}
	}
	if (!cluster_wal_inputs_job_pin_detach_v1(job, pin, pin->generation))
		return CLUSTER_WALR_RELEASE_INVALID;
	active_read_pin = NULL;
	explicit_bzero(pin, offsetof(ClusterWalReadPinV1, locks)
		+ (Size)pin->nthreads * sizeof(ClusterWalPinLock));
	pfree(pin);
	*out = NULL;
	return CLUSTER_WALR_RELEASE_CONFIRMED;
}

ClusterWalrReleaseResult
cluster_wal_read_pin_release_job_v1(ClusterWalReadPinV1 **pin, ClusterWalInputsJobV1 *job)
{
	return read_pin_job_release(pin, job, true, false);
}

ClusterWalrReleaseResult
cluster_wal_read_pin_release_job_poll_v1(ClusterWalReadPinV1 **pin, ClusterWalInputsJobV1 *job)
{
	return read_pin_job_release(pin, job, false, false);
}

ClusterWalrReleaseResult
cluster_wal_read_pin_suspend_job_v1(ClusterWalReadPinV1 **pin, ClusterWalInputsJobV1 *job)
{
	return read_pin_job_release(pin, job, true, true);
}

static bool
read_pin_job_owner_cleanup(ClusterWalReadPinV1 *pin, bool isCommit)
{
	if (pin->job == NULL)
		return false;
	if (!cluster_wal_inputs_job_pin_cleanup_v1(pin->job, pin, pin->generation, !isCommit, true))
		elog(FATAL, "invalid original WAL input job during WALR owner cleanup");
	pin->poisoned = true;
	return true;
}

ClusterWalPinResult
cluster_wal_read_pin_acquire_v1(const uint16 *threads, uint16 nthreads, ClusterWalReadPinV1 **out)
{
	return read_pin_acquire(threads, nthreads, out, NULL);
}
ClusterWalPinResult
cluster_wal_read_pin_acquire_deadline_v1(const uint16 *threads, uint16 nthreads,
										 ClusterWalReadPinV1 **out, uint64 deadline_ns)
{
	if (MyBackendType != B_STARTUP)
		return CLUSTER_WAL_PIN_INVALID;
	return read_pin_acquire(threads, nthreads, out, &deadline_ns);
}

static ClusterWalPinResult
root_publish_begin_exact(const ClusterControlRootReadToken *expected_root, bool require_sealed_pin,
						 ClusterWalRootPublishGuard **out_guard, uint64 deadline_ns)
{
	ClusterWalRootPublishGuard *guard;
	uint16 thread_id;
	uint16 i;

	if (out_guard == NULL || *out_guard != NULL || expected_root == NULL
		|| CurrentResourceOwner == NULL || expected_root->origin_thread_id == 0
		|| expected_root->origin_thread_id > CLUSTER_WAL_RETENTION_MAX_THREADS
		|| expected_root->source == 0
		|| expected_root->lifecycle < CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
		|| expected_root->lifecycle > CLUSTER_CONTROL_ROOT_LIFECYCLE_RETIRED
		|| expected_root->reserved20 != 0 || expected_root->reserved32 != 0
		|| expected_root->root_lineage_seq == 0 || expected_root->file_txn_seq == 0
		|| expected_root->root_publish_seq == 0
		|| (expected_root->root_flags & ~CLUSTER_CONTROL_ROOT_FLAGS_V1) != 0)
		return CLUSTER_WAL_PIN_INVALID;
	thread_id = expected_root->origin_thread_id;
	if (active_root_publish_guard != NULL)
		return CLUSTER_WAL_PIN_CAPACITY;
	walr_resource_ensure_callback();

	guard = palloc0(sizeof(*guard));
	guard->magic = CLUSTER_WAL_ROOT_PUBLISH_MAGIC;
	guard->owner_pid = MyProcPid;
	guard->owner = CurrentResourceOwner;
	guard->thread_id = thread_id;
	if (active_read_pin != NULL) {
		if (require_sealed_pin || !cluster_wal_read_pin_covers_v1(active_read_pin, thread_id)) {
			pfree(guard);
			return CLUSTER_WAL_PIN_STALE;
		}
		guard->borrowed_from_read_pin = true;
	} else if (active_pin != NULL) {
		if (!pin_valid(active_pin) || active_pin->poisoned
			|| active_pin->state != CLUSTER_WAL_PIN_STATE_SEALED) {
			pfree(guard);
			return CLUSTER_WAL_PIN_STALE;
		}
		for (i = 0; i < active_pin->nthreads; i++)
			if (active_pin->threads[i].duty.origin_thread_id == thread_id)
				break;
		if (i == active_pin->nthreads
			|| memcmp(&active_pin->threads[i].root_read, expected_root, sizeof(*expected_root)) != 0
			|| !pin_thread_walr_current(active_pin, &active_pin->threads[i])) {
			pfree(guard);
			return CLUSTER_WAL_PIN_STALE;
		}
		guard->borrowed_from_pin = true;
		if (require_sealed_pin) {
			ClusterWalPinThread *thread = &active_pin->threads[i];
			ClusterLockAcquireResult converted;
			bool cleanup_required = false;

			/* CF publication must exclude every retained old executor, not
			 * merely follow our own IR release. Never wait for X while any IR
			 * from the composite recovery scope is still held or uncertain. */
			for (uint16 j = 0; j < active_pin->nthreads; j++) {
				ClusterRecoverySerialGuard *serial = active_pin->threads[j].serial;
				if (serial == NULL || serial->held || serial->release_uncertain) {
					pfree(guard);
					return CLUSTER_WAL_PIN_STALE;
				}
			}
			if (thread->walr.request.lockmode != ShareLock
				|| thread->walr.request.holder.request_id != thread->walr.request.request_id
				|| !walr_request_has_native_lock(&thread->walr.request)) {
				pfree(guard);
				return CLUSTER_WAL_PIN_STALE;
			}
			guard->pin = active_pin;
			guard->root_read = *expected_root;
			guard->walr.request = thread->walr.request;
			guard->walr.request.lockmode = ExclusiveLock;
			guard->walr.request.op = CLUSTER_LOCK_OP_CONVERT;
			guard->walr.request.current_mode = ShareLock;
			guard->walr.request.convert_old_request_id = thread->walr.request.request_id;
			guard->walr.request.dontwait = true;
			guard->walr.request.timeout_ms = 1;
			/* Register before any throwing conversion. Until it returns, the
			 * original pin/stable owner retains all remote cleanup duties. */
			active_root_publish_guard = guard;
			converted = walr_request_convert_actual(&guard->walr.request, 0, &cleanup_required);
			if (converted != CLUSTER_LOCK_ACQUIRE_OK_CONVERTED) {
				if (cleanup_required) {
					guard->converted_from_pin = guard->walr.held = true;
					guard->walr.release_uncertain = true;
					active_pin->poisoned = true;
					*out_guard = guard;
					return CLUSTER_WAL_PIN_RELEASE_UNCERTAIN;
				}
				if (converted != CLUSTER_LOCK_ACQUIRE_NOT_AVAIL)
					active_pin->poisoned = true;
				active_root_publish_guard = NULL;
				pfree(guard);
				return CLUSTER_WAL_PIN_UNAVAILABLE;
			}
			guard->converted_from_pin = guard->walr.held = true;
		}
	} else {
		ClusterLockAcquireResult result;

		if (require_sealed_pin) {
			pfree(guard);
			return CLUSTER_WAL_PIN_STALE;
		}
		if (!walr_share_request_init(thread_id, &guard->walr.request)) {
			pfree(guard);
			return CLUSTER_WAL_PIN_UNAVAILABLE;
		}
		result = deadline_ns != 0 ? walr_request_acquire(&guard->walr.request, deadline_ns)
								  : walr_request_acquire_actual(&guard->walr.request);
		if (result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED) {
			pfree(guard);
			return CLUSTER_WAL_PIN_UNAVAILABLE;
		}
		guard->walr.held = true;
	}
	active_root_publish_guard = guard;
	*out_guard = guard;
	return CLUSTER_WAL_PIN_OK;
}

ClusterWalPinResult
cluster_wal_retention_root_publish_begin_exact(const ClusterControlRootReadToken *expected_root,
											   bool require_sealed_pin,
											   ClusterWalRootPublishGuard **out_guard)
{
	return root_publish_begin_exact(expected_root, require_sealed_pin, out_guard, 0);
}

ClusterWalPinResult
cluster_wal_retention_root_publish_begin_deadline_v1(
	const ClusterControlRootReadToken *expected_root, ClusterWalRootPublishGuard **out_guard,
	uint64 deadline_ns)
{
	/* The pre-IR cold sealer takes a fresh ordinary WALR owner. Borrowing a
	 * pin or converting a sealed recovery owner belongs to other callers. */
	if (!cluster_shared_config || MyBackendType != B_STARTUP || !AmStartupProcess()
		|| active_pin != NULL || active_read_pin != NULL)
		return CLUSTER_WAL_PIN_INVALID;
	return root_publish_begin_exact(expected_root, false, out_guard, deadline_ns);
}

/* PGRAC: one ResourceOwner entry holds the complete original input cut, not
 * one independently releasable publish guard per thread. All IR releases and
 * original S holders are checked before the first nonblocking conversion.
 * A partial cut is cleanup-only and cannot be observed as publication-ready.
 * Author: SqlRush <sqlrush@gmail.com> */
ClusterWalPinResult
cluster_wal_retention_root_publish_begin_set_v1(const ClusterControlRootReadToken *roots,
												uint16 nroots, ClusterWalRootPublishGuard **out_guard)
{
	ClusterWalRootPublishGuard *guard;
	ClusterWalRetentionPin *pin = active_pin;

	if (roots == NULL || nroots == 0 || nroots > CLUSTER_WAL_RETENTION_MAX_THREADS
		|| out_guard == NULL || *out_guard != NULL || CurrentResourceOwner == NULL)
		return CLUSTER_WAL_PIN_INVALID;
	for (uint16 i = 0; i < nroots; i++) {
		const ClusterControlRootReadToken *root = &roots[i];

		if (root->origin_thread_id == 0
			|| root->origin_thread_id > CLUSTER_WAL_RETENTION_MAX_THREADS
			|| (i > 0 && root->origin_thread_id <= roots[i - 1].origin_thread_id)
			|| root->source == 0 || root->reserved20 != 0 || root->reserved32 != 0
			|| root->root_lineage_seq == 0 || root->root_publish_seq == 0
			|| root->file_txn_seq == 0 || root->record_crc32c == 0
			|| (root->root_flags & ~CLUSTER_CONTROL_ROOT_FLAGS_V1) != 0
			|| (root->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
				&& root->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED)
			|| root->file_txn_seq != roots[0].file_txn_seq
			|| memcmp(root->authority_uuid, roots[0].authority_uuid, 16) != 0)
			return CLUSTER_WAL_PIN_INVALID;
	}
	if (active_root_publish_guard != NULL)
		return CLUSTER_WAL_PIN_CAPACITY;
	if (!pin_valid(pin) || pin->poisoned || pin->state != CLUSTER_WAL_PIN_STATE_SEALED
		|| nroots != pin->nthreads + pin->nreaders || !pin_readers_current(pin))
		return CLUSTER_WAL_PIN_STALE;
	for (uint16 i = 0; i < pin->nthreads; i++) {
		const ClusterWalPinThread *thread = &pin->threads[i];
		const ClusterRecoverySerialGuard *serial = thread->serial;

		if (serial == NULL || serial->mode != CLUSTER_RECOVERY_SERIAL_COLD_FORMED
			|| serial->held || serial->release_uncertain || thread->pending.generation != 0
			|| !pin_thread_walr_current(pin, thread) || thread->walr.request.lockmode != ShareLock
			|| thread->walr.request.holder.request_id != thread->walr.request.request_id
			|| !walr_request_has_native_lock(&thread->walr.request))
			return CLUSTER_WAL_PIN_STALE;
	}
	for (uint16 i = 0; i < nroots; i++) {
		const ClusterControlRootReadToken *root = &roots[i];
		ClusterWalPinThread *thread = pin_find_thread(pin, root->origin_thread_id);
		bool reader_found = false;

		if (thread != NULL) {
			if (root->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
				|| memcmp(root, &thread->root_read, sizeof(*root)) != 0)
				return CLUSTER_WAL_PIN_STALE;
			continue;
		}
		if (root->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED)
			return CLUSTER_WAL_PIN_STALE;
		for (uint16 j = 0; j < pin->nreaders; j++) {
			const ClusterLockAcquireRequest *request = &pin->readers[j].request;

			if (request->resid.field1 == root->origin_thread_id
				&& request->lockmode == ShareLock && walr_request_has_native_lock(request)) {
				reader_found = true;
				break;
			}
		}
		if (!reader_found)
			return CLUSTER_WAL_PIN_STALE;
	}

	walr_resource_ensure_callback();
	/* A single allocation is registered before any throwing lock operation. */
	guard = palloc0(sizeof(*guard) * (1 + nroots));
	guard->magic = CLUSTER_WAL_ROOT_PUBLISH_MAGIC;
	guard->owner_pid = MyProcPid;
	guard->owner = CurrentResourceOwner;
	guard->borrowed_from_pin = true;
	guard->pin = pin;
	guard->nmembers = nroots;
	guard->members = guard + 1;
	for (uint16 i = 0; i < nroots; i++) {
		ClusterWalRootPublishGuard *member = &guard->members[i];

		member->owner_pid = MyProcPid;
		member->owner = CurrentResourceOwner;
		member->thread_id = roots[i].origin_thread_id;
		member->borrowed_from_pin = true;
		member->pin = pin;
		member->root_read = roots[i];
	}
	active_root_publish_guard = guard;
	*out_guard = guard;
	for (uint16 i = 0; i < nroots; i++) {
		ClusterWalRootPublishGuard *member = &guard->members[i];
		ClusterWalPinThread *thread;
		ClusterLockAcquireResult converted;
		bool cleanup_required = false;

		if (member->root_read.lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED)
			continue;
		thread = pin_find_thread(pin, member->thread_id);
		member->walr.request = thread->walr.request;
		member->walr.request.lockmode = ExclusiveLock;
		member->walr.request.op = CLUSTER_LOCK_OP_CONVERT;
		member->walr.request.current_mode = ShareLock;
		member->walr.request.convert_old_request_id = thread->walr.request.request_id;
		member->walr.request.dontwait = true;
		member->walr.request.timeout_ms = 1;
		converted = walr_request_convert_actual(&member->walr.request, 0, &cleanup_required);
		if (converted != CLUSTER_LOCK_ACQUIRE_OK_CONVERTED) {
			if (cleanup_required) {
				member->converted_from_pin = member->walr.held = true;
				member->walr.release_uncertain = true;
				pin->poisoned = true;
				return CLUSTER_WAL_PIN_RELEASE_UNCERTAIN;
			}
			if (converted != CLUSTER_LOCK_ACQUIRE_NOT_AVAIL)
				pin->poisoned = true;
			return CLUSTER_WAL_PIN_UNAVAILABLE;
		}
		member->converted_from_pin = member->walr.held = true;
	}
	return CLUSTER_WAL_PIN_OK;
}

bool
cluster_wal_retention_root_publish_set_current_v1(const ClusterWalRootPublishGuard *guard)
{
	if (guard == NULL || guard != active_root_publish_guard
		|| guard->magic != CLUSTER_WAL_ROOT_PUBLISH_MAGIC || guard->owner_pid != MyProcPid
		|| guard->owner != CurrentResourceOwner || !guard->borrowed_from_pin
		|| !pin_valid(guard->pin) || guard->pin->poisoned
		|| guard->pin->state != CLUSTER_WAL_PIN_STATE_SEALED || guard->nmembers == 0
		|| guard->nmembers != guard->pin->nthreads + guard->pin->nreaders
		|| !pin_readers_current(guard->pin))
		return false;
	for (uint16 i = 0; i < guard->nmembers; i++) {
		const ClusterWalRootPublishGuard *member = &guard->members[i];

		if (member->root_read.lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
			&& !cluster_wal_retention_root_publish_sealed_current(guard, &member->root_read))
			return false;
	}
	return true;
}

static ClusterWalrReleaseResult
root_publish_member_end(ClusterWalRootPublishGuard *member)
{
	if (member->converted_from_pin) {
		ClusterWalPinThread *thread = pin_find_thread(member->pin, member->thread_id);
		ClusterLockAcquireRequest down = member->walr.request;
		bool cleanup_required = false;

		if (member->pin != active_pin || thread == NULL || !thread->walr.held
			|| !member->walr.held || down.lockmode != ExclusiveLock)
			return CLUSTER_WALR_RELEASE_INVALID;
		if (member->walr.release_uncertain)
			return CLUSTER_WALR_RELEASE_UNCONFIRMED;
		down.lockmode = ShareLock;
		down.op = CLUSTER_LOCK_OP_CONVERT;
		down.current_mode = ExclusiveLock;
		down.convert_old_request_id = 0;
		down.dontwait = true;
		if (walr_request_convert_actual(&down, member->walr.request.request_id, &cleanup_required)
			!= CLUSTER_LOCK_ACQUIRE_OK_CONVERTED) {
			member->walr.release_uncertain = true;
			member->pin->poisoned = true;
			return CLUSTER_WALR_RELEASE_UNCONFIRMED;
		}
		/* Same native accounting as the existing reuse-guard consumer:
		 * retain the original S ref, remove temporary X and extra S refs. */
		walr_native_lock_release_or_fatal(&member->walr.request);
		walr_native_lock_release_or_fatal(&down);
		thread->walr.request = down;
		member->walr.held = false;
		member->converted_from_pin = false;
	} else if (!member->borrowed_from_pin && !member->borrowed_from_read_pin) {
		if (walr_request_release_actual(&member->walr.request)
			!= CLUSTER_LOCK_ACQUIRE_OK_GRANTED) {
			member->walr.release_uncertain = true;
			return CLUSTER_WALR_RELEASE_UNCONFIRMED;
		}
		member->walr.held = false;
	}
	return CLUSTER_WALR_RELEASE_CONFIRMED;
}

ClusterWalrReleaseResult
cluster_wal_retention_root_publish_end(ClusterWalRootPublishGuard **guard)
{
	/* PGRAC: diagnostic-only identity; never use it to decide a release. */
	static bool logged_owner;
	static uint64 logged_request;
	static uint64 logged_epoch;
	static uint64 logged_control_owner;
	static bool logged_invalid;
	ClusterWalrReleaseResult result = CLUSTER_WALR_RELEASE_CONFIRMED;
	ClusterWalRootPublishGuard *member;
	const ClusterLockAcquireRequest *request;
	const char *action = "release_walr";

	if (guard == NULL)
		goto invalid;
	if (*guard == NULL)
		return CLUSTER_WALR_RELEASE_NOT_HELD;
	if (*guard != active_root_publish_guard || (*guard)->magic != CLUSTER_WAL_ROOT_PUBLISH_MAGIC
		|| (*guard)->owner_pid != MyProcPid || (*guard)->owner != CurrentResourceOwner)
		goto invalid;
	/* PGRAC: reverse the original ordered conversions, retaining the one
	 * owner on any uncertain member. Already restored members are not retried.
	 * Author: SqlRush <sqlrush@gmail.com> */
	for (uint16 i = (*guard)->nmembers ? (*guard)->nmembers : 1; i > 0; i--) {
		member = (*guard)->nmembers ? &(*guard)->members[i - 1] : *guard;
		action = member->converted_from_pin ? "downgrade_walr" : "release_walr";
		result = root_publish_member_end(member);
		if (result != CLUSTER_WALR_RELEASE_CONFIRMED)
			goto diagnostic;
	}
	if (result == CLUSTER_WALR_RELEASE_CONFIRMED) {
		active_root_publish_guard = NULL;
		explicit_bzero(*guard, sizeof(**guard) * (1 + (*guard)->nmembers));
		pfree(*guard);
		*guard = NULL;
		logged_owner = false;
		logged_invalid = false;
		return result;
	}

diagnostic:
	/* PGRAC: log the retained original owner once, including repeated cleanup. */
	request = &member->walr.request;
	if (!logged_owner || logged_request != request->request_id
		|| logged_epoch != request->holder.cluster_epoch
		|| logged_control_owner != request->control_owner_id) {
		logged_owner = true;
		logged_request = request->request_id;
		logged_epoch = request->holder.cluster_epoch;
		logged_control_owner = request->control_owner_id;
		ereport(LOG,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("cluster WAL retention root publication release was not confirmed"),
				 errdetail("action=%s request=" UINT64_FORMAT " epoch=" UINT64_FORMAT
						   " control_owner_id=" UINT64_FORMAT " result=%u",
						   action, logged_request, logged_epoch, logged_control_owner, result)));
	}
	return result;

invalid:
	/* PGRAC: an unvalidated guard has no readable original owner identity. */
	if (!logged_invalid) {
		logged_invalid = true;
		ereport(LOG, (errcode(ERRCODE_INTERNAL_ERROR),
					  errmsg("cluster WAL retention root publication release guard is invalid"),
					  errdetail("action=release_walr identity=unavailable result=%u",
								CLUSTER_WALR_RELEASE_INVALID)));
	}
	return CLUSTER_WALR_RELEASE_INVALID;
}

/* PGRAC: no root I/O here. Publication owns CF itself and must compare the
 * selected token again. The pin protects every input of this pending origin
 * until the caller's exact IR release has been confirmed.
 * Author: SqlRush <sqlrush@gmail.com> */
static bool
pending_pin_released_current(const ClusterRecoveryDutyKey *duty,
							 const ClusterControlPendingToken *expected)
{
	ClusterWalPinThread *thread;
	ClusterRecoverySerialGuard *serial;
	PgracExternalFenceDenyReason reason;
	if (!cluster_shared_config || !cluster_control_pending_token_matches(expected, duty)
		|| !pin_valid(active_pin) || active_pin->poisoned
		|| active_pin->state != CLUSTER_WAL_PIN_STATE_SEALED || active_pin->nthreads != 1)
		return false;
	thread = &active_pin->threads[0];
	serial = thread->serial;
	if (memcmp(&thread->duty, duty, sizeof(*duty)) != 0
		|| memcmp(&thread->pending, expected, sizeof(*expected)) != 0
		|| !pin_thread_walr_current(active_pin, thread) || serial == NULL || serial->held
		|| serial->release_uncertain || serial->mode != CLUSTER_RECOVERY_SERIAL_INITIALIZER
		|| serial->lock_request.request_id == 0 || memcmp(&serial->duty, duty, sizeof(*duty)) != 0
		|| memcmp(&serial->pending, expected, sizeof(*expected)) != 0
		|| serial->formation != thread->formation || serial->fence_need_set != thread->needs
		|| serial->fence_admission_set != thread->admissions)
		return false;
	return cluster_formation_witness_revalidate_nowait(thread->formation)
			   == CLUSTER_FORMATION_WITNESS_READY
		   && cluster_external_fence_need_set_revalidate_nowait(thread->needs, thread->formation,
																&reason)
		   && cluster_external_fence_revalidate_set_nowait(thread->admissions, thread->needs,
														   thread->formation, &reason);
}

ClusterWalPinResult
cluster_wal_retention_pending_publish_begin(const ClusterRecoveryDutyKey *duty,
											const ClusterControlPendingToken *expected,
											ClusterWalRootPublishGuard **out_guard)
{
	ClusterWalRootPublishGuard *guard;
	if (out_guard == NULL || *out_guard != NULL || CurrentResourceOwner == NULL
		|| !cluster_control_pending_token_matches(expected, duty))
		return CLUSTER_WAL_PIN_INVALID;
	if (active_root_publish_guard != NULL)
		return CLUSTER_WAL_PIN_CAPACITY;
	if (!pending_pin_released_current(duty, expected))
		return CLUSTER_WAL_PIN_STALE;
	guard = palloc0(sizeof(*guard));
	guard->magic = CLUSTER_WAL_ROOT_PUBLISH_MAGIC;
	guard->owner_pid = MyProcPid;
	guard->owner = CurrentResourceOwner;
	guard->thread_id = duty->origin_thread_id;
	guard->borrowed_from_pin = true;
	active_root_publish_guard = guard;
	*out_guard = guard;
	return CLUSTER_WAL_PIN_OK;
}

bool
cluster_wal_retention_pending_publish_current(const ClusterWalRootPublishGuard *guard,
											  const ClusterRecoveryDutyKey *duty,
											  const ClusterControlPendingToken *expected)
{
	return guard != NULL && guard == active_root_publish_guard && duty != NULL
		   && guard->magic == CLUSTER_WAL_ROOT_PUBLISH_MAGIC && guard->owner_pid == MyProcPid
		   && guard->owner == CurrentResourceOwner && guard->borrowed_from_pin
		   && guard->thread_id == duty->origin_thread_id
		   && pending_pin_released_current(duty, expected);
}

bool
cluster_wal_retention_root_publish_sealed_current(const ClusterWalRootPublishGuard *guard,
												  const ClusterControlRootReadToken *expected_root)
{
	const ClusterWalRootPublishGuard *member;
	ClusterWalPinThread *thread;
	PgracExternalFenceDenyReason reason;

	/* PGRAC: the sealed pin survives confirmed IR release. Recheck only
	 * borrowed owner evidence here: the caller already holds CF and performs
	 * its own exact root CAS. Never recursively read/acquire CF.
	 * Author: SqlRush <sqlrush@gmail.com> */
	if (guard == NULL || guard != active_root_publish_guard || expected_root == NULL
		|| guard->magic != CLUSTER_WAL_ROOT_PUBLISH_MAGIC || guard->owner_pid != MyProcPid
		|| guard->owner != CurrentResourceOwner)
		return false;
	member = root_publish_member(guard, expected_root->origin_thread_id);
	if (member == NULL || !member->borrowed_from_pin || !member->converted_from_pin
		|| member->pin != active_pin || !member->walr.held || member->walr.release_uncertain
		|| member->walr.request.lockmode != ExclusiveLock
		|| !walr_request_current(&member->walr.request) || !pin_valid(active_pin)
		|| active_pin->poisoned || active_pin->state != CLUSTER_WAL_PIN_STATE_SEALED)
		return false;
	thread = pin_find_thread(active_pin, member->thread_id);
	if (thread == NULL || thread->serial == NULL || thread->serial->held
		|| thread->serial->release_uncertain
		|| memcmp(&thread->root_read, expected_root, sizeof(*expected_root)) != 0
		|| !pin_thread_walr_current(active_pin, thread))
		return false;
	return cluster_formation_witness_revalidate_nowait(thread->formation)
			   == CLUSTER_FORMATION_WITNESS_READY
		   && cluster_external_fence_need_set_revalidate_nowait(thread->needs, thread->formation,
																&reason)
		   && cluster_external_fence_revalidate_set_nowait(thread->admissions, thread->needs,
														   thread->formation, &reason);
}

static void
walr_resource_release_callback(ResourceReleasePhase phase, bool isCommit, bool isTopLevel,
							   void *arg)
{
	(void)isCommit;
	(void)isTopLevel;
	(void)arg;
	if (phase != RESOURCE_RELEASE_BEFORE_LOCKS)
		return;

	if (active_reuse_guard != NULL && active_reuse_guard->owner == CurrentResourceOwner) {
		ClusterLockAcquireResult lock_result;
		ClusterWalPinThread *pin_thread = NULL;

		if (active_reuse_guard->walr.converted_from_pin) {
			pin_thread = pin_find_thread(active_reuse_guard->pin_or_null,
										 active_reuse_guard->duty.origin_thread_id);
			if (pin_thread == NULL || !pin_thread->walr.held
				|| pin_thread->serial != active_reuse_guard->serial_or_null)
				elog(FATAL, "lost WALR retained-source holder during action cleanup");
		}

		lock_result = walr_request_release_actual(&active_reuse_guard->walr.acquire_request);
		if (lock_result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED)
			elog(FATAL, "could not confirm WALR action-guard cleanup");
		active_reuse_guard->walr.held = false;
		if (pin_thread != NULL) {
			/* The S->X conversion mutated the same GES holder, so the S6
			 * above is the sole coordinated release.  Drop only the original
			 * process-local S leg here and prevent pin cleanup from issuing a
			 * second S6 for the same holder. */
			walr_native_lock_release_or_fatal(&pin_thread->walr.request);
			pin_thread->walr.held = false;
			pin_thread->walr.release_uncertain = false;
		}
		wal_reuse_guard_close_handles(active_reuse_guard);
		active_reuse_guard = NULL;
	}
	if (active_e1_context != NULL && active_e1_context->owner == CurrentResourceOwner) {
		ClusterLockAcquireResult lock_result;

		lock_result = walr_request_release_actual(&active_e1_context->coarse_walr.acquire_request);
		if (lock_result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED)
			elog(FATAL, "could not confirm coarse WAL-retention cleanup");
		active_e1_context->coarse_walr.held = false;
		cluster_formation_witness_destroy(&active_e1_context->formation);
		explicit_bzero(active_e1_context, sizeof(*active_e1_context));
		active_e1_context = NULL;
	}
	if (active_action_context != NULL && active_action_context->owner == CurrentResourceOwner) {
		cluster_formation_witness_destroy(&active_action_context->formation);
		explicit_bzero(active_action_context, sizeof(*active_action_context));
		active_action_context = NULL;
	}
	if (active_root_publish_guard != NULL
		&& active_root_publish_guard->owner == CurrentResourceOwner) {
		ClusterWalRootPublishGuard *guard = active_root_publish_guard;

		for (uint16 i = guard->nmembers ? guard->nmembers : 1; i > 0; i--) {
			ClusterWalRootPublishGuard *member = guard->nmembers ? &guard->members[i - 1] : guard;
			ClusterWalPinThread *thread;

			if (!member->converted_from_pin)
				continue;
			thread = pin_find_thread(member->pin, member->thread_id);
			/* ERROR surrenders each converted coordinated holder rather
			 * than trying to reconstruct S after an uncertain downgrade. */
			if (member->pin != active_pin || thread == NULL || !thread->walr.held
				|| !member->walr.held
				|| walr_request_release_actual(&member->walr.request)
					   != CLUSTER_LOCK_ACQUIRE_OK_GRANTED)
				elog(FATAL, "could not confirm WALR exclusive root-publisher cleanup");
			walr_native_lock_release_or_fatal(&thread->walr.request);
			thread->walr.held = false;
			thread->walr.release_uncertain = false;
			member->walr.held = false;
			member->converted_from_pin = false;
			member->pin->poisoned = true;
		}
		if (cluster_wal_retention_root_publish_end(&guard) != CLUSTER_WALR_RELEASE_CONFIRMED)
			elog(FATAL, "could not confirm WALR root-publisher cleanup");
	}
	if (active_pin != NULL && active_pin->owner == CurrentResourceOwner) {
		ClusterWalRetentionPin *pin = active_pin;

		if (pin->handed_off)
			pin->poisoned = true; /* original typed destructor still owns all debt */
		else {
			if (pin_release_locks(pin) != CLUSTER_WALR_RELEASE_CONFIRMED)
				elog(FATAL, "could not confirm WALR retained-source cleanup");
			active_pin = NULL;
			pin_free(pin);
		}
	}
	if (active_read_pin != NULL && active_read_pin->owner == CurrentResourceOwner) {
		ClusterWalReadPinV1 *pin = active_read_pin;
		ClusterWalrReleaseResult result;

		if (read_pin_job_owner_cleanup(pin, isCommit))
			return;
		result = cluster_wal_read_pin_release_v1(&pin);

		if (result != CLUSTER_WALR_RELEASE_CONFIRMED) {
			if (cluster_trace_control_config && CritSectionCount == 0)
				ereport(LOG,
						(errmsg("PGRAC_FAMILY=WALR_RELEASE task=read_scope_cleanup"
								" node=%d pid=%d role=%d proc_exit=%d release_result=%d",
								cluster_node_id, MyProcPid, (int)MyBackendType,
								proc_exit_inprogress, (int)result)));
			elog(FATAL, "could not confirm WALR read-scope cleanup");
		}
	}
}

static bool
wal_reuse_guard_valid(const ClusterWalReuseActionGuard *guard)
{
	return guard != NULL && guard->magic == CLUSTER_WAL_REUSE_GUARD_MAGIC
		   && guard->version == CLUSTER_WAL_REUSE_GUARD_VERSION && guard->owner_pid == MyProcPid
		   && guard->self_address == (uintptr_t)guard && guard->owner == CurrentResourceOwner
		   && CurrentResourceOwner != NULL && guard->state <= CLUSTER_WAL_GUARD_BOOKKEPT
		   && (guard->flags & ~CLUSTER_WAL_GUARD_F_KNOWN_MASK) == 0;
}

ClusterWalReuseGuardResult
cluster_wal_reuse_guard_init(ClusterWalReuseActionGuard *guard,
							 ClusterWalReuseDenyReason *out_reason)
{
	static const ClusterWalReuseActionGuard zero_guard;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (guard == NULL || CurrentResourceOwner == NULL
		|| memcmp(guard, &zero_guard, sizeof(*guard)) != 0) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	guard->magic = CLUSTER_WAL_REUSE_GUARD_MAGIC;
	guard->version = CLUSTER_WAL_REUSE_GUARD_VERSION;
	guard->state = CLUSTER_WAL_GUARD_EMPTY;
	guard->owner_pid = MyProcPid;
	guard->self_address = (uintptr_t)guard;
	guard->source_dir_handle = (intptr_t)-1;
	guard->source_handle = (intptr_t)-1;
	guard->fork_source_handle = (intptr_t)-1;
	guard->owner = CurrentResourceOwner;
	return CLUSTER_WAL_GUARD_OK;
}

static bool
wal_reuse_request_has_no_source(const ClusterWalReuseGuardRequest *request)
{
	static const ClusterWalFileIdentity zero_file;

	return request->source_kind == CLUSTER_WAL_INSTALL_SOURCE_NONE
		   && memcmp(&request->source_carrier, &zero_file, sizeof(zero_file)) == 0
		   && request->fork_lsn == InvalidXLogRecPtr
		   && request->source_coverage_start == InvalidXLogRecPtr
		   && request->source_coverage_end == InvalidXLogRecPtr;
}

static bool
wal_reuse_request_source_valid(const ClusterWalReuseGuardRequest *request)
{
	XLogRecPtr segment_start;
	XLogRecPtr segment_end;

	if (request->file.segno > UINT64_MAX / (uint64)wal_segment_size)
		return false;
	segment_start = (XLogRecPtr)(request->file.segno * (uint64)wal_segment_size);
	if (segment_start > UINT64_MAX - (uint64)wal_segment_size)
		return false;
	segment_end = segment_start + (uint64)wal_segment_size;
	if (request->entry == CLUSTER_WAL_REUSE_E3_ARCHIVE_END)
		return request->source_kind == CLUSTER_WAL_INSTALL_SOURCE_FORK_COPY_TEMP
			   && cluster_wal_file_identity_valid(&request->source_carrier, wal_segment_size)
			   && request->source_carrier.kind == CLUSTER_WAL_FILE_NORMAL
			   && request->source_carrier.segno == request->file.segno
			   && request->source_carrier.tli != request->file.tli
			   && request->fork_lsn > segment_start && request->fork_lsn < segment_end
			   && request->source_coverage_start == segment_start
			   && request->source_coverage_end == request->fork_lsn;
	if (request->entry == CLUSTER_WAL_REUSE_E6_ARCHIVE_KEEP)
		return request->source_kind == CLUSTER_WAL_INSTALL_SOURCE_ARCHIVE_STAGE
			   && memcmp(&request->source_carrier, &request->file, sizeof(request->file)) == 0
			   && request->fork_lsn == InvalidXLogRecPtr
			   && request->source_coverage_start >= segment_start
			   && request->source_coverage_start < request->source_coverage_end
			   && request->source_coverage_end <= segment_end;
	return false;
}

static bool
wal_reuse_request_shape_valid(const ClusterWalReuseGuardRequest *request)
{
	bool no_source;

	if (request == NULL
		|| !cluster_wal_file_identity_valid(&request->file, wal_segment_size)
		/* The v1 predicate regenerates the old 40-byte claim checksum. V2
		 * requires the actual exact-generation claim in open_target instead;
		 * skipping that obsolete predicate is not claim/root admission. */
		|| (!cluster_shared_config && !cluster_recovery_duty_key_valid_v1(&request->duty))
		|| !root_token_matches_identity(&request->root_read, &request->duty)
		|| request->file.thread_id != request->duty.origin_thread_id || request->formation == NULL)
		return false;
	no_source = wal_reuse_request_has_no_source(request);
	switch (request->entry) {
	case CLUSTER_WAL_REUSE_E1_CHECKPOINT_RESTARTPOINT:
	case CLUSTER_WAL_REUSE_E2_APPLY_TIMELINE_SWITCH:
		return request->action == CLUSTER_WAL_ACTION_RETIRE_RECYCLE_OR_REMOVE && no_source;
	case CLUSTER_WAL_REUSE_E3_ARCHIVE_END:
		if (request->action == CLUSTER_WAL_ACTION_RETIRE_RECYCLE_OR_REMOVE)
			return no_source;
		return (request->action == CLUSTER_WAL_ACTION_FORCE_REPLACE
				|| request->action == CLUSTER_WAL_ACTION_CREATE_ABSENT)
			   && wal_reuse_request_source_valid(request);
	case CLUSTER_WAL_REUSE_E4_PARTIAL_RENAME:
		return request->action == CLUSTER_WAL_ACTION_RENAME_PARTIAL && no_source;
	case CLUSTER_WAL_REUSE_E6_ARCHIVE_KEEP:
		return (request->action == CLUSTER_WAL_ACTION_ARCHIVE_REPLACE
				|| request->action == CLUSTER_WAL_ACTION_CREATE_ABSENT)
			   && wal_reuse_request_source_valid(request);
	case CLUSTER_WAL_REUSE_E5_RESTORE_STAGING:
	case CLUSTER_WAL_REUSE_E7_EXTERNAL_CLEANUP:
	default:
		return false;
	}
}

#ifndef WIN32
static int64
wal_reuse_stat_mtime_ns(const struct stat *st)
{
#ifdef __APPLE__
	return (int64)st->st_mtimespec.tv_sec * INT64_C(1000000000) + st->st_mtimespec.tv_nsec;
#else
	return (int64)st->st_mtim.tv_sec * INT64_C(1000000000) + st->st_mtim.tv_nsec;
#endif
}

static int64
wal_reuse_stat_ctime_ns(const struct stat *st)
{
#ifdef __APPLE__
	return (int64)st->st_ctimespec.tv_sec * INT64_C(1000000000) + st->st_ctimespec.tv_nsec;
#else
	return (int64)st->st_ctim.tv_sec * INT64_C(1000000000) + st->st_ctim.tv_nsec;
#endif
}

static bool
wal_reuse_same_leaf_stat(const struct stat *left, const struct stat *right)
{
	return left->st_dev == right->st_dev && left->st_ino == right->st_ino
		   && left->st_mode == right->st_mode && left->st_size == right->st_size
		   && wal_reuse_stat_mtime_ns(left) == wal_reuse_stat_mtime_ns(right)
		   && wal_reuse_stat_ctime_ns(left) == wal_reuse_stat_ctime_ns(right);
}
#endif

static bool
wal_reuse_target_basename(const ClusterWalFileIdentity *file, char *basename, Size basename_size)
{
	char normal[XLOG_FNAME_LEN + 1];
	int written;

	XLogFileName(normal, file->tli, file->segno, wal_segment_size);
	if (file->kind == CLUSTER_WAL_FILE_PARTIAL)
		written = snprintf(basename, basename_size, "%s.partial", normal);
	else
		written = snprintf(basename, basename_size, "%s", normal);
	return written > 0 && written < (int)basename_size;
}

#ifndef WIN32
static bool
wal_reuse_v2_owned(const struct stat *st, bool directory)
{
	return (directory ? S_ISDIR(st->st_mode) : S_ISREG(st->st_mode)) && st->st_uid == geteuid()
		   && (st->st_mode & (S_IWGRP | S_IWOTH)) == 0;
}

/* PGRAC: no allocation/crypto/throwing backend call with raw target FDs held.
 * Initial target selection compares these bytes with the authenticated claim;
 * later checks compare with the original exact object stamp.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static bool
wal_reuse_v2_claim_read(int dirfd, uint8 out[CLUSTER_WAL_CLAIM_V2_BYTES])
{
	uint8 bytes[CLUSTER_WAL_CLAIM_V2_BYTES + 1];
	struct stat before, after, named;
	int fd;
	size_t used = 0;
	bool ok = false;

	memset(out, 0, CLUSTER_WAL_CLAIM_V2_BYTES);
	fd = openat(dirfd, CLUSTER_WAL_THREAD_CLAIM_FILENAME,
				O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC | PG_BINARY);
	if (fd < 0)
		return false;
	if (fstat(fd, &before) != 0 || !wal_reuse_v2_owned(&before, false)
		|| before.st_size != CLUSTER_WAL_CLAIM_V2_BYTES)
		goto done;
	while (used < sizeof(bytes)) {
		ssize_t n = read(fd, bytes + used, sizeof(bytes) - used);
		if (n < 0 && errno == EINTR)
			continue;
		if (n < 0)
			goto done;
		if (n == 0)
			break;
		used += n;
	}
	ok = used == CLUSTER_WAL_CLAIM_V2_BYTES && fstat(fd, &after) == 0
		 && fstatat(dirfd, CLUSTER_WAL_THREAD_CLAIM_FILENAME, &named, AT_SYMLINK_NOFOLLOW) == 0
		 && wal_reuse_same_leaf_stat(&before, &after) && wal_reuse_same_leaf_stat(&after, &named);
done:
	if (close(fd) != 0)
		ok = false;
	if (ok)
		memcpy(out, bytes, CLUSTER_WAL_CLAIM_V2_BYTES);
	return ok;
}
#endif

static bool
wal_reuse_stamp_held_target(const ClusterWalFileIdentity *file, uint64 system_identifier, int dirfd,
							int fd, ClusterWalFileObjectStamp *out_stamp)
{
#ifndef WIN32
	char basename[MAXFNAMELEN];
	uint8 header_bytes[SizeOfXLogLongPHD];
	XLogLongPageHeaderData header;
	ClusterWalFileIdentity parsed;
	struct stat dir_stat;
	struct stat before;
	struct stat named_before;
	struct stat after;
	struct stat named_after;
	int at_flags;

	memset(out_stamp, 0, sizeof(*out_stamp));
#ifdef AT_SYMLINK_NOFOLLOW
	at_flags = AT_SYMLINK_NOFOLLOW;
#else
	return false;
#endif
	if (dirfd < 0 || fd < 0 || !wal_reuse_target_basename(file, basename, sizeof(basename))
		|| fstat(dirfd, &dir_stat) != 0 || !S_ISDIR(dir_stat.st_mode) || fstat(fd, &before) != 0
		|| !S_ISREG(before.st_mode) || before.st_size < (off_t)SizeOfXLogLongPHD
		|| fstatat(dirfd, basename, &named_before, at_flags) != 0
		|| !wal_reuse_same_leaf_stat(&before, &named_before)
		|| pread(fd, header_bytes, sizeof(header_bytes), 0) != (ssize_t)sizeof(header_bytes)
		|| fstat(fd, &after) != 0 || fstatat(dirfd, basename, &named_after, at_flags) != 0
		|| !wal_reuse_same_leaf_stat(&before, &after)
		|| !wal_reuse_same_leaf_stat(&after, &named_after)
		|| !cluster_wal_file_identity_parse(basename, file->thread_id, wal_segment_size, &parsed)
		|| memcmp(&parsed, file, sizeof(parsed)) != 0)
		return false;
	memset(&header, 0, sizeof(header));
	memcpy(&header, header_bytes, Min(sizeof(header), sizeof(header_bytes)));
	if (!cluster_wal_file_long_header_matches(&parsed, &header, system_identifier,
											  wal_segment_size))
		return false;
	if (cluster_shared_config) {
		if (!wal_reuse_v2_owned(&dir_stat, true) || !wal_reuse_v2_owned(&after, false)
			|| !wal_reuse_v2_claim_read(dirfd, out_stamp->generation_claim))
			return false;
		out_stamp->generation_claim_length = CLUSTER_WAL_CLAIM_V2_BYTES;
	}
	out_stamp->platform = CLUSTER_WAL_OBJECT_POSIX;
	out_stamp->directory_device = (uint64)dir_stat.st_dev;
	out_stamp->directory_file_id_lo = (uint64)dir_stat.st_ino;
	out_stamp->file_device = (uint64)after.st_dev;
	out_stamp->file_id_lo = (uint64)after.st_ino;
	out_stamp->size_bytes = (uint64)after.st_size;
	out_stamp->mtime_ns = wal_reuse_stat_mtime_ns(&after);
	out_stamp->ctime_ns = wal_reuse_stat_ctime_ns(&after);
	out_stamp->mode_bits = (uint32)after.st_mode;
	out_stamp->parsed_identity = parsed;
	out_stamp->long_header = header;
	return true;
#else
	(void)file;
	(void)system_identifier;
	(void)dirfd;
	(void)fd;
	memset(out_stamp, 0, sizeof(*out_stamp));
	return false;
#endif
}

#ifndef WIN32
/* Current native writer only. Historical/recovery namespace selection remains
 * blocked until its root/history purpose adapter supplies the exact reference.
 * No path fallback or "newest generation" inference is permitted.
 */
static bool
wal_reuse_open_v2_target(const ClusterWalFileIdentity *file, const ClusterRecoveryDutyKey *duty,
						 ClusterWalFileObjectStamp *out_stamp, intptr_t *out_dir_handle,
						 intptr_t *out_handle)
{
	ClusterWalSourceRef ref;
	ClusterWalThreadClaimV2 claim;
	uint8 expected[CLUSTER_WAL_CLAIM_V2_BYTES];
	const int flags = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
	char thread[32], generation[48], basename[MAXFNAMELEN];
	int parents[2] = { -1, -1 };
	int dirfd = -1, fd = -1;
	struct stat st;
	bool ok = false;

	/* This call can use backend crypto resources, before any raw target FD. */
	if (!cluster_wal_thread_current_v2_ref(&ref) || duty == NULL
		|| memcmp(duty, &ref.claim.identity, sizeof(*duty)) != 0
		|| file->thread_id != duty->origin_thread_id || file->tli != ref.timeline
		|| cluster_wal_claim_v2_read(cluster_wal_threads_dir, &ref.claim, &claim)
			   != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| cluster_wal_claim_v2_encode(&claim, expected) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return false;
	snprintf(thread, sizeof(thread), "thread_%u", duty->origin_thread_id);
	snprintf(generation, sizeof(generation), "generation_" UINT64_FORMAT,
			 duty->origin_owner_incarnation);
	if (!wal_reuse_target_basename(file, basename, sizeof(basename)))
		return false;
	parents[0] = open(cluster_wal_threads_dir, flags);
	if (parents[0] < 0 || fstat(parents[0], &st) != 0 || !wal_reuse_v2_owned(&st, true))
		goto done;
	parents[1] = openat(parents[0], thread, flags);
	if (parents[1] < 0 || fstat(parents[1], &st) != 0 || !wal_reuse_v2_owned(&st, true))
		goto done;
	dirfd = openat(parents[1], generation, flags);
	if (dirfd < 0 || fstat(dirfd, &st) != 0 || !wal_reuse_v2_owned(&st, true))
		goto done;
	fd = openat(dirfd, basename, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC | PG_BINARY);
	if (fd < 0 || !wal_reuse_stamp_held_target(file, duty->system_identifier, dirfd, fd, out_stamp)
		|| out_stamp->generation_claim_length != sizeof(expected)
		|| memcmp(out_stamp->generation_claim, expected, sizeof(expected)) != 0)
		goto done;
	ok = true;
done:
	for (size_t i = 0; i < lengthof(parents); ++i)
		if (parents[i] >= 0 && close(parents[i]) != 0)
			ok = false;
	if (ok) {
		*out_dir_handle = dirfd;
		*out_handle = fd;
	} else {
		if (fd >= 0)
			close(fd);
		if (dirfd >= 0)
			close(dirfd);
		memset(out_stamp, 0, sizeof(*out_stamp));
	}
	return ok;
}
#endif

static bool
wal_reuse_open_target(const ClusterWalFileIdentity *file, const ClusterRecoveryDutyKey *duty,
					  ClusterWalFileObjectStamp *out_stamp, intptr_t *out_dir_handle,
					  intptr_t *out_handle)
{
#ifndef WIN32
	char dirname[32];
	char dirpath[MAXPGPATH];
	char basename[MAXFNAMELEN];
	int dirfd;
	int fd;
	int dir_flags = O_RDONLY;
	int open_flags = O_RDONLY;

	*out_dir_handle = (intptr_t)-1;
	*out_handle = (intptr_t)-1;
	if (cluster_wal_threads_dir == NULL || cluster_wal_threads_dir[0] == '\0')
		return false;
	if (cluster_shared_config)
		return wal_reuse_open_v2_target(file, duty, out_stamp, out_dir_handle, out_handle);
	cluster_wal_thread_dir_name(file->thread_id, dirname, sizeof(dirname));
	if (dirname[0] == '\0'
		|| snprintf(dirpath, sizeof(dirpath), "%s/%s", cluster_wal_threads_dir, dirname)
			   >= (int)sizeof(dirpath)
		|| !wal_reuse_target_basename(file, basename, sizeof(basename)))
		return false;
#ifdef O_DIRECTORY
	dir_flags |= O_DIRECTORY;
#endif
#ifdef O_CLOEXEC
	dir_flags |= O_CLOEXEC;
	open_flags |= O_CLOEXEC;
#endif
#ifdef O_NOFOLLOW
	open_flags |= O_NOFOLLOW;
#endif
	dirfd = open(dirpath, dir_flags);
	if (dirfd < 0)
		return false;
	fd = openat(dirfd, basename, open_flags);
	if (fd < 0
		|| !wal_reuse_stamp_held_target(file, duty->system_identifier, dirfd, fd, out_stamp)) {
		if (fd >= 0)
			close(fd);
		close(dirfd);
		return false;
	}
	*out_dir_handle = (intptr_t)dirfd;
	*out_handle = (intptr_t)fd;
	return true;
#else
	(void)file;
	(void)duty;
	memset(out_stamp, 0, sizeof(*out_stamp));
	*out_dir_handle = (intptr_t)-1;
	*out_handle = (intptr_t)-1;
	return false;
#endif
}

/* The physical leg already pins the exact current generation. Old writer
 * directories remain wholly untouched: neither lifecycle nor a larger LSN
 * in this generation retires history. Pins share the conservative thread WALR.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static ClusterWalReuseGuardResult
wal_reuse_current_v2_root(const ClusterWalReuseGuardRequest *request, ClusterWalRootFold *fold,
						  ClusterControlRootSnapshot *target_root,
						  ClusterWalReuseDenyReason *out_reason)
{
	ClusterControlRootReadToken token;
	ClusterControlRootResult result;
	ClusterWalRetentionInterval *interval;
	XLogSegNo first, last;
	uint32 flags = CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID
				   | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID
				   | CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID;

	fold_unknown(fold);
	memset(target_root, 0, sizeof(*target_root));
	if (request->file.thread_id != 0
		&& request->entry != CLUSTER_WAL_REUSE_E1_CHECKPOINT_RESTARTPOINT) {
		*out_reason = CLUSTER_WAL_DENY_THREAD_SCOPE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	result = cluster_control_root_v3_read_retention_current(&request->duty, target_root, &token);
	if (!control_root_read_ready(result)) {
		*out_reason = CLUSTER_WAL_DENY_ROOT_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (memcmp(&token, &request->root_read, sizeof(token)) != 0
		|| memcmp(&target_root->identity, &request->duty, sizeof(request->duty)) != 0) {
		*out_reason = CLUSTER_WAL_DENY_ROOT_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (target_root->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
		|| (target_root->root_flags & flags) != flags || target_root->checkpoint_tli == 0
		|| target_root->checkpoint_tli != target_root->tail_tli
		|| target_root->checkpoint_lower_lsn == InvalidXLogRecPtr
		|| target_root->validated_tail_lsn_exclusive <= target_root->checkpoint_lower_lsn) {
		*out_reason = CLUSTER_WAL_DENY_ROOT_REQUIRED;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	/* PRE2: a checkpoint-less initializer terminal remains a physical input
	 * until an explicit consumer proves closure.  Do not let a fresh
	 * reservation or INSTALL silently prune that history; conservatively block
	 * reuse while the selected current root still carries any terminal. */
	{
		bool terminal_blocked = false;
		ClusterControlRootResult terminal_result
			= cluster_control_root_v3_terminal_history_blocked(&request->duty, &terminal_blocked);
		if (!control_root_read_ready(terminal_result)) {
			*out_reason = CLUSTER_WAL_DENY_ROOT_UNAVAILABLE;
			return CLUSTER_WAL_GUARD_BLOCKED;
		}
		if (terminal_blocked) {
			*out_reason = CLUSTER_WAL_DENY_ROOT_REQUIRED;
			return CLUSTER_WAL_GUARD_BLOCKED;
		}
	}
	interval = &fold->intervals[0];
	interval->thread_id = request->duty.origin_thread_id;
	interval->tli = target_root->checkpoint_tli;
	interval->start_lsn = target_root->checkpoint_lower_lsn;
	interval->end_lsn = target_root->validated_tail_lsn_exclusive;
	if (!cluster_wal_retention_interval_segment_bounds(interval, wal_segment_size, &first, &last)
		|| (request->file.thread_id != 0
			&& (request->file.tli != interval->tli || request->file.segno >= first))) {
		fold_unknown(fold);
		*out_reason = CLUSTER_WAL_DENY_ROOT_REQUIRED;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	fold->result = CLUSTER_WAL_FOLD_BOUNDED;
	fold->nintervals = 1;
	fold->floor_by_thread[request->duty.origin_thread_id - 1] = first;
	return CLUSTER_WAL_GUARD_OK;
}

static ClusterWalReuseGuardResult
wal_reuse_preflight_roots(const ClusterWalReuseGuardRequest *request, ClusterWalRootFold *fold,
						  ClusterControlRootSnapshot *target_root,
						  ClusterWalReuseDenyReason *out_reason)
{
	ClusterFormationSnapshotV1 formation_snapshot;
	ClusterFenceAuthorityProof authority;
	ClusterWalRootFoldInput inputs[CLUSTER_WAL_RETENTION_MAX_THREADS];
	uint16 witness_thread = 0;
	uint16 i;

	memset(&formation_snapshot, 0, sizeof(formation_snapshot));
	memset(&authority, 0, sizeof(authority));
	memset(inputs, 0, sizeof(inputs));
	if (!cluster_formation_witness_copy_classification_v1(request->formation, &witness_thread,
														  &authority, &formation_snapshot)
		|| witness_thread != request->duty.origin_thread_id
		|| cluster_formation_witness_revalidate_nowait(request->formation)
			   != CLUSTER_FORMATION_WITNESS_READY) {
		*out_reason = CLUSTER_WAL_DENY_FORMATION_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (cluster_shared_config) {
		ClusterWalReuseGuardResult result
			= wal_reuse_current_v2_root(request, fold, target_root, out_reason);
		if (result == CLUSTER_WAL_GUARD_OK
			&& cluster_formation_witness_revalidate_nowait(request->formation)
				   != CLUSTER_FORMATION_WITNESS_READY) {
			fold_unknown(fold);
			*out_reason = CLUSTER_WAL_DENY_FORMATION_STALE;
			return CLUSTER_WAL_GUARD_BLOCKED;
		}
		return result;
	}
	for (i = 0; i < CLUSTER_WAL_RETENTION_MAX_THREADS; i++) {
		ClusterMembershipState state
			= (ClusterMembershipState)formation_snapshot.membership.membership_state[i];
		ClusterControlRootIdentity discovered_identity;
		ClusterControlRootReadToken token;
		ClusterControlRootResult result;

		if (state == CLUSTER_MEMBER_ABSENT)
			continue;
		if (state < CLUSTER_MEMBER_DEAD || state > CLUSTER_MEMBER_REMOVED) {
			*out_reason = CLUSTER_WAL_DENY_FORMATION_STALE;
			return CLUSTER_WAL_GUARD_BLOCKED;
		}
		inputs[i].configured = true;
		memset(&token, 0, sizeof(token));
		if (i + 1 == request->duty.origin_thread_id) {
			result = cluster_control_root_read_canonical(i + 1, &request->duty,
														 CLUSTER_CONTROL_ROOT_READ_STRONG,
														 &inputs[i].snapshot, &token);
		} else {
			ClusterControlRootSnapshot bootstrap;

			result = cluster_control_root_read_canonical(
				i + 1, NULL, CLUSTER_CONTROL_ROOT_READ_BOOTSTRAP_VALIDATE, &bootstrap, NULL);
			if (!control_root_read_ready(result)) {
				inputs[i].read_result = result;
				continue;
			}
			discovered_identity = bootstrap.identity;
			result = cluster_control_root_read_canonical(i + 1, &discovered_identity,
														 CLUSTER_CONTROL_ROOT_READ_STRONG,
														 &inputs[i].snapshot, &token);
		}
		inputs[i].read_result = result;
		if (i + 1 == request->duty.origin_thread_id) {
			if (!control_root_read_ready(result)) {
				*out_reason = CLUSTER_WAL_DENY_ROOT_UNAVAILABLE;
				return CLUSTER_WAL_GUARD_BLOCKED;
			}
			if (memcmp(&token, &request->root_read, sizeof(token)) != 0) {
				*out_reason = CLUSTER_WAL_DENY_ROOT_STALE;
				return CLUSTER_WAL_GUARD_BLOCKED;
			}
			*target_root = inputs[i].snapshot;
		}
	}
	if (cluster_formation_witness_revalidate_nowait(request->formation)
		!= CLUSTER_FORMATION_WITNESS_READY) {
		*out_reason = CLUSTER_WAL_DENY_FORMATION_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (!cluster_wal_retention_fold_validated_roots(inputs, CLUSTER_WAL_RETENTION_MAX_THREADS,
													wal_segment_size, fold)
		|| fold->result == CLUSTER_WAL_FOLD_UNKNOWN) {
		*out_reason = CLUSTER_WAL_DENY_ROOT_REQUIRED;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	return CLUSTER_WAL_GUARD_OK;
}

ClusterWalReuseGuardResult
cluster_wal_reuse_guard_preflight(ClusterWalReuseActionGuard *guard,
								  const ClusterWalReuseGuardRequest *request,
								  PgracExternalFenceNeedSetV1 **out_needs,
								  ClusterWalReuseDenyReason *out_reason)
{
	ClusterWalFileObjectStamp target_stamp;
	ClusterWalRootFold fold;
	ClusterControlRootSnapshot target_root;
	PgracExternalFenceNeedSetV1 *needs = NULL;
	ClusterWalReuseGuardResult result;
	PgracExternalFenceDenyReason fence_reason = PGRAC_EXTERNAL_FENCE_DENY_NONE;
	uint32 i;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_reuse_guard_valid(guard) || guard->state != CLUSTER_WAL_GUARD_EMPTY
		|| out_needs == NULL || *out_needs != NULL) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if (!wal_reuse_request_shape_valid(request)) {
		*out_reason = CLUSTER_WAL_DENY_INVALID_IDENTITY;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if (request->source_kind != CLUSTER_WAL_INSTALL_SOURCE_NONE) {
		*out_reason = CLUSTER_WAL_DENY_INSTALL_SOURCE_UNPROVEN;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (!wal_reuse_open_target(&request->file, &request->duty, &target_stamp,
							   &guard->source_dir_handle, &guard->source_handle)) {
		*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	memset(&fold, 0, sizeof(fold));
	memset(&target_root, 0, sizeof(target_root));
	result = wal_reuse_preflight_roots(request, &fold, &target_root, out_reason);
	if (result != CLUSTER_WAL_GUARD_OK)
		return result;
	for (i = 0; i < fold.nintervals; i++)
		if (cluster_wal_retention_interval_intersects_file(&fold.intervals[i], &request->file,
														   wal_segment_size)) {
			*out_reason = CLUSTER_WAL_DENY_ROOT_REQUIRED;
			return CLUSTER_WAL_GUARD_BLOCKED;
		}
	if (target_root.lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED) {
		if (cluster_external_fence_need_set_build(&request->duty, request->formation, &needs)
				!= PGRAC_EXTERNAL_FENCE_NEED_SET_OK
			|| needs == NULL || cluster_external_fence_need_set_count(needs) == 0
			|| cluster_external_fence_need_set_count(needs) > CLUSTER_MAX_NODES
			|| cluster_external_fence_need_set_digest(needs) == NULL
			|| !cluster_external_fence_need_set_revalidate_nowait(needs, request->formation,
																  &fence_reason)) {
			if (needs != NULL)
				cluster_external_fence_need_set_release(&needs);
			*out_reason = CLUSTER_WAL_DENY_FENCE_UNAVAILABLE;
			return CLUSTER_WAL_GUARD_BLOCKED;
		}
	}
	guard->entry = request->entry;
	guard->action = request->action;
	guard->file = request->file;
	guard->pre_action_stamp = target_stamp;
	guard->source_kind = request->source_kind;
	guard->source_carrier = request->source_carrier;
	guard->fork_lsn = request->fork_lsn;
	guard->source_coverage_start = request->source_coverage_start;
	guard->source_coverage_end = request->source_coverage_end;
	guard->duty = request->duty;
	guard->root_read = request->root_read;
	guard->formation = request->formation;
	guard->needs_or_null = needs;
	guard->state = CLUSTER_WAL_GUARD_PREFLIGHTED;
	*out_needs = needs;
	return CLUSTER_WAL_GUARD_OK;
}

ClusterWalReuseGuardResult
cluster_wal_reuse_guard_preflight_active_recovery(ClusterWalReuseActionGuard *guard,
												  const ClusterWalFileIdentity *file,
												  ClusterWalReuseEntry entry,
												  ClusterRecoverySerialGuard **out_serial,
												  ClusterWalRetentionPin **out_pin,
												  ClusterWalReuseDenyReason *out_reason)
{
	ClusterWalPinThread *thread;
	ClusterWalFileObjectStamp target_stamp;
	uint32 i;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (out_serial == NULL || out_pin == NULL || *out_serial != NULL || *out_pin != NULL
		|| !wal_reuse_guard_valid(guard) || guard->state != CLUSTER_WAL_GUARD_EMPTY || file == NULL
		|| !cluster_wal_file_identity_valid(file, wal_segment_size)
		|| entry != CLUSTER_WAL_REUSE_E2_APPLY_TIMELINE_SWITCH || !pin_valid(active_pin)
		|| active_pin->poisoned
		|| (active_pin->state != CLUSTER_WAL_PIN_STATE_BOUND_ONE
			&& active_pin->state != CLUSTER_WAL_PIN_STATE_BOUND_SET)) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	thread = pin_find_thread(active_pin, file->thread_id);
	if (thread == NULL || thread->serial == NULL || thread->formation == NULL
		|| thread->needs == NULL || thread->admissions == NULL || !thread->walr.held
		|| thread->walr.release_uncertain
		|| !root_token_matches_recovery_duty(&thread->root_read, &thread->duty)
		|| cluster_wal_retention_pin_revalidate(active_pin) != CLUSTER_WAL_PIN_OK) {
		*out_reason = CLUSTER_WAL_DENY_SERIAL_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	for (i = 0; i < thread->nintervals; i++)
		if (cluster_wal_retention_interval_intersects_file(&thread->intervals[i], file,
														   wal_segment_size)) {
			*out_reason = CLUSTER_WAL_DENY_ROOT_REQUIRED;
			return CLUSTER_WAL_GUARD_BLOCKED;
		}
	if (!wal_reuse_open_target(file, &thread->duty, &target_stamp, &guard->source_dir_handle,
							   &guard->source_handle)) {
		*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	guard->entry = entry;
	guard->action = CLUSTER_WAL_ACTION_RETIRE_RECYCLE_OR_REMOVE;
	guard->file = *file;
	guard->pre_action_stamp = target_stamp;
	guard->source_kind = CLUSTER_WAL_INSTALL_SOURCE_NONE;
	guard->duty = thread->duty;
	guard->root_read = thread->root_read;
	guard->formation = thread->formation;
	guard->needs_or_null = thread->needs;
	guard->admissions_or_null = thread->admissions;
	guard->state = CLUSTER_WAL_GUARD_FENCE_ADMITTED_OR_NA;
	*out_serial = thread->serial;
	*out_pin = active_pin;
	return CLUSTER_WAL_GUARD_OK;
}

ClusterWalReuseGuardResult
cluster_wal_reuse_guard_fence_admitted_nowait(
	ClusterWalReuseActionGuard *guard, const PgracExternalFenceAdmissionSetV1 *admissions_or_null,
	ClusterWalReuseDenyReason *out_reason)
{
	const PgracExternalFenceWriterSetDigest *need_digest;
	const PgracExternalFenceWriterSetDigest *admission_digest;
	PgracExternalFenceDenyReason fence_reason = PGRAC_EXTERNAL_FENCE_DENY_NONE;
	uint32 need_count;
	uint32 admission_count;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_reuse_guard_valid(guard) || guard->state != CLUSTER_WAL_GUARD_PREFLIGHTED
		|| guard->formation == NULL) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if (cluster_formation_witness_revalidate_nowait(guard->formation)
		!= CLUSTER_FORMATION_WITNESS_READY) {
		*out_reason = CLUSTER_WAL_DENY_FORMATION_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (guard->needs_or_null == NULL) {
		if (admissions_or_null != NULL) {
			*out_reason = CLUSTER_WAL_DENY_FENCE_UNAVAILABLE;
			return CLUSTER_WAL_GUARD_BLOCKED;
		}
		guard->state = CLUSTER_WAL_GUARD_FENCE_ADMITTED_OR_NA;
		return CLUSTER_WAL_GUARD_OK;
	}
	if (admissions_or_null == NULL) {
		*out_reason = CLUSTER_WAL_DENY_FENCE_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	need_count = cluster_external_fence_need_set_count(guard->needs_or_null);
	admission_count = cluster_external_fence_admission_set_count(admissions_or_null);
	need_digest = cluster_external_fence_need_set_digest(guard->needs_or_null);
	admission_digest = cluster_external_fence_admission_set_digest(admissions_or_null);
	if (need_count == 0 || need_count > CLUSTER_MAX_NODES || admission_count != need_count
		|| need_digest == NULL || admission_digest == NULL
		|| memcmp(need_digest, admission_digest, sizeof(*need_digest)) != 0) {
		*out_reason = CLUSTER_WAL_DENY_FENCE_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (!cluster_external_fence_need_set_revalidate_nowait(guard->needs_or_null, guard->formation,
														   &fence_reason)
		|| !cluster_external_fence_revalidate_set_nowait(admissions_or_null, guard->needs_or_null,
														 guard->formation, &fence_reason)) {
		*out_reason = CLUSTER_WAL_DENY_FENCE_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	guard->admissions_or_null = admissions_or_null;
	guard->state = CLUSTER_WAL_GUARD_FENCE_ADMITTED_OR_NA;
	return CLUSTER_WAL_GUARD_OK;
}

static uint64
wal_retention_monotonic_us(void)
{
	instr_time now;
	int64 ns;

	INSTR_TIME_SET_CURRENT(now);
	ns = INSTR_TIME_GET_NANOSEC(now);
	return ns <= 0 ? 0 : (uint64)ns / UINT64_C(1000);
}

static bool
wal_retention_e1_context_valid(const ClusterWalRetentionE1Context *context)
{
	return context != NULL && context->magic == CLUSTER_WAL_E1_CONTEXT_MAGIC
		   && context->thread_id > 0 && context->thread_id <= CLUSTER_WAL_RETENTION_MAX_THREADS
		   && context->reserved == 0 && context->owner_pid == MyProcPid
		   && context->owner == CurrentResourceOwner && context->formation != NULL;
}

static bool
wal_retention_e1_read_root(ClusterWalRetentionE1Context *context, bool discover_identity,
						   ClusterControlRootSnapshot *out_snapshot,
						   ClusterControlRootReadToken *out_token)
{
	ClusterControlRootIdentity identity;
	ClusterControlRootSnapshot bootstrap;
	ClusterControlRootResult result;

	if (cluster_shared_config) {
		ClusterWalSourceRef ref;
		if (!cluster_wal_thread_current_v2_ref(&ref)
			|| ref.claim.identity.origin_thread_id != context->thread_id)
			return false;
		identity = discover_identity ? ref.claim.identity : context->duty;
		if (memcmp(&identity, &ref.claim.identity, sizeof(identity)) != 0)
			return false;
		result = cluster_control_root_v3_read_retention_current(&identity, out_snapshot, out_token);
		if (!control_root_read_ready(result)
			|| memcmp(&out_snapshot->identity, &identity, sizeof(identity)) != 0
			|| !root_token_matches_identity(out_token, &identity))
			return false;
		context->duty = identity;
		context->root_read = *out_token;
		return true;
	}
	if (discover_identity) {
		result = cluster_control_root_read_canonical(context->thread_id, NULL,
													 CLUSTER_CONTROL_ROOT_READ_BOOTSTRAP_VALIDATE,
													 &bootstrap, NULL);
		if (!control_root_read_ready(result))
			return false;
		identity = bootstrap.identity;
	} else
		identity = context->duty;
	result = cluster_control_root_read_canonical(
		context->thread_id, &identity, CLUSTER_CONTROL_ROOT_READ_STRONG, out_snapshot, out_token);
	if (!control_root_read_ready(result)
		|| memcmp(&out_snapshot->identity, &identity, sizeof(identity)) != 0
		|| !root_token_matches_identity(out_token, &identity))
		return false;
	context->duty = identity;
	context->root_read = *out_token;
	return true;
}

ClusterWalReuseGuardResult
cluster_wal_retention_e1_coarse_begin(ClusterWalRetentionE1Context *context, uint16 thread_id,
									  ClusterWalRootFoldResult *out_fold_result,
									  XLogSegNo *out_floor_segno,
									  ClusterWalReuseDenyReason *out_reason)
{
	static const ClusterWalRetentionE1Context zero_context;
	ClusterWalReuseGuardRequest request;
	ClusterWalRootFold fold;
	ClusterControlRootSnapshot own_root;
	ClusterControlRootSnapshot target_root;
	ClusterControlRootReadToken own_token;
	ClusterLockAcquireRequest lock_request;
	ClusterLockAcquireResult lock_result;
	ClusterWalReuseGuardResult result;
	ClusterWalReuseDenyReason saved_reason;
	ClusterFormationWitnessResult formation_result;

	if (out_fold_result != NULL)
		*out_fold_result = CLUSTER_WAL_FOLD_UNKNOWN;
	if (out_floor_segno != NULL)
		*out_floor_segno = 0;
	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (context == NULL || out_fold_result == NULL || out_floor_segno == NULL
		|| CurrentResourceOwner == NULL || thread_id == 0
		|| thread_id > CLUSTER_WAL_RETENTION_MAX_THREADS
		|| memcmp(context, &zero_context, sizeof(*context)) != 0 || active_e1_context != NULL
		|| active_action_context != NULL || active_reuse_guard != NULL || active_pin != NULL
		|| active_root_publish_guard != NULL || active_read_pin != NULL) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	context->magic = CLUSTER_WAL_E1_CONTEXT_MAGIC;
	context->thread_id = thread_id;
	context->owner_pid = MyProcPid;
	context->owner = CurrentResourceOwner;
	formation_result = cluster_formation_witness_build_live_wait(
		thread_id, CLUSTER_WAL_REUSE_FENCE_TIMEOUT_MS, &context->formation);
	if (formation_result != CLUSTER_FORMATION_WITNESS_READY) {
		*out_reason = CLUSTER_WAL_DENY_FORMATION_STALE;
		explicit_bzero(context, sizeof(*context));
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	memset(&own_root, 0, sizeof(own_root));
	memset(&own_token, 0, sizeof(own_token));
	if (!wal_retention_e1_read_root(context, true, &own_root, &own_token)) {
		cluster_formation_witness_destroy(&context->formation);
		explicit_bzero(context, sizeof(*context));
		*out_reason = CLUSTER_WAL_DENY_ROOT_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}

	memset(&lock_request, 0, sizeof(lock_request));
	if (!cluster_wal_retention_resid_encode(thread_id, &lock_request.resid)) {
		cluster_formation_witness_destroy(&context->formation);
		explicit_bzero(context, sizeof(*context));
		*out_reason = CLUSTER_WAL_DENY_INVALID_IDENTITY;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	lock_request.lockmode = ExclusiveLock;
	lock_request.op = CLUSTER_LOCK_OP_REQUEST;
	lock_request.current_mode = NoLock;
	lock_request.lockmethod_id = DEFAULT_LOCKMETHOD;
	lock_request.dontwait = true;
	lock_request.sessionLock = false;
	lock_request.caller_local_start_ts_ms = (uint64)(GetCurrentTimestamp() / 1000);
	lock_request.timeout_ms = 1;
	lock_request.wait_event = WAIT_EVENT_CLUSTER_GES_REPLY_WAIT;
	walr_resource_ensure_callback();
	lock_result = walr_request_acquire_actual(&lock_request);
	if (lock_result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED) {
		cluster_formation_witness_destroy(&context->formation);
		explicit_bzero(context, sizeof(*context));
		*out_reason = CLUSTER_WAL_DENY_GES_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	context->coarse_walr.resid = lock_request.resid;
	context->coarse_walr.mode = ExclusiveLock;
	context->coarse_walr.held = true;
	context->coarse_walr.coordinated = true;
	context->coarse_walr.acquire_request = lock_request;
	context->coarse_walr.owner = CurrentResourceOwner;
	context->state = CLUSTER_WAL_E1_STATE_COARSE_HELD;
	active_e1_context = context;

	memset(&request, 0, sizeof(request));
	request.duty = context->duty;
	request.root_read = context->root_read;
	request.formation = context->formation;
	memset(&fold, 0, sizeof(fold));
	memset(&target_root, 0, sizeof(target_root));
	result = wal_reuse_preflight_roots(&request, &fold, &target_root, out_reason);
	if (result == CLUSTER_WAL_GUARD_OK
		&& !walr_request_current(&context->coarse_walr.acquire_request)) {
		*out_reason = CLUSTER_WAL_DENY_GES_UNAVAILABLE;
		result = CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (result == CLUSTER_WAL_GUARD_OK && fold.result == CLUSTER_WAL_FOLD_BOUNDED
		&& fold.floor_by_thread[thread_id - 1] == 0) {
		*out_reason = CLUSTER_WAL_DENY_ROOT_REQUIRED;
		result = CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (result != CLUSTER_WAL_GUARD_OK) {
		saved_reason = *out_reason;
		if (cluster_wal_retention_e1_coarse_release(context, out_reason)
			!= CLUSTER_WALR_RELEASE_CONFIRMED) {
			*out_reason = CLUSTER_WAL_DENY_RELEASE_UNCERTAIN;
			return CLUSTER_WAL_GUARD_RELEASE_UNCERTAIN;
		}
		cluster_wal_retention_e1_finish(context);
		*out_reason = saved_reason;
		return result;
	}
	*out_fold_result = fold.result;
	if (fold.result == CLUSTER_WAL_FOLD_BOUNDED)
		*out_floor_segno = fold.floor_by_thread[thread_id - 1];
	return CLUSTER_WAL_GUARD_OK;
}

ClusterWalrReleaseResult
cluster_wal_retention_e1_coarse_release(ClusterWalRetentionE1Context *context,
										ClusterWalReuseDenyReason *out_reason)
{
	ClusterLockAcquireResult lock_result;
	uint64 now_us;

	if (out_reason == NULL)
		return CLUSTER_WALR_RELEASE_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_retention_e1_context_valid(context)
		|| context->state != CLUSTER_WAL_E1_STATE_COARSE_HELD || active_e1_context != context
		|| !context->coarse_walr.held) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WALR_RELEASE_INVALID;
	}
	lock_result = walr_request_release_actual(&context->coarse_walr.acquire_request);
	if (lock_result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED) {
		context->coarse_walr.release_uncertain = true;
		*out_reason = CLUSTER_WAL_DENY_RELEASE_UNCERTAIN;
		return CLUSTER_WALR_RELEASE_UNCONFIRMED;
	}
	context->coarse_walr.held = false;
	context->coarse_walr.coordinated = false;
	context->coarse_walr.mode = NoLock;
	memset(&context->coarse_walr.acquire_request, 0, sizeof(context->coarse_walr.acquire_request));
	active_e1_context = NULL;
	context->state = CLUSTER_WAL_E1_STATE_FILES;
	now_us = wal_retention_monotonic_us();
	if (now_us == 0
		|| now_us > UINT64_MAX - (uint64)CLUSTER_WAL_REUSE_FENCE_TIMEOUT_MS * UINT64_C(1000)) {
		*out_reason = CLUSTER_WAL_DENY_FENCE_UNAVAILABLE;
		return CLUSTER_WALR_RELEASE_INVALID;
	}
	context->provider_deadline_us
		= now_us + (uint64)CLUSTER_WAL_REUSE_FENCE_TIMEOUT_MS * UINT64_C(1000);
	return CLUSTER_WALR_RELEASE_CONFIRMED;
}

bool
cluster_wal_retention_active_pin_present(void)
{
	return active_pin != NULL;
}

ClusterWalReuseGuardResult
cluster_wal_retention_action_begin(ClusterWalRetentionE1Context *context, uint16 thread_id,
								   ClusterWalReuseDenyReason *out_reason)
{
	static const ClusterWalRetentionE1Context zero_context;
	ClusterControlRootSnapshot own_root;
	ClusterControlRootReadToken own_token;
	ClusterFormationWitnessResult formation_result;
	uint64 now_us;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (context == NULL || CurrentResourceOwner == NULL || thread_id == 0
		|| thread_id > CLUSTER_WAL_RETENTION_MAX_THREADS
		|| memcmp(context, &zero_context, sizeof(*context)) != 0 || active_action_context != NULL
		|| active_e1_context != NULL || active_reuse_guard != NULL || active_pin != NULL
		|| active_root_publish_guard != NULL || active_read_pin != NULL) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	context->magic = CLUSTER_WAL_E1_CONTEXT_MAGIC;
	context->thread_id = thread_id;
	context->state = CLUSTER_WAL_E1_STATE_FILES;
	context->owner_pid = MyProcPid;
	context->owner = CurrentResourceOwner;
	formation_result = cluster_formation_witness_build_live_wait(
		thread_id, CLUSTER_WAL_REUSE_FENCE_TIMEOUT_MS, &context->formation);
	if (formation_result != CLUSTER_FORMATION_WITNESS_READY) {
		*out_reason = CLUSTER_WAL_DENY_FORMATION_STALE;
		explicit_bzero(context, sizeof(*context));
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	memset(&own_root, 0, sizeof(own_root));
	memset(&own_token, 0, sizeof(own_token));
	if (!wal_retention_e1_read_root(context, true, &own_root, &own_token)) {
		cluster_formation_witness_destroy(&context->formation);
		explicit_bzero(context, sizeof(*context));
		*out_reason = CLUSTER_WAL_DENY_ROOT_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	now_us = wal_retention_monotonic_us();
	if (now_us == 0
		|| now_us > UINT64_MAX - (uint64)CLUSTER_WAL_REUSE_FENCE_TIMEOUT_MS * UINT64_C(1000)) {
		cluster_formation_witness_destroy(&context->formation);
		explicit_bzero(context, sizeof(*context));
		*out_reason = CLUSTER_WAL_DENY_FENCE_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	context->provider_deadline_us
		= now_us + (uint64)CLUSTER_WAL_REUSE_FENCE_TIMEOUT_MS * UINT64_C(1000);
	walr_resource_ensure_callback();
	active_action_context = context;
	return CLUSTER_WAL_GUARD_OK;
}

ClusterWalReuseGuardResult
cluster_wal_retention_action_preflight(ClusterWalRetentionE1Context *context,
									   const ClusterWalFileIdentity *file,
									   ClusterWalReuseEntry entry,
									   ClusterWalReuseActionGuard *guard,
									   PgracExternalFenceNeedSetV1 **out_needs,
									   ClusterWalReuseDenyReason *out_reason)
{
	ClusterControlRootSnapshot own_root;
	ClusterControlRootReadToken own_token;
	ClusterWalReuseGuardRequest request;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_retention_e1_context_valid(context) || active_action_context != context
		|| context->state != CLUSTER_WAL_E1_STATE_FILES || context->coarse_walr.held || file == NULL
		|| guard == NULL || entry != CLUSTER_WAL_REUSE_E2_APPLY_TIMELINE_SWITCH || out_needs == NULL
		|| *out_needs != NULL) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	memset(&own_root, 0, sizeof(own_root));
	memset(&own_token, 0, sizeof(own_token));
	if (!wal_retention_e1_read_root(context, false, &own_root, &own_token)) {
		*out_reason = CLUSTER_WAL_DENY_ROOT_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	memset(&request, 0, sizeof(request));
	request.file = *file;
	request.entry = entry;
	request.action = CLUSTER_WAL_ACTION_RETIRE_RECYCLE_OR_REMOVE;
	request.source_kind = CLUSTER_WAL_INSTALL_SOURCE_NONE;
	request.duty = context->duty;
	request.root_read = context->root_read;
	request.formation = context->formation;
	return cluster_wal_reuse_guard_preflight(guard, &request, out_needs, out_reason);
}

void
cluster_wal_retention_action_finish(ClusterWalRetentionE1Context *context)
{
	if (context == NULL || context->magic == 0)
		return;
	if (!wal_retention_e1_context_valid(context) || active_action_context != context
		|| context->coarse_walr.held)
		return;
	cluster_formation_witness_destroy(&context->formation);
	explicit_bzero(context, sizeof(*context));
	active_action_context = NULL;
}

ClusterWalReuseGuardResult
cluster_wal_retention_e1_preflight(ClusterWalRetentionE1Context *context,
								   const ClusterWalFileIdentity *file,
								   ClusterWalReuseActionGuard *guard,
								   PgracExternalFenceNeedSetV1 **out_needs,
								   ClusterWalReuseDenyReason *out_reason)
{
	ClusterControlRootSnapshot own_root;
	ClusterControlRootReadToken own_token;
	ClusterWalReuseGuardRequest request;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_retention_e1_context_valid(context) || context->state != CLUSTER_WAL_E1_STATE_FILES
		|| context->coarse_walr.held || file == NULL || guard == NULL || out_needs == NULL
		|| *out_needs != NULL) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	memset(&own_root, 0, sizeof(own_root));
	memset(&own_token, 0, sizeof(own_token));
	if (!wal_retention_e1_read_root(context, false, &own_root, &own_token)) {
		*out_reason = CLUSTER_WAL_DENY_ROOT_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	memset(&request, 0, sizeof(request));
	request.file = *file;
	request.entry = CLUSTER_WAL_REUSE_E1_CHECKPOINT_RESTARTPOINT;
	request.action = CLUSTER_WAL_ACTION_RETIRE_RECYCLE_OR_REMOVE;
	request.source_kind = CLUSTER_WAL_INSTALL_SOURCE_NONE;
	request.duty = context->duty;
	request.root_read = context->root_read;
	request.formation = context->formation;
	return cluster_wal_reuse_guard_preflight(guard, &request, out_needs, out_reason);
}

ClusterWalReuseGuardResult
cluster_wal_retention_e1_fence_wait(ClusterWalRetentionE1Context *context,
									ClusterWalReuseActionGuard *guard,
									PgracExternalFenceNeedSetV1 *needs,
									PgracExternalFenceAdmissionSetV1 **out_admissions,
									ClusterWalReuseDenyReason *out_reason)
{
	PgracExternalFenceVerdict verdict;
	uint64 now_us;
	uint64 remaining_us;
	int timeout_ms;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_retention_e1_context_valid(context) || context->state != CLUSTER_WAL_E1_STATE_FILES
		|| guard == NULL || out_admissions == NULL || *out_admissions != NULL
		|| guard->needs_or_null != needs) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if (needs == NULL)
		return cluster_wal_reuse_guard_fence_admitted_nowait(guard, NULL, out_reason);
	now_us = wal_retention_monotonic_us();
	if (now_us == 0 || now_us >= context->provider_deadline_us) {
		*out_reason = CLUSTER_WAL_DENY_FENCE_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	remaining_us = context->provider_deadline_us - now_us;
	timeout_ms = (int)Min((remaining_us + UINT64_C(999)) / UINT64_C(1000),
						  (uint64)CLUSTER_WAL_REUSE_FENCE_TIMEOUT_MS);
	if (timeout_ms < 1)
		timeout_ms = 1;
	verdict = cluster_external_fence_admit_set_wait(needs, context->formation, timeout_ms,
													out_admissions);
	if (verdict != PGRAC_EXTERNAL_FENCE_WRITE_EXCLUDED || *out_admissions == NULL) {
		*out_reason = CLUSTER_WAL_DENY_FENCE_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	return cluster_wal_reuse_guard_fence_admitted_nowait(guard, *out_admissions, out_reason);
}

void
cluster_wal_retention_e1_finish(ClusterWalRetentionE1Context *context)
{
	ClusterWalReuseDenyReason reason;

	if (context == NULL || context->magic == 0)
		return;
	if (!wal_retention_e1_context_valid(context))
		return;
	if (context->coarse_walr.held
		&& cluster_wal_retention_e1_coarse_release(context, &reason)
			   != CLUSTER_WALR_RELEASE_CONFIRMED)
		elog(FATAL, "could not confirm coarse WAL-retention release");
	cluster_formation_witness_destroy(&context->formation);
	explicit_bzero(context, sizeof(*context));
}

static bool
wal_reuse_guard_fence_current(const ClusterWalReuseActionGuard *guard,
							  ClusterWalReuseDenyReason *out_reason)
{
	const PgracExternalFenceWriterSetDigest *need_digest;
	const PgracExternalFenceWriterSetDigest *admission_digest;
	PgracExternalFenceDenyReason fence_reason = PGRAC_EXTERNAL_FENCE_DENY_NONE;
	uint32 need_count;
	uint32 admission_count;

	if (cluster_formation_witness_revalidate_nowait(guard->formation)
		!= CLUSTER_FORMATION_WITNESS_READY) {
		*out_reason = CLUSTER_WAL_DENY_FORMATION_STALE;
		return false;
	}
	if (guard->needs_or_null == NULL) {
		if (guard->admissions_or_null != NULL) {
			*out_reason = CLUSTER_WAL_DENY_FENCE_UNAVAILABLE;
			return false;
		}
		return true;
	}
	if (guard->admissions_or_null == NULL) {
		*out_reason = CLUSTER_WAL_DENY_FENCE_UNAVAILABLE;
		return false;
	}
	need_count = cluster_external_fence_need_set_count(guard->needs_or_null);
	admission_count = cluster_external_fence_admission_set_count(guard->admissions_or_null);
	need_digest = cluster_external_fence_need_set_digest(guard->needs_or_null);
	admission_digest = cluster_external_fence_admission_set_digest(guard->admissions_or_null);
	if (need_count == 0 || need_count > CLUSTER_MAX_NODES || admission_count != need_count
		|| need_digest == NULL || admission_digest == NULL
		|| memcmp(need_digest, admission_digest, sizeof(*need_digest)) != 0) {
		*out_reason = CLUSTER_WAL_DENY_FENCE_UNAVAILABLE;
		return false;
	}
	if (!cluster_external_fence_need_set_revalidate_nowait(guard->needs_or_null, guard->formation,
														   &fence_reason)
		|| !cluster_external_fence_revalidate_set_nowait(
			guard->admissions_or_null, guard->needs_or_null, guard->formation, &fence_reason)) {
		*out_reason = CLUSTER_WAL_DENY_FENCE_STALE;
		return false;
	}
	return true;
}

static ClusterWalReuseGuardResult
wal_reuse_guard_rollback_x(ClusterWalReuseActionGuard *guard, ClusterWalReuseGuardResult result,
						   ClusterWalReuseDenyReason reason, ClusterWalReuseDenyReason *out_reason)
{
	ClusterLockAcquireResult lock_result;

	lock_result = walr_request_release_actual(&guard->walr.acquire_request);
	if (lock_result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED) {
		guard->walr.release_uncertain = true;
		*out_reason = CLUSTER_WAL_DENY_RELEASE_UNCERTAIN;
		return CLUSTER_WAL_GUARD_RELEASE_UNCERTAIN;
	}
	guard->walr.held = false;
	guard->walr.coordinated = false;
	memset(&guard->walr.acquire_request, 0, sizeof(guard->walr.acquire_request));
	memset(&guard->walr.resid, 0, sizeof(guard->walr.resid));
	guard->walr.mode = NoLock;
	guard->state = CLUSTER_WAL_GUARD_FENCE_ADMITTED_OR_NA;
	active_reuse_guard = NULL;
	*out_reason = reason;
	return result;
}

ClusterWalReuseGuardResult
cluster_wal_reuse_guard_arm(ClusterWalReuseActionGuard *guard,
							ClusterRecoverySerialGuard *held_serial_or_null,
							ClusterWalRetentionPin *held_pin_or_null,
							ClusterWalReuseDenyReason *out_reason)
{
	ClusterWalReuseGuardRequest request;
	ClusterWalFileObjectStamp current_stamp;
	ClusterWalRootFold fold;
	ClusterControlRootSnapshot target_root;
	ClusterLockAcquireRequest lock_request;
	ClusterLockAcquireResult lock_result;
	ClusterWalReuseGuardResult result;
	uint32 i;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_reuse_guard_valid(guard) || guard->state != CLUSTER_WAL_GUARD_FENCE_ADMITTED_OR_NA
		|| active_reuse_guard != NULL || active_read_pin != NULL) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if ((held_serial_or_null == NULL) != (held_pin_or_null == NULL)) {
		*out_reason = CLUSTER_WAL_DENY_INVALID_IDENTITY;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if (held_serial_or_null != NULL) {
		ClusterWalPinThread *thread;
		ClusterResId expected_resid;
		bool cleanup_required = false;

		thread = pin_find_thread(held_pin_or_null, guard->duty.origin_thread_id);
		if (thread == NULL || held_pin_or_null->poisoned
			|| (held_pin_or_null->state != CLUSTER_WAL_PIN_STATE_BOUND_ONE
				&& held_pin_or_null->state != CLUSTER_WAL_PIN_STATE_BOUND_SET)
			|| active_root_publish_guard != NULL || thread->serial != held_serial_or_null
			|| memcmp(&thread->duty, &guard->duty, sizeof(guard->duty)) != 0
			|| memcmp(&thread->root_read, &guard->root_read, sizeof(guard->root_read)) != 0
			|| thread->formation != guard->formation || thread->needs != guard->needs_or_null
			|| thread->admissions != guard->admissions_or_null
			|| !serial_matches_thread(held_serial_or_null, thread)
			|| cluster_wal_retention_pin_revalidate(held_pin_or_null) != CLUSTER_WAL_PIN_OK
			|| !thread->walr.held || thread->walr.release_uncertain
			|| thread->walr.request.lockmode != ShareLock
			|| thread->walr.request.holder.request_id != thread->walr.request.request_id
			|| !walr_request_has_native_lock(&thread->walr.request)
			|| !cluster_wal_retention_resid_encode(guard->duty.origin_thread_id, &expected_resid)
			|| memcmp(&thread->walr.request.resid, &expected_resid, sizeof(expected_resid)) != 0) {
			*out_reason = CLUSTER_WAL_DENY_INVALID_IDENTITY;
			return CLUSTER_WAL_GUARD_BLOCKED;
		}

		lock_request = thread->walr.request;
		lock_request.lockmode = ExclusiveLock;
		lock_request.op = CLUSTER_LOCK_OP_CONVERT;
		lock_request.current_mode = ShareLock;
		lock_request.convert_old_request_id = thread->walr.request.request_id;
		lock_request.dontwait = true;
		lock_request.timeout_ms = 1;
		lock_request.wait_event = WAIT_EVENT_CLUSTER_GES_REPLY_WAIT;
		walr_resource_ensure_callback();
		lock_result = walr_request_convert_actual(&lock_request, 0, &cleanup_required);
		if (lock_result != CLUSTER_LOCK_ACQUIRE_OK_CONVERTED) {
			if (cleanup_required) {
				guard->serial_or_null = held_serial_or_null;
				guard->pin_or_null = held_pin_or_null;
				guard->walr.resid = lock_request.resid;
				guard->walr.mode = ExclusiveLock;
				guard->walr.held = true;
				guard->walr.coordinated = true;
				guard->walr.converted_from_pin = true;
				guard->walr.release_uncertain = true;
				guard->walr.acquire_request = lock_request;
				guard->walr.owner = CurrentResourceOwner;
				guard->state = CLUSTER_WAL_GUARD_WALR_X_HELD;
				held_pin_or_null->poisoned = true;
				active_reuse_guard = guard;
				*out_reason = CLUSTER_WAL_DENY_RELEASE_UNCERTAIN;
				return CLUSTER_WAL_GUARD_RELEASE_UNCERTAIN;
			}
			if (lock_result != CLUSTER_LOCK_ACQUIRE_NOT_AVAIL)
				held_pin_or_null->poisoned = true;
			*out_reason = CLUSTER_WAL_DENY_GES_UNAVAILABLE;
			return CLUSTER_WAL_GUARD_BLOCKED;
		}

		guard->serial_or_null = held_serial_or_null;
		guard->pin_or_null = held_pin_or_null;
		guard->walr.resid = lock_request.resid;
		guard->walr.mode = ExclusiveLock;
		guard->walr.held = true;
		guard->walr.coordinated = true;
		guard->walr.converted_from_pin = true;
		guard->walr.acquire_request = lock_request;
		guard->walr.owner = CurrentResourceOwner;
		guard->state = CLUSTER_WAL_GUARD_ARMED;
		active_reuse_guard = guard;
		return CLUSTER_WAL_GUARD_OK;
	}
	if (active_pin != NULL || active_root_publish_guard != NULL) {
		*out_reason = CLUSTER_WAL_DENY_PINNED;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	memset(&lock_request, 0, sizeof(lock_request));
	if (!cluster_wal_retention_resid_encode(guard->file.thread_id, &lock_request.resid)) {
		*out_reason = CLUSTER_WAL_DENY_INVALID_IDENTITY;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	lock_request.lockmode = ExclusiveLock;
	lock_request.op = CLUSTER_LOCK_OP_REQUEST;
	lock_request.current_mode = NoLock;
	lock_request.lockmethod_id = DEFAULT_LOCKMETHOD;
	lock_request.dontwait = true;
	lock_request.sessionLock = false;
	lock_request.caller_local_start_ts_ms = (uint64)(GetCurrentTimestamp() / 1000);
	lock_request.timeout_ms = 1;
	lock_request.wait_event = WAIT_EVENT_CLUSTER_GES_REPLY_WAIT;
	walr_resource_ensure_callback();
	lock_result = walr_request_acquire_actual(&lock_request);
	if (lock_result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED) {
		*out_reason = CLUSTER_WAL_DENY_GES_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	guard->walr.resid = lock_request.resid;
	guard->walr.mode = ExclusiveLock;
	guard->walr.held = true;
	guard->walr.coordinated = true;
	guard->walr.acquire_request = lock_request;
	guard->walr.owner = CurrentResourceOwner;
	guard->state = CLUSTER_WAL_GUARD_WALR_X_HELD;
	active_reuse_guard = guard;

	if (!wal_reuse_stamp_held_target(&guard->file, guard->duty.system_identifier,
									 (int)guard->source_dir_handle, (int)guard->source_handle,
									 &current_stamp)
		|| memcmp(&current_stamp, &guard->pre_action_stamp, sizeof(current_stamp)) != 0)
		return wal_reuse_guard_rollback_x(guard, CLUSTER_WAL_GUARD_BLOCKED,
										  CLUSTER_WAL_DENY_OBJECT_STALE, out_reason);
	memset(&request, 0, sizeof(request));
	request.file = guard->file;
	request.entry = guard->entry;
	request.action = guard->action;
	request.source_kind = guard->source_kind;
	request.source_carrier = guard->source_carrier;
	request.fork_lsn = guard->fork_lsn;
	request.source_coverage_start = guard->source_coverage_start;
	request.source_coverage_end = guard->source_coverage_end;
	request.duty = guard->duty;
	request.root_read = guard->root_read;
	request.formation = guard->formation;
	memset(&fold, 0, sizeof(fold));
	memset(&target_root, 0, sizeof(target_root));
	result = wal_reuse_preflight_roots(&request, &fold, &target_root, out_reason);
	if (result != CLUSTER_WAL_GUARD_OK)
		return wal_reuse_guard_rollback_x(guard, result, *out_reason, out_reason);
	if (!walr_request_current(&guard->walr.acquire_request))
		return wal_reuse_guard_rollback_x(guard, CLUSTER_WAL_GUARD_BLOCKED,
										  CLUSTER_WAL_DENY_GES_UNAVAILABLE, out_reason);
	for (i = 0; i < fold.nintervals; i++)
		if (cluster_wal_retention_interval_intersects_file(&fold.intervals[i], &guard->file,
														   wal_segment_size))
			return wal_reuse_guard_rollback_x(guard, CLUSTER_WAL_GUARD_BLOCKED,
											  CLUSTER_WAL_DENY_ROOT_REQUIRED, out_reason);
	if (!wal_reuse_guard_fence_current(guard, out_reason))
		return wal_reuse_guard_rollback_x(guard, CLUSTER_WAL_GUARD_BLOCKED, *out_reason,
										  out_reason);
	guard->state = CLUSTER_WAL_GUARD_ARMED;
	return CLUSTER_WAL_GUARD_OK;
}

static bool
wal_reuse_primary_physical_legal(const ClusterWalReuseActionGuard *guard,
								 ClusterWalReusePhysicalAction physical)
{
	switch (guard->action) {
	case CLUSTER_WAL_ACTION_RETIRE_RECYCLE_OR_REMOVE:
		return physical == CLUSTER_WAL_PHYSICAL_RECYCLE || physical == CLUSTER_WAL_PHYSICAL_REMOVE;
	case CLUSTER_WAL_ACTION_FORCE_REPLACE:
	case CLUSTER_WAL_ACTION_ARCHIVE_REPLACE:
		return physical == CLUSTER_WAL_PHYSICAL_REPLACE;
	case CLUSTER_WAL_ACTION_RENAME_PARTIAL:
		return physical == CLUSTER_WAL_PHYSICAL_RENAME_PARTIAL;
	case CLUSTER_WAL_ACTION_CREATE_ABSENT:
		return physical == CLUSTER_WAL_PHYSICAL_CREATE_ABSENT;
	default:
		return false;
	}
}

ClusterWalReuseGuardResult
cluster_wal_reuse_guard_l3_begin(ClusterWalReuseActionGuard *guard,
								 ClusterWalReusePhysicalAction physical,
								 ClusterWalReuseDenyReason *out_reason)
{
	ClusterWalFileObjectStamp current_stamp;
	ClusterWalPinThread *pin_thread;
	bool fallback;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_reuse_guard_valid(guard) || guard->state != CLUSTER_WAL_GUARD_ARMED
		|| active_reuse_guard != guard || !guard->walr.held || !guard->walr.coordinated
		|| guard->walr.mode != ExclusiveLock || guard->walr.release_uncertain
		|| !root_token_matches_identity(&guard->root_read, &guard->duty)) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if (!walr_request_current(&guard->walr.acquire_request)) {
		*out_reason = CLUSTER_WAL_DENY_GES_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (guard->walr.converted_from_pin) {
		pin_thread = pin_find_thread(guard->pin_or_null, guard->duty.origin_thread_id);
		if (pin_thread == NULL
			|| (guard->pin_or_null->state != CLUSTER_WAL_PIN_STATE_BOUND_ONE
				&& guard->pin_or_null->state != CLUSTER_WAL_PIN_STATE_BOUND_SET)
			|| pin_thread->serial != guard->serial_or_null
			|| memcmp(&pin_thread->duty, &guard->duty, sizeof(guard->duty)) != 0
			|| memcmp(&pin_thread->root_read, &guard->root_read, sizeof(guard->root_read)) != 0
			|| pin_thread->formation != guard->formation
			|| pin_thread->needs != guard->needs_or_null
			|| pin_thread->admissions != guard->admissions_or_null || !pin_thread->walr.held
			|| pin_thread->walr.release_uncertain
			|| cluster_wal_retention_pin_revalidate(guard->pin_or_null) != CLUSTER_WAL_PIN_OK
			|| !serial_matches_thread(guard->serial_or_null, pin_thread)) {
			*out_reason = CLUSTER_WAL_DENY_SERIAL_STALE;
			return CLUSTER_WAL_GUARD_BLOCKED;
		}
	}
	fallback = (guard->flags & CLUSTER_WAL_GUARD_F_PRIMARY_L3) != 0;
	if (!fallback) {
		if (!wal_reuse_primary_physical_legal(guard, physical)) {
			*out_reason = CLUSTER_WAL_DENY_INVALID_IDENTITY;
			return CLUSTER_WAL_GUARD_INVALID;
		}
	} else if (guard->action != CLUSTER_WAL_ACTION_RETIRE_RECYCLE_OR_REMOVE
			   || physical != CLUSTER_WAL_PHYSICAL_REMOVE
			   || (guard->flags
				   & (CLUSTER_WAL_GUARD_F_PRIMARY_RECYCLE | CLUSTER_WAL_GUARD_F_PRIMARY_ZERO))
					  != (CLUSTER_WAL_GUARD_F_PRIMARY_RECYCLE | CLUSTER_WAL_GUARD_F_PRIMARY_ZERO)
			   || (guard->flags & CLUSTER_WAL_GUARD_F_FALLBACK_L3) != 0) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if (!wal_reuse_guard_fence_current(guard, out_reason))
		return CLUSTER_WAL_GUARD_BLOCKED;
	if (!wal_reuse_stamp_held_target(&guard->file, guard->duty.system_identifier,
									 (int)guard->source_dir_handle, (int)guard->source_handle,
									 &current_stamp)
		|| memcmp(&current_stamp, &guard->pre_action_stamp, sizeof(current_stamp)) != 0) {
		*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (fallback)
		guard->flags |= CLUSTER_WAL_GUARD_F_FALLBACK_L3;
	else {
		guard->flags |= CLUSTER_WAL_GUARD_F_PRIMARY_L3;
		if (physical == CLUSTER_WAL_PHYSICAL_RECYCLE)
			guard->flags |= CLUSTER_WAL_GUARD_F_PRIMARY_RECYCLE;
	}
	return CLUSTER_WAL_GUARD_OK;
}

static bool
wal_reuse_guard_primary_physical(const ClusterWalReuseActionGuard *guard,
								 ClusterWalReusePhysicalAction *physical)
{
	switch (guard->action) {
	case CLUSTER_WAL_ACTION_RETIRE_RECYCLE_OR_REMOVE:
		*physical = (guard->flags & CLUSTER_WAL_GUARD_F_PRIMARY_RECYCLE) != 0
						? CLUSTER_WAL_PHYSICAL_RECYCLE
						: CLUSTER_WAL_PHYSICAL_REMOVE;
		return true;
	case CLUSTER_WAL_ACTION_FORCE_REPLACE:
	case CLUSTER_WAL_ACTION_ARCHIVE_REPLACE:
		*physical = CLUSTER_WAL_PHYSICAL_REPLACE;
		return true;
	case CLUSTER_WAL_ACTION_RENAME_PARTIAL:
		*physical = CLUSTER_WAL_PHYSICAL_RENAME_PARTIAL;
		return true;
	case CLUSTER_WAL_ACTION_CREATE_ABSENT:
		*physical = CLUSTER_WAL_PHYSICAL_CREATE_ABSENT;
		return true;
	default:
		return false;
	}
}

static ClusterWalTerminalOutcome
wal_reuse_terminal_for_physical(ClusterWalReusePhysicalAction physical)
{
	switch (physical) {
	case CLUSTER_WAL_PHYSICAL_REMOVE:
		return CLUSTER_WAL_TERMINAL_REMOVED;
	case CLUSTER_WAL_PHYSICAL_RECYCLE:
		return CLUSTER_WAL_TERMINAL_RECYCLED;
	case CLUSTER_WAL_PHYSICAL_REPLACE:
		return CLUSTER_WAL_TERMINAL_REPLACED;
	case CLUSTER_WAL_PHYSICAL_RENAME_PARTIAL:
		return CLUSTER_WAL_TERMINAL_RENAMED_PARTIAL;
	case CLUSTER_WAL_PHYSICAL_CREATE_ABSENT:
		return CLUSTER_WAL_TERMINAL_CREATED;
	default:
		return CLUSTER_WAL_TERMINAL_UNCHANGED;
	}
}

ClusterWalReuseGuardResult
cluster_wal_reuse_guard_confirm_zero_mutation(ClusterWalReuseActionGuard *guard,
											  ClusterWalReusePhysicalAction physical,
											  ClusterWalReuseDenyReason *out_reason)
{
	ClusterWalFileObjectStamp current_stamp;
	ClusterWalPinThread *pin_thread;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_reuse_guard_valid(guard) || guard->state != CLUSTER_WAL_GUARD_ARMED
		|| active_reuse_guard != guard || !guard->walr.held || !guard->walr.coordinated
		|| guard->walr.mode != ExclusiveLock || guard->walr.release_uncertain
		|| !root_token_matches_identity(&guard->root_read, &guard->duty)) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if (!walr_request_current(&guard->walr.acquire_request)) {
		*out_reason = CLUSTER_WAL_DENY_GES_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (guard->walr.converted_from_pin) {
		pin_thread = pin_find_thread(guard->pin_or_null, guard->duty.origin_thread_id);
		if (pin_thread == NULL
			|| (guard->pin_or_null->state != CLUSTER_WAL_PIN_STATE_BOUND_ONE
				&& guard->pin_or_null->state != CLUSTER_WAL_PIN_STATE_BOUND_SET)
			|| pin_thread->serial != guard->serial_or_null
			|| memcmp(&pin_thread->duty, &guard->duty, sizeof(guard->duty)) != 0
			|| memcmp(&pin_thread->root_read, &guard->root_read, sizeof(guard->root_read)) != 0
			|| pin_thread->formation != guard->formation
			|| pin_thread->needs != guard->needs_or_null
			|| pin_thread->admissions != guard->admissions_or_null || !pin_thread->walr.held
			|| pin_thread->walr.release_uncertain
			|| cluster_wal_retention_pin_revalidate(guard->pin_or_null) != CLUSTER_WAL_PIN_OK
			|| !serial_matches_thread(guard->serial_or_null, pin_thread)) {
			*out_reason = CLUSTER_WAL_DENY_SERIAL_STALE;
			return CLUSTER_WAL_GUARD_BLOCKED;
		}
	}
	if (!wal_reuse_guard_fence_current(guard, out_reason))
		return CLUSTER_WAL_GUARD_BLOCKED;
	if (!wal_reuse_stamp_held_target(&guard->file, guard->duty.system_identifier,
									 (int)guard->source_dir_handle, (int)guard->source_handle,
									 &current_stamp)
		|| memcmp(&current_stamp, &guard->pre_action_stamp, sizeof(current_stamp)) != 0) {
		*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	return cluster_wal_reuse_guard_note_zero_mutation(guard, physical, out_reason);
}

ClusterWalReuseGuardResult
cluster_wal_reuse_guard_note_zero_mutation(ClusterWalReuseActionGuard *guard,
										   ClusterWalReusePhysicalAction physical,
										   ClusterWalReuseDenyReason *out_reason)
{
	ClusterWalReusePhysicalAction expected;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_reuse_guard_valid(guard) || guard->state != CLUSTER_WAL_GUARD_ARMED
		|| (guard->flags & CLUSTER_WAL_GUARD_F_PRIMARY_L3) == 0) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if ((guard->flags & CLUSTER_WAL_GUARD_F_FALLBACK_L3) != 0) {
		if (physical != CLUSTER_WAL_PHYSICAL_REMOVE
			|| (guard->flags
				& (CLUSTER_WAL_GUARD_F_PRIMARY_RECYCLE | CLUSTER_WAL_GUARD_F_PRIMARY_ZERO))
				   != (CLUSTER_WAL_GUARD_F_PRIMARY_RECYCLE | CLUSTER_WAL_GUARD_F_PRIMARY_ZERO)
			|| (guard->flags & CLUSTER_WAL_GUARD_F_FALLBACK_ZERO) != 0) {
			*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
			return CLUSTER_WAL_GUARD_INVALID;
		}
		guard->flags |= CLUSTER_WAL_GUARD_F_FALLBACK_ZERO;
		return CLUSTER_WAL_GUARD_OK;
	}
	if ((guard->flags & CLUSTER_WAL_GUARD_F_PRIMARY_ZERO) != 0
		|| !wal_reuse_guard_primary_physical(guard, &expected) || physical != expected) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	guard->flags |= CLUSTER_WAL_GUARD_F_PRIMARY_ZERO;
	return CLUSTER_WAL_GUARD_OK;
}

ClusterWalReuseGuardResult
cluster_wal_reuse_guard_terminal_durable(ClusterWalReuseActionGuard *guard,
										 ClusterWalTerminalOutcome outcome,
										 ClusterWalReuseDenyReason *out_reason)
{
	ClusterWalReusePhysicalAction physical;
	ClusterWalTerminalOutcome expected;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_reuse_guard_valid(guard) || guard->state != CLUSTER_WAL_GUARD_ARMED
		|| (guard->flags & CLUSTER_WAL_GUARD_F_PRIMARY_L3) == 0) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if ((guard->flags & CLUSTER_WAL_GUARD_F_FALLBACK_L3) != 0) {
		if ((guard->flags & CLUSTER_WAL_GUARD_F_FALLBACK_ZERO) != 0) {
			*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
			return CLUSTER_WAL_GUARD_INVALID;
		}
		physical = CLUSTER_WAL_PHYSICAL_REMOVE;
	} else {
		if ((guard->flags & CLUSTER_WAL_GUARD_F_PRIMARY_ZERO) != 0
			|| !wal_reuse_guard_primary_physical(guard, &physical)) {
			*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
			return CLUSTER_WAL_GUARD_INVALID;
		}
	}
	expected = wal_reuse_terminal_for_physical(physical);
	if (outcome == CLUSTER_WAL_TERMINAL_UNCHANGED || outcome != expected) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	guard->outcome = outcome;
	guard->state = CLUSTER_WAL_GUARD_TERMINAL_DURABLE;
	return CLUSTER_WAL_GUARD_OK;
}

ClusterWalReuseGuardResult
cluster_wal_reuse_guard_remove(ClusterWalReuseActionGuard *guard,
							   ClusterWalReuseDenyReason *out_reason)
{
#ifndef WIN32
	ClusterWalFileObjectStamp current_stamp;
	ClusterWalReusePhysicalAction physical;
	ClusterWalReuseGuardResult result;
	char basename[MAXFNAMELEN];
	struct stat post_action;
	int dirfd;
	int at_flags;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_reuse_guard_valid(guard) || guard->state != CLUSTER_WAL_GUARD_ARMED
		|| active_reuse_guard != guard || !guard->walr.held || guard->walr.release_uncertain
		|| (guard->flags & CLUSTER_WAL_GUARD_F_PRIMARY_L3) == 0
		/* STOP-05 §15.5: the single recycle-to-remove fallback is the one
		 * legal shape where PRIMARY_ZERO may be set -- the recycle attempt
		 * changed zero bytes/names and the caller re-armed the same guard
		 * through the fallback L3.  A zero-mutation note on the fallback
		 * itself (FALLBACK_ZERO) or a PRIMARY_ZERO without the fallback L3
		 * is ambiguous and stays GUARD_STATE. */
		|| (guard->flags & CLUSTER_WAL_GUARD_F_FALLBACK_ZERO) != 0
		|| ((guard->flags & CLUSTER_WAL_GUARD_F_PRIMARY_ZERO) != 0
			&& (guard->flags & CLUSTER_WAL_GUARD_F_FALLBACK_L3) == 0)) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if (!walr_request_current(&guard->walr.acquire_request)) {
		*out_reason = CLUSTER_WAL_DENY_GES_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if ((guard->flags & CLUSTER_WAL_GUARD_F_FALLBACK_L3) != 0)
		physical = CLUSTER_WAL_PHYSICAL_REMOVE;
	else if (!wal_reuse_guard_primary_physical(guard, &physical)) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if (physical != CLUSTER_WAL_PHYSICAL_REMOVE
		|| !wal_reuse_target_basename(&guard->file, basename, sizeof(basename))) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	dirfd = (int)guard->source_dir_handle;
#ifdef AT_SYMLINK_NOFOLLOW
	at_flags = AT_SYMLINK_NOFOLLOW;
#else
	*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
	return CLUSTER_WAL_GUARD_BLOCKED;
#endif
	/* This is the mutation-adjacent identity check.  It deliberately uses
	 * the exact preflight handles and performs no pathname reconstruction. */
	if (!wal_reuse_stamp_held_target(&guard->file, guard->duty.system_identifier, dirfd,
									 (int)guard->source_handle, &current_stamp)
		|| memcmp(&current_stamp, &guard->pre_action_stamp, sizeof(current_stamp)) != 0) {
		*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (unlinkat(dirfd, basename, 0) != 0) {
		result = cluster_wal_reuse_guard_confirm_zero_mutation(guard, CLUSTER_WAL_PHYSICAL_REMOVE,
															   out_reason);
		if (result != CLUSTER_WAL_GUARD_OK)
			return result;
		*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (fsync(dirfd) != 0 || fstatat(dirfd, basename, &post_action, at_flags) == 0
		|| errno != ENOENT) {
		*out_reason = CLUSTER_WAL_DENY_RELEASE_UNCERTAIN;
		return CLUSTER_WAL_GUARD_RELEASE_UNCERTAIN;
	}
	return cluster_wal_reuse_guard_terminal_durable(guard, CLUSTER_WAL_TERMINAL_REMOVED,
													out_reason);
#else
	if (out_reason != NULL)
		*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
	return out_reason == NULL ? CLUSTER_WAL_GUARD_INVALID : CLUSTER_WAL_GUARD_BLOCKED;
#endif
}

ClusterWalReuseGuardResult
cluster_wal_reuse_guard_recycle(ClusterWalReuseActionGuard *guard,
								const ClusterWalFileIdentity *destination,
								ClusterWalReuseDenyReason *out_reason)
{
#ifndef WIN32
	ClusterWalFileObjectStamp current_stamp;
	ClusterWalReusePhysicalAction physical;
	ClusterWalReuseGuardResult result;
	char source_basename[MAXFNAMELEN];
	char destination_basename[MAXFNAMELEN];
	struct stat source_after;
	struct stat destination_after;
	int dirfd;
	int at_flags;
	int stat_result;

	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_reuse_guard_valid(guard) || guard->state != CLUSTER_WAL_GUARD_ARMED
		|| active_reuse_guard != guard || !guard->walr.held || guard->walr.release_uncertain
		|| (guard->flags & CLUSTER_WAL_GUARD_F_PRIMARY_L3) == 0
		|| (guard->flags
			& (CLUSTER_WAL_GUARD_F_PRIMARY_ZERO | CLUSTER_WAL_GUARD_F_FALLBACK_L3
			   | CLUSTER_WAL_GUARD_F_FALLBACK_ZERO))
			   != 0
		|| !wal_reuse_guard_primary_physical(guard, &physical)
		|| physical != CLUSTER_WAL_PHYSICAL_RECYCLE || destination == NULL
		|| !cluster_wal_file_identity_valid(destination, wal_segment_size)
		|| destination->kind != CLUSTER_WAL_FILE_NORMAL
		|| destination->thread_id != guard->file.thread_id
		|| memcmp(destination, &guard->file, sizeof(*destination)) == 0
		|| !wal_reuse_target_basename(&guard->file, source_basename, sizeof(source_basename))
		|| !wal_reuse_target_basename(destination, destination_basename,
									  sizeof(destination_basename))) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	if (!walr_request_current(&guard->walr.acquire_request)) {
		*out_reason = CLUSTER_WAL_DENY_GES_UNAVAILABLE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	dirfd = (int)guard->source_dir_handle;
#ifdef AT_SYMLINK_NOFOLLOW
	at_flags = AT_SYMLINK_NOFOLLOW;
#else
	*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
	return CLUSTER_WAL_GUARD_BLOCKED;
#endif
	if (!wal_reuse_stamp_held_target(&guard->file, guard->duty.system_identifier, dirfd,
									 (int)guard->source_handle, &current_stamp)
		|| memcmp(&current_stamp, &guard->pre_action_stamp, sizeof(current_stamp)) != 0) {
		*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	stat_result = fstatat(dirfd, destination_basename, &destination_after, at_flags);
	if (stat_result == 0 || errno != ENOENT) {
		result = cluster_wal_reuse_guard_note_zero_mutation(guard, CLUSTER_WAL_PHYSICAL_RECYCLE,
															out_reason);
		if (result != CLUSTER_WAL_GUARD_OK)
			return result;
		*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (renameat(dirfd, source_basename, dirfd, destination_basename) != 0) {
		result = cluster_wal_reuse_guard_confirm_zero_mutation(guard, CLUSTER_WAL_PHYSICAL_RECYCLE,
															   out_reason);
		if (result != CLUSTER_WAL_GUARD_OK)
			return result;
		*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
		return CLUSTER_WAL_GUARD_BLOCKED;
	}
	if (fsync(dirfd) != 0 || fstatat(dirfd, source_basename, &source_after, at_flags) == 0
		|| errno != ENOENT || fstat((int)guard->source_handle, &source_after) != 0
		|| fstatat(dirfd, destination_basename, &destination_after, at_flags) != 0
		|| !wal_reuse_same_leaf_stat(&source_after, &destination_after)) {
		*out_reason = CLUSTER_WAL_DENY_RELEASE_UNCERTAIN;
		return CLUSTER_WAL_GUARD_RELEASE_UNCERTAIN;
	}
	return cluster_wal_reuse_guard_terminal_durable(guard, CLUSTER_WAL_TERMINAL_RECYCLED,
													out_reason);
#else
	(void)destination;
	if (out_reason != NULL)
		*out_reason = CLUSTER_WAL_DENY_OBJECT_STALE;
	return out_reason == NULL ? CLUSTER_WAL_GUARD_INVALID : CLUSTER_WAL_GUARD_BLOCKED;
#endif
}

ClusterWalReuseGuardResult
cluster_wal_reuse_guard_bookkeep(ClusterWalReuseActionGuard *guard,
								 ClusterWalReuseDenyReason *out_reason)
{
	if (out_reason == NULL)
		return CLUSTER_WAL_GUARD_INVALID;
	*out_reason = CLUSTER_WAL_DENY_NONE;
	if (!wal_reuse_guard_valid(guard) || guard->state != CLUSTER_WAL_GUARD_TERMINAL_DURABLE
		|| guard->outcome == CLUSTER_WAL_TERMINAL_UNCHANGED) {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WAL_GUARD_INVALID;
	}
	guard->state = CLUSTER_WAL_GUARD_BOOKKEPT;
	return CLUSTER_WAL_GUARD_OK;
}

ClusterWalrReleaseResult
cluster_wal_reuse_guard_finish(ClusterWalReuseActionGuard *guard,
							   ClusterWalTerminalOutcome *out_outcome,
							   ClusterWalReuseDenyReason *out_reason)
{
	if (out_outcome != NULL)
		*out_outcome = CLUSTER_WAL_TERMINAL_UNCHANGED;
	if (out_reason != NULL)
		*out_reason = CLUSTER_WAL_DENY_NONE;
	if (out_outcome == NULL || out_reason == NULL || !wal_reuse_guard_valid(guard)) {
		if (out_reason != NULL)
			*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WALR_RELEASE_INVALID;
	}
	if (guard->state == CLUSTER_WAL_GUARD_BOOKKEPT) {
		if (guard->outcome == CLUSTER_WAL_TERMINAL_UNCHANGED) {
			*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
			return CLUSTER_WALR_RELEASE_INVALID;
		}
		*out_outcome = guard->outcome;
	} else if (guard->state <= CLUSTER_WAL_GUARD_ARMED) {
		if (guard->outcome != CLUSTER_WAL_TERMINAL_UNCHANGED
			|| ((guard->flags & CLUSTER_WAL_GUARD_F_PRIMARY_L3) != 0
				&& (guard->flags & CLUSTER_WAL_GUARD_F_PRIMARY_ZERO) == 0)
			|| ((guard->flags & CLUSTER_WAL_GUARD_F_FALLBACK_L3) != 0
				&& (guard->flags & CLUSTER_WAL_GUARD_F_FALLBACK_ZERO) == 0)
			|| ((guard->flags & CLUSTER_WAL_GUARD_F_FALLBACK_L3) != 0
				&& (guard->flags & CLUSTER_WAL_GUARD_F_PRIMARY_RECYCLE) == 0)) {
			*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
			return CLUSTER_WALR_RELEASE_INVALID;
		}
	} else {
		*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
		return CLUSTER_WALR_RELEASE_INVALID;
	}
	if (guard->walr.release_uncertain) {
		*out_reason = CLUSTER_WAL_DENY_RELEASE_UNCERTAIN;
		return CLUSTER_WALR_RELEASE_UNCONFIRMED;
	}
	if (guard->walr.held) {
		ClusterLockAcquireResult lock_result;

		if (active_reuse_guard != guard) {
			*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
			return CLUSTER_WALR_RELEASE_INVALID;
		}
		if (guard->walr.converted_from_pin) {
			ClusterWalPinThread *thread;
			ClusterLockAcquireRequest downgrade;
			bool cleanup_required = false;

			thread = pin_find_thread(guard->pin_or_null, guard->duty.origin_thread_id);
			if (thread == NULL || !thread->walr.held || thread->serial != guard->serial_or_null
				|| guard->walr.acquire_request.lockmode != ExclusiveLock
				|| guard->walr.mode != ExclusiveLock) {
				*out_reason = CLUSTER_WAL_DENY_GUARD_STATE;
				return CLUSTER_WALR_RELEASE_INVALID;
			}
			downgrade = guard->walr.acquire_request;
			downgrade.lockmode = ShareLock;
			downgrade.op = CLUSTER_LOCK_OP_CONVERT;
			downgrade.current_mode = ExclusiveLock;
			downgrade.convert_old_request_id = 0;
			downgrade.dontwait = true;
			lock_result = walr_request_convert_actual(
				&downgrade, guard->walr.acquire_request.request_id, &cleanup_required);
			if (lock_result != CLUSTER_LOCK_ACQUIRE_OK_CONVERTED) {
				guard->walr.release_uncertain = true;
				guard->pin_or_null->poisoned = true;
				*out_reason = CLUSTER_WAL_DENY_RELEASE_UNCERTAIN;
				return CLUSTER_WALR_RELEASE_UNCONFIRMED;
			}

			/* Drop only the temporary native X and extra S conversion refs;
			 * the pin's original native S remains.  The master holder keeps
			 * the confirmed converted request id, now in ShareLock mode. */
			walr_native_lock_release_or_fatal(&guard->walr.acquire_request);
			walr_native_lock_release_or_fatal(&downgrade);
			thread->walr.request = downgrade;
			thread->walr.held = true;
			thread->walr.release_uncertain = false;
			guard->walr.held = false;
			active_reuse_guard = NULL;
			wal_reuse_guard_close_handles(guard);
			explicit_bzero(guard, sizeof(*guard));
			return CLUSTER_WALR_RELEASE_CONFIRMED;
		}
		lock_result = walr_request_release_actual(&guard->walr.acquire_request);
		if (lock_result != CLUSTER_LOCK_ACQUIRE_OK_GRANTED) {
			guard->walr.release_uncertain = true;
			*out_reason = CLUSTER_WAL_DENY_RELEASE_UNCERTAIN;
			return CLUSTER_WALR_RELEASE_UNCONFIRMED;
		}
		guard->walr.held = false;
		active_reuse_guard = NULL;
		wal_reuse_guard_close_handles(guard);
		explicit_bzero(guard, sizeof(*guard));
		return CLUSTER_WALR_RELEASE_CONFIRMED;
	}
	wal_reuse_guard_close_handles(guard);
	explicit_bzero(guard, sizeof(*guard));
	return CLUSTER_WALR_RELEASE_NOT_HELD;
}

bool
cluster_wal_retention_fold_validated_roots(const ClusterWalRootFoldInput *inputs, uint16 nslots,
										   int wal_segsz_bytes, ClusterWalRootFold *out_fold)
{
	uint16 i;

	if (out_fold == NULL)
		return false;
	fold_unknown(out_fold);
	if (inputs == NULL || nslots == 0 || nslots > CLUSTER_WAL_RETENTION_MAX_THREADS
		|| !IsValidWalSegSize(wal_segsz_bytes))
		return false;

	for (i = 0; i < nslots; i++) {
		const ClusterWalRootFoldInput *input = &inputs[i];
		const ClusterControlRootSnapshot *root = &input->snapshot;
		ClusterWalRetentionInterval interval;
		XLogSegNo first;
		XLogSegNo last;

		if (!input->configured)
			continue;
		if (!control_root_read_ready(input->read_result) || root->identity.origin_thread_id != i + 1
			|| root->identity.system_identifier == 0 || root->identity.root_lineage_seq == 0
			|| (root->root_flags & ~CLUSTER_CONTROL_ROOT_FLAGS_V1) != 0
			|| (root->root_flags & CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID) == 0) {
			fold_unknown(out_fold);
			return true;
		}

		switch (root->lifecycle) {
		case CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN:
		case CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED:
			if ((root->root_flags & CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID) == 0
				|| (root->root_flags & CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID) == 0
				|| root->checkpoint_tli == 0 || root->checkpoint_tli != root->tail_tli
				|| root->checkpoint_lower_lsn == InvalidXLogRecPtr
				|| root->validated_tail_lsn_exclusive < root->checkpoint_lower_lsn) {
				fold_unknown(out_fold);
				return true;
			}
			if (root->validated_tail_lsn_exclusive == root->checkpoint_lower_lsn)
				continue;
			memset(&interval, 0, sizeof(interval));
			interval.thread_id = i + 1;
			interval.tli = root->checkpoint_tli;
			interval.start_lsn = root->checkpoint_lower_lsn;
			interval.end_lsn = root->validated_tail_lsn_exclusive;
			if (!cluster_wal_retention_interval_segment_bounds(&interval, wal_segsz_bytes, &first,
															   &last)
				|| out_fold->nintervals >= CLUSTER_WAL_RETENTION_MAX_THREADS) {
				fold_unknown(out_fold);
				return true;
			}
			out_fold->intervals[out_fold->nintervals++] = interval;
			out_fold->floor_by_thread[i] = first;
			break;
		case CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE:
		case CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED:
		case CLUSTER_CONTROL_ROOT_LIFECYCLE_RETIRED:
			break;
		case CLUSTER_CONTROL_ROOT_LIFECYCLE_UNUSED:
		default:
			fold_unknown(out_fold);
			return true;
		}
	}
	out_fold->result
		= out_fold->nintervals > 0 ? CLUSTER_WAL_FOLD_BOUNDED : CLUSTER_WAL_FOLD_UNCONSTRAINED;
	return true;
}

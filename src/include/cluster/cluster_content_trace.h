/*-------------------------------------------------------------------------
 * cluster_content_trace.h
 *   Bounded, opt-in local content-lock/wait observations. Never authority.
 *
 * Author: SqlRush <sqlrush@gmail.com>
 * Portions Copyright (c) 2026, pgrac contributors
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_CONTENT_TRACE_H
#define CLUSTER_CONTENT_TRACE_H

#include "cluster/cluster_wait_trace.h"

#ifdef USE_PGRAC_CLUSTER
#include "cluster/cluster_pcm_read_source.h"
#define CLUSTER_CONTENT_TRACE_LOCKS 32
#define CLUSTER_CONTENT_TRACE_GRANTS 32
#define CLUSTER_CONTENT_TRACE_OWNERS 8
#define CLUSTER_CONTENT_TRACE_PAIR_CYCLES 4
#define CLUSTER_CONTENT_TRACE_PAIR_REQUESTS 2
#define CLUSTER_CONTENT_TRACE_GCS_SLOTS 8

/* Owned scalar copy from the original full requester table. No page bytes,
 * pointers, authority, or inference about a remote PCM holder. */
typedef struct ClusterContentTraceGcsSlot {
	BufferTag tag;
	uint64 request_id, request_epoch;
	int32 master_node, expected_master_node;
	uint8 transition_id, reply_domain;
	bool in_use, reply_received, stale, first_fill_revoked;
	ClusterPcmReadSource source;
	int64 retry_at;
	int32 buf_id, owner_pid;
	uint64 backend_incarnation, master_session;
	bool armed, delivery_closed, request_admitted, quiet;
	bool ack_ready, ack_handed, ack_consumed, confirm_pending;
} ClusterContentTraceGcsSlot;

typedef struct ClusterContentTraceGcsCapacity {
	BufferTag tag;
	uint8 transition_id;
	int32 master_node;
	uint32 nslots, max_backends;
	int64 sampled_at;
	ClusterContentTraceGcsSlot slots[CLUSTER_CONTENT_TRACE_GCS_SLOTS];
} ClusterContentTraceGcsCapacity;

/* Last completed original scan, not a promise of progress or a deadline. */
typedef struct ClusterContentTraceGcsScan {
	bool active;
	int32 worker, workers;
	uint64 begin, end, cap;
	int64 sampled_at;
} ClusterContentTraceGcsScan;

typedef enum ClusterContentTracePairPhase {
	CLPAIR_FIRST,
	CLPAIR_CONDITIONAL_SECOND,
	CLPAIR_RESOLVE_SECOND,
	CLPAIR_DONE
} ClusterContentTracePairPhase;

typedef enum ClusterContentTracePairEvent {
	CLPAIR_TARGET_BEGIN,
	CLPAIR_TARGET_RESULT,
	CLPAIR_ROUND_STEP,
	CLPAIR_CACHED_X_SAMPLE,
	CLPAIR_CONTENT_BUSY,
	CLPAIR_PCM_BLOCKED,
	CLPAIR_OBJECT_BLOCKED,
	CLPAIR_PREPARE_DRIFT,
	CLPAIR_ACTIVATE_WAIT,
	CLPAIR_ACTIVATE_DRIFT,
	CLPAIR_ACTIVATE_OBJECT,
	CLPAIR_DISPATCH,
	CLPAIR_STAGE_REJECT,
	CLPAIR_REMOTE_MASTER_DISPATCH,
	CLPAIR_NEVENTS
} ClusterContentTracePairEvent;

/* OBJECT_BLOCKED subreasons describe the original pin sample, not a
 * remote holder, response, or authority verdict. */
typedef enum ClusterContentTraceObjectReason {
	CLPAIR_OBJECT_NO_REF = 1,
	CLPAIR_OBJECT_NO_PIN,
	CLPAIR_OBJECT_STALE_CURRENT
} ClusterContentTraceObjectReason;

/* Actual outbound dispatch fields, not a reconstructed authority receipt.
 * stage_ok means only the existing local staging call accepted this dispatch;
 * neither a remote master nor a staged message proves a current transfer. */
typedef struct ClusterContentTracePairRequest {
	BufferTag tag;
	/* Physical snapshot generation is not the request/head binding identity. */
	uint64 physical_generation, r4, formation, master_session, request, base, authority;
	uint64 requester_connection, ingress_connection, wire_sender_connection;
	int32 requester, master, action, action_node;
	uint32 ordered_lane;
	uint8 observed_mode, target_mode, source_candidate, retain_pi_if_dirty;
	uint8 outcome, flags;
	bool stage_ok;
	uint32 leg, phase;
} ClusterContentTracePairRequest;

typedef enum ClusterContentTraceWait {
	CLCONTENT_PCM,
	CLCONTENT_TX,
	CLCONTENT_PAIR,
	CLCONTENT_KO,
	CLCONTENT_RETRY,
	CLCONTENT_NWAITS
} ClusterContentTraceWait;

typedef struct ClusterContentTraceLock {
	uint64 lifetime;
	BufferTag tag;
	int32 buffer;
	int32 mode;
	bool tag_known;
} ClusterContentTraceLock;

struct ClusterResId;
struct ClusterGrdHolderId;

/* Exact caller-side keys; not proof of a master-side queue or grant. */
typedef struct ClusterContentTraceEnqueue {
	uint64 lifetime;
	uint32 field1, field2, field3;
	uint16 field4;
	uint8 type, lockmethodid;
	int32 mode, current_mode;
	bool convert;
	uint32 holder_node, holder_procno;
	uint64 holder_epoch, holder_request;
	uint64 request, epoch, wait_seq;
} ClusterContentTraceEnqueue;

/* Positive native S5 observation, never permission to use/release a grant. */
typedef struct ClusterContentTraceGrant {
	uint64 lifetime;
	uint32 field1, field2, field3;
	uint16 field4;
	uint8 type, lockmethodid;
	uint32 holder_node, holder_procno;
	uint64 holder_epoch, holder_request;
	int32 mode;
} ClusterContentTraceGrant;

/* Caller-stack diagnostic lifetime only. ERROR cleanup invalidates serials;
 * unwinding an older scope must not resurrect a cleared outer service. */
typedef struct ClusterContentTraceServiceScope {
	uint64 previous_lifetime;
	uint64 serial, previous_serial;
	bool previous_active;
	ClusterWaitTrace previous;
} ClusterContentTraceServiceScope;

typedef struct ClusterContentTracePairCycleData {
	uint64 invocation, cycle;
	ClusterContentTraceLock targets[2];
	uint64 events[2][CLPAIR_NEVENTS];
	int32 last_results[2][CLPAIR_NEVENTS];
	uint32 phase, nrequests, omitted_requests;
	bool finished, error, conditional_miss;
	ClusterContentTracePairRequest requests[CLUSTER_CONTENT_TRACE_PAIR_REQUESTS];
} ClusterContentTracePairCycleData;

typedef struct ClusterContentTraceOwner {
	int32 pid;
	uint32 procno;
	int32 backend_id;
	int64 backend_start;
	uint64 proc_generation;
	uint64 revision;
	uint64 waits_with_locks, pair_attempts, pair_misses;
	uint64 pair_invocations, pair_cycles, pair_omitted, pair_nested_omitted;
	uint32 npair_cycles;
	ClusterContentTracePairCycleData pair[CLUSTER_CONTENT_TRACE_PAIR_CYCLES];
	uint32 nlocks, omitted_locks, wait_mask;
	uint32 ngrants, omitted_grants;
	ClusterContentTraceGrant grants[CLUSTER_CONTENT_TRACE_GRANTS];
	bool native_waiting, enqueue_waiting, pcm_serving;
	ClusterContentTraceLock native_wait;
	ClusterContentTraceEnqueue enqueue;
	ClusterContentTraceLock locks[CLUSTER_CONTENT_TRACE_LOCKS];
	ClusterWaitTrace waits[CLCONTENT_NWAITS];
	uint64 wait_lifetimes[CLCONTENT_NWAITS], service_lifetime;
	ClusterWaitTrace pcm_service;
	ClusterContentTraceGcsScan gcs_scan;
} ClusterContentTraceOwner;

/* A non-atomic, bounded cut. busy/changed/dead/omitted mean UNKNOWN, never
 * absence. No reader waits for a publisher, including ERROR cleanup. */
typedef struct ClusterContentTraceCut {
	uint32 scanned, busy, changed, dead, matches, nowners, omitted_owners;
	uint32 omitted_locks;
	ClusterContentTraceOwner owners[CLUSTER_CONTENT_TRACE_OWNERS];
} ClusterContentTraceCut;

typedef struct ClusterContentTraceWalkStats {
	bool available;
	uint32 scanned, busy, changed, dead, owners, omitted_locks;
} ClusterContentTraceWalkStats;

/* Callback receives an owned copy after the slot's busy flag is released. */
typedef void (*ClusterContentTraceVisitor)(const ClusterContentTraceOwner *owner, void *context);

typedef enum ClusterContentTraceRejectReason {
	CLCONTENT_REJECT_BUSY = 1,
	CLCONTENT_REJECT_COPY_REVISION,
	CLCONTENT_REJECT_IDENTITY,
	CLCONTENT_REJECT_CENSUS_REVISION
} ClusterContentTraceRejectReason;

typedef struct ClusterContentTraceNativeProc {
	bool available;
	uint32 procno;
	int32 pid, backend_id;
	uint64 generation;
	uint32 wait_event_info;
} ClusterContentTraceNativeProc;

/* Owned diagnostic data after a rejection, never an owner/absence proof.
 * Native cuts follow the deciding check; they do not replay that census. */
typedef struct ClusterContentTraceRejection {
	uint32 slot;
	ClusterContentTraceRejectReason reason;
	bool payload_copied;
	int32 payload_pid, payload_backend_id;
	uint32 payload_procno, payload_nlocks, payload_ngrants, payload_wait_mask;
	int64 payload_start;
	uint64 payload_generation, payload_revision, slot_revision, final_revision;
	bool payload_native_waiting, payload_enqueue_waiting, payload_pcm_serving;
	ClusterContentTraceNativeProc native_before, native_after;
} ClusterContentTraceRejection;

typedef void (*ClusterContentTraceRejectVisitor)(const ClusterContentTraceRejection *row,
												 void *context);

extern void cluster_content_trace_shmem_register(void);
/* Native PGPROC allocation, before publishing the new PID; also when disabled. */
extern void cluster_content_trace_process_start(uint32 procno);
extern void cluster_content_trace_lock_changed(LWLock *lock);
extern void cluster_content_trace_lock_invalidating(LWLock *lock);
extern void cluster_content_trace_native_wait_set(LWLock *lock, LWLockMode mode);
extern void cluster_content_trace_native_wait_clear(void);
extern void cluster_content_trace_enqueue_wait_set(const struct ClusterResId *resid,
												   const struct ClusterGrdHolderId *holder,
												   int32 mode, int32 current_mode, bool convert,
												   uint64 request, uint64 epoch, uint64 wait_seq);
extern void cluster_content_trace_enqueue_wait_clear(void);
extern void cluster_content_trace_enqueue_granted(const struct ClusterResId *resid,
												  const struct ClusterGrdHolderId *holder,
												  int32 mode);
extern void cluster_content_trace_enqueue_releasing(const struct ClusterResId *resid,
													const struct ClusterGrdHolderId *holder);

extern void cluster_content_trace_wait_set(ClusterContentTraceWait kind,
										   const ClusterWaitTrace *wait);
extern void cluster_content_trace_wait_clear(ClusterContentTraceWait kind);
extern void cluster_content_trace_service_begin(ClusterContentTraceServiceScope *scope,
												const ClusterWaitTrace *service);
extern void cluster_content_trace_service_end(ClusterContentTraceServiceScope *scope);
extern void cluster_content_trace_error_cleanup(void);
/* Failure-path, default-off, allocation/lock-free native process census. */
extern void cluster_content_trace_deadline_dump(uint32 reason);
/* Default-off startup observation; callers have released original GCS locks. */
extern void cluster_content_trace_gcs_capacity(const ClusterContentTraceGcsCapacity *cut);
extern void cluster_content_trace_gcs_scan(int worker, int workers, uint64 begin, uint64 end,
										   uint64 cap, int64 sampled_at);
extern void cluster_content_trace_pair(Buffer target, bool missed);
extern void cluster_content_trace_pair_begin(Buffer first, Buffer second);
extern void cluster_content_trace_pair_cycle(void);
extern void cluster_content_trace_pair_phase(ClusterContentTracePairPhase phase);
extern void cluster_content_trace_pair_end(void);
extern bool cluster_content_trace_pair_active(Buffer target);
extern void cluster_content_trace_pair_event(Buffer target, ClusterContentTracePairEvent event,
											 int32 result);
extern void cluster_content_trace_pair_request(Buffer target,
											   const ClusterContentTracePairRequest *request);
/* NULL tag captures all live observations, including waits without holds. */
extern void cluster_content_trace_capture(const BufferTag *tag, ClusterContentTraceCut *cut);
extern void cluster_content_trace_walk(ClusterContentTraceVisitor visitor, void *context,
									   ClusterContentTraceWalkStats *stats);
/* Optional rejected-slot detail preserves the original counters/UNKNOWN rules.
 * No payload access on BUSY; callbacks otherwise follow source busy release. */
extern void cluster_content_trace_walk_rejections(ClusterContentTraceVisitor visitor, void *context,
												  ClusterContentTraceRejectVisitor rejected,
												  void *rejected_context,
												  ClusterContentTraceWalkStats *stats);
/* Caller must have discharged its original service pin/owner obligations. */
extern void cluster_content_trace_emit(const ClusterWaitTrace *guard,
									   const ClusterContentTraceCut *cut);
#endif
#endif

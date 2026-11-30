/*-------------------------------------------------------------------------
 *
 * cluster_clean_leave.h
 *	  pgrac clean leave reconfiguration (spec-5.13) — cooperative
 *	  GES/GCS/PCM drain for a surviving node that leaves on purpose.
 *
 *	  spec-2.29 / 4.6 / 4.7 reconfiguration is all death-driven (a CSSD
 *	  DEAD edge → fence-close / failure-driven remaster).  This module
 *	  handles the dual case: a LIVE, cooperative node that leaves by plan.
 *	  Before it really exits it must actively drain everything it
 *	  holds/masters — GES grants, GRD master shards, PCM X locks, and dirty
 *	  GCS pages — to the surviving nodes, proving zero leftover holder /
 *	  waiter / dirty state / stale master, rather than "looking like a
 *	  crash".  If the drain cannot complete (the leaving node dies mid-drain
 *	  or the deadline expires) the path ESCALATES to fail-stop (spec-5.14):
 *	  clean leave never weakens fail-stop safety (CL-I7).
 *
 *	  soundness命门 (§0.3 / CL-I5): the leaving node holds PCM X on its
 *	  dirty blocks (exclusive → no survivor holds a conflicting current),
 *	  force-WAL-logs + FlushBuffers them to shared storage in its OWN
 *	  backend/checkpointer (never LMON, CL-I9), then releases X.  After that
 *	  no node's memory holds the current image, so shared-storage device
 *	  state is authoritative; survivors invalidate stale cache at leave-epoch
 *	  advance and read the just-flushed current via storage fallback.  This
 *	  sidesteps the Stage-6 cross-instance cache-coherence wall (53R9X)
 *	  WITHOUT shipping a cache image — but storage fallback for a leaving
 *	  block is allowed ONLY after it was flushed + the survivor invalidated
 *	  its cache; before that, fail-closed (CL-I5).
 *
 *	  Layering (mirrors the spec-5.11/5.12 policy split for unit-testability):
 *	    - cluster_clean_leave_policy.c : pure decision layer (phase-FSM
 *	      transition validity, writable-only quiesce gate, version-coherent
 *	      leave check, leave-intent marker structural validation).  No
 *	      PostgreSQL runtime dependency → exercised directly by cluster_unit.
 *	    - cluster_clean_leave.c : runtime driver (shmem state, the phase
 *	      state machine, voting-disk marker I/O, ProcSignal quiesce, IC
 *	      announce/ack, LMON orchestration, GES/GCS drain dispatch).
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_clean_leave.h
 *
 * NOTES
 *	  This is a pgrac-original file.  Compiled only in --enable-cluster
 *	  builds.
 *	  Spec: spec-5.13-clean-leave-reconfig.md
 *	  Depends on spec-5.14 substrate (reconfig_kind + touched_peers); this
 *	  module is the CLEAN_LEAVE producer + touched_peers drain-grace consumer.
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_CLEAN_LEAVE_H
#define CLUSTER_CLEAN_LEAVE_H

#include <signal.h> /* sig_atomic_t (cluster_clean_leave_quiesce_pending) */

#include "c.h"
#include "datatype/timestamp.h"
#include "port/atomics.h"
#include "storage/lwlock.h"

#include "cluster/cluster_marker_async.h"
#include "cluster/cluster_semantic_activation.h"

/* 128 nodes, same width as ReconfigEvent.dead_bitmap. */
#define CLUSTER_CLEAN_LEAVE_ACK_BITMAP_BYTES 16
/* Default drain deadline; aligns with the feature-082 30s barrier. */
#define CLUSTER_CLEAN_LEAVE_DRAIN_TIMEOUT_DEFAULT_MS 30000

/* A local observation, not a reusable authority or a cross-module snapshot.
 * Only the normal-stop controller's producer cut and final seal make READY
 * stable. Required modules that are not initialized must return INVALID. */
typedef enum ClusterNormalStopPollResult {
	CLUSTER_NORMAL_STOP_INVALID = 0,
	CLUSTER_NORMAL_STOP_PENDING,
	CLUSTER_NORMAL_STOP_READY
} ClusterNormalStopPollResult;

/*
 * ClusterLeavePhase — leaving-node driver state machine (§2.1).  9 states.
 * IDLE is the only resting state; COMMITTED / ABORTED / ABORTED_ESCALATE are
 * terminal-ish (return to IDLE after cleanup, except COMMITTED on the leaving
 * node which leads to exit).
 */
typedef enum ClusterLeavePhase {
	CLUSTER_LEAVE_IDLE = 0,		   /* no leave in progress */
	CLUSTER_LEAVE_REQUESTED,	   /* intent recorded (voting-disk marker + IC announce) */
	CLUSTER_LEAVE_QUIESCING,	   /* leaving node aborting writable backends (53R62) */
	CLUSTER_LEAVE_GES_DRAINING,	   /* releasing GES grants + remastering shards */
	CLUSTER_LEAVE_GCS_FLUSHING,	   /* force-WAL-log + FlushBuffer dirty/X, release PCM X */
	CLUSTER_LEAVE_BARRIER_WAIT,	   /* waiting all-survivor LEAVE_DRAIN_ACK */
	CLUSTER_LEAVE_COMMITTED,	   /* leave epoch bumped + marker majority-durable; node may exit */
	CLUSTER_LEAVE_ABORTED,		   /* clean abort (mixed-mode NAK / preflight reject): no escalate,
									 * no epoch bump, clears marker, reverts to IDLE; nothing drained */
	CLUSTER_LEAVE_ABORTED_ESCALATE /* real death/deadline mid-drain → fail-stop (5.14) */
} ClusterLeavePhase;

/*
 * ClusterLeaveIntentMarker — durable, CRC-checked voting-disk marker (§2.5).
 * REQUESTED is written by the leaving node before QUIESCING; COMMITTING /
 * COMMITTED are written by the coordinator (P1 two-phase commit).  Only a
 * COMMITTED marker is a clean-departed rebuild basis (it is written only
 * after the real commit point — the clean_leave reconfig event publish).
 * Defined before ClusterLeaveState because the shmem submit mailbox embeds it.
 */
#define CLUSTER_LEAVE_MARKER_MAGIC 0x50474C4D /* "PGLM" */
#define CLUSTER_LEAVE_MARKER_VERSION 1

/* marker.phase values (a 3-value subset bracketing the commit point). */
#define CLUSTER_LEAVE_MARKER_PHASE_REQUESTED 1
#define CLUSTER_LEAVE_MARKER_PHASE_COMMITTING 2 /* before epoch bump; NOT a trust basis */
#define CLUSTER_LEAVE_MARKER_PHASE_COMMITTED 3	/* after epoch bump+publish; the ONLY trust basis */

typedef struct ClusterLeaveIntentMarker {
	uint32 magic;	/* CLUSTER_LEAVE_MARKER_MAGIC — guards against a stale slot */
	uint16 version; /* CLUSTER_LEAVE_MARKER_VERSION — compat evolution */
	uint16 _pad;
	int32 leaving_node_id; /* who is leaving (rebuild must check == declared peer) */
	uint64 leave_epoch;	   /* the clean_leave reconfig new_epoch=E (epoch-floor anchor) */
	uint64 event_id;	   /* the bound clean_leave reconfig event_id (anti stale-trust) */
	uint8 dead_bitmap[CLUSTER_CLEAN_LEAVE_ACK_BITMAP_BYTES]; /* the departed set (== event's) */
	uint64 cssd_dead_generation; /* dead_generation snapshot when written */
	TimestampTz written_at;
	uint8 phase; /* REQUESTED / COMMITTING / COMMITTED */
	uint8 _pad2[3];
	uint32 crc; /* CRC32C over [magic..phase] (rule 15 integrity) */
} ClusterLeaveIntentMarker;

/* outcome of cluster_clean_leave_submit_marker (mirrors the fence-marker result). */
typedef enum ClusterLeaveMarkerSubmitResult {
	CLUSTER_LEAVE_MARKER_SUBMIT_ACK = 0, /* marker durable on >= quorum-majority disks */
	CLUSTER_LEAVE_MARKER_SUBMIT_FAILED,	 /* qvotec wrote but did not reach majority */
	CLUSTER_LEAVE_MARKER_SUBMIT_TIMEOUT	 /* qvotec did not complete within the bound */
} ClusterLeaveMarkerSubmitResult;

/*
 * ClusterLeaveAbortReason (Hardening v1.0.3) — why an in-flight leave clean-
 * aborted, recorded in shmem so cluster_clean_leave_request() can map a
 * drive_drain-side preflight-incomplete timeout to rejected:preflight_incomplete
 * (a clean abort lands back in IDLE with no NAK, so the phase alone is ambiguous).
 */
typedef enum ClusterLeaveAbortReason {
	CLUSTER_LEAVE_ABORT_NONE = 0,
	CLUSTER_LEAVE_ABORT_PREFLIGHT_INCOMPLETE = 1 /* not every alive survivor ACKed in time */
} ClusterLeaveAbortReason;

/*
 * ClusterLeaveState — shmem state for the in-progress leave (§2.1).  Single
 * leave at a time (declared-set is static in v1).  Guarded by `lock`; `phase`
 * is also kept as an atomic for the hot serve-gate read.
 */
typedef struct ClusterLeaveState {
	LWLock lock;			/* guard phase transitions + publish */
	pg_atomic_uint32 phase; /* ClusterLeavePhase (atomic read for hot gate) */
	int32 leaving_node_id;	/* -1 if none */
	uint32 _pad0;
	uint64 leave_epoch;				/* epoch this leave is bound to (CL-I3 immutable) */
	uint64 leave_baseline_dead_gen; /* CSSD dead_generation when the leave was bound
									 * (retained for observability; the coherence gate
									 * now uses leave_baseline_others_dead, spec-2.29a
									 * ②b — the scalar counted the leaving node's own
									 * expected DEAD and falsely escalated) */
	uint64 barrier_deadline_us;		/* local CLOCK_MONOTONIC deadline (drain_timeout_ms) */
	uint8 ack_bitmap[CLUSTER_CLEAN_LEAVE_ACK_BITMAP_BYTES]; /* survivor acks */
	/* spec-2.29a ②b: CSSD dead set (EXCLUDING the leaving node) snapshotted when
	 * the leave was bound; the coherence gate escalates only if a THIRD-PARTY
	 * death changed this set mid-drain. */
	uint8 leave_baseline_others_dead[CLUSTER_CLEAN_LEAVE_ACK_BITMAP_BYTES];
	pg_atomic_uint64 ges_drained_count; /* shards/grants drained (observability) */
	pg_atomic_uint64 gcs_flushed_count; /* dirty/X pages flushed */
	pg_atomic_uint64 shards_remastered; /* shards moved off leaving node */
	pg_atomic_uint64 escalate_count;	/* lifetime leaves escalated to fail-stop */
	pg_atomic_uint32 nak_received;		/* a survivor refused (mixed-mode); drives clean ABORTED */

	/*
	 * Survivor / coordinator side of someone else's leave (this node is NOT the
	 * leaver: leaving_node_id != cluster_node_id).  survivor_acked: this survivor
	 * has dropped its refs + sent its readiness ACK (set once, idempotent tick).
	 * commit_ready_received: this node is the coordinator and the leaving node
	 * sent LEAVE_COMMIT_READY — the lmon_tick coordinator branch runs the
	 * two-phase commit (not the IC handler, to keep it light).
	 */
	pg_atomic_uint32 survivor_acked;
	pg_atomic_uint32 commit_ready_received;
	/* leaving node: the LMON broadcast the real CLEAN_LEAVE_ANNOUNCE once (IC
	 * sends are LMON-only, so the announce is LMON-driven, not backend-driven). */
	pg_atomic_uint32 announce_sent;
	/* spec-5.13 S6 (CL-I5) — survivor storage-fallbacks withheld during an
	 * uncommitted leave (the leaving node has not yet flushed). */
	pg_atomic_uint64 serve_gate_fail_closed_count;

	/*
	 * Hardening v1.0.1 fields.
	 *   nak_reason (P2): the ClusterLeaveNakReason of the latest survivor NAK, so
	 *     the request can map a DISABLED NAK to rejected:peers_not_all_enabled
	 *     (F6 preflight, D13b) rather than the bare ACCEPTED-then-async-abort.
	 *   commit_point_observed (P1-1, leaving node): the leaving node has observed
	 *     the commit (epoch advanced, dead_gen unchanged); past this point the
	 *     leave can NOT be un-committed, so the barrier deadline must NOT escalate.
	 *   committed_durable_confirmed (P1-1, leaving node): the coordinator has told
	 *     us (LEAVE_COMMITTED) that the COMMITTED marker is majority-durable; only
	 *     then does the leaving node reach COMMITTED ("may exit") — the §2.5 /
	 *     P1-V0.7 exit gate (durable truth-source must exist before departure).
	 *   committed_marker_durable (P1-1, coordinator): this coordinator's COMMITTED
	 *     marker reached a voting-disk majority.  Until set, cl_survivor_tick keeps
	 *     retrying the marker write (never 3-then-give-up) and does NOT release the
	 *     leave-tracking slot.
	 */
	pg_atomic_uint32 nak_reason;
	pg_atomic_uint32 commit_point_observed;
	pg_atomic_uint32 committed_durable_confirmed;
	pg_atomic_uint32 committed_marker_durable;
	/* spec-2.29a r3 (evidence latch): the committed epoch E the coordinator's
	 * LEAVE_COMMITTED attested (the epoch stamped into the majority-durable
	 * COMMITTED marker).  Written by the leaving node's confirmation handler
	 * under `lock` BEFORE committed_durable_confirmed is set; consumed once by
	 * the barrier tick when the evidence latches (so the leaver records the
	 * exact committed epoch instead of inferring it from its possibly-stale
	 * local epoch view).  Guarded by `lock`. */
	uint64 committed_confirmed_epoch;

	/*
	 * Hardening v1.0.2 fields.
	 *   leave_attempt_nonce (P2): the nonce of the current leave attempt — set by
	 *     the leaver at request, and by a survivor from the announce it accepted.
	 *     Every control-message handler checks the payload nonce against it so a
	 *     stale/delayed frame from a prior same-epoch attempt is dropped.
	 *   preflight_pending / preflight_sent (P1, F6 layer-1 true preflight): the
	 *     request backend stages a side-effect-free preflight=true probe; the LMON
	 *     (IC sends are LMON-only) broadcasts it once and sets preflight_sent.  The
	 *     request proceeds to REQUESTED only when every alive survivor preflight-
	 *     ACKs (no NAK), so a mixed-mode request triggers NO survivor side effect.
	 */
	pg_atomic_uint64 leave_attempt_nonce;
	pg_atomic_uint32 preflight_pending;
	pg_atomic_uint32 preflight_sent;
	/* RF-ROOT P6 (shutdown-handoff wiring): 1 = the current leave attempt was
	 * driven by the clean-shutdown mainline (checkpointer), not the operator
	 * entry.  The LMON reads it to stamp producer_kind=SHUTDOWN on the real
	 * announce; survivors then skip the §3.4 disabled-NAK (the shutdown
	 * mainline is not an opt-in operator feature). */
	pg_atomic_uint32 shutdown_driven;

	/*
	 * Hardening v1.0.3 fields.
	 *   request_in_progress (P1 same-node serialization): a CAS-reserved owner
	 *     flag held for the WHOLE request (entry..return, including the multi-
	 *     second preflight wait and the inline drain).  The unlocked phase==IDLE
	 *     test cannot serialize two same-node pg_cluster_clean_leave_request()
	 *     callers — phase stays IDLE until REQUESTED, which is set only AFTER the
	 *     preflight — so both could pass it and double-drain.  A second caller
	 *     whose CAS fails is rejected:leave_in_progress.  Released via PG_CATCH on
	 *     any ereport(ERROR) escape so the reservation can never leak.
	 *   abort_reason (P1 preflight-incomplete): set before a drive_drain-side
	 *     clean-abort caused by a preflight-incomplete timeout (no NAK, but not
	 *     every alive survivor ACKed) so the request maps it to
	 *     rejected:preflight_incomplete instead of the bare ACCEPTED (the request
	 *     keys on this, NOT the post-abort phase, which is back at IDLE).
	 */
	pg_atomic_uint32 request_in_progress;
	/* Phase-1-only bounded release/completion proof.  These fields are volatile
	 * current-round state, never authority or durable evidence. */
	pg_atomic_uint32 phase1_release_pending;
	pg_atomic_uint32 phase1_release_transport_drained;
	uint8 phase1_post_stopped_reply_pending[CLUSTER_CLEAN_LEAVE_ACK_BITMAP_BYTES];
	uint8 phase1_post_stopped_reply_sent[CLUSTER_CLEAN_LEAVE_ACK_BITMAP_BYTES];
	uint8 phase1_release_request_sent[CLUSTER_CLEAN_LEAVE_ACK_BITMAP_BYTES];
	uint8 phase1_release_request_seen[CLUSTER_CLEAN_LEAVE_ACK_BITMAP_BYTES];
	uint8 phase1_release_reply_sent[CLUSTER_CLEAN_LEAVE_ACK_BITMAP_BYTES];
	uint8 phase1_release_reply_seen[CLUSTER_CLEAN_LEAVE_ACK_BITMAP_BYTES];
	uint8 phase1_release_receipt_sent[CLUSTER_CLEAN_LEAVE_ACK_BITMAP_BYTES];
	uint8 phase1_release_receipt_seen[CLUSTER_CLEAN_LEAVE_ACK_BITMAP_BYTES];
	uint64 phase1_release_request_nonce[4];
	pg_atomic_uint32 abort_reason; /* ClusterLeaveAbortReason */

	/*
	 * Voting-disk leave-marker submit mailbox (§2.5 two-phase commit) — a
	 * local single-producer/single-consumer handshake mirroring the spec-4.12
	 * fence-marker mailbox.  Producer = this node's driver/LMON staging a marker;
	 * consumer = this node's qvotec (the sole voting-disk writer) writing it to
	 * this node's own leave-slot on every disk and acking majority-durability.
	 * pending_marker is written before request_seq is bumped (write barrier
	 * between); qvotec sets completion_seq = request_seq + marker_result when done.
	 */
	struct Latch *qvotec_latch;				/* qvotec publishes MyLatch (latch-wake) */
	pg_atomic_uint64 marker_request_seq;	/* driver bumps to submit a marker write */
	pg_atomic_uint64 marker_completion_seq; /* qvotec sets = request_seq when done */
	pg_atomic_uint32 marker_result;			/* ClusterLeaveMarkerSubmitResult */
	uint32 _pad2;
	ClusterLeaveIntentMarker pending_marker; /* staged here before bumping request_seq */
} ClusterLeaveState;


/* ============================================================
 * IC wire payloads (D8) — CLEAN_LEAVE_ANNOUNCE / LEAVE_DRAIN_ACK|NAK.
 *
 *	Each payload carries its own magic/version/CRC (rule 15) on top of the
 *	envelope CRC: the envelope CRC protects transport integrity; the payload
 *	magic+version+CRC additionally guard against a misrouted / version-skewed
 *	message being acted on as a clean-leave command (8.A defense-in-depth).
 * ============================================================ */
#define CLUSTER_CLEAN_LEAVE_IC_MAGIC 0x504C4943 /* "PLIC" — pgrac leave IC */
/* v2 (Hardening v1.0.2): payloads carry leave_nonce; a mixed-version cluster
 * fails closed (version mismatch dropped) rather than misparsing the wider frame. */
#define CLUSTER_CLEAN_LEAVE_IC_VERSION 2

/* LEAVE_DRAIN_NAK reasons (why a survivor refuses the clean leave). */
typedef enum ClusterLeaveNakReason {
	CLUSTER_LEAVE_NAK_NONE = 0,
	CLUSTER_LEAVE_NAK_DISABLED = 1,			/* survivor clean_leave_enabled = off */
	CLUSTER_LEAVE_NAK_NOT_IN_QUORUM = 2,	/* survivor not in quorum (cannot commit) */
	CLUSTER_LEAVE_NAK_LEAVE_IN_PROGRESS = 3 /* survivor already tracking a different leave
											 * (single-leave-at-a-time, Hardening v1.0.1) */
} ClusterLeaveNakReason;

/*
 * CLEAN_LEAVE_ANNOUNCE payload — leaving node -> all survivors.
 *	preflight=1 : "are you enabled for clean leave?" probe (leave_epoch=0)
 *	preflight=0 : real "I am leaving" announce → survivor enters leave-aware
 *	              reconfig (CL-I4 fail-closed-until-drained) and replies ACK/NAK.
 *
 *	producer_kind (RF-ROOT P6 shutdown-handoff wiring):  distinguishes the
 *	operator-driven leave (GUC-gated, §3.4 mixed-mode NAK applies) from the
 *	clean-shutdown-driven handoff (the STOP-01 clean-close mainline; not
 *	GUC-gated on either side — a disabled survivor still performs the full
 *	membership-layer consume and ACKs, because the shutdown mainline is not
 *	an opt-in operator feature).  Was _pad1[0] before this byte was named;
 *	old senders transmit 0 = operator, so the wire is backward compatible.
 */
typedef enum ClusterLeaveProducerKind {
	CLUSTER_LEAVE_PRODUCER_OPERATOR = 0,
	CLUSTER_LEAVE_PRODUCER_SHUTDOWN = 1
} ClusterLeaveProducerKind;

/* Stage 8 phase-1 coordinated full-cluster clean stop.  The accepted harness
 * topology is exactly nodes 0..3.  The plan itself is checkpointer-stack-only;
 * the matching runtime proof is bounded, volatile and per-round, and no
 * phase-1 identity can survive process exit. PRE2 reuses this slot capacity,
 * not its cardinality: its normal-stop participants are the frozen declared
 * OPEN/formation/root serving set. Unused slots carry zero incarnation. */
#define CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT 4
typedef enum ClusterPhase1FullStopPrepareResult {
	CLUSTER_PHASE1_FULL_STOP_NOT_APPLICABLE = 0,
	CLUSTER_PHASE1_FULL_STOP_READY = 1,
	CLUSTER_PHASE1_FULL_STOP_ATTEMPT_FAILED = 2
} ClusterPhase1FullStopPrepareResult;

/* Existing type-26 discriminator values.  Value 1 remains the ordinary
 * preflight/barrier request; value 2 is the user-approved, phase-1-only
 * release request; value 3 is the exact consumption receipt for a value-2
 * type-27 reply.  The payload layout and wire version do not change. */
typedef enum ClusterPhase1FullStopWireRound {
	CLUSTER_PHASE1_FULL_STOP_WIRE_BARRIER = 1,
	CLUSTER_PHASE1_FULL_STOP_WIRE_RELEASE = 2,
	CLUSTER_PHASE1_FULL_STOP_WIRE_RECEIPT = 3
} ClusterPhase1FullStopWireRound;

typedef enum ClusterPhase1FullStopProbeNonceDecision {
	CLUSTER_PHASE1_PROBE_NONCE_STALE_ACTIVE = 0,
	CLUSTER_PHASE1_PROBE_NONCE_ACCEPT_STOPPED = 1,
	CLUSTER_PHASE1_PROBE_NONCE_DUPLICATE_STOPPED = 2,
	CLUSTER_PHASE1_PROBE_NONCE_CONFLICT = 3
} ClusterPhase1FullStopProbeNonceDecision;

typedef struct ClusterPhase1FullStopPlan {
	bool valid;
	uint8 _pad0[7];
	uint64 epoch;
	uint64 attempt_nonce;
	uint64 absolute_deadline_us; /* CLOCK_MONOTONIC on this node only. */
	int64 own_wal_started_at;
	uint64 member_incarnations[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT];
	/* PGRAC: per-poll selected-root observations, not shared or wire state.
	 * Consumers recheck formation before using them; a new poll rereads root.
	 * Author: SqlRush <sqlrush@gmail.com> */
	bool pre2_root_observed;
	uint8 pre2_member_phase[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT];
} ClusterPhase1FullStopPlan;

/* Process-local ownership of the actual durable-close call. A supplied
 * plan alone is not authority; the controller must have run its census. */
extern bool cluster_normal_stop_durable_close_owned(const ClusterPhase1FullStopPlan *plan);

typedef enum ClusterNormalStopPhase {
	CLUSTER_NORMAL_STOP_IDLE = 0,
	CLUSTER_NORMAL_STOP_WAIT_PEER_FRONTS,
	CLUSTER_NORMAL_STOP_DRAIN,
	CLUSTER_NORMAL_STOP_QUIESCE,
	CLUSTER_NORMAL_STOP_WAIT_DRAIN_ACK,
	CLUSTER_NORMAL_STOP_CHECKPOINT,
	CLUSTER_NORMAL_STOP_POST_STOPPED,
	CLUSTER_NORMAL_STOP_PROTOCOL_CLOSED
} ClusterNormalStopPhase;

typedef enum ClusterNormalStopFailure {
	CLUSTER_NORMAL_STOP_FAILURE_NONE = 0,
	CLUSTER_NORMAL_STOP_FAILURE_STATE,
	CLUSTER_NORMAL_STOP_FAILURE_IDENTITY,
	CLUSTER_NORMAL_STOP_FAILURE_DEADLINE,
	CLUSTER_NORMAL_STOP_FAILURE_MODULE,
	CLUSTER_NORMAL_STOP_FAILURE_CLEANER,
	CLUSTER_NORMAL_STOP_FAILURE_SERVICE,
	CLUSTER_NORMAL_STOP_FAILURE_QVOTEC,
	CLUSTER_NORMAL_STOP_FAILURE_CHILD_EXIT,
	CLUSTER_NORMAL_STOP_FAILURE_LATE_UNSEALED_WORK
} ClusterNormalStopFailure;

/* Tail of the existing leave region. Never a wire or persistent format.
 * Identity and service fields use the original leave lock; postmaster only
 * touches the atomic control fields. A fresh region starts one attempt,
 * and neither attachment nor ordinary leave cleanup resets this tail. */
typedef struct ClusterNormalStopState {
	pg_atomic_uint32 requested;
	pg_atomic_uint32 frontends_gone;
	pg_atomic_uint32 phase;
	pg_atomic_uint32 failure_reason;
	pg_atomic_uint32 cleaner_quiesce_requested;
	pg_atomic_uint32 cleaner_quiesced_mask;
	pg_atomic_uint32 qvotec_clear_result;
	pg_atomic_uint32 identity_published;
	uint64 epoch;
	int64 own_wal_started_at;
	uint64 member_incarnations[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT];
	ClusterSemanticActivationRecord open_record;
	uint8 root_descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint64 peer_request_nonce[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT];
	uint32 peer_requests_seen;
	uint32 peer_reply_pending;
	uint32 peer_reply_sent;
	uint32 peer_request_sent;
	pg_atomic_uint32 service_active_mask;
	pg_atomic_uint32 service_idle_mask;
	pg_atomic_uint32 service_seal;
	uint64 post_checkpoint_deadline_us; /* Local monotonic deadline; zero before checkpoint return. */
} ClusterNormalStopState;

typedef struct ClusterCleanLeaveSharedState {
	ClusterLeaveState leave;
	ClusterNormalStopState normal_stop;
} ClusterCleanLeaveSharedState;

typedef struct ClusterLeaveAnnouncePayload {
	uint32 magic;
	uint16 version;
	uint16 _pad0;
	int32 leaving_node_id;
	uint8 preflight;	 /* 0=announce, 1=barrier, 2=release, 3=reply receipt */
	uint8 producer_kind; /* ClusterLeaveProducerKind */
	uint8 _pad1[2];
	uint64 leave_epoch;			 /* 0 until bound (preflight / pre-commit) */
	uint64 cssd_dead_generation; /* version-coherence cross-check (CL-I3) */
	uint64 leave_nonce;			 /* Hardening v1.0.2 (P2): per-attempt nonce binding every
						 * control message to THIS leave attempt (distinguishes a
						 * same-epoch abort/retry; envelope epoch-drop only blocks
						 * cross-membership-epoch frames). */
	uint32 crc;					 /* CRC32C over [magic..leave_nonce] */
} ClusterLeaveAnnouncePayload;

/*
 * LEAVE_DRAIN_ACK / LEAVE_DRAIN_NAK payload — survivor -> leaving node.
 *	nak=0 (ACK): "dropped all refs to leaving + accepted remaster + ready-to-
 *	             commit" (PRE-epoch readiness; §3.1 F1 non-cycle).
 *	nak=1 (NAK): refuse (nak_reason); leaving node CLUSTER_LEAVE_ABORTED.
 */
typedef struct ClusterLeaveAckPayload {
	uint32 magic;
	uint16 version;
	uint16 _pad0;
	int32 survivor_node_id;
	int32 leaving_node_id;
	uint64 leave_epoch;
	uint64 leave_nonce; /* Hardening v1.0.2 (P2): echoes the announce nonce so the
						 * leaver drops a stale ACK/NAK from a prior attempt. */
	uint8 nak;			/* 0 = ACK, 1 = NAK */
	uint8 nak_reason;	/* ClusterLeaveNakReason when nak=1 */
	uint8 phase1_round; /* 0=ordinary, 2=phase-1 release reply */
	uint8 _pad1;
	uint32 crc; /* CRC32C over [magic..nak_reason] */
} ClusterLeaveAckPayload;


/* ============================================================
 * Pure decision layer (cluster_clean_leave_policy.c) — no PG runtime.
 * ============================================================ */

/* Is the phase transition from->to a legal driver-FSM edge? (U2) */
extern bool cluster_clean_leave_phase_valid_transition(ClusterLeavePhase from,
													   ClusterLeavePhase to);

/* canonical lowercase name for a phase (SRF / dump). */
extern const char *cluster_clean_leave_phase_str(int phase);
extern bool cluster_clean_leave_deadline_timestamp(uint64 deadline_us, uint64 now_us,
												   TimestampTz wall_now, TimestampTz *projected);

/* writable-only quiesce gate (U5 / CL-I6): abort iff in a transaction that has
 * a real top-level xid (a writable tx); read-only / idle absorb. */
extern bool cluster_clean_leave_should_abort_writable(bool in_transaction, bool has_top_xid);

/* version-coherent leave (U3 / CL-I3 / L235): the leave is still coherent only
 * if neither the cluster epoch nor the CSSD dead_generation moved since the
 * leave was bound; any external membership change (a third-party death, or a
 * third-party fail-stop that already bumped the epoch) => not coherent => the
 * caller must ABORTED_ESCALATE.  spec-2.29a ②b: the dead set compared here
 * EXCLUDES the leaving node itself (others-dead bitmap), so the leaving node's
 * own expected alive→DEAD transition never falsely escalates the leave. */
extern bool cluster_clean_leave_version_coherent(uint64 bound_epoch, uint64 current_epoch,
												 const uint8 *bound_others_dead,
												 const uint8 *current_others_dead, int nbytes);

/* spec-2.29a r3: the leaving node's barrier-tick own-commit latch — evidence
 * over inference.  Latches iff the durable COMMITTED marker for THIS leave
 * attempt was confirmed (nonce-bound LEAVE_COMMITTED attestation); the two
 * coherence observations are contract inputs the verdict must ignore (a
 * third-party transient flap must neither refuse an evidenced latch — the
 * t/331 C1/C4 false-escalation — nor latch anything without evidence — the
 * r2 P2-1 refused-leave mis-latch wedge). */
extern bool cluster_clean_leave_own_commit_latched(bool committed_marker_evidence,
												   bool others_dead_unchanged,
												   bool dead_gen_unchanged);

/* spec-2.29a r3: identity gate for a LEAVE_COMMITTED confirmation — accept it
 * as marker evidence only for THIS node's CURRENT leave attempt (self-
 * addressed + currently leaving + per-attempt nonce match + committed epoch
 * past the bound baseline); fail-closed on any mismatch. */
extern bool cluster_clean_leave_committed_evidence_matches(
	int32 payload_leaving_node, uint64 payload_nonce, uint64 payload_epoch, int32 self_node,
	int32 current_leaving_node, uint64 current_attempt_nonce, uint64 bound_leave_epoch);

/* leave-intent marker structural validation (magic/version/CRC/identity).  Pure:
 * computes CRC32C over [magic..phase] and checks magic, version, that the
 * leaving node is the expected declared peer, and the dead_bitmap names only the
 * leaving node.  Does NOT consult epoch (that is a post-recovery sanity check). */
extern void cluster_clean_leave_marker_compute_crc(ClusterLeaveIntentMarker *m);
extern bool cluster_clean_leave_marker_struct_valid(const ClusterLeaveIntentMarker *m,
													int32 expected_leaving_node);
/* Is this marker a clean-departed rebuild basis? (phase==COMMITTED && struct-valid) */
extern bool cluster_clean_leave_marker_is_committed_basis(const ClusterLeaveIntentMarker *m,
														  int32 expected_leaving_node);

/* survivor leave-epoch observe gate (U7 / CL-I10): the survivor runs its
 * leaving-node cache invalidate once it observes the cluster epoch reach the
 * bound leave_epoch via its locally-tracked stable baseline (NOT the leave
 * event's fresh-read old_epoch field, which an IC piggyback can deliver before
 * the local detector and wedge the gate forever).  leave_epoch==0 means no
 * leave is bound.  This is the happens-before boundary that must complete
 * before any post-epoch storage read (CL-I5). */
extern bool cluster_clean_leave_should_invalidate(uint64 observed_epoch, uint64 leave_epoch);

/* CL-I5 storage-fallback serve gate (U8 / §0.3命门): a survivor may serve a
 * leaving-node block from the storage fallback ONLY after that block was
 * flushed by the leaving node AND the survivor invalidated its stale cache.
 * block_from_leaving==false → the normal serve path (always allowed);
 * block_from_leaving==true → allowed iff leave_flushed_invalidated, else fail-
 * closed (freeze_queue / 53R62) — never read stale storage (Rule 8.A). */
extern bool cluster_clean_leave_serve_gate_allows(bool block_from_leaving,
												  bool leave_flushed_invalidated);
extern bool cluster_clean_leave_startup_serving_allows(bool authority_managed, bool serving_ready);

/* IC payload integrity (D8 / U9 / rule 15) — pure CRC compute + validate.
 * *_valid checks magic + version + CRC; the announce form also rejects an
 * out-of-range leaving_node_id.  FAIL-CLOSED: any mismatch → false (a
 * misrouted / version-skewed message is never acted on). */
extern void cluster_clean_leave_announce_compute_crc(ClusterLeaveAnnouncePayload *p);
extern bool cluster_clean_leave_announce_payload_valid(const ClusterLeaveAnnouncePayload *p);
extern void cluster_clean_leave_ack_compute_crc(ClusterLeaveAckPayload *p);
extern bool cluster_clean_leave_ack_payload_valid(const ClusterLeaveAckPayload *p);

/* Phase-1 full-stop pure policy.  SHUTDOWN+preflight is a side-effect-free
 * coordinated-stop probe; it is never a clean-leave announce and grants no
 * authority.  ACK completion is over the captured four members and never
 * shrinks with CSSD liveness. */
extern bool cluster_clean_leave_phase1_full_stop_plan_valid(const ClusterPhase1FullStopPlan *plan);
extern bool cluster_clean_leave_phase1_full_stop_probe_accepts(
	uint8 producer_kind, bool preflight, int32 envelope_source_node, int32 payload_leaving_node,
	uint64 envelope_epoch, uint64 payload_epoch, uint64 attempt_nonce, bool local_fast_shutdown,
	bool exact_phase1_eligible);
extern bool cluster_clean_leave_phase1_full_stop_probe_phase_accepts(bool source_active,
																	 bool source_stopped,
																	 bool local_active,
																	 bool local_stopped);
extern bool cluster_clean_leave_phase1_full_stop_post_stopped_receiver_ready(
	bool local_stopped, bool request_in_progress, bool shutdown_driven, bool preflight_pending,
	bool preflight_sent, bool release_pending);
extern bool cluster_clean_leave_phase1_full_stop_release_probe_accepts(
	uint8 producer_kind, uint8 wire_round, int32 envelope_source_node, int32 payload_leaving_node,
	uint64 envelope_epoch, uint64 payload_epoch, uint64 nonce, bool source_stopped,
	bool local_stopped, bool exact_phase1_eligible);
extern bool
cluster_clean_leave_phase1_full_stop_receipt_accepts(uint8 producer_kind, uint8 wire_round,
													 bool release_pending, uint64 stored_nonce,
													 uint64 receipt_nonce, bool request_seen);
extern bool cluster_clean_leave_phase1_full_stop_release_complete(
	const ClusterPhase1FullStopPlan *plan, int32 self_node, const uint8 *request_sent,
	const uint8 *request_seen, const uint8 *reply_sent, const uint8 *reply_seen,
	const uint8 *receipt_sent, const uint8 *receipt_seen, int nbytes, bool transport_drained);
extern bool cluster_clean_leave_phase1_full_stop_request_ahead_can_consume(
	bool retained, bool retained_before_local_round, uint64 retained_local_nonce,
	uint64 retained_deadline_us, uint64 current_local_nonce, uint64 current_deadline_us,
	bool exact_identity, bool request_in_progress, bool shutdown_driven, bool post_requests_sent);
extern bool cluster_clean_leave_phase1_full_stop_request_ahead_uses_predecessor_nonce(
	bool local_active, bool local_stopped, bool local_post_round_armed);
extern bool cluster_clean_leave_phase1_full_stop_ack_matches(
	const ClusterPhase1FullStopPlan *plan, int32 self_node, int32 envelope_source_node,
	int32 survivor_node, int32 leaving_node, uint64 payload_epoch, uint64 attempt_nonce,
	uint64 current_survivor_incarnation);
extern bool cluster_clean_leave_phase1_full_stop_ack_complete(const ClusterPhase1FullStopPlan *plan,
															  int32 self_node,
															  const uint8 *ack_bitmap, int nbytes);
extern bool cluster_clean_leave_phase1_full_stop_nonce_fresh(uint64 prior_nonce, uint64 next_nonce);
extern ClusterPhase1FullStopProbeNonceDecision
cluster_clean_leave_phase1_full_stop_probe_nonce_decide(uint64 active_nonce, uint64 stopped_nonce,
														uint64 incoming_nonce);


/* ============================================================
 * Runtime layer (cluster_clean_leave.c).
 * ============================================================ */

/* ProcSignal pending flag for the quiesce request (D7; async-safe set). */
extern PGDLLIMPORT volatile sig_atomic_t cluster_clean_leave_quiesce_pending;

/* shmem region (registered via the cluster shmem registry; init postmaster-once). */
extern Size cluster_clean_leave_shmem_size(void);
extern void cluster_clean_leave_shmem_init(void);
extern void cluster_clean_leave_shmem_register(void);

/* Postmaster owns the two local producer facts, never the leave LWLock. */
extern bool cluster_normal_stop_postmaster_request(void);
extern bool cluster_normal_stop_postmaster_frontends_gone(void);
extern bool cluster_normal_stop_requested(void);
extern bool cluster_normal_stop_native_wal_mode(void);
extern void cluster_normal_stop_fail(ClusterNormalStopFailure reason);
/* Caller location is diagnostic only; retain the original ABI for function pointers. */
extern void cluster_normal_stop_fail_at(ClusterNormalStopFailure reason, const char *caller,
										int line);
#define cluster_normal_stop_fail(reason) cluster_normal_stop_fail_at((reason), __func__, __LINE__)

extern ClusterNormalStopFailure cluster_normal_stop_failure(void);
extern bool cluster_normal_stop_protocol_closed(void);
/* Checkpointer's first producer cut. READY means all four exact frontend
 * requests are present, not that cleanup or the shutdown checkpoint is done. */
extern ClusterNormalStopPollResult
cluster_normal_stop_fronts_poll(ClusterPhase1FullStopPlan *plan_out, const char **reason_out);
/* Caller-owned diagnostics, never a cached permission or shared certificate. */
typedef struct ClusterNormalStopModuleObservation {
	const char *module;
	const char *reason;
	char object[512];
} ClusterNormalStopModuleObservation;
/* Original checkpointer, at an unlocked online boundary. Observe the same
 * shared native owners without requesting or advancing shutdown. The caller
 * retains and revalidates the original bound PGRD/input/formation scope;
 * native owners validate their own identities and obligations. This is not
 * a producer seal, atomic snapshot, QUIESCED, durability or service proof.
 * Private backend/actor/snapshot and admission cuts remain separate. No
 * owner is retired here. Native errors remain errors; pending is not success.
 * No elapsed-time bound is added to the original complete owner scans. */
extern ClusterNormalStopPollResult cluster_native_producers_observe(
	const uint8 root_descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES], uint64 expected_epoch,
	ClusterNormalStopModuleObservation *observation);
/* Checkpointer, or LMON for the post-checkpoint send cut only. Original
 * shared polls execute outside the leave lock; private actor ownership is
 * separately covered by the immutable service cut and original local poll. */
extern ClusterNormalStopPollResult
cluster_normal_stop_modules_poll(bool post_checkpoint,
								 ClusterNormalStopModuleObservation *observation);
extern ClusterNormalStopPollResult
cluster_normal_stop_checkpoint_poll(uint32 expected_services, ClusterPhase1FullStopPlan *plan_out,
									ClusterNormalStopModuleObservation *observation);
/* PGRAC: once-only tail timing after ShutdownXLOG, before STOPPED readback.
 * This changes no protocol phase, receipt, or nonce. */
extern bool
cluster_normal_stop_checkpoint_tail_begin(ClusterPhase1FullStopPlan *plan,
										  ClusterNormalStopModuleObservation *observation);
/* After the actual ShutdownXLOG and own durable STOPPED publication. READY
 * arms only the existing post-STOPPED round, never protocol completion. */
extern ClusterNormalStopPollResult
cluster_normal_stop_post_checkpoint_arm(ClusterPhase1FullStopPlan *plan,
										ClusterNormalStopModuleObservation *observation);
/* Same fixed plan after arm. READY is protocol closure only; OS exits and
 * QVOTEC's final durable result remain postmaster obligations. */
extern ClusterNormalStopPollResult
cluster_normal_stop_close_poll(const ClusterPhase1FullStopPlan *plan,
							   ClusterNormalStopModuleObservation *observation);
/* Actual checkpointer caller: original latch/deadline wait between polls,
 * with ShutdownXLOG and own STOPPED strictly between these two entries. */
extern bool cluster_normal_stop_checkpoint_prepare(ClusterPhase1FullStopPlan *plan,
												   ClusterNormalStopModuleObservation *observation);
extern bool
cluster_normal_stop_checkpoint_complete(ClusterPhase1FullStopPlan *plan,
										ClusterNormalStopModuleObservation *observation);
/* Checkpointer, after the complete DRAIN observations; original owners still
 * own all cleanup. Each cleaner signs only itself after its outer pass. */
/* Only defers new optional maintenance; never authorizes park or checkpoint. */
extern bool cluster_normal_stop_maintenance_cut(void);
extern ClusterNormalStopPollResult cluster_normal_stop_request_cleaner_quiesce(void);
extern bool cluster_normal_stop_cleaner_park_requested(void);
extern bool cluster_normal_stop_cleaner_park(void);
extern bool cluster_normal_stop_cleaners_are_parked(void);
extern bool cluster_normal_stop_qvotec_complete(bool all_disks_cleared);
/* Atomic final result only; postmaster still needs every original child exit. */
extern bool cluster_normal_stop_qvotec_cleared(void);
extern ClusterNormalStopPollResult
cluster_node_remove_normal_stop_poll(const char **domain, uint64 *key, const char **reason);
extern ClusterNormalStopPollResult cluster_fence_normal_stop_poll(const char **domain, uint64 *key,
																  const char **reason);
extern ClusterNormalStopPollResult
cluster_write_fence_normal_stop_poll(const char **domain, uint64 *key, const char **reason);
extern ClusterNormalStopPollResult cluster_cf_normal_stop_poll(bool post_checkpoint,
															   const char **reason);
extern ClusterNormalStopPollResult cluster_cf_normal_stop_shared_poll(bool post_checkpoint,
																	  const char **reason);

extern ClusterNormalStopPollResult
cluster_recovery_normal_stop_poll(const char **domain, uint64 *key, const char **reason);
extern ClusterNormalStopPollResult cluster_mrp_normal_stop_poll(const char **domain, uint64 *key,
																const char **reason);
extern ClusterNormalStopPollResult cluster_backup_normal_stop_poll(const char **domain, uint64 *key,
																   const char **reason);

extern ClusterNormalStopPollResult
cluster_gcs_dedup_normal_stop_poll(const char **domain, uint64 *key, const char **reason);
extern ClusterNormalStopPollResult
cluster_ges_dedup_normal_stop_poll(const char **domain, uint64 *key, const char **reason);

extern ClusterNormalStopPollResult cluster_lmd_graph_normal_stop_poll(uint64 *key,
																	  const char **reason);
extern ClusterNormalStopPollResult cluster_lmd_normal_stop_poll(const char **domain, uint64 *key,
																const char **reason);
extern ClusterNormalStopPollResult cluster_lmd_pending_normal_stop_poll(uint64 *key,
																		const char **reason);

/* Non-waiting actor brackets, owned by the actual LMON/LMS/SINVAL/LMD process.
 * The caller polls its modules only outside this lock and outside a bracket.
 * expected_services is the checkpointer's immutable actual-start roster, not
 * a mask recomputed from currently surviving workers. */
extern bool cluster_normal_stop_service_enter(void);
extern bool cluster_normal_stop_service_leave(bool completed);
extern ClusterNormalStopPollResult
cluster_normal_stop_service_idle(ClusterNormalStopPollResult modules);
extern ClusterNormalStopPollResult cluster_normal_stop_service_seal(uint32 expected_services,
																	uint32 next_seal);
extern bool cluster_normal_stop_service_new_work(bool modifies_data);
/* Scheduling only: existing exact owners still validate their own authority.
 * Passive EMPTY/revision/census observations do not use this execution gate. */
extern bool cluster_normal_stop_continuation_allowed(void);
/* Proactive maintenance stops minting new work after the first cut. This is
 * not admission for a received frame or permission to retire owned work. */
extern bool cluster_normal_stop_service_data_sealed(void);
extern bool cluster_normal_stop_service_control_sealed(void);

/* Stack-only exact first cause; does not include transport-private ownership. */
extern ClusterNormalStopPollResult
cluster_lms_outbound_normal_stop_poll(int *worker_out, uint32 *slot_out, const char **reason_out);
extern ClusterNormalStopPollResult
cluster_ic_chunk_normal_stop_poll(int *peer_out, uint32 *sequence_out, const char **reason_out);
extern ClusterNormalStopPollResult cluster_ic_normal_stop_poll(const char **domain_out,
															   int *peer_out, uint32 *sequence_out,
															   const char **reason_out);
extern ClusterNormalStopPollResult cluster_ic_rdma_normal_stop_poll(bool *active_out, int *peer_out,
																	const char **reason_out);
extern ClusterNormalStopPollResult cluster_ic_tier1_normal_stop_poll(int *peer_out,
																	 const char **reason_out);
extern ClusterNormalStopPollResult cluster_grd_work_queue_normal_stop_poll(uint32 *slot_out,
																		   const char **reason_out);
extern ClusterNormalStopPollResult cluster_grd_outbound_normal_stop_poll(uint32 *slot_out,
																		 const char **reason_out);
extern ClusterNormalStopPollResult cluster_gcs_block_normal_stop_poll(bool post_checkpoint,
																	  int *backend_out,
																	  int *slot_out,
																	  const char **reason_out);
extern ClusterNormalStopPollResult
cluster_gcs_block_normal_stop_local_poll(int *slot_out, const char **reason_out);
extern ClusterNormalStopPollResult cluster_ko_shared_normal_stop_poll_v2(const char **reason);
extern ClusterNormalStopPollResult cluster_ko_normal_stop_poll(uint32 *slot_out,
															   const char **reason_out);
extern ClusterNormalStopPollResult
cluster_sinval_normal_stop_poll(const char **domain_out, uint64 *key_out, const char **reason_out);
extern ClusterNormalStopPollResult cluster_cr_server_normal_stop_poll(int *slot_out,
																	  const char **reason_out);
extern ClusterNormalStopPollResult
cluster_lms_native_probe_normal_stop_poll(int *slot_out, const char **reason_out);
/* Actual DATA owner, outside its work segment and before any transport close. */
extern ClusterNormalStopPollResult cluster_lms_normal_stop_idle(void);
/* LMON-owned read-only census; does not publish idle or hold the leave lock. */
extern ClusterNormalStopPollResult cluster_lmon_normal_stop_poll(void);
extern ClusterNormalStopPollResult cluster_lmd_probe_normal_stop_poll(uint64 *probe_id,
																	  const char **reason);
extern ClusterNormalStopPollResult
cluster_clean_leave_normal_stop_local_poll(int *peer_out, const char **reason_out);
/* Online original LMON observation; never initiates or acknowledges shutdown. */
extern ClusterNormalStopPollResult cluster_clean_leave_service_poll(int *peer_out,
																	const char **reason_out);
extern ClusterNormalStopPollResult cluster_sf_dep_normal_stop_poll(bool post_checkpoint,
																   int *slot_out, int *origin_out,
																   const char **reason_out);
struct GesReplyWaitKey;
extern ClusterNormalStopPollResult
cluster_ges_reply_wait_normal_stop_poll(struct GesReplyWaitKey *key_out, const char **reason_out);
struct ClusterResId;
extern ClusterNormalStopPollResult cluster_grd_normal_stop_poll(struct ClusterResId *resid_out,
																uint32 *shard_out,
																const char **reason_out);
struct buftag;
/* Read only the existing five-leg terminal receipt ancestry. Never signs the
 * missing receipt, restores a capability or grants online authority. */
extern bool cluster_normal_stop_peer_receipt_tail(
	const ClusterSemanticActivationRecord *open_record,
	const uint8 root_descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES], int peer,
	uint64 admitted_incarnation);
/* Revalidate an already-read complete OPEN/PGRD identity against the live
 * original owners. This does not read voting disks, publish a close identity
 * or prove that any semantic admission/transaction has drained. */
extern ClusterNormalStopPollResult cluster_semantic_normal_stop_match(
	const ClusterSemanticActivationRecord *open_record,
	const uint8 root_descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES],
	uint64 member_incarnations_out[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT], const char **reason_out);
/* Read-only semantic precheck for the original ROOT publisher and stop owner.
 * Does not depend on ROOT serving publication; does not authorize I/O or stop.
 * A non-READY result always clears epoch_out. */
extern ClusterNormalStopPollResult cluster_semantic_normal_stop_current_epoch(
	const ClusterSemanticActivationRecord *open_record,
	const uint8 root_descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES], uint64 *epoch_out);
/* LMON only: nonblocking original QVOTEC read, then full live revalidation.
 * No identity output escapes before READY; no admission/drain is implied. */
extern ClusterNormalStopPollResult cluster_semantic_normal_stop_read_identity(
	ClusterSemanticActivationRecord *open_out, uint8 root_out[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES],
	uint64 member_incarnations_out[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT], const char **reason_out);
/* LMON's original shared/private responsibilities, not a replacement for
 * current identity revalidation or the producer/service seal. */
extern ClusterNormalStopPollResult cluster_semantic_normal_stop_poll(const char **domain_out,
																	 uint64 *key_out,
																	 const char **reason_out);
extern ClusterNormalStopPollResult
cluster_scn_normal_stop_poll(const char **domain_out, uint64 *key_out, const char **reason_out);
extern ClusterNormalStopPollResult cluster_reconfig_normal_stop_poll(const char **domain_out,
																	 uint64 *key_out,
																	 const char **reason_out);
extern ClusterNormalStopPollResult
cluster_undo_active_write_normal_stop_poll(int *backend_out, const char **reason_out);
extern ClusterNormalStopPollResult
cluster_tt_slot_normal_stop_poll(uint32 *segment_out, int *slot_out, const char **reason_out);
extern ClusterNormalStopPollResult cluster_oid_lease_normal_stop_poll(const char **reason_out);
extern ClusterNormalStopPollResult cluster_sequence_normal_stop_poll(struct ClusterResId *resid_out,
																	 const char **reason_out);
extern ClusterNormalStopPollResult cluster_hw_normal_stop_poll(const char **domain_out,
															   uint64 *key_out, int *backend_out,
															   const char **reason_out);
/* Full already-bound PGRD bytes, not one segment's resolved file root_id.
 * The owner validates the original codec and resolves each logical segment. */
extern ClusterNormalStopPollResult cluster_undo_block0_normal_stop_poll(
	bool post_checkpoint, const uint8 root_descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES],
	uint64 expected_epoch, uint32 *segment_out, int *tt_slot_out, const char **reason_out);
struct ClusterBufferStopObservation;
/* Checkpointer only, during shared pre-checkpoint drain after frontend exit. */
extern ClusterNormalStopPollResult cluster_bufmgr_normal_stop_drain(
	struct buftag *tag_out, int *buffer_id_out, const char **reason_out,
	struct ClusterBufferStopObservation *observation);
extern ClusterNormalStopPollResult cluster_bufmgr_normal_stop_observed(
	bool post_checkpoint, bool require_pi_retired, struct buftag *tag_out,
	int *buffer_id_out, const char **reason_out,
	struct ClusterBufferStopObservation *observation);
extern ClusterNormalStopPollResult cluster_bufmgr_normal_stop_poll(bool post_checkpoint,
																   struct buftag *tag_out,
																   int *buffer_id_out,
																   const char **reason_out);
extern ClusterNormalStopPollResult cluster_pcm_normal_stop_poll(bool post_checkpoint,
																struct buftag *tag_out,
																uint32 *slot_out,
																const char **reason_out);

/* PGRAC: normal all-member durable cut. These local-checkpoint observers
 * retain PI; only the original owners below may retire it after the actual
 * post-STOPPED exchange. No online SCN/discard rule is relaxed. */
extern bool cluster_normal_stop_pi_retirement_allowed(void);
extern ClusterNormalStopPollResult
cluster_bufmgr_normal_stop_local_checkpoint_poll(struct buftag *tag_out, int *buffer_id_out,
												 const char **reason_out);
extern ClusterNormalStopPollResult
cluster_pcm_normal_stop_local_checkpoint_poll(struct buftag *tag_out, uint32 *slot_out,
											  const char **reason_out);
extern ClusterNormalStopPollResult cluster_bufmgr_normal_stop_pi_retire(struct buftag *tag_out,
																		int *buffer_id_out,
																		const char **reason_out);
extern ClusterNormalStopPollResult cluster_pcm_normal_stop_pi_retire(struct buftag *tag_out,
																	 uint32 *slot_out,
																	 const char **reason_out);

/* ------------------------------------------------------------------
 * Voting-disk leave-marker two-phase commit (§2.5) — qvotec-mediated.
 *
 *	submit_marker: driver/LMON side.  Stage a marker, wake qvotec, and block
 *	  (bounded) until qvotec has written it to this node's own leave-slot on a
 *	  quorum-majority of disks (ACK) or failed/timed out.  REQUESTED is submitted
 *	  by the leaving node; COMMITTING/COMMITTED by the coordinator (its own slot).
 *	qvotec_poll_pending / _complete: qvotec side of the handshake (sole writer).
 *	  poll packs the staged marker into a 512-byte slot buffer; complete publishes
 *	  the majority-durable verdict back to the waiting submitter.
 *	publish_qvotec_latch: qvotec publishes MyLatch so the submitter can wake it.
 *	rebuild_from_disks: startup recovery (P1-V0.7) — scan every node's leave-slot
 *	  across a quorum-majority of disks; a struct-valid COMMITTED marker rebuilds
 *	  clean_departed + raises the epoch floor (the epoch is not durable).
 * ------------------------------------------------------------------ */
extern ClusterLeaveMarkerSubmitResult
cluster_clean_leave_submit_marker(const ClusterLeaveIntentMarker *m);
extern bool cluster_clean_leave_submit_marker_async(ClusterMarkerAsync *a,
													const ClusterLeaveIntentMarker *m,
													ClusterMarkerAsyncKind kind, int32 target_node,
													uint64 now);
extern ClusterMarkerPollResult cluster_clean_leave_poll_marker_async(ClusterMarkerAsync *a,
																	 uint64 now,
																	 uint32 *out_result,
																	 uint64 *out_elapsed_us);
extern bool cluster_clean_leave_qvotec_poll_pending(void *out_slot512);
extern void cluster_clean_leave_qvotec_complete(bool acked);
extern void cluster_clean_leave_publish_qvotec_latch(struct Latch *latch);
extern void cluster_clean_leave_rebuild_from_disks(const int *fds, int n_disks);

/*
 * Result of the internal C driver entry — mapped to the operator UDF's text
 * return (D13b behaviour matrix) by cluster_clean_leave_views.c.
 */
typedef enum ClusterLeaveRequestResult {
	CLUSTER_LEAVE_REQ_ACCEPTED = 0,			  /* entered REQUESTED + drove the drain */
	CLUSTER_LEAVE_REQ_REJECTED_DISABLED,	  /* cluster.clean_leave_enabled = off */
	CLUSTER_LEAVE_REQ_REJECTED_NOT_IN_QUORUM, /* this node is not in quorum */
	CLUSTER_LEAVE_REQ_NOOP_NO_PEER,			  /* single-node / no surviving peer to hand off to */
	CLUSTER_LEAVE_REQ_REJECTED_IN_PROGRESS,	  /* a leave is already in progress */
	CLUSTER_LEAVE_REQ_REJECTED_PEERS_NOT_ENABLED, /* mixed-mode: a survivor is disabled (preflight) */
	CLUSTER_LEAVE_REQ_REJECTED_NOT_DURABLE, /* REQUESTED marker did not reach a disk majority */
	CLUSTER_LEAVE_REQ_REJECTED_PREFLIGHT_INCOMPLETE, /* Hardening v1.0.3 (P1): an alive survivor did
													 * not preflight-ACK before the deadline (silent /
													 * version-skew / IC loss) — fail-closed, NOT the
													 * old fail-open ACCEPTED.  Distinct from
													 * peers_not_all_enabled (a definite disabled NAK):
													 * incomplete = handshake unfinished, retry/diagnose */
	CLUSTER_LEAVE_REQ_REJECTED_NOT_SERVING			 /* managed startup has not published
											  * generation-bound SERVING_READY */
} ClusterLeaveRequestResult;

/* leaving-node driver (runs on the LEAVING node). */
extern ClusterLeaveRequestResult
cluster_clean_leave_request(void);				   /* internal C entry; gated by GUC + in_quorum */
extern void cluster_clean_leave_drive_drain(void); /* phase state-machine step, backend ctx */
extern bool cluster_clean_leave_phase1_full_stop_candidate(void);
extern ClusterPhase1FullStopPrepareResult
cluster_clean_leave_phase1_full_stop_prepare_exact(ClusterPhase1FullStopPlan *plan_out);
extern bool cluster_clean_leave_phase1_full_stop_close_exact(ClusterPhase1FullStopPlan *plan);

/* LMON orchestration (both sides): consume announce + advance barrier + escalate. */
extern void cluster_clean_leave_lmon_tick(void);

/* survivor ack of "dropped all refs to leaving node + accepted remaster". */
extern void cluster_clean_leave_survivor_ack(int32 leaving_node_id, uint64 leave_epoch);

/* IC wire (D8): register the 3 clean-leave msg types (called once from the
 * cluster_lmon msg-type registration block, postmaster phase 1). */
extern void cluster_clean_leave_register_ic_msg_types(void);

/* IC send helpers (D8).  broadcast_announce fans the announce/preflight out to
 * every survivor; send_ack is the survivor's per-peer ACK/NAK reply. */
extern void cluster_clean_leave_ic_broadcast_announce(uint64 leave_epoch, uint64 leave_nonce,
													  bool preflight);
extern void cluster_clean_leave_ic_send_ack(int32 dest_node_id, int32 leaving_node_id,
											uint64 leave_epoch, uint64 leave_nonce, bool nak,
											uint8 nak_reason);

/* ProcSignal quiesce integration (D7) — three-step enumerated (L100/L118). */
extern void cluster_clean_leave_handle_quiesce_interrupt(void);
extern void cluster_clean_leave_check_pending_in_proc_interrupts(void);

/* observability — always 1 row (consistent copy of the shmem state). */
extern void cluster_clean_leave_get_state(ClusterLeaveState *out);

/* CL-I2 no-leftover proof (assertion / acceptance helper). */
extern bool cluster_clean_leave_verify_no_leftover(int32 leaving_node_id);

/*
 * cluster_clean_leave_shutdown_drain -- RF-ROOT P6 (L5 clean-reopen mainline,
 * the STOP-01 shutdown-handoff wiring).
 *
 *	Run by the CHECKPOINTER inside the clean-shutdown sequence (fast stop),
 *	AFTER the shutdown checkpoint and the STOPPED wal-state publish (STOP-01
 *	I7 / RF-ROOT P6 contract 1) and BEFORE THREAD_CLEAN_CLOSE.  Reuses the
 *	frozen 5.13 cooperative remaster / holder handoff:  REQUESTED marker +
 *	announce (producer_kind=SHUTDOWN) → survivor ACKs → GES drain +
 *	remaster → GCS flush → barrier → survivor-coordinator two-phase commit
 *	(CLEAN_LEAVE epoch bump + COMMITTED marker).  Blocks until the leave
 *	COMMITTED (the node may then clean-exit) or fails closed.
 *
 *	Returns true iff the handoff committed (caller may publish
 *	THREAD_CLEAN_CLOSE) or is vacuous (single-node / no alive peer to hand
 *	off to — nothing to remaster toward, so the clean-close is still sound).
 *	Returns false on any handoff failure (NAK, version drift, drain/flush
 *	failure, deadline, escalation): the caller must NOT claim a clean-close
 *	and the node falls back to the existing fail-stop reconfiguration
 *	(no fake clean-leave completion, 8.B).
 */
extern bool cluster_clean_leave_shutdown_drain(void);

/*
 * CL-I5 block-serve gate (S6) — called from the GCS block-serve path right
 * before it would serve a block from the storage fallback.  Returns true (allow)
 * unless an uncommitted clean leave is in progress on this survivor, in which
 * case the storage image of a leaving-node block may be a pre-flush stale
 * version: returns false (the caller fail-closes 53R62 retry).  Coarse but sound
 * (CL-I4): during the drain ALL storage-fallbacks are withheld; once the leave
 * commits (the node is clean_departed → flushed + this survivor invalidated its
 * cache) it allows again.
 */
extern bool cluster_clean_leave_block_serve_gate_allows(void);

/*
 * §3.1 refuse-new-writes gate (the standing flag the one-shot quiesce cannot
 * provide).  True iff this node has an active clean leave (REQUESTED..COMMITTED);
 * a writable transaction is then fail-closed with 53R62 at xid assignment +
 * the commit boundary so nothing the leave did not flush becomes durable (8.A).
 */
extern bool cluster_clean_leave_node_refuses_writes(void);

/*
 * Hardening v1.0.4 (P1-1/P2): true iff THIS node is participating in any clean
 * leave (leaver / survivor / mid-request).  The spec-5.15 online-join driver
 * consults this to enforce "one membership reconfig at a time" — a join must not
 * start or commit while a clean leave is active (a join's epoch bump is otherwise
 * indistinguishable from the leave's commit on the leaving node, CL barrier hang).
 */
extern bool cluster_clean_leave_in_progress(void);

#endif /* CLUSTER_CLEAN_LEAVE_H */

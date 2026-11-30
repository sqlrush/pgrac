/*-------------------------------------------------------------------------
 *
 * cluster_recovery_plan.h
 *	  pgrac Recovery Coordinator skeleton -- per-thread recovery plan
 *	  (spec-4.3).
 *
 *	  The plan pass runs in the startup process on every PLAIN LOCAL
 *	  startup (clean start included; archive recovery and standby mode
 *	  excluded -- the same gate as the spec-4.1 RL1 reader hook).  It
 *	  is a PLANNING pass, not a "crash recovery confirmed" pass:
 *	  InitWalRecovery() calls it before InRecovery is determined.  The
 *	  spec-4.5 merged-replay activation must add its own hard gate
 *	  after the InRecovery decision; the plan is observational only
 *	  and nothing may act on it in this stage.
 *
 *	  Classification (spec-4.3 §3.2, priority order):
 *	    0  tid == own_thread                      -> OWN (independent of
 *	       the slot verdict: at plan time the own slot is usually EMPTY
 *	       on a first boot or STOPPED after a clean shutdown, because
 *	       ACTIVE is only published at the RUNNING transition)
 *	    1  slot EMPTY                             -> EMPTY
 *	    2  slot OK but node_id != tid - 1         -> UNKNOWN (violates
 *	       the spec-4.1 identity invariant thread_id = node_id + 1;
 *	       a CRC-valid slot with an impossible owner must never be
 *	       classified ALIVE/CRASHED.  This check lives HERE and not in
 *	       the spec-4.2 classifier: the 4.2 publish-side foreign-owner
 *	       FATAL gate relies on such slots still classifying OK so the
 *	       evidence is preserved rather than self-repaired.)
 *	    3  slot OK + STOPPED                      -> CLEAN
 *	    4  slot OK + ACTIVE + fresh last_updated  -> ALIVE (a future
 *	       timestamp counts as fresh: clock skew must err towards NOT
 *	       reporting a live node as crashed)
 *	    5  slot OK + ACTIVE + stale last_updated  -> CRASHED_CANDIDATE
 *	    6  slot CORRUPT (incl. read failure)      -> UNKNOWN
 *
 *	  UNKNOWN is never merged into the crashed-candidate set (absence
 *	  of evidence is not evidence; spec-4.2 round-2 family).  When
 *	  spec-4.5 activates merged replay, UNKNOWN > 0 or a failed plan
 *	  must become fail-closed (SQLSTATE 53RA3 reserved); spec-4.3
 *	  itself never blocks startup on plan problems.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_recovery_plan.h
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Spec: spec-4.3-recovery-coordinator-skeleton.md FROZEN v1.0
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_RECOVERY_PLAN_H
#define CLUSTER_RECOVERY_PLAN_H

#include "cluster/cluster_control_root.h" /* RF-ROOT P7 G1b step 4: canonical verdict source */
#include "cluster/cluster_wal_state.h"

/* Per-thread recovery verdict (spec-4.3 §3.2 truth table). */
typedef enum ClusterRecoveryThreadVerdict {
	CLUSTER_RECOVERY_THREAD_NONE = 0,		   /* not scanned / plan absent       */
	CLUSTER_RECOVERY_THREAD_OWN,			   /* this node's thread (PG native)  */
	CLUSTER_RECOVERY_THREAD_CLEAN,			   /* STOPPED: clean shutdown         */
	CLUSTER_RECOVERY_THREAD_EMPTY,			   /* never published                 */
	CLUSTER_RECOVERY_THREAD_CRASHED_CANDIDATE, /* stale ACTIVE           */
	CLUSTER_RECOVERY_THREAD_ALIVE,			   /* fresh ACTIVE: live foreign node */
	CLUSTER_RECOVERY_THREAD_UNKNOWN,		   /* CORRUPT / IO / unclassifiable   */
} ClusterRecoveryThreadVerdict;

#define CLUSTER_RECOVERY_PLAN_THREADS CLUSTER_WAL_STATE_SLOT_COUNT

/*
 * The aggregated plan.  Lives in a small shmem mirror (single writer:
 * the startup process; readers attach via the dump accessors).  This
 * is NOT an on-disk structure -- no byte-layout locks needed (L45
 * N/A); verdict[] is indexed by thread_id 1..128, [0] unused.
 */
typedef struct ClusterRecoveryPlan {
	bool generated; /* a pass completed this incarnation  */
	bool failed;	/* pass aborted: counts incomplete    */
	int64 generated_at;
	uint16 own_thread;
	uint16 threads_scanned;
	uint16 n_clean;
	uint16 n_empty;
	uint16 n_crashed_candidate;
	uint16 n_alive;
	uint16 n_unknown;
	uint64 candidate_bitmap[2]; /* derived cache of verdict[t]==CRASHED;
								 * bit (tid-1); unit locks coherence    */
	uint64 max_highest_lsn;		/* max watermark over OK slots          */
	uint64 max_highest_scn;
	uint8 verdict[CLUSTER_RECOVERY_PLAN_THREADS + 1]; /* P1-2: full set */
	uint32 dbstate_at_startup;						  /* ControlFile->state at the hook (P1-3) */
	bool local_recovery_needed;						  /* best-effort InRecovery-input mirror
								 * (state != DB_SHUTDOWNED under the
								 * plain-local gate); NOT the final
								 * InRecovery verdict (P1-3)            */
} ClusterRecoveryPlan;

/* ---- pure helpers (header-only; unit-testable, no backend deps) ---- */

/*
 * cluster_recovery_classify_slot -- the §3.2 truth table.
 *
 *	v / slot come from cluster_wal_state_read_slot (reader mode, so
 *	FOREIGN never appears; any non-OK/EMPTY verdict lands UNKNOWN).
 *	now_us / last_updated are GetCurrentTimestamp() microseconds;
 *	stale_active_ms is cluster.recovery_stale_active_ms.
 */
static inline ClusterRecoveryThreadVerdict
cluster_recovery_classify_slot(ClusterWalSlotVerdict v, const ClusterWalStateSlot *slot,
							   uint16 own_thread, uint16 tid, int64 now_us, int stale_active_ms)
{
	if (tid == own_thread)
		return CLUSTER_RECOVERY_THREAD_OWN;
	if (v == CLUSTER_WAL_SLOT_EMPTY)
		return CLUSTER_RECOVERY_THREAD_EMPTY;
	if (v != CLUSTER_WAL_SLOT_OK)
		return CLUSTER_RECOVERY_THREAD_UNKNOWN;
	if (slot->node_id != (int32)tid - 1)
		return CLUSTER_RECOVERY_THREAD_UNKNOWN;
	if (slot->state == CLUSTER_WAL_SLOT_STATE_STOPPED)
		return CLUSTER_RECOVERY_THREAD_CLEAN;
	/* OK guarantees state is ACTIVE or STOPPED (spec-4.2 classify). */
	if (now_us < slot->last_updated)
		return CLUSTER_RECOVERY_THREAD_ALIVE;
	if (now_us - slot->last_updated <= (int64)stale_active_ms * 1000)
		return CLUSTER_RECOVERY_THREAD_ALIVE;
	return CLUSTER_RECOVERY_THREAD_CRASHED_CANDIDATE;
}

/*
 * cluster_recovery_classify_root_slot -- RF-ROOT P7 G1b step 4 (site 1,
 * Stage 8 contract / follow-up scheme A): classify one canonical
 * control-root record with the §3.2 semantics, replacing the registry slot
 * read.  Liveness is checkpoint-granular (root.published_at refreshes only
 * on root publications), so the ALIVE/CRASHED threshold is conservatively
 * amplified to max(2 x CheckPointTimeout, 60s) — safe-but-slow: a crashed
 * peer is classified CRASHED_CANDIDATE at most 2 checkpoint intervals later,
 * and the NOT_COLD fallback never depends on this verdict.  Fail-closed:
 * every unclassifiable state lands UNKNOWN.
 *
 * PGRAC (S9P2-05): a generation already sealed for recovery
 * (RECOVERY_REQUIRED) still needs replay however recent its publication —
 * the seal itself, or a recoverer that failed after it, refreshed it — so it
 * is a crash candidate; a recovered one (RECOVERY_COMPLETE) needs none.
 * Classifying either UNKNOWN stopped a cold restart after a failed cold
 * recovery for good, or, with no other candidate, let startup pass a sealed
 * generation by on its own stream.
 */
static inline ClusterRecoveryThreadVerdict
cluster_recovery_classify_root_slot(ClusterControlRootResult root_result,
									const ClusterControlRootSnapshot *snapshot, uint16 own_thread,
									uint16 tid, int64 now_us, int checkpoint_timeout_sec)
{
	int64 threshold_us;
	int64 age_us;

	if (tid == own_thread)
		return CLUSTER_RECOVERY_THREAD_OWN;
	if (root_result == CLUSTER_CONTROL_ROOT_ABSENT)
		return CLUSTER_RECOVERY_THREAD_EMPTY;
	if ((root_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		 && root_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		|| snapshot->identity.origin_node_id != (int32)tid - 1)
		return CLUSTER_RECOVERY_THREAD_UNKNOWN;
	if (snapshot->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
		|| snapshot->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE)
		return CLUSTER_RECOVERY_THREAD_CLEAN;
	if (snapshot->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED)
		return CLUSTER_RECOVERY_THREAD_CRASHED_CANDIDATE;
	if (snapshot->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
		return CLUSTER_RECOVERY_THREAD_UNKNOWN;
	threshold_us = (int64)Max(checkpoint_timeout_sec * 2, 60) * INT64CONST(1000000);
	age_us = now_us - snapshot->published_at_usec;
	/* Boundary included in the alive side (mirrors the registry
	 * classifier's <= stale window; ALIVE-biased per follow-up). */
	if (age_us < 0 || age_us <= threshold_us)
		return CLUSTER_RECOVERY_THREAD_ALIVE;
	return CLUSTER_RECOVERY_THREAD_CRASHED_CANDIDATE;
}

/* Candidate bitmap addressing: bit (tid-1) in word (tid-1)/64. */
static inline bool
cluster_recovery_plan_candidate_test(const ClusterRecoveryPlan *plan, uint16 tid)
{
	return (plan->candidate_bitmap[(tid - 1) / 64] & ((uint64)1 << ((tid - 1) % 64))) != 0;
}

static inline void
cluster_recovery_plan_candidate_set(ClusterRecoveryPlan *plan, uint16 tid)
{
	plan->candidate_bitmap[(tid - 1) / 64] |= ((uint64)1 << ((tid - 1) % 64));
}

#ifndef FRONTEND

#include "port/atomics.h"
#include "cluster/cluster_recovery_stamp.h"

/*
 * Per-dead-thread online replay slot (spec-4.11 3b-4b).  Bookkeeping for the
 * online thread-recovery executor: the lmon launch path stamps episode_epoch
 * (the GRD recovery_episode_epoch this attempt belongs to) and marks REPLAYING;
 * the per-episode worker re-reads episode_epoch (the L235 staleness guard) and
 * writes the terminal DONE/BLOCKED.  state holds a ClusterThreadRecReplayState
 * (cluster_thread_recovery.h), stored raw so this header carries no dependency
 * on that enum.  OBSERVABILITY + episode coordination ONLY: the authoritative
 * reader gate reads the node-local merged.authority, NOT this slot (spec-4.11
 * §2.4 Q4 3-way authority).  Rides in the "pgrac recovery plan" shmem region; a
 * small per-thread mirror, no on-disk byte layout (L45 N/A).
 */
typedef struct ClusterThreadReplaySlot {
	pg_atomic_uint32 state;			/* ClusterThreadRecReplayState (raw) */
	pg_atomic_uint64 episode_epoch; /* GRD recovery_episode_epoch when REPLAYING */
	/* RF-ROOT P7 G1b step 4 (Stage 8 contract): the pre-IR
	 * pinned canonical-root projection.  Written ONCE by the constructor
	 * (LMON tick before the episode freeze / startup pre-IR) under the
	 * episode_epoch gate; consumed by the episode bgworker WITHOUT any
	 * CF(S) — the worker compares the pinned token/episode instead of
	 * re-reading the root (follow-up item 2 / §1.3 projection discipline).
	 * Plain fields, single-writer; stale when episode_epoch differs. */
	ClusterControlRootReadToken pin_token;
	uint64 pin_validated_tail;
	uint64 pin_checkpoint_lower;
	uint64 pin_lifecycle;
	uint32 pin_tail_tli;
	uint32 pin_checkpoint_tli;
	ClusterRecoveryStampSlotV1 stamp;
} ClusterThreadReplaySlot;

/*
 * Region-level cumulative online thread-recovery counters (spec-4.11 D5
 * observability).  Share the "pgrac recovery plan" region (no new region, Q3)
 * alongside the per-thread replay slots; surfaced by the recovery dump category
 * (cluster_debug.c) and the trigger tests.  threads_recovered counts DONE
 * outcomes, replay_failclosed counts BLOCKED (53RA4) outcomes, recovered_through
 * is the last published recovered_through LSN (a high-watermark of online apply).
 * The increment / read LOGIC lives in the orchestrator (cluster_thread_recovery.h
 * count/get helpers); this only carries the bytes (mirrors the slot accessor).
 */
typedef struct ClusterThreadRecoveryCounters {
	pg_atomic_uint64 threads_recovered;
	pg_atomic_uint64 replay_failclosed;
	pg_atomic_uint64 recovered_through; /* last published recovered_through LSN (raw) */
} ClusterThreadRecoveryCounters;

/* Original native-DONE start identity; a value is never checkpoint authority.
 * Only the original opaque start may publish it into the local volatile slot. */
typedef struct ClusterRecoveryCheckpointOwnerV1 {
	ClusterWalWriterToken writer;
	uint8 operation_uuid[16];
	uint64 install_generation;
	uint64 start_generation;
	uint64 start_serial;
	uint64 owner_boot;
	int32 owner_pid;
} ClusterRecoveryCheckpointOwnerV1;

/* A local original-owner observation, never an I/O or writer grant. */
typedef struct ClusterRecoveryCheckpointObservationV1 {
	uint64 slot_generation;
	ClusterRecoveryCheckpointOwnerV1 owner;
} ClusterRecoveryCheckpointObservationV1;

/* TX component only in the original local Startup duty. This is not
 * SERVICE_READY, checkpoint permission or a whole-recovery certificate. */
typedef enum ClusterRecoveryTxResultStateV1 {
	CLUSTER_RECOVERY_TX_RESULT_EMPTY = 0,
	CLUSTER_RECOVERY_TX_RESULT_PENDING,
	CLUSTER_RECOVERY_TX_RESULT_COMPLETE
} ClusterRecoveryTxResultStateV1;

/* Slot-owned value survives successful private-input release.  The generation
 * advances for begin, each original census ordinal and finish; unresolved
 * ACTIVE subjects retain PENDING even after every ordinal was visited. */
typedef struct ClusterRecoveryTxResultValueV1 {
	uint64 result_generation;
	uint32 subject_count;
	uint32 processed_count;
	uint32 completed_count;
	uint32 unresolved_count;
	ClusterRecoveryTxResultStateV1 state;
	uint8 input_root_sha256[32];
} ClusterRecoveryTxResultValueV1;

typedef struct ClusterRecoveryTxResultObservationV1 {
	ClusterRecoveryCheckpointObservationV1 checkpoint;
	ClusterRecoveryTxResultValueV1 result;
} ClusterRecoveryTxResultObservationV1;

/* Independent CTRC component. Neither TX COMPLETE nor a newly empty shared
 * census proves that the old durable reference responsibilities ended. */
typedef enum ClusterRecoveryCtrcResultStateV1 {
	CLUSTER_RECOVERY_CTRC_RESULT_EMPTY = 0,
	CLUSTER_RECOVERY_CTRC_RESULT_PENDING,
	CLUSTER_RECOVERY_CTRC_RESULT_COMPLETE
} ClusterRecoveryCtrcResultStateV1;

typedef struct ClusterRecoveryCtrcResultValueV1 {
	uint64 result_generation;
	uint32 subject_count;
	uint32 released_count;
	uint32 unresolved_count;
	uint32 unqualified_count;
	ClusterRecoveryCtrcResultStateV1 state;
	uint8 input_root_sha256[32];
} ClusterRecoveryCtrcResultValueV1;

typedef struct ClusterRecoveryCtrcResultObservationV1 {
	ClusterRecoveryCheckpointObservationV1 checkpoint;
	ClusterRecoveryCtrcResultValueV1 result;
	/* Zero until Startup releases its claim. Withheld when the original
	 * managed table publication is in flight or superseded at observation. */
	uint64 service_generation;
} ClusterRecoveryCtrcResultObservationV1;

/* LMON-only read of the original recovered INSTALL/native-DONE input.
 * Consumers must retain and revalidate the complete value across I/O; this
 * does not prove another member's INSTALL or any service completion. */
extern bool cluster_recovery_checkpoint_observe_v1(ClusterRecoveryCheckpointObservationV1 *out);

struct ClusterRecoveryStartV1;
struct ClusterRecoveryCheckpointScopeV1;
/* Original Startup only; derives retained native release facts independently
 * of the TX result. Pending/unknown is observable, never service permission. */
extern bool cluster_recovery_ctrc_result_collect_v1(const struct ClusterRecoveryStartV1 *start);
/* Original Startup declaration only: revoke unaccepted component observations
 * and withhold CTRC completion. No relmap success/COMPLETE setter is exposed. */
extern bool cluster_recovery_ctrc_require_relmap_v1(const struct ClusterRecoveryStartV1 *start);
extern bool cluster_recovery_ctrc_result_observe_v1(ClusterRecoveryCtrcResultObservationV1 *out);
/* Original LMON registers the complete independent component in that same
 * owner slot. A new collection/revocation invalidates its receipt. Neither
 * registration nor observation retires protection. service_generation is set
 * only by the completed Startup handoff. Refusal clears the entire snapshot. */
extern bool cluster_recovery_ctrc_result_accept_v1(void);
extern bool cluster_recovery_ctrc_result_observe_accepted_v1(ClusterRecoveryCtrcResultObservationV1 *out);
extern bool cluster_recovery_checkpoint_register_v1(const struct ClusterRecoveryStartV1 *start);
/* Successful Startup private-input release transfers only this original
 * checkpoint observation. It is neither service completion nor OPEN proof. */
extern bool cluster_recovery_checkpoint_handoff_v1(const struct ClusterRecoveryStartV1 *start);
extern void cluster_recovery_checkpoint_revoke_v1(const struct ClusterRecoveryStartV1 *start);
/* Only the original Startup C0 loop records these ordinal results, after
 * its existing write/projection/close succeeds. Unproven ACTIVE is pending. */
extern bool cluster_recovery_tx_result_begin_v1(const struct ClusterRecoveryStartV1 *start);
extern bool cluster_recovery_tx_result_step_v1(const struct ClusterRecoveryStartV1 *start,
											uint32 ordinal);
extern bool cluster_recovery_tx_result_finish_v1(const struct ClusterRecoveryStartV1 *start);
/* LMON-only value snapshot, including pending results; no service grant. */
extern bool cluster_recovery_tx_result_observe_v1(ClusterRecoveryTxResultObservationV1 *out);
/* LMON registers the complete TX component in the same original duty slot.
 * Startup may query that exact receipt while retaining its original start;
 * neither operation acknowledges other services or grants OPEN. */
extern bool cluster_recovery_tx_result_accept_v1(void);
/* LMON-only consumer view: exact original TX value and checkpoint owner after
 * registration of that same result generation. Zero output on refusal.
 * A TX component is not completion of the remaining service owners. */
extern bool cluster_recovery_tx_result_observe_accepted_v1(ClusterRecoveryTxResultObservationV1 *out);
extern bool cluster_recovery_tx_result_accepted_v1(const struct ClusterRecoveryStartV1 *start);
struct ClusterColdCtrcWorkV1;
struct ClusterColdTtSlotInputV1;
struct ClusterRecoveryUndoEntry;
/* Storage separation only: exclude the entire original Start and private
 * shared plan region before writing caller scratch. No current/write grant. */
extern bool cluster_recovery_plan_output_distinct_v1(const struct ClusterRecoveryStartV1 *start,
	const void *out, Size bytes);
/* Original retained Startup/work only: copy the exact accepted COMPLETE TX
 * component and checkpoint generation/owner. Caller revalidates this whole
 * value across I/O. No terminal/history/PAGE/release or service authority.
 * Distinct output is unchanged on refusal; no allocation, I/O or retirement. */
extern bool cluster_recovery_ctrc_terminal_result_v1(const struct ClusterRecoveryStartV1 *start,
	const struct ClusterColdCtrcWorkV1 *work, ClusterRecoveryTxResultObservationV1 *out);
/* Read-only terminal view of one original pre-C0 CTRC subject. Require the
 * original Start/work, exact accepted complete TX result and unchanged
 * canonical physical TT observation. Old ACTIVE additionally needs its unique
 * original TopTxProof/C0 candidate and exact durable successor. Original work
 * and output on refusal are unchanged; output must not overlap borrowed state.
 * The caller obtains and retains observed under the original namespace,
 * isolation and full census. Neither this value nor raw terminal equality
 * proves history/graph coverage, release, PAGE/WAL permission or service OPEN.
 * No I/O, allocation, wait, result publication or responsibility retirement. */
extern bool cluster_recovery_ctrc_terminal_subject_v1(const struct ClusterRecoveryStartV1 *start,
	const struct ClusterColdCtrcWorkV1 *work, uint32 index,
	const struct ClusterRecoveryUndoEntry *observed, struct ClusterColdTtSlotInputV1 *out);
/* Original Startup handoff: wait locally for the registered TX component;
 * missing, unresolved or stale results refuse rather than releasing proof. */
extern bool cluster_recovery_tx_result_wait_v1(const struct ClusterRecoveryStartV1 *start);
/* Keep original private inputs until the independent CTRC component has been
 * completed and accepted by original LMON. Freeze this attempt's input/owner
 * identity; PENDING and unaccepted COMPLETE wait locally without a deadline.
 * Drift refuses, interrupts propagate, and no result or duty is retired here.
 * This is lifetime handoff only, not a service producer or completion proof. */
extern bool cluster_recovery_ctrc_result_wait_v1(const struct ClusterRecoveryStartV1 *start);
struct ClusterControlRelmapSelectionV2;
/* Node zero's recovered checkpointer, with the original CF-X and a managed
 * selection. Returns the Startup service generation after rereading that
 * selection, or zero. The caller keeps its scope, selection and grant. */
extern uint64 cluster_recovery_checkpoint_open_service_v4(
	const struct ClusterRecoveryCheckpointScopeV1 *scope,
	struct ClusterControlRelmapSelectionV2 *selection, uint64 cf_sequence, uint64 table_generation);
/* Checkpointer-only, process-local opaque stable read; no I/O or write grant.
 * The original publisher must still prove ROOT/common/service and all normal
 * writer, membership, fence, durability and release conditions. */
extern bool cluster_recovery_checkpoint_begin_v1(struct ClusterRecoveryCheckpointScopeV1 **out);
extern bool cluster_recovery_checkpoint_current_v1(const struct ClusterRecoveryCheckpointScopeV1 *scope,
												 ClusterWalWriterToken *writer);
extern void cluster_recovery_checkpoint_end_v1(struct ClusterRecoveryCheckpointScopeV1 **scope);

/*
 * Backend API (cluster_recovery_plan.c).  All paths are no-ops when
 * cluster.wal_threads_dir is unset / the thread id is LEGACY.
 */

/* Startup-process single pass (spec-4.3 §3.1).  Caller supplies the
 * ControlFile facts captured at the hook site (P1-3 observability).
 * Never raises above WARNING: the plan is observational and a plan
 * problem must not block startup (fail-open is the spec'd exception;
 * spec-4.5 flips this to fail-closed when merged replay consumes it). */
extern void cluster_recovery_plan_generate(uint32 dbstate_at_startup, bool local_recovery_needed);

/* Acquire-ordered snapshot of the shmem mirror; false when no plan
 * was published this incarnation. */
extern bool cluster_recovery_plan_snapshot(ClusterRecoveryPlan *out);

/* shmem region plumbing (cluster_shmem.c registry). */
extern void cluster_recovery_plan_shmem_register(void);

/*
 * cluster_thread_recovery_replay_slot -- the per-dead-thread online replay slot
 * for dead_tid, or NULL when no shmem is attached or dead_tid is outside the
 * real range [XLP_THREAD_ID_FIRST_REAL, CLUSTER_WAL_THREAD_MAX] (the array rides
 * in the recovery-plan region, indexed by thread id, [0] unused).  The
 * orchestrator's state helpers (mark/read/set, spec-4.11 3b-4b) reach the slot
 * only through this accessor.
 */
extern ClusterThreadReplaySlot *cluster_thread_recovery_replay_slot(uint16 dead_tid);

/*
 * cluster_thread_recovery_counters -- the region-level online thread-recovery
 * counter block (spec-4.11 D5), or NULL when no shmem is attached (L110: the
 * orchestrator getters then report 0 / InvalidXLogRecPtr -- the frozen-safe
 * sentinel).  Exposes only the pointer (the increment/read logic lives in the
 * orchestrator), mirroring the slot accessor + the worker-pool pointer.
 */
extern ClusterThreadRecoveryCounters *cluster_thread_recovery_counters(void);

/*
 * cluster_thread_recovery_pin_fill -- RF-ROOT P7 G1b step 4 (increment
 * 30/31): pure projection-pin copy — fill the slot's pin fields from a
 * canonical-root snapshot + token.  Header-only so the field-completeness
 * contract is unit-testable without shmem; the caller (pin_projection)
 * pairs the stores with the episode_epoch publication fence.
 */
static inline void
cluster_thread_recovery_pin_fill(ClusterThreadReplaySlot *slot,
								 const ClusterControlRootSnapshot *snapshot,
								 const ClusterControlRootReadToken *token)
{
	slot->pin_token = *token;
	slot->pin_validated_tail = snapshot->validated_tail_lsn_exclusive;
	slot->pin_checkpoint_lower = snapshot->checkpoint_lower_lsn;
	slot->pin_lifecycle = snapshot->lifecycle;
	slot->pin_tail_tli = snapshot->tail_tli;
	slot->pin_checkpoint_tli = snapshot->checkpoint_tli;
}

/*
 * cluster_thread_recovery_projection_read -- RF-ROOT P7 G1b step 4
 * (contract): pure projection read against a caller-provided slot.
 * Fail-closed: false unless the slot is non-NULL AND stamped with exactly
 * the current episode.  Header-only so the stale-episode + field-copy
 * contract is unit-testable; the shmem accessor layer
 * (cluster_thread_recovery_projection_current in cluster_recovery_plan.c)
 * supplies the slot and calls this.
 */
static inline bool
cluster_thread_recovery_projection_read(ClusterThreadReplaySlot *slot, uint64 episode_epoch,
										ClusterControlRootReadToken *token_out,
										uint64 *validated_tail_out, uint64 *checkpoint_lower_out,
										uint64 *lifecycle_out, uint32 *tail_tli_out,
										uint32 *checkpoint_tli_out)
{
	if (slot == NULL || pg_atomic_read_u64(&slot->episode_epoch) != episode_epoch)
		return false;
	pg_read_barrier();
	if (token_out != NULL)
		*token_out = slot->pin_token;
	if (validated_tail_out != NULL)
		*validated_tail_out = slot->pin_validated_tail;
	if (checkpoint_lower_out != NULL)
		*checkpoint_lower_out = slot->pin_checkpoint_lower;
	if (lifecycle_out != NULL)
		*lifecycle_out = slot->pin_lifecycle;
	if (tail_tli_out != NULL)
		*tail_tli_out = slot->pin_tail_tli;
	if (checkpoint_tli_out != NULL)
		*checkpoint_tli_out = slot->pin_checkpoint_tli;
	return true;
}

/* RF-ROOT P7 G1b step 4 (contract): the pre-IR pinned canonical-root
 * projection.  Constructor runs at a zero-resource-lock point (LMON tick
 * before the episode freeze / startup pre-IR) and STRONG-reads the root
 * ONCE; the episode bgworker consumes only the pinned fields and must never
 * re-acquire CF(S) inside the episode (follow-up item 2, §1.3 projection
 * discipline).  projection_current fails closed on a stale episode. */
extern bool cluster_thread_recovery_pin_projection(uint16 dead_tid, uint64 episode_epoch);
extern bool cluster_thread_recovery_projection_current(uint16 dead_tid, uint64 episode_epoch,
													   ClusterControlRootReadToken *token_out,
													   uint64 *validated_tail_out,
													   uint64 *checkpoint_lower_out,
													   uint64 *lifecycle_out, uint32 *tail_tli_out,
													   uint32 *checkpoint_tli_out);

#endif /* !FRONTEND */

#endif /* CLUSTER_RECOVERY_PLAN_H */

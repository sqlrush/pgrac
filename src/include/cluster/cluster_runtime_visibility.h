/*-------------------------------------------------------------------------
 *
 * cluster_runtime_visibility.h
 *	  pgrac spec-6.12 wave 6.12i (缺口 A) — active-runtime cross-instance
 *	  recycled-slot visibility resolution: live authority gate.
 *
 *	  Recovery uses a materialized marker ("origin's merge completed → its
 *	  durable TT covers the whole window") to admit by-xid resolution of a
 *	  recycled remote ITL slot.  Active runtime has no such marker (active
 *	  state != recovery state), so this wave defines a LIVE authority source:
 *	  the origin's LMS co-samples {origin_epoch, live_hwm_lsn, tt_generation}
 *	  into the very undo-block reply that carries the TT (D-i1), and the
 *	  requester admits by-xid resolution only when that authority provably
 *	  covers this tuple's page version.  Proof-insufficient / epoch-changed /
 *	  authority-absent -> fail closed (53R97), never false-visible (8.A).
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_runtime_visibility.h
 *
 * NOTES
 *	  cluster_vis_live_authority_covers_policy() is a PURE predicate (no
 *	  shmem, no locks, no elog) so cluster_unit exercises the whole truth
 *	  table standalone.  cluster_vis_live_authority_covers() is the runtime
 *	  wrapper that supplies the local membership epoch.
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_RUNTIME_VISIBILITY_H
#define CLUSTER_RUNTIME_VISIBILITY_H

#include "access/transam.h"
#include "access/xlogdefs.h"
#include "cluster/cluster_itl_slot.h" /* UBA */
#include "cluster/cluster_scn.h"	  /* SCN */
#include "cluster/cluster_tt_slot.h" /* TTSlot observation */
#include "utils/timestamp.h"

#ifdef USE_PGRAC_CLUSTER
typedef struct ClusterMxHistoryRequest ClusterMxHistoryRequest;
typedef struct ClusterMxHistoryRequestWire ClusterMxHistoryRequestWire;
typedef struct ClusterMxHistoryRecord ClusterMxHistoryRecord;

/*
 * Forward declarations for the R4 exact durable-origin provider.  The exact
 * value domains and structures are defined by cluster_tx_resolve.h; keeping
 * this provider on the runtime-visibility surface avoids making the D1
 * consumer the durable evidence authority.
 */
typedef enum ClusterTxResolveMode ClusterTxResolveMode;
typedef enum ClusterTxResolveReason ClusterTxResolveReason;
typedef enum ClusterTxOutcome ClusterTxOutcome;
typedef struct ClusterTxLocator ClusterTxLocator;
typedef struct ClusterTxResolution ClusterTxResolution;
typedef struct ClusterSavepointOperation ClusterSavepointOperation;
typedef struct ClusterSavepointOperationKey ClusterSavepointOperationKey;
typedef struct ClusterSavepointEffectProof ClusterSavepointEffectProof;
typedef struct ClusterSavepointReaderRecord ClusterSavepointReaderRecord;
typedef struct ClusterSavepointReaderIdentity ClusterSavepointReaderIdentity;
typedef struct ClusterR4OperationRequest ClusterR4OperationRequest;
typedef struct ClusterR4PeerOperationProof ClusterR4PeerOperationProof;
typedef struct buftag BufferTag;
typedef struct ClusterSemanticAdmissionToken ClusterSemanticAdmissionToken;
typedef struct ClusterUndoBlock0Generation ClusterUndoBlock0Generation;
typedef union ClusterUndoBlock0CurrentGuard ClusterUndoBlock0CurrentGuard;
typedef struct ClusterUndoBlock0LogicalKey ClusterUndoBlock0LogicalKey;
typedef struct ClusterUndoBlock0ResolvedRoot ClusterUndoBlock0ResolvedRoot;
typedef struct ClusterTTSlotCurrentOwner ClusterTTSlotCurrentOwner;

#ifdef USE_ASSERT_CHECKING
extern PGDLLIMPORT void (*cluster_runtime_visibility_test_copy_hook)(const char *caller,
																	 TransactionId xid);
#endif

/* Backend-local terminal memo diagnostics. Hits select a candidate only;
 * the origin continuation still performs its final identity checks. */
typedef struct ClusterRuntimeVisibilityCounters {
	uint64 local_memo_hits;
	uint64 local_memo_publishes;
} ClusterRuntimeVisibilityCounters;

/* Reset both the memo and its counters for a new measurement scope. */
extern void cluster_runtime_visibility_exact_counters_reset(void);
extern void
cluster_runtime_visibility_exact_counters_snapshot(ClusterRuntimeVisibilityCounters *out);

/* Stack-only locator for one canonical physical TT slot.  It carries no
 * status or transaction verdict: callers must acquire exact block-zero SCUR
 * and sample the physical bytes before producing authority. */
typedef struct ClusterTTSlotPhysicalLocator {
	uint32 segment_id;
	TransactionId xid;
	uint16 slot_offset;
	uint16 wrap;
	uint32 reserved32;
} ClusterTTSlotPhysicalLocator;

StaticAssertDecl(sizeof(ClusterTTSlotPhysicalLocator) == 16,
				 "physical TT locator must remain stack-only 16 bytes");
typedef struct ClusterTTStatusKey ClusterTTStatusKey;
typedef struct ClusterTTStatusResult ClusterTTStatusResult;
typedef struct ClusterCtrcTxnKeyV1 ClusterCtrcTxnKeyV1;
typedef struct ClusterCtrcParticipantIdentity ClusterCtrcParticipantIdentity;
typedef struct ClusterCurrentMemberProofKey ClusterCurrentMemberProofKey;

/* Stack/process-local continuation for the exact origin DATA -> canonical TT
 * -> DATA proof.  The representation is private to the provider; it is not a
 * wire or shared-memory ABI and never grants authority by itself. */
#define CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_BYTES 8720
typedef union ClusterRuntimeVisibilityOriginPlan {
	uint64 align;
	uint8 opaque[CLUSTER_RUNTIME_VISIBILITY_ORIGIN_PLAN_BYTES];
} ClusterRuntimeVisibilityOriginPlan;

typedef enum ClusterRuntimeVisibilityOriginStep {
	CLUSTER_RUNTIME_VISIBILITY_ORIGIN_FAILED = 0,
	CLUSTER_RUNTIME_VISIBILITY_ORIGIN_COMPLETE,
	CLUSTER_RUNTIME_VISIBILITY_ORIGIN_NEEDS_CANONICAL
} ClusterRuntimeVisibilityOriginStep;

/* Process-local diagnostics for the canonical-TT sampling step.  These
 * values are observability only: they neither grant authority nor change a
 * resolver result. */
typedef enum ClusterRuntimeVisibilityCanonicalFailure {
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_NONE = 0,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_PLAN_CURRENT,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_GENERATION_SAMPLE,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_GENERATION_UNKNOWN,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_GENERATION_OVERFLOW,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_RESIDENT_COPY,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_SLOT_DOMAIN,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_SLOT_IDENTITY,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_NATIVE_OUTCOME,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_AUTHORITY_STAMP,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_GENERATION_RECHECK,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_ROOT_RECHECK,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_ADMISSION_RECHECK,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_LIVE_OWNER_SAMPLE,
	CLUSTER_RUNTIME_VISIBILITY_CANONICAL_FAILURE_LIVE_OWNER_RECHECK
} ClusterRuntimeVisibilityCanonicalFailure;

typedef struct ClusterRuntimeVisibilityCanonicalDiagnostic {
	bool valid;
	ClusterRuntimeVisibilityCanonicalFailure first_failure;
	int32 generation_result;
	bool generation_known;
	uint32 generation_value;
	int32 resident_copy_result;
	uint32 locator_xid;
	uint16 locator_wrap;
	uint16 tt_slot_offset;
	uint8 slot_status;
	uint32 slot_xid;
	uint16 slot_wrap;
	SCN slot_commit_scn;
	bool live_owner_sampled;
	bool live_owner_exact;
	uint32 live_owner_segment_id;
	uint32 live_owner_xid;
	uint16 live_owner_slot_offset;
	uint16 live_owner_wrap;
	uint8 live_owner_status;
	bool native_sampled;
	uint8 native_status;
	bool prepared_sampled;
	bool prepared;
	uint64 root_id;
	uint64 root_generation;
	bool final_root_sampled;
	uint64 final_root_id;
	uint64 final_root_generation;
	bool initial_admission_current;
	bool final_admission_current;
} ClusterRuntimeVisibilityCanonicalDiagnostic;

/* Optional process-local observation of the existing DATA freeze. */
typedef enum ClusterRuntimeVisibilityDataFailure {
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_NONE = 0,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_INPUT,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_ADMISSION,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_UBA,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_ORIGIN,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_GENERATION_SAMPLE,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_GENERATION_UNKNOWN,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_GENERATION_OVERFLOW,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_EXPECTED_GENERATION,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_RESIDENT_COPY,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_DATA_COPY,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_RECORD_EXTRACT,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_RECORD_SHORT,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_TT_DOMAIN,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_CANONICAL,
	CLUSTER_RUNTIME_VISIBILITY_DATA_FAILURE_FINAL_RECHECK
} ClusterRuntimeVisibilityDataFailure;

typedef struct ClusterRuntimeVisibilityDataDiagnostic {
	bool valid;
	ClusterRuntimeVisibilityDataFailure first_failure;
	int32 generation_result;
	bool generation_known;
	uint32 generation_value;
	int32 resident_copy_result;
	bool data_copy_attempted;
	bool data_copied;
	bool record_extract_attempted;
	bool record_extracted;
	size_t record_length;
	uint32 tt_segment_id;
	int32 data_copy_result; /* ClusterUndoBufResidentCopyResult before any readthrough */
} ClusterRuntimeVisibilityDataDiagnostic;

extern void cluster_runtime_visibility_ensure_exit_hooks(void);
extern bool
cluster_runtime_visibility_zero_epoch_pair_admission_enter(ClusterSemanticAdmissionToken *token);
extern ClusterTxOutcome cluster_runtime_visibility_resolve_exact_origin(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode, uint64 formation_epoch,
	ClusterTxResolution *out, ClusterTxResolveReason *reason_out);
extern ClusterTxOutcome cluster_runtime_visibility_resolve_exact_origin_admitted(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterTxResolution *out,
	ClusterTxResolveReason *reason_out);
extern ClusterTxOutcome cluster_runtime_visibility_resolve_terminal_census_retained_exact(
	const ClusterTxLocator *locator, SCN retained_commit_scn,
	const ClusterSemanticAdmissionToken *admission, ClusterTxResolution *out,
	ClusterTxResolveReason *reason_out);
extern ClusterTxOutcome cluster_runtime_visibility_resolve_terminal_census_retained_local_exact(
	const ClusterTxLocator *locator, SCN retained_commit_scn,
	const ClusterSemanticAdmissionToken *admission, ClusterTxResolution *out,
	ClusterTxResolveReason *reason_out);
extern ClusterTxOutcome cluster_runtime_visibility_resolve_exact_origin_held(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolution *out,
	ClusterTxResolveReason *reason_out);
extern ClusterRuntimeVisibilityOriginStep cluster_runtime_visibility_origin_plan_freeze_data_held(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolution *out, ClusterTxResolveReason *reason_out);
extern ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_freeze_data_observed_held(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolution *out, ClusterTxResolveReason *reason_out,
	ClusterRuntimeVisibilityDataDiagnostic *diagnostic);

/* Process-local continuation, no wire or transaction-parent service. expected
 * must be independently qualified by the caller's original reader scope.
 * Discovery never publishes: release DATA, acquire/sample canonical TT through
 * sample_canonical_held, release TT, reacquire current DATA, then copy_operation.
 * This order also applies when DATA and TT use the same segment. No guard or
 * pin is retained by the plan. ACTIVE is never upgraded in this construction.
 * Ordinary data-copy/recheck entries refuse these plans: disposition must not
 * be dropped. Missing proof remains UNKNOWN, never an invisible success. */
extern ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_freeze_operation_held(
	const ClusterTxLocator *locator, const ClusterSavepointOperation *expected,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolveReason *reason_out);

/* Discovery from this exact immutable page/PI head uses a historical compare
 * identity, never a fabricated backend publication receipt. Caller owns the
 * source/retention scope. This is the same DATA->TT->fresh DATA continuation;
 * no top/disposition is published by discovery alone. */
extern ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_discover_operation_head_held(
	const ClusterTxLocator *locator, const ClusterItlSlotData *head, const BufferTag *tag,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolveReason *reason_out);
extern ClusterTxOutcome cluster_runtime_visibility_origin_plan_copy_operation_held(
	ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolution *top_out,
	ClusterSavepointReaderRecord *operation_out, char data_out[BLCKSZ],
	ClusterTxResolveReason *reason_out);

extern ClusterRuntimeVisibilityOriginStep cluster_runtime_visibility_origin_plan_discover_peer_held(
	const ClusterTxLocator *locator, const ClusterR4OperationRequest *request,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	const ClusterUndoBlock0Generation *expected_generation, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolveReason *reason_out);
/* Stages an unordered peer value. Only the original FSM may mark it ordered
 * after the final release and qualification. Missing original FullXid refuses. */
extern ClusterTxOutcome cluster_runtime_visibility_origin_plan_copy_peer_held(
	ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolution *top_out,
	ClusterR4PeerOperationProof *peer_out, char data_out[BLCKSZ],
	ClusterTxResolveReason *reason_out);

/* Process-local, address-stable continuation. Zero-initialize before begin;
 * never copy/move it while active. The caller retains its original admission
 * and reader/retention scope until completion or cancellation. Inputs are
 * copied at begin; a NULL expected selects the immutable head/tag challenge.
 * Poll advances one bounded current step, never waits/sleeps or fills cold
 * DATA. Pending/refusal clear metadata and leave data_out unchanged. Complete
 * consumes the state and publishes only after final release/admission.
 * Cancel is idempotent, detaches an active guard through original no-wait
 * cleanup, and grants no physical-retirement proof. ERROR cancels/rethrows.
 * This is an origin lifecycle, not a whole-page or tuple visibility verdict. */
#define CLUSTER_RUNTIME_VISIBILITY_OPERATION_READ_BYTES 18432
typedef union ClusterRuntimeVisibilityOperationRead {
	uint64 align;
	uint8 opaque[CLUSTER_RUNTIME_VISIBILITY_OPERATION_READ_BYTES];
} ClusterRuntimeVisibilityOperationRead;

typedef enum ClusterRuntimeVisibilityOperationStep {
	CLUSTER_RUNTIME_VISIBILITY_OPERATION_FAILED = 0,
	CLUSTER_RUNTIME_VISIBILITY_OPERATION_PENDING,
	CLUSTER_RUNTIME_VISIBILITY_OPERATION_COMPLETE
} ClusterRuntimeVisibilityOperationStep;

extern bool cluster_runtime_visibility_operation_origin_read_begin(
	ClusterRuntimeVisibilityOperationRead *read, const ClusterTxLocator *locator,
	const ClusterSavepointOperation *expected, const ClusterItlSlotData *head, const BufferTag *tag,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterTxResolveReason *reason_out);
/* Only an already-qualified canonical owner from this retained construction
 * may supply V1's missing generation/FullXid. All three phases still run;
 * every V1 byte must be unchanged, and no current publication is invented. */
extern bool cluster_runtime_visibility_operation_origin_read_begin_retained(
	ClusterRuntimeVisibilityOperationRead *read, const ClusterTxLocator *locator,
	const ClusterSavepointReaderIdentity *owner, const ClusterItlSlotData *head,
	const BufferTag *tag, ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterTxResolveReason *reason_out);
extern ClusterRuntimeVisibilityOperationStep cluster_runtime_visibility_operation_origin_read_poll(
	ClusterRuntimeVisibilityOperationRead *read, ClusterSavepointReaderIdentity *identity_out,
	ClusterTxResolution *top_out, ClusterSavepointReaderRecord *operation_out,
	char data_out[BLCKSZ], ClusterTxResolveReason *reason_out);
extern void cluster_runtime_visibility_operation_origin_read_cancel(
	ClusterRuntimeVisibilityOperationRead *read);

typedef enum ClusterHistoryDataStep {
	CLUSTER_HISTORY_DATA_FAILED,
	CLUSTER_HISTORY_DATA_READY,
	CLUSTER_HISTORY_DATA_DEFERRED
} ClusterHistoryDataStep;

/* Only the admitted origin LMS history drain may enable this pre-load.
 * A resident hit leaves the per-drain budget intact; a miss consumes it
 * before calling the original pool, including ERROR/cache-race cases.
 * DEFERRED retains the held guard and publishes nothing. No new current.
 * The original freeze/copy must still qualify the resulting DATA bytes. */
extern ClusterHistoryDataStep cluster_runtime_visibility_history_prepare_data_held(
	const ClusterMxHistoryRequest *request, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, volatile bool *cold_read_available);

/* Same pool preload for already-qualified operation-aware MX A/B origin
 * contexts only. Caller keeps the original exact-request/capture authority;
 * this supplies candidate bytes, never a proof. Share the history per-drain
 * budget/statistics; do not enable legacy resident-only operation readers. */
extern ClusterHistoryDataStep cluster_runtime_visibility_mx_history_prepare_data_held(
	const ClusterTxLocator *locator, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, volatile bool *cold_read_available);

#define CLUSTER_HISTORY_COLD_HIST_BUCKETS 11
typedef struct ClusterHistoryColdStats {
	uint64 reads, read_failures, read_ns, drain_ns, max_read_ns;
	uint64 histogram[CLUSTER_HISTORY_COLD_HIST_BUCKETS];
} ClusterHistoryColdStats;
/* Process-local lifetime totals. Quantiles in dump are bucket upper bounds;
 * maximum and cumulative nanoseconds are measured, not bucket estimates. */
extern void cluster_runtime_visibility_history_cold_snapshot(ClusterHistoryColdStats *out);
extern void cluster_runtime_visibility_history_cold_dump(char *out, Size capacity);

/* Typed history strategy for the same three-current origin plan. request has
 * passed the history codec and remains immutable across held calls, which
 * stage private values only. The caller
 * owns retention/admission, all releases and any LIVE CTRC touch under TT.
 * No ordering, peer publication or retirement permission is conferred here.
 * Canonical sampling requires independent original FullXid even for V1.
 * Optional freeze record_out is provisional and cleared on failure. */
extern ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_freeze_history_held(
	const ClusterMxHistoryRequest *request, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterMxHistoryRecord *record_out, ClusterTxResolveReason *reason_out);
extern bool cluster_runtime_visibility_origin_plan_sample_history_held(
	ClusterRuntimeVisibilityOriginPlan *plan, const ClusterMxHistoryRequest *request,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterUndoBlock0CurrentGuard *guard, const ClusterUndoBlock0ResolvedRoot *root,
	ClusterTxResolution *top_out, ClusterTxResolveReason *reason_out);
extern ClusterTxOutcome cluster_runtime_visibility_origin_plan_copy_history_held(
	ClusterRuntimeVisibilityOriginPlan *plan, const ClusterMxHistoryRequest *request,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterUndoBlock0CurrentGuard *guard, const ClusterUndoBlock0ResolvedRoot *root,
	ClusterTxResolution *top_out, ClusterMxHistoryRecord *record_out, uint32 *data_generation_out,
	char data_out[BLCKSZ], ClusterTxResolveReason *reason_out);

/* Exact wire/scope is copied before acquisition. Poll shares the original
 * one-step FSM and cancellation/ERROR cleanup; it never waits or reads cold
 * DATA. Pending/failure clear metadata and leave DATA unchanged. Completion
 * consumes state only after final release and admission recheck. A local
 * result is not a peer proof: GCS must still qualify and publish its reply. */
extern bool cluster_runtime_visibility_history_origin_read_begin(
	ClusterRuntimeVisibilityOperationRead *state, const ClusterMxHistoryRequestWire *request,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterTxResolveReason *reason_out);
extern ClusterRuntimeVisibilityOperationStep cluster_runtime_visibility_history_origin_read_poll(
	ClusterRuntimeVisibilityOperationRead *state, ClusterTxResolution *top_out,
	ClusterMxHistoryRecord *record_out, uint32 *data_generation_out, char data_out[BLCKSZ],
	ClusterTxResolveReason *reason_out);

/* Held strategy for the original LMS origin context; never acquires/releases
 * a guard or reads cold DATA. Pass the same exact key through all phases.
 * sample's LIVE is provisional first-DATA input for conservative CTRC touch,
 * not an effect proof. Original TT FullXid must independently match the key.
 * copy consumes the plan once and clears top/effect on failure. The caller
 * must finish guard release and final admission checks before publication. */
extern ClusterRuntimeVisibilityOriginStep
cluster_runtime_visibility_origin_plan_freeze_mx_operation_held(
	const ClusterSavepointOperationKey *key, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterTxResolveReason *reason);
extern bool cluster_runtime_visibility_origin_plan_sample_mx_operation_held(
	ClusterRuntimeVisibilityOriginPlan *plan, const ClusterSavepointOperationKey *key,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterUndoBlock0CurrentGuard *guard, const ClusterUndoBlock0ResolvedRoot *root,
	bool *live, ClusterTxResolveReason *reason);
/* Provisional copy of the already sampled TT candidate, for a conservative
 * CTRC touch under the same held guard. No lookup or final effect authority. */
extern bool cluster_runtime_visibility_origin_plan_mx_sampled_top(
	const ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolution *top,
	bool *physical_active);
extern bool cluster_runtime_visibility_origin_plan_copy_mx_operation_held(
	ClusterRuntimeVisibilityOriginPlan *plan, const ClusterSavepointOperationKey *key,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterUndoBlock0CurrentGuard *guard, const ClusterUndoBlock0ResolvedRoot *root,
	ClusterTxResolution *top, ClusterSavepointEffectProof *effect, ClusterTxResolveReason *reason);

/* Exact MX compare inputs use the same original DATA/TT/fresh-DATA guard
 * lifecycle. The caller zeroes the address-stable state before begin and
 * owns cancellation. Pending/failure clears effect; resident poll never
 * waits or reads through. Only the blocking variant may wait/read through. */
extern bool cluster_runtime_visibility_mx_operation_origin_read_begin(
	ClusterRuntimeVisibilityOperationRead *state, const ClusterSavepointOperationKey *key,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterTxResolveReason *reason_out);
extern ClusterRuntimeVisibilityOperationStep
cluster_runtime_visibility_mx_operation_origin_read_poll(
	ClusterRuntimeVisibilityOperationRead *state, ClusterSavepointEffectProof *effect_out,
	ClusterTxResolveReason *reason_out);
extern bool cluster_runtime_visibility_resolve_mx_operation_origin_admitted(
	const ClusterSavepointOperationKey *key, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterSavepointEffectProof *effect_out,
	ClusterTxResolveReason *reason_out);

/* Synchronous local-origin owner for the explicit operation plan. It performs
 * three original SCUR acquisitions, releases every phase and stages outputs
 * through final release/admission. Cold DATA uses the original pool only in
 * DATA phases; no pin/guard spans the TT sample. Caller owns independent
 * expected identity and reader/retention scope. Foreign requests remain
 * UNKNOWN until an operation-aware peer consumer exists; no ordinary RPC
 * fallback may discard disposition. It drives the same continuation with
 * original event waits and synchronous-only cold DATA read-through. */
extern ClusterTxOutcome cluster_runtime_visibility_resolve_operation_origin_admitted(
	const ClusterTxLocator *locator, const ClusterSavepointOperation *expected,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterTxResolution *top_out, ClusterSavepointReaderRecord *operation_out,
	char data_out[BLCKSZ], ClusterTxResolveReason *reason_out);
/* Blocking original origin owner for immutable-head discovery. The identity
 * is compare data, not a parent mapping or terminal/cache/reclamation proof.
 * All outputs remain private through the final release/admission fence. */
/* Explicit current-top challenge permits V1 links in own-operation history. */
extern ClusterTxOutcome cluster_runtime_visibility_resolve_own_operation_head_origin_admitted(
	const ClusterTxLocator *locator, const ClusterItlSlotData *head, const BufferTag *tag,
	const ClusterSavepointOperation *owner, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterSavepointReaderIdentity *identity_out,
	ClusterTxResolution *top_out, ClusterSavepointReaderRecord *operation_out,
	char data_out[BLCKSZ], ClusterTxResolveReason *reason_out);
extern ClusterTxOutcome cluster_runtime_visibility_resolve_operation_head_origin_admitted(
	const ClusterTxLocator *locator, const ClusterItlSlotData *head, const BufferTag *tag,
	ClusterTxResolveMode mode, const ClusterSemanticAdmissionToken *admission,
	ClusterSavepointReaderIdentity *identity_out, ClusterTxResolution *top_out,
	ClusterSavepointReaderRecord *operation_out, char data_out[BLCKSZ],
	ClusterTxResolveReason *reason_out);
/* Same blocking lifecycle without a backend publication receipt. NULL retained
 * permits only an operation-bearing first head; V1 needs a qualified identity
 * from this construction and still repeats every original current phase. */
extern ClusterTxOutcome cluster_runtime_visibility_resolve_retained_operation_head_origin_admitted(
	const ClusterTxLocator *locator, const ClusterItlSlotData *head, const BufferTag *tag,
	const ClusterSavepointReaderIdentity *retained, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterSavepointReaderIdentity *identity_out,
	ClusterTxResolution *top_out, ClusterSavepointReaderRecord *operation_out,
	char data_out[BLCKSZ], ClusterTxResolveReason *reason_out);
extern bool cluster_runtime_visibility_origin_plan_canonical_logical(
	const ClusterRuntimeVisibilityOriginPlan *plan, ClusterUndoBlock0LogicalKey *logical_out);
extern bool cluster_runtime_visibility_origin_plan_canonical_physical(
	const ClusterRuntimeVisibilityOriginPlan *plan, ClusterTTSlotPhysicalLocator *locator_out,
	bool *same_segment_out);
extern bool cluster_runtime_visibility_origin_plan_sample_canonical_held(
	ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolveReason *reason_out);
extern bool cluster_runtime_visibility_origin_plan_canonical_diagnostic(
	const ClusterRuntimeVisibilityOriginPlan *plan,
	ClusterRuntimeVisibilityCanonicalDiagnostic *out);
/* Current-MultiXact consumes the R4 TARGET canonical physical TT slot.  A
 * same-backend published binding is the exact locator across CURRENT segment
 * rollover; otherwise the allocator snapshot is only locator/corroboration.
 * Neither can create an ACTIVE or terminal result from nonmatching bytes. */
extern bool cluster_runtime_visibility_current_owner_sample_held(
	TransactionId xid, const ClusterTTSlotCurrentOwner *expected_owner,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTTStatusKey *key_out,
	ClusterTTStatusResult *result_out, bool *ctrc_physical_active_out);
/* Optional precommit flag requires exact COMMITTED TT/valid SCN with native
 * IN_PROGRESS.  It is a negative observation, never a CTRC or terminal proof. */
extern bool cluster_runtime_visibility_physical_locator_sample_held(
	const ClusterTTSlotPhysicalLocator *locator, const ClusterSemanticAdmissionToken *admission,
	ClusterUndoBlock0CurrentGuard *guard, const ClusterUndoBlock0ResolvedRoot *root,
	ClusterTTStatusKey *key_out, ClusterTTStatusResult *result_out, bool *ctrc_physical_active_out,
	bool *precommit_retry_out);
extern bool cluster_runtime_visibility_current_owner_lookup_exact(
	TransactionId xid, ClusterTTStatusKey *key_out, ClusterTTStatusResult *result_out);
extern bool cluster_runtime_visibility_current_owner_lookup_exact_ctrc(
	TransactionId xid, ClusterTTStatusKey *key_out, ClusterTTStatusResult *result_out,
	uint32 *ctrc_grant_out);
extern bool cluster_runtime_visibility_current_owner_lookup_exact_ctrc_full(
	TransactionId xid, ClusterTTStatusKey *key_out, ClusterTTStatusResult *result_out,
	uint32 *ctrc_grant_out, ClusterCtrcTxnKeyV1 *ctrc_key_out,
	ClusterCtrcParticipantIdentity *participant_out);
/* Local current-MX terminal proof path.  It samples the exact current or
 * rolled physical slot and never creates a CTRC touch/grant/participant.
 * On false, precommit_retry_out may report an exact precommit observation
 * after successful guard release; key/result remain empty, not a proof. */
extern bool cluster_runtime_visibility_local_terminal_lookup_exact(
	TransactionId xid, ClusterTTStatusKey *key_out, ClusterTTStatusResult *result_out,
	bool *precommit_retry_out);
/* Resolve an updater from its exact page-derived DATA locator.  The function
 * executes the same DATA -> canonical TT -> DATA proof used by the remote
 * origin adapter and never substitutes a by-xid locator.  On false, the optional
 * precommit flag is a negative observation after guard release and admission
 * recheck; all proof outputs remain empty. */
extern bool cluster_runtime_visibility_current_mx_updater_provenance_exact(
	const ClusterTxLocator *locator, TimestampTz deadline, ClusterTTStatusKey *key_out,
	ClusterTTStatusResult *result_out, uint32 *ctrc_grant_out,
	uint32 *participant_capability_generation_out, ClusterCtrcTxnKeyV1 *ctrc_key_out,
	ClusterTxLocator *canonical_locator_out, bool *cross_segment_out, bool *precommit_retry_out);
extern bool cluster_runtime_visibility_active_proof_ctrc_identity_exact(
	const ClusterCurrentMemberProofKey *proof_key, uint32 ctrc_grant,
	uint32 requester_capability_generation, ClusterCtrcTxnKeyV1 *ctrc_key_out,
	ClusterCtrcParticipantIdentity *participant_out);
extern ClusterTxOutcome cluster_runtime_visibility_origin_plan_recheck_data_held(
	ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolution *out,
	ClusterTxResolveReason *reason_out);
/* Export the exact revalidated resident DATA image under the final guard.
 * A failed proof does not modify data_out; no page is reconstructed from a
 * record or from a canonical TT sample. */
extern ClusterTxOutcome cluster_runtime_visibility_origin_plan_copy_data_held(
	ClusterRuntimeVisibilityOriginPlan *plan, ClusterTxResolveMode mode,
	const ClusterSemanticAdmissionToken *admission, ClusterUndoBlock0CurrentGuard *guard,
	const ClusterUndoBlock0ResolvedRoot *root, ClusterTxResolution *out, char data_out[BLCKSZ],
	ClusterTxResolveReason *reason_out);
#endif

/*
 * Live authority triple, co-sampled by the origin LMS into the undo-block
 * reply (D-i1) so it is atomic with the undo/TT content it authorizes -- no
 * asynchronous-sampling tear window (spec-6.12 §2.11 "live authority source").
 *
 * origin_epoch is uint64, not the spec sketch's uint32: cluster_epoch is a
 * uint64 everywhere (cluster_epoch_get_current, the GCS wire epoch fields),
 * and the full-width equality gate is strictly stronger (no truncation
 * aliasing) at zero cost.
 */
typedef struct ClusterLiveAuthority {
	uint64 origin_epoch;	 /* origin's view of the membership epoch */
	XLogRecPtr live_hwm_lsn; /* origin durable AND TT-applied high-water */
	uint64 tt_generation;	 /* origin TT-slot generation (anti-alias) */
	SCN authority_scn;		 /* PGRAC: spec-7.1a D3 -- origin SCN clock
							  * co-sampled with the content; the covers
							  * gate admits only when it is at/after the
							  * caller's demand (read_scn or its clock at
							  * request time).  InvalidScn = absent ->
							  * refuse fail-closed */
} ClusterLiveAuthority;

/*
 * PURE gate (D-i2 window check; spec-7.1a D3 SCN total order).  Returns true
 * iff the co-sampled authority provably covers the caller's demand in the
 * caller's current reconfig generation.  demand_scn is the SCN the answer
 * must be conclusive for: the snapshot read_scn on MVCC legs, or the
 * caller's own clock sampled BEFORE the fetch on no-snapshot legs (writer
 * terminal resolution) -- by AD-008 Lamport, an origin whose co-sampled
 * clock is at/after the demand has already issued (and pre-commit durably
 * stamped) every commit the demand could have observed.  The former
 * `live_hwm_lsn < anchor_lsn` compare was NOT sound across per-thread WAL
 * streams (a page last written by another thread carries a numerically
 * incomparable LSN: false-refuse measured, false-pass latent) and is
 * replaced, never weakened.  Fail-closed on any doubt:
 *   - origin_epoch != local_epoch  -> authority from a different reconfig gen
 *   - live_hwm_lsn invalid         -> no authority sampled
 *   - authority_scn invalid        -> older peer / no SCN co-sample
 *   - demand_scn invalid           -> caller supplied no demand
 *   - authority_scn before demand  -> origin clock not provably conclusive
 *                                     for this demand yet (retry self-heals:
 *                                     the shipped SCNs are Lamport-observed)
 * tt_generation is NOT checked here; it is consumed by the downstream by-xid
 * wrap-qualified resolution (D-i2 condition (a)/(c)).
 */
extern bool cluster_vis_live_authority_covers_policy(SCN demand_scn, ClusterLiveAuthority auth,
													 uint64 local_epoch);

/*
 * S3-P0-03: pure admission for a COMMITTED_BELOW_HORIZON proof.  A valid
 * snapshot may consume the bound only when scn_time_cmp(horizon_scn, read_scn)
 * is nonpositive.  The
 * plain visibility resolver passes InvalidScn for terminal-state-only
 * consumers (Update/Self/Dirty/Toast/writer-chain); those consumers may use
 * the origin+CLOG-proven COMMITTED fact, but must preserve the bound marker
 * and never treat horizon_scn as an exact commit SCN.  An invalid horizon is
 * never evidence.
 */
extern bool cluster_vis_committed_bound_admissible(SCN horizon_scn, SCN read_scn);

/* S8-815PRE-FRESHREF-C1B-01: requester-side immutable tuple gate for the
 * exact retained-page pairing.  Pure and fail-closed; no authority/state is
 * created by a true result. */
extern bool cluster_vis_freshref_c1b_pair_request_eligible(
	TransactionId raw_xid, TransactionId ref_xid, bool has_cached_status, SCN cached_commit_scn,
	uint32 ref_epoch, uint64 current_epoch, int32 origin_node, int32 local_node, uint32 segment_id,
	uint32 expected_tt_slot_id);

/*
 * Runtime wrapper: supplies the local membership epoch to the pure gate.
 * (cluster_runtime_visibility.c; the pure policy above is CP1.)
 */
extern bool cluster_vis_live_authority_covers(SCN demand_scn, ClusterLiveAuthority auth);

/*
 * D-i1 fetch (spec-6.12i CP2): fetch the TT-bearing undo header block named
 * by `uba` from `origin_node`, together with the co-sampled live authority
 * triple.  The visibility slice serves ONLY block 0 (the segment header
 * holding the durable TT slots): TT stamps are pre-commit targeted pwrites,
 * so block 0 has no deferred-WAL staleness window; undo DATA blocks can lag
 * their pool image under the spec-3.25 D1b keep-clean deferral and are
 * refused fail-closed (feature #119 full undo-block CF is the downstream
 * forward of this slice).
 *
 * true  -> out_page (BLCKSZ) holds the origin-fresh block and *auth_out the
 *          authority sampled in the same reply (or a same-epoch cached pair
 *          from the L2 CR pool + per-backend authority memo, Q-i5).
 * false -> fail-closed miss: GUC off, bad UBA, non-header block, wire
 *          timeout / DENIED / checksum / trailer missing.  The caller keeps
 *          the unchanged 53R97 refusal (Rule 8.A).
 */
extern bool cluster_undo_block_fetch_for_visibility(int origin_node, UBA uba, char *out_page,
													ClusterLiveAuthority *auth_out);

/*
 * D-i2 positive proof over a fetched TT header block (spec-6.12i CP3).
 *
 * POSITIVE PROOF ONLY (user-approved boundary): a terminal verdict must come
 * from exactly ONE occupied slot in the fetched block whose (xid, wrap) pair
 * identifies the transaction — COMMITTED requires a valid commit_scn,
 * ABORTED requires the ABORTED status itself.  Everything else is NO proof:
 *   - 0 matches: a single fetched TT block cannot prove recycled/aborted
 *     (the xid's slot may live in ANOTHER segment of the origin); proving
 *     absence would need a complete origin TT header scan under the same
 *     live authority — a possible future extension, NOT this slice.
 *   - >1 matches: same-valued xid residue (any occupied status counts,
 *     RECYCLABLE included) is ambiguity — refuse.
 *   - ACTIVE / RECYCLABLE / COMMITTED-without-scn single match: not a
 *     terminal proof — refuse.
 *   - header mismatch (segment_id / owner / slot count) or an out-of-range
 *     slot status byte: not provably the asked-for TT — refuse the block.
 *
 * Why one in-block (xid) match cannot alias across a 2^32 xid wraparound:
 * a segment header takes bindings only during one contiguous active era
 * (a rollover seals it; sealed segments take no new bindings until wiped on
 * reuse, spec-3.12 D2b), every real-xid write xact binds one TT slot, and
 * per-slot wrap is capped (TT_WRAP_MAX) — so one era spans far fewer
 * bindings (≤ 48 × 65534) than the 2^32 xids a same-value recurrence
 * requires.  The matched slot's wrap is returned as the exact-identity
 * evidence (D-i2 condition (c)); >1 match still refuses as defense in
 * depth.  Pure; no I/O, no shmem, no elog (unit truth table).
 */
typedef enum ClusterVisTtProof {
	CLUSTER_VIS_TT_PROOF_NONE = 0,		/* fail-closed: caller keeps 53R97 */
	CLUSTER_VIS_TT_PROOF_COMMITTED = 1, /* EVIDENCE only: stamps land at 2PC
										 * pre-commit; consumers finalize via
										 * the origin's C1b verdict leg,
										 * never conclude committed here */
	CLUSTER_VIS_TT_PROOF_ABORTED = 2	/* terminal: an abort is irreversible */
} ClusterVisTtProof;

extern ClusterVisTtProof cluster_vis_tt_block_positive_proof(const char *block,
															 uint32 expected_segment_id,
															 uint8 expected_owner_instance,
															 TransactionId xid, SCN *out_commit_scn,
															 uint16 *out_wrap);

/*
 * Level-3 authority-separated proof (2.14 M1 §6.2/§8): validate one
 * exact TT carrier from an undo-segment header fetched by the transaction's
 * owning instance.  Unlike the legacy by-xid scan, this predicate binds the
 * segment generation, slot offset, xid, and slot wrap supplied by the caller;
 * a recycled carrier therefore refuses instead of being amortized by a raw-xid
 * memo.  Pure; the runtime wrapper performs the single ordinary CR fetch.
 */
extern ClusterVisTtProof cluster_vis_tt_block_exact_proof(
	const char *block, uint32 expected_segment_id, uint8 expected_owner_instance,
	uint32 expected_segment_generation, uint16 expected_slot_offset,
	TransactionId expected_xid, uint16 expected_wrap, SCN *out_commit_scn);

/* Copy one slot only after explicit TT32/TT40 framing, owner and generation
 * checks. TT40 additionally validates the stored original identity. This is
 * an observation, not a transaction verdict or a live-origin grant; callers
 * retain their exact xid/wrap, C1b and final current/ROOT/admission checks.
 * TT32 leaves FullXid invalid. Refusal clears both outputs. */
extern bool cluster_vis_tt_block_slot_read(
	const char *block, uint32 expected_segment_id, uint8 expected_owner_instance,
	uint32 expected_segment_generation, uint16 expected_slot_offset,
	TTSlot *out_slot, FullTransactionId *out_original_full_xid);

/* Same exact predicate, additionally copying the persisted TT40 FullXid.
 * TT32 leaves it invalid; no epoch is inferred. NONE clears both outputs.
 * A known FullXid from an independent carrier must still match in full. */
extern ClusterVisTtProof cluster_vis_tt_block_exact_fact(
	const char *block, uint32 expected_segment_id, uint8 expected_owner_instance,
	uint32 expected_segment_generation, uint16 expected_slot_offset,
	TransactionId expected_xid, uint16 expected_wrap, SCN *out_commit_scn,
	FullTransactionId *out_original_full_xid);

/* A local, bounded same-header batch; no wire or persistent layout. */
#define CLUSTER_VIS_TT_EXACT_BATCH_MAX CLUSTER_ITL_INITRANS_DEFAULT

typedef struct ClusterVisTtExactRequest {
	uint16 slot_offset;
	TransactionId xid;
	uint16 slot_wrap;
} ClusterVisTtExactRequest;

typedef struct ClusterVisTtExactBatch {
	uint32 count;
	ClusterVisTtProof proofs[CLUSTER_VIS_TT_EXACT_BATCH_MAX];
	SCN commit_scns[CLUSTER_VIS_TT_EXACT_BATCH_MAX];
	/* Same exact TT40 bytes; legacy TT32 leaves these invalid. No grant. */
	FullTransactionId original_full_xids[CLUSTER_VIS_TT_EXACT_BATCH_MAX];
	ClusterLiveAuthority authority;
} ClusterVisTtExactBatch;

/*
 * Read 1..CLUSTER_VIS_TT_EXACT_BATCH_MAX exact slots from the same owner,
 * segment and generation with one ordinary header CR fetch (or cache hit).
 * Validate the entire request before fetching.  True publishes all results
 * in request order; any missing/mismatching fact refuses the complete batch
 * and zeroes out.  Input and output must not overlap.  Equal xids are never
 * coalesced: each slot/wrap is checked independently against the same bytes.
 * TT40 also returns that exact slot's persisted FullXid; TT32 leaves it
 * invalid. A known caller FullXid must match in full before consumption.
 *
 * These are TT facts, not row terminal verdicts: COMMITTED remains precommit
 * evidence requiring the origin's C1b finalization.  The caller must still
 * establish canonical provenance, authority/admission, SCN and final identity
 * fences.  No terminal memo, retention handoff or cleanout is performed here.
 */
extern bool cluster_runtime_visibility_remote_exact_tt_batch(
	int origin_node, uint32 segment_id, uint32 segment_generation,
	const ClusterVisTtExactRequest *requests, uint32 request_count, ClusterVisTtExactBatch *out);

/*
 * 2.14 M1 level-3 authority-separated proof.  Fetch the transaction owner's
 * TT/undo segment header with one ordinary CR request (or the same-epoch
 * cached pair), then validate the caller's exact segment generation and slot
 * identity.  A false result is fail-closed; no raw-xid terminal memo is
 * installed here.  The owner/authority is the origin node, and the returned
 * authority is co-sampled with the fetched bytes.  The caller supplies the
 * physical carrier identity because a recycled carrier is not equivalent to
 * a raw xid recurrence.
 */
extern bool cluster_runtime_visibility_remote_exact_tt_proof(
	int origin_node, uint32 segment_id, uint32 segment_generation, uint16 slot_offset,
	TransactionId xid, uint16 slot_wrap, ClusterVisTtProof *proof_out, SCN *commit_scn_out,
	ClusterLiveAuthority *auth_out);

/*
 * spec-5.22d A1 (D4-8): the scan CORE under the positive-proof wrapper.
 * Same parse discipline, exposed for the dead-owner complete-scan prove:
 * the per-block match COUNT is reported (cross-segment uniqueness is the
 * aggregate's to decide) and unparseable bytes are a DISTINCT status so the
 * aggregate refuses the whole set instead of skip-and-continue (A1.1
 * 完备-或-fail-closed).  OK + nmatch==1 fills out_proof (terminal COMMITTED
 * with a valid scn / terminal ABORTED / NONE for in-doubt shapes) and, on a
 * terminal proof, out_commit_scn / out_wrap.  POISONED covers NULL block,
 * invalid xid, header identity mismatch, over-range slot count, and any
 * out-of-range slot status byte.  Pure; unit truth table.
 */
typedef enum ClusterVisTtBlockScanStatus {
	CLUSTER_VIS_TT_BLOCK_SCAN_OK = 0,
	CLUSTER_VIS_TT_BLOCK_SCAN_POISONED = 1
} ClusterVisTtBlockScanStatus;

extern ClusterVisTtBlockScanStatus
cluster_vis_tt_block_xid_scan(const char *block, uint32 expected_segment_id,
							  uint8 expected_owner_instance, TransactionId xid, int *out_nmatch,
							  ClusterVisTtProof *out_proof, SCN *out_commit_scn, uint16 *out_wrap);

/*
 * CP5 (D-i4) pure structural validation of a shipped verdict page (see
 * cluster_gcs_block.h for the wire struct and the verdict taxonomy).  true
 * only when the page provably answers the asked-for xid: magic / version /
 * widened-xid echo match, the verdict kind is known, its scn fields are
 * consistent with the kind (EXACT needs a valid commit_scn and no horizon;
 * BELOW_HORIZON needs a valid horizon and no commit_scn; ABORTED needs
 * neither), and every reserved byte is zero.  Anything else refuses — the
 * caller keeps the 53R97 fail-closed boundary (Rule 8.A).  Pure: no shmem,
 * no locks, no elog (unit truth table).
 */
struct ClusterGcsUndoVerdictPage; /* cluster_gcs_block.h */
extern bool cluster_vis_undo_verdict_page_usable(const struct ClusterGcsUndoVerdictPage *v,
												 TransactionId asked_xid);

/*
 * spec-5.22d D4-6: structural gate for an AUTHORITY-served verdict page
 * (version 2 provenance) + the reply binding predicate.  The authority gate
 * mirrors the v1 discipline but accepts ONLY version 2 and refuses the
 * BELOW_HORIZON kind (the block0 prove has no horizon leg); the binding
 * predicate is the 8.A amend — reply sender == elected authority AND reply
 * epoch == stamped request epoch EXACTLY (the transport HC100 >= is only a
 * pre-filter).  Pure: unit truth tables.
 */
extern bool
cluster_vis_undo_authority_verdict_page_usable(const struct ClusterGcsUndoVerdictPage *v,
											   TransactionId asked_xid);
extern bool cluster_vis_undo_authority_reply_binding_ok(int32 sender_node, int32 authority_node,
														uint64 reply_epoch, uint64 stamped_epoch);

/*
 * spec-7.1 D3-b pure structural validation of a shipped BATCHED multixact
 * member-verdict page (see cluster_gcs_block.h for the wire struct).  true
 * only when the page provably answers the asked-for mxid: magic / version /
 * widened-mxid echo match, status is SERVED (the only status that ships a
 * page; a DENIED reply never reaches here), nmembers is in [1, MAX], every
 * reserved byte is zero, and EACH member is internally consistent -- lock-only
 * members (status <= MultiXactStatusForUpdate) carry no verdict and no scn;
 * updater members (4-5) carry a known verdict whose scn fields match the kind
 * exactly (mirroring cluster_vis_undo_verdict_page_usable).  Anything else
 * refuses so the caller keeps the 53R97 fail-closed boundary (Rule 8.A).
 * Pure: no shmem, no locks, no elog (unit truth table).  The read_scn
 * admissibility of a BELOW_HORIZON bound is decided by the consumer
 * (cluster_multixact_resolve_visibility_served), not here.
 */
struct ClusterGcsUndoMultiVerdictPage; /* cluster_gcs_block.h */
extern bool
cluster_vis_undo_multi_verdict_page_usable(const struct ClusterGcsUndoMultiVerdictPage *v,
										   MultiXactId asked_mxid);

/*
 * CP3 + CP5 orchestration (backend): active-runtime resolution of a RECYCLED
 * remote ITL ref.  Two provable legs, both under the co-sampled live
 * authority gate (D-i2):
 *
 *	 1. single-block positive proof (CP3): D-i1 fetch of the ref's segment
 *	    header + exact xid+wrap slot match on the shipped bytes;
 *	 2. origin verdict (CP5 / D-i4): on a 1-leg NONE, ask the origin for a
 *	    COMPLETE own-TT by-xid verdict (complete scan + CLOG cross-check +
 *	    retention origin legs; ≈ the spec-3.22 retention theorem served
 *	    cross-instance).  A COMMITTED_BELOW_HORIZON verdict carries only a
 *	    bound (the true commit_scn is at or below horizon_scn).  Snapshot
 *	    callers consume it IFF read_scn is at/after the horizon (requester
 *	    leg (e)); terminal-state-only callers consume only the proven
 *	    COMMITTED fact.  The shipped
 *	    horizon is Lamport-observed either way (AD-008) so a leg-(e) miss
 *	    self-heals on the next snapshot.
 *
 * read_scn = the caller's snapshot SCN, or InvalidScn for terminal-state-only
 * callers without snapshot ordering.  true only when a terminal verdict is
 * proven
 * (*out_committed says which).  On true with *out_commit_scn_is_bound set,
 * *out_commit_scn is the HORIZON BOUND, not the exact commit_scn: a snapshot
 * may compare it only against THIS read_scn, while a terminal-only caller may
 * use only *out_committed.  It must never be stamped/cached as an exact scn
 * (a later smaller read_scn would falsely read it as committed-after —
 * false-invisible, Rule 8.A).  false = caller keeps the
 * pre-existing STALE_OR_AMBIGUOUS -> 53R97 fail-closed.
 */
extern bool cluster_runtime_visibility_try_resolve_remote(int origin_node, uint32 undo_segment_id,
														  TransactionId raw_xid, SCN read_scn,
														  bool authoritative, bool *out_committed,
														  SCN *out_commit_scn,
														  bool *out_commit_scn_is_bound);

#endif /* CLUSTER_RUNTIME_VISIBILITY_H */

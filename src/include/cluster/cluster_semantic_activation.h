/*-------------------------------------------------------------------------
 *
 * cluster_semantic_activation.h
 *	  Shared two-stage semantic activation framework.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_SEMANTIC_ACTIVATION_H
#define CLUSTER_SEMANTIC_ACTIVATION_H

#include "c.h"
#include "cluster/cluster_conf.h"
#include "common/sha2.h"				  /* PG_SHA256_DIGEST_LENGTH (contract seam) */
#include "cluster/cluster_control_root.h" /* file token + round (contract seam) */
#include "cluster/cluster_ic.h"
#include "cluster/cluster_undo_root_descriptor.h"
#include "nodes/parsenodes.h"

#define CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1 (UINT64_C(1) << 0)
#define CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1 (UINT64_C(1) << 10)
#define CLUSTER_SEMANTIC_R11_RESOURCE_X_SOURCE_AVAILABLE false
#define CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES 512
#define CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_MAGIC UINT32_C(0x314B4341)
#define CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_VERSION UINT16_C(2)
#define CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES 152
#define CLUSTER_SEMANTIC_ACTIVATION_ACK_TUPLE_BYTES 64
#define CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY 256
#define CLUSTER_SEMANTIC_ACTIVATION_ACK_TABLE_BYTES 16528
#define CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS UINT32_C(0x0071B000)
#define CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID UINT32_C(1)
#define CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE UINT32_C(2)
#define CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_OPEN_PROOF UINT32_C(4)

/* Bounded diagnostic seqlock projection, never an admission/serving token. */
typedef struct ClusterSemanticWaitGraphSnapshot {
	uint64 seq;
	uint64 active_bits;
	uint64 record_generation;
	uint64 formation_epoch;
	bool transition_closed;
	bool known;
} ClusterSemanticWaitGraphSnapshot;

extern bool cluster_semantic_activation_wait_graph_snapshot(ClusterSemanticWaitGraphSnapshot *out);

/* Read-only shared admission domain, independent of LMON-private stop debt.
 * CURRENT means a stable expected gate and no debt sampled in its 128 cells;
 * the counters change independently, so this is NOT an atomic zero proof,
 * producer seal, QUIESCED/ACK, or permission to serve. The original producers
 * must separately close admission and return their original responsibilities.
 * PENDING includes publication contention and sampled debt; STALE is a changed
 * epoch/durable generation; REFUSED is an invalid caller/scope or absent state.
 * Only CURRENT and a stable debt-PENDING return a populated observation. */
typedef enum ClusterSemanticAdmissionObservationResult {
	CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_REFUSED = 0,
	CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_CURRENT,
	CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_PENDING,
	CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_STALE
} ClusterSemanticAdmissionObservationResult;

typedef struct ClusterSemanticAdmissionObservation {
	uint64 seq;
	uint64 active_bits;
	uint64 record_generation;
	uint64 formation_epoch;
	uint32 inflight[2][64]; /* SOURCE/TARGET, including reserved feature cells. */
	bool transition_closed;
	bool known;
} ClusterSemanticAdmissionObservation;

StaticAssertDecl(sizeof(ClusterSemanticAdmissionObservation) <= 1024,
				 "admission observation is bounded caller-owned storage");

extern ClusterSemanticAdmissionObservationResult cluster_semantic_activation_admission_observe(
	uint64 expected_epoch, uint64 expected_generation, ClusterSemanticAdmissionObservation *out);


/* Observe return of the ORIGINAL feature-token domain. New token admission
 * must be blocked by its original transition_closed gate or native epoch
 * mismatch; rechecks and leave remain unchanged. expected_gate_epoch and
 * generation bind the original gate, expected_epoch the current native epoch.
 * CURRENT is only this domain's drained observation under that guard, never
 * global/native producer closure, a receipt, QUIESCED or service permission.
 * Revalidate the original gate/native epoch before consuming this sample.
 * Unchanged open gates stay PENDING even with zero counts. Missing/invalid
 * scope refuses; gate/native drift is STALE; contention is bounded PENDING.
 * No allocation, gate publication, token retirement, lock, wait or wakeup.
 */
extern ClusterSemanticAdmissionObservationResult cluster_semantic_activation_admission_return_observe(
	uint64 expected_epoch, uint64 expected_gate_epoch, uint64 expected_generation,
	ClusterSemanticAdmissionObservation *out);


typedef enum ClusterSemanticActivationAckKind {
	CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_INVALID = 0,
	CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST = 1,
	CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK = 2
} ClusterSemanticActivationAckKind;

typedef enum ClusterSemanticActivationAckStage {
	CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_INVALID = 0,
	CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE = 1,
	CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER = 2,
	CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED = 3,
	CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED = 4,
	CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED = 5
} ClusterSemanticActivationAckStage;

typedef enum ClusterSemanticActivationAckResult {
	CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST = 0,
	CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK = 1,
	CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REFUSED = 2
} ClusterSemanticActivationAckResult;

typedef struct ClusterSemanticActivationAckWireV1 {
	uint8 kind;
	uint8 stage;
	uint32 result;
	uint32 reason;
	uint32 coordinator_node;
	uint32 member_node;
	uint64 transition_epoch;
	uint64 record_generation;
	uint64 round_nonce;
	uint64 source_feature_bitmap;
	uint64 target_feature_bitmap;
	uint64 rollback_feature_bitmap;
	uint64 admitted_members_lo;
	uint64 admitted_members_hi;
	uint64 capability_sample_digest;
	uint64 boot_id;
	uint64 admitted_incarnation;
	uint32 capability_word;
	/* Zero for ordinary activation; exact common CLEAN input/new boot binding. */
	uint8 restart_binding[PG_SHA256_DIGEST_LENGTH];
} ClusterSemanticActivationAckWireV1;

#define CLUSTER_SEMANTIC_CONTROL_REBIND_WIRE_VERSION UINT16_C(3)
#define CLUSTER_SEMANTIC_CONTROL_REBIND_STATE_BUDGET 65536

typedef struct ClusterSemanticControlRebindWireV3 {
	uint8 kind;
	uint8 stage;
	uint32 result;
	uint32 reason;
	uint32 coordinator_node;
	uint32 member_node;
	uint64 transition_epoch;
	uint64 record_generation;
	uint64 round_nonce;
	uint64 source_feature_bitmap;
	uint64 target_feature_bitmap;
	uint64 rollback_feature_bitmap;
	uint64 admitted_members_lo;
	uint64 admitted_members_hi;
	uint64 capability_sample_digest;
	uint64 boot_id;
	uint64 admitted_incarnation;
	uint32 capability_word;
	uint8 proof_binding[PG_SHA256_DIGEST_LENGTH];
} ClusterSemanticControlRebindWireV3;

extern bool cluster_semantic_control_rebind_wire_encode(
	const ClusterSemanticControlRebindWireV3 *message,
	uint8 bytes[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES]);
extern bool cluster_semantic_control_rebind_wire_decode(
	const uint8 bytes[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES],
	ClusterSemanticControlRebindWireV3 *message);

typedef enum ClusterSemanticAdmissionSide {
	CLUSTER_SEMANTIC_SOURCE_SIDE = 0,
	CLUSTER_SEMANTIC_TARGET_SIDE = 1
} ClusterSemanticAdmissionSide;

typedef enum ClusterSemanticAdmissionResult {
	CLUSTER_SEMANTIC_ADMISSION_OK = 0,
	CLUSTER_SEMANTIC_ADMISSION_SOURCE_DORMANT = 1,
	CLUSTER_SEMANTIC_ADMISSION_TARGET_DISABLED = 2,
	CLUSTER_SEMANTIC_ADMISSION_GENERATION_CHANGED = 3,
	CLUSTER_SEMANTIC_ADMISSION_CLOSED = 4
} ClusterSemanticAdmissionResult;

/* Stack-only reason for one Resource-X peer OPEN revalidation.  This is a
 * read-only diagnostic result: it is neither shared state nor wire authority. */
typedef enum ClusterSemanticResourceXPeerOpenResult {
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_NOT_CHECKED = 0,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH = 1,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_INVALID_INPUT = 2,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_ADMISSION_DRIFT = 3,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_CAPABILITY_DRIFT = 4,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_AUTHORITY_UNAVAILABLE = 5,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_TABLE_UNAVAILABLE = 6,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_STAGE_MISMATCH = 7,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_FLAGS_MISMATCH = 8,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_RECORD_MISMATCH = 9,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_FORMATION_MISMATCH = 10,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_FEATURE_MISMATCH = 11,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_PEER_ABSENT = 12,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_PEER_ROW_MISMATCH = 13,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_NOT_CURRENT = 14,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_CAPABILITY_NOT_READY = 15,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_TABLE_TORN = 16,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_OBSERVATION_PENDING = 17,
	CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_REBIND_PENDING = 18
} ClusterSemanticResourceXPeerOpenResult;

/* Volatile proof domains: an ordinary ACK sequence is never a rebind
 * completion sequence. This value is neither a wire nor persistent format. */
typedef enum ClusterSemanticOpenProofSource {
	CLUSTER_SEMANTIC_OPEN_PROOF_NONE = 0,
	CLUSTER_SEMANTIC_OPEN_PROOF_ORDINARY = 1,
	CLUSTER_SEMANTIC_OPEN_PROOF_REBOUND = 2
} ClusterSemanticOpenProofSource;
typedef struct ClusterSemanticOpenProofIdentity {
	uint64 base_publication_seq, baseline_seq, completion_seq, round_nonce;
	uint32 source, reserved;
} ClusterSemanticOpenProofIdentity;

static inline bool
cluster_semantic_resource_x_peer_open_pending(ClusterSemanticResourceXPeerOpenResult result)
{
	return result == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_AUTHORITY_UNAVAILABLE
		|| result == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_CAPABILITY_NOT_READY
		|| result == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_TABLE_TORN
		|| result == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_OBSERVATION_PENDING
		|| result == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_REBIND_PENDING;
}

/* One read-only R4 gate decision for the tracked buffer-writer choke point. */
typedef enum ResourceXWriterPath {
	RESOURCE_X_WRITER_SOURCE = 1,
	RESOURCE_X_WRITER_TARGET = 2,
	RESOURCE_X_WRITER_CLOSED = 3
} ResourceXWriterPath;

/* Stack-only R11 owner-phase observation.  It is neither persisted nor sent
 * on the wire and grants no authority; it only identifies exact points in
 * the existing R4 cutover round. */
typedef enum ClusterSemanticR11CutoverPhase {
	CLUSTER_SEMANTIC_R11_CUTOVER_NONE = 0,
	CLUSTER_SEMANTIC_R11_CUTOVER_SOURCE_CLOSED = 1,
	CLUSTER_SEMANTIC_R11_CUTOVER_DURABLE_OPEN_PENDING_LOCAL = 2,
	CLUSTER_SEMANTIC_R11_CUTOVER_TARGET_OPEN = 3
} ClusterSemanticR11CutoverPhase;

typedef struct ClusterSemanticR11CutoverSnapshot {
	uint64 record_generation;
	uint64 formation_epoch;
	uint32 phase;
	uint32 reserved;
} ClusterSemanticR11CutoverSnapshot;

StaticAssertDecl(sizeof(ClusterSemanticR11CutoverSnapshot) == 24,
				 "R11 cutover snapshot layout must remain 24 bytes");

typedef struct ClusterSemanticAdmissionToken {
	uint64 feature_bit;
	uint64 record_generation;
	uint64 formation_epoch;
	uint8 side;
	bool entered;
} ClusterSemanticAdmissionToken;

/* Process-local observation only. No modifier debt, persistence, wire identity
 * or permission to publish a floor. The original publishers retire the cuts;
 * worker0 discards its sample whenever this saved identity ceases to match. */
typedef struct ClusterSemanticActiveSampleFence {
	uint64 system_identifier;
	uint64 admission_publication_seq;
	uint64 active_bits;
	uint64 record_generation;
	uint64 formation_epoch;
	uint64 membership_cut_generation;
	uint64 local_boot_incarnation;
	uint64 admitted_members_lo;
	uint64 admitted_members_hi;
	uint64 admitted_incarnation[CLUSTER_MAX_NODES];
	int32 local_node_id;
} ClusterSemanticActiveSampleFence;

StaticAssertDecl(offsetof(ClusterSemanticAdmissionToken, feature_bit) == 0,
				 "semantic admission feature offset must remain stable");
StaticAssertDecl(offsetof(ClusterSemanticAdmissionToken, record_generation) == 8,
				 "semantic admission generation offset must remain stable");
StaticAssertDecl(offsetof(ClusterSemanticAdmissionToken, formation_epoch) == 16,
				 "semantic admission formation offset must remain stable");
StaticAssertDecl(offsetof(ClusterSemanticAdmissionToken, side) == 24,
				 "semantic admission side offset must remain stable");
StaticAssertDecl(offsetof(ClusterSemanticAdmissionToken, entered) == 25,
				 "semantic admission entered offset must remain stable");
StaticAssertDecl(sizeof(ClusterSemanticAdmissionToken) == 32,
				 "semantic admission token must remain 32 bytes");

typedef enum ClusterSemanticActivationPhase {
	CLUSTER_SEMANTIC_PHASE_NONE = 0,
	CLUSTER_SEMANTIC_PHASE_PREPARE = 1,
	CLUSTER_SEMANTIC_PHASE_COMMIT = 2,
	CLUSTER_SEMANTIC_PHASE_OPEN = 3,
	CLUSTER_SEMANTIC_PHASE_ROLLBACK_COMPLETE = 4
} ClusterSemanticActivationPhase;

typedef enum ClusterSemanticActivationResult {
	CLUSTER_SEMANTIC_ACTIVATION_OK = 0,
	CLUSTER_SEMANTIC_ACTIVATION_TARGET_DISABLED = 1,
	CLUSTER_SEMANTIC_ACTIVATION_SOURCE_DORMANT = 2,
	CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED = 3,
	CLUSTER_SEMANTIC_ACTIVATION_HETEROGENEOUS = 4,
	CLUSTER_SEMANTIC_ACTIVATION_MEMBERSHIP_CHANGED = 5,
	CLUSTER_SEMANTIC_ACTIVATION_CAPABILITY_CHANGED = 6,
	CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO = 7,
	CLUSTER_SEMANTIC_ACTIVATION_TRANSPORT_NONZERO = 8,
	CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD = 9,
	CLUSTER_SEMANTIC_ACTIVATION_RECORD_CONFLICT = 10,
	CLUSTER_SEMANTIC_ACTIVATION_PARTIAL_APPLY = 11,
	CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE = 12
} ClusterSemanticActivationResult;

typedef struct ClusterSemanticActivationRefusal {
	ClusterSemanticActivationResult result;
	uint64 feature_bit;
	uint64 expected_generation;
} ClusterSemanticActivationRefusal;

typedef struct ClusterSemanticZeroProof {
	uint64 record_generation;
	uint64 debt_count;
	uint64 sample_digest;
} ClusterSemanticZeroProof;

typedef struct ClusterSemanticActivationRecord {
	uint64 source_feature_bitmap;
	uint64 target_feature_bitmap;
	uint64 transition_epoch;
	uint64 record_generation;
	uint64 admitted_members_lo;
	uint64 admitted_members_hi;
	uint64 capability_sample_digest;
	uint64 rollback_feature_bitmap;
	uint64 coordinator_incarnation;
	uint32 coordinator_node;
	ClusterSemanticActivationPhase phase;
} ClusterSemanticActivationRecord;

/* Volatile input for the first recovered controlfile OPEN. LMON observed the
 * original durable PGSA on this OPEN_APPLIED cut. No ROOT is published yet. */
typedef struct ClusterSemanticRecoveryOpenV1 {
	uint64 publication_seq;
	uint64 system_identifier;
	uint64 epoch;
	uint64 formation;
	uint64 members[4];
	ClusterSemanticActivationRecord open;
} ClusterSemanticRecoveryOpenV1;
/* A successful checkpointer borrow spans only rename(2); release immediately. */
extern bool cluster_semantic_recovery_open_lock_v1(const ClusterSemanticRecoveryOpenV1 *expected);
extern void cluster_semantic_recovery_open_unlock_v1(void);
extern bool cluster_semantic_recovery_open_input_v1(ClusterSemanticRecoveryOpenV1 *out);

typedef struct ClusterSemanticActivationCasRequest {
	uint64 request_seq;
	uint64 expected_generation;
	uint64 expected_source_feature_bitmap;
	uint8 desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
} ClusterSemanticActivationCasRequest;

typedef struct ClusterSemanticActivationReadRequest {
	uint64 request_seq;
} ClusterSemanticActivationReadRequest;

typedef struct ClusterSemanticActivationReadCompletion {
	ClusterSemanticActivationResult result;
	bool implicit_open;
	uint8 selected_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
} ClusterSemanticActivationReadCompletion;

typedef enum ClusterSemanticAuthorityRequestKind {
	CLUSTER_SEMANTIC_AUTHORITY_REQUEST_NONE = 0,
	CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS = 1,
	CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR = 2,
	CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_READ = 3,
	CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ = 4
} ClusterSemanticAuthorityRequestKind;

/* Volatile shared-memory mailbox authority token.  This is never persisted or
 * sent on the wire; it binds one LMON request to the exact current formation
 * and PGSA generation that admitted it. */
typedef struct ClusterSemanticFormationBinding {
	uint64 utility_request_seq;
	uint64 formation_epoch;
	uint64 coordinator_incarnation;
	uint64 expected_record_generation;
} ClusterSemanticFormationBinding;

typedef struct ClusterUndoRootDescriptorRequest {
	uint64 request_seq;
	uint64 system_identifier;
	ClusterSemanticFormationBinding formation;
	uint8 desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
} ClusterUndoRootDescriptorRequest;

typedef struct ClusterUndoRootDescriptorReadRequest {
	uint64 request_seq;
	uint64 system_identifier;
	ClusterSemanticFormationBinding formation;
} ClusterUndoRootDescriptorReadRequest;

typedef struct ClusterUndoRootDescriptorReadCompletion {
	ClusterUndoRootDescriptorState state;
	uint8 selected_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
} ClusterUndoRootDescriptorReadCompletion;

typedef ClusterSemanticActivationResult (*ClusterSemanticReadinessCallback)(
	uint64 expected_generation, ClusterSemanticActivationRefusal *refusal);
typedef ClusterSemanticActivationResult (*ClusterSemanticStageCallback)(uint64 generation);
typedef ClusterSemanticActivationResult (*ClusterSemanticZeroCallback)(
	uint64 generation, ClusterSemanticZeroProof *proof);

/* A prerequisite module contributes only closed transition callbacks.  It has
 * no feature identity and cannot register or activate itself; the terminal
 * cutover owner composes the sole immutable descriptor. */
typedef struct ClusterSemanticActivationCallbackBundle {
	ClusterSemanticReadinessCallback pre_prepare_readiness;
	ClusterSemanticStageCallback close_source_admission;
	ClusterSemanticZeroCallback source_logical_debt_zero;
	ClusterSemanticZeroCallback source_transport_zero;
	ClusterSemanticStageCallback prepare_target;
	ClusterSemanticStageCallback apply_target_closed;
	ClusterSemanticStageCallback revert_source_closed;
	ClusterSemanticStageCallback open_target_admission;
} ClusterSemanticActivationCallbackBundle;

typedef struct ClusterSemanticActivationDescriptor {
	const char *name;
	uint64 feature_bit;
	uint32 required_hello_caps;
	uint64 required_active_bits;
	bool source_available;
	ClusterSemanticReadinessCallback pre_prepare_readiness;
	ClusterSemanticStageCallback close_source_admission;
	ClusterSemanticZeroCallback source_logical_debt_zero;
	ClusterSemanticZeroCallback source_transport_zero;
	ClusterSemanticStageCallback prepare_target;
	ClusterSemanticStageCallback apply_target_closed;
	ClusterSemanticStageCallback revert_source_closed;
	ClusterSemanticStageCallback open_target_admission;
} ClusterSemanticActivationDescriptor;

extern ClusterSemanticAdmissionResult
cluster_semantic_activation_enter(uint64 feature_bit, ClusterSemanticAdmissionSide side,
								  ClusterSemanticAdmissionToken *token);
extern ResourceXWriterPath cluster_resource_x_writer_path_snapshot(uint64 *r4_generation_out);
extern bool cluster_semantic_activation_phase1_pristine(void);
/* Postmaster lifecycle hint only: atomics, no locks/I/O/identity copy.
 * True includes unknown state; it never authorizes a shutdown or OPEN. */
extern bool cluster_semantic_normal_stop_needs_retention(void);
extern void cluster_semantic_activation_note_clean_start(bool clean);
/* A boot-local preparation record, not a replacement for PGSA/ACK authority. */
typedef enum ClusterNormalStartState {
	CLUSTER_NORMAL_START_UNCLASSIFIED = 0,
	CLUSTER_NORMAL_START_EXISTING_OTHER = 1,
	CLUSTER_NORMAL_START_SOURCE_ZERO = 2,
	CLUSTER_NORMAL_START_TARGET_LOADING = 3,
	CLUSTER_NORMAL_START_TARGET_READY = 4,
	CLUSTER_NORMAL_START_FAILED = 5
} ClusterNormalStartState;
typedef struct ClusterNormalStartSnapshot {
	uint32 state;
	int32 node_id;
	uint64 system_identifier, boot_incarnation, epoch;
	uint64 own_checkpoint_lsn, own_redo_lsn, own_next_full_xid, own_checkpoint_scn;
	uint64 tt_commit_scn_max;
	uint32 census_count, reserved;
	uint8 pgsa[512], pgrd[512];
} ClusterNormalStartSnapshot;
StaticAssertDecl(sizeof(ClusterNormalStartSnapshot) == 1104,
				 "normal-start snapshot must retain the completion layout");
extern void cluster_semantic_normal_start_capture(uint64 checkpoint_lsn, uint64 redo_lsn,
												  uint64 next_full_xid, uint64 checkpoint_scn);
extern ClusterNormalStartState cluster_semantic_normal_start_state(void);
extern bool cluster_semantic_normal_start_closed(void);
extern bool cluster_semantic_normal_start_prepare(bool clean, int prepared_count,
												  const char **failure);
extern bool cluster_semantic_normal_start_finish(const char **failure);
extern bool cluster_semantic_normal_start_snapshot(ClusterNormalStartSnapshot *out);
extern bool
cluster_semantic_activation_r11_cutover_snapshot(ClusterSemanticR11CutoverSnapshot *out);
extern bool cluster_semantic_activation_recheck(const ClusterSemanticAdmissionToken *token);
extern ClusterSemanticAdmissionResult
cluster_semantic_activation_enter_r4_terminal_census(ClusterSemanticAdmissionToken *token);
extern bool
cluster_semantic_activation_recheck_r4_terminal_census(const ClusterSemanticAdmissionToken *token);
extern bool cluster_semantic_activation_resolve_shared_undo_root(
	const ClusterSemanticAdmissionToken *token, ClusterUndoPathIntent intent, uint32 owner_instance,
	uint32 segment_id, ClusterUndoBlock0ResolvedRoot *out);
extern bool cluster_semantic_activation_resolve_shared_undo_root_r4_terminal_census(
	const ClusterSemanticAdmissionToken *token, ClusterUndoPathIntent intent, uint32 owner_instance,
	uint32 segment_id, ClusterUndoBlock0ResolvedRoot *out);
extern bool cluster_semantic_activation_resolve_shared_undo_root_live_owner_source(
	const ClusterSemanticAdmissionToken *token, ClusterUndoPathIntent intent, uint32 owner_instance,
	uint32 segment_id, ClusterUndoBlock0ResolvedRoot *out);
/* Stack-only evidence for one terminal inquiry. It grants no owner liveness,
 * block/writer authority or visibility. Retain verbatim until current(). */
#define CLUSTER_SEMANTIC_TERMINAL_DATA_CHANNELS 8
typedef struct ClusterSemanticTerminalPeerSnapshot {
	uint64 record_generation, formation_epoch, admission_publication_seq;
	uint64 membership_cut_generation, ack_publication_seq, local_boot_incarnation;
	uint64 peer_boot_id, peer_admitted_incarnation;
	uint64 peer_control_generation, peer_capability_generation;
	uint64 peer_control_stream_generation;
	uint64 peer_data_generation[CLUSTER_SEMANTIC_TERMINAL_DATA_CHANNELS];
	uint32 peer_data_channels;
	int32 peer_node_id;
	uint32 required_hello_caps;
	ClusterSemanticOpenProofIdentity open_proof;
} ClusterSemanticTerminalPeerSnapshot;

/* Caller holds the same entered R4 TARGET token across the original C1b
 * request and current(). Capture failure clears out. Neither call publishes. */
extern bool
cluster_semantic_activation_terminal_peer_capture(const ClusterSemanticAdmissionToken *admission,
												  int32 peer_node_id, uint32 required_hello_caps,
												  ClusterSemanticTerminalPeerSnapshot *out);
extern bool cluster_semantic_activation_terminal_peer_current(
	const ClusterSemanticAdmissionToken *admission,
	const ClusterSemanticTerminalPeerSnapshot *expected);

extern bool cluster_semantic_activation_peer_open_matches(
	const ClusterSemanticAdmissionToken *token, int32 authenticated_peer_node_id,
	uint32 required_hello_caps, uint32 sampled_capability_generation);
extern bool
cluster_semantic_activation_resource_x_peer_open_matches(const ClusterSemanticAdmissionToken *token,
														 int32 authenticated_peer_node_id,
														 uint32 sampled_capability_generation);
extern ClusterSemanticResourceXPeerOpenResult
cluster_semantic_activation_resource_x_peer_open_check(const ClusterSemanticAdmissionToken *token,
													   int32 authenticated_peer_node_id,
													   uint32 sampled_capability_generation);
extern ClusterSemanticResourceXPeerOpenResult
cluster_semantic_activation_resource_x_peer_open_capture(const ClusterSemanticAdmissionToken *token,
													   int32 authenticated_peer_node_id,
													   uint32 sampled_capability_generation,
														 uint64 *authenticated_boot);
extern bool cluster_semantic_activation_restore_open_proof_if_active(void);
extern void cluster_semantic_activation_leave(ClusterSemanticAdmissionToken *token);
extern bool cluster_semantic_activation_backend_has_admission(void);
extern ClusterSemanticAdmissionResult
cluster_semantic_activation_modifier_enter(bool writable_admission,
										   ClusterSemanticAdmissionToken *token);
extern bool cluster_semantic_activation_modifier_recheck(const ClusterSemanticAdmissionToken *token,
														 bool writable_admission);
/* Capture before the native N/PGPROC cut; recheck the same fence after every
 * census slice releases its locks. Failure clears out. Neither enters a token. */
extern bool
cluster_semantic_activation_active_sample_capture(ClusterSemanticActiveSampleFence *out);
extern bool
cluster_semantic_activation_active_sample_current(const ClusterSemanticActiveSampleFence *expected);
extern Size cluster_semantic_activation_shmem_size(void);
extern void cluster_semantic_activation_shmem_init(void);
/* RF-ROOT P7 (contract §B): the bit22 cutover reader latch — the dual-path
 * gate idiom anchor (contract follow-up contract ②).  False = pre-bit22, the frozen
 * §17.8 wal-state authority; true = post-bit22 root-only. */
extern bool cluster_r4_bit22_cutover_active(void);
/* RF-ROOT P9 verification (implementation): serving/admission gate — only the
 * TARGET_VERIFIED state (phase-4 CF(S) strong revalidation) allows
 * ordinary serving. */
extern bool cluster_r4_bit22_cutover_verified(void);
/* RF-ROOT P9 verification (implementation): source-close freeze for the bit22
 * first-open round (wal-state registry writer gate). */
extern bool cluster_r4_bit22_source_writer_enter(void);
extern void cluster_r4_bit22_source_writer_leave(void);
extern bool cluster_r4_bit22_source_close_begin(uint64 transition_epoch, uint64 prepare_generation);
extern bool cluster_r4_bit22_source_close_current(uint64 transition_epoch,
												  uint64 prepare_generation);
extern bool cluster_r4_bit22_cutover_latch_verify(void);
extern bool cluster_r4_bit22_cutover_latch_apply(uint64 transition_epoch, uint64 round_generation);
/* contract: the round driver stages the PREPARED token/sha/round here after
 * create_prepared; the coordinator LMON consumes it at the OPEN_APPLIED
 * advance (step ②). */
extern bool cluster_r4_bit22_cutover_seam_store(const ClusterControlRootFileToken *file_token,
												const uint8 round_sha[PG_SHA256_DIGEST_LENGTH],
												const ClusterControlRootMigrationRoundV1 *round);
/* contract step ④c: the round driver entry — coordinator backend, with the
 * constructed migration image + round. */
extern bool cluster_r4_bit22_cutover_begin(const ClusterControlRootMigrationImage *image,
										   const ClusterControlRootMigrationRoundV1 *round);
extern void
cluster_semantic_activation_register(const ClusterSemanticActivationDescriptor *descriptor);
extern const ClusterSemanticActivationDescriptor *
cluster_semantic_activation_descriptor(uint64 feature_bit);
extern uint64 cluster_semantic_activation_compiled_feature_bitmap(void);
extern bool cluster_semantic_activation_record_encode(const ClusterSemanticActivationRecord *record,
													  uint8 bytes[512]);
extern bool cluster_semantic_activation_record_decode(const uint8 bytes[512],
													  ClusterSemanticActivationRecord *record,
													  ClusterSemanticActivationRefusal *refusal);
extern bool cluster_semantic_activation_ack_wire_encode(
	const ClusterSemanticActivationAckWireV1 *message,
	uint8 bytes[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES]);
extern bool cluster_semantic_activation_ack_wire_decode(
	const uint8 bytes[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES],
	ClusterSemanticActivationAckWireV1 *message);
extern ClusterSemanticActivationResult cluster_semantic_activation_record_cas_write(
	uint64 expected_generation, uint64 expected_source_feature_bitmap, const uint8 bytes[512]);
extern bool
cluster_semantic_activation_qvotec_poll_record_cas(ClusterSemanticActivationCasRequest *out);
extern bool
cluster_semantic_activation_qvotec_complete_record_cas(uint64 request_seq,
													   ClusterSemanticActivationResult result);
extern bool
cluster_semantic_activation_qvotec_poll_record_read(ClusterSemanticActivationReadRequest *out);
extern bool cluster_semantic_activation_qvotec_complete_record_read(
	uint64 request_seq, ClusterSemanticActivationResult result, bool implicit_open,
	const uint8 selected_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES]);
extern bool cluster_semantic_activation_undo_root_descriptor_mailbox_submit(
	const ClusterSemanticFormationBinding *formation, uint64 system_identifier,
	const uint8 desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES], uint64 *out_request_seq);
extern bool cluster_semantic_activation_qvotec_pgrd_formation_matches(
	const ClusterSemanticFormationBinding *formation);
extern bool
cluster_semantic_activation_qvotec_poll_undo_root_descriptor(ClusterUndoRootDescriptorRequest *out);
extern bool cluster_semantic_activation_qvotec_complete_undo_root_descriptor(
	uint64 request_seq, ClusterSemanticActivationResult result);
extern bool cluster_semantic_activation_undo_root_descriptor_mailbox_poll_completion(
	uint64 request_seq, ClusterSemanticActivationResult *out_result);
extern bool cluster_semantic_activation_qvotec_poll_undo_root_descriptor_read(
	ClusterUndoRootDescriptorReadRequest *out);
extern bool cluster_semantic_activation_qvotec_complete_undo_root_descriptor_read(
	uint64 request_seq, ClusterUndoRootDescriptorState state,
	const uint8 selected_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES]);
extern void cluster_semantic_activation_ack_handler(const ClusterICEnvelope *env,
													const void *payload);
extern void cluster_semantic_activation_lmon_tick(void);
/* Original phase4 postmaster requester; bounded memory reads/mailbox work only.
 * Never publishes admission. True requires actual PGSA/Resource-X OPEN and
 * the original LMON's completed ROOT publication for the same live cut.
 * Only the installed never-served writer may request first activation. */
extern bool cluster_semantic_activation_startup_poll(ClusterSemanticActivationRefusal *refusal);
/* Read-only RECOVERED -> OPEN check for ordinary backends and postmaster.
 * Consumes the original LMON's completed serving ROOT/current ACK cut;
 * it performs no file read/publication and grants no independent authority. */
extern bool cluster_semantic_activation_recovered_open_current(void);
/* RF-ROOT P7 G3: the R4 cutover coordinator proof reads the ACK table's
 * COMPLETE state bound to the exact round identity (transition epoch,
 * prepare generation, the expected/observed member sets, the source/target
 * feature bitmaps and the capability sample digest).  True only when every
 * member's ACK was observed (observed == expected) for THIS round AND the
 * table stands at (or beyond) minimum_stage — SAMPLE for the create proof,
 * PREPARED for the activate proof (the W6 clause 3 CLOSED binding). */
extern bool cluster_semantic_activation_ack_complete_matches(
	uint64 transition_epoch, uint64 record_generation, uint64 expected_members_lo,
	uint64 expected_members_hi, uint64 source_feature_bitmap, uint64 target_feature_bitmap,
	uint64 capability_sample_digest, ClusterSemanticActivationAckStage minimum_stage);
extern ClusterSemanticActivationResult
cluster_semantic_activation_submit(ClusterSemanticActivationAction action,
								   ClusterSemanticActivationRefusal *refusal);
extern void ExecAlterSystemRacTwoStage(AlterSystemRacTwoStageStmt *stmt);
extern const ClusterSemanticActivationDescriptor *cluster_semantic_activation_r4_descriptor(void);
extern const ClusterSemanticActivationDescriptor *
cluster_semantic_activation_r11_resource_x_descriptor(void);

#endif /* CLUSTER_SEMANTIC_ACTIVATION_H */
